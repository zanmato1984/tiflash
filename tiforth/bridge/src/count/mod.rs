//! One pinned BP build task per scheduled aggregate. Native pages resume its
//! input terminal. TiFlash's build-complete event runs the frontend, and the
//! dependent source pulls one page from the parked BP output task per read.

#[cfg(test)]
mod decimal_extrema;
mod driver;
mod parallel;
mod prefix;
#[cfg(test)]
mod value_extrema;
use super::{
    arrays, failure,
    native_error::{NativeError, slice},
    native_host, native_type,
};
use crate::boundary::Boundary;

use std::ffi::c_void;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr::NonNull;
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use broken_pipeline::{
    CompileError, OpOutput, PipelineTypes, SharedPipeOp, SharedResumer, SharedSinkOp, SinkOperator,
    SourceOperator, TaskContext, TaskStatus,
};
use failure::{DeclineScope, FailureKind};
use native_host::FlashCountHost;
use tiforth_functions::{
    aggregate::{
        self as functions, Aggregate, AggregateCall, ApproxDistinctInput, ApproxDistinctOutput,
        Binder, CountArgument, CountMode, DecimalAggregate, DecimalAggregateInput,
        DecimalAggregateOutput, DistinctCountError, GroupConcatError,
    },
    cast::CivilTimeZone,
    sql_key::SqlKeyError,
};
use tiforth_memory::{HostMemory, MemoryError};
use tiforth_operator::{
    aggregate::{AggregateError, AggregateErrorKind},
    batch_rows::materialize,
    hash_agg::{
        BoundHashAggPlan, HashAgg, HashAggColumn, HashAggOutput, HashAggPlan, HashAggRoute,
        HashAggShape,
    },
    scalar_agg::{BoundScalarAggPlan, ScalarAgg, ScalarAggEmptyInput, ScalarAggPlan},
};
use tiforth_pipeline::types::Batch;
use tiforth_types::{
    DecimalIntermediateLayout, LogicalField, LogicalSchema, PhysicalLayout, SqlKind,
    mysql::FieldPurpose,
};

use driver::Stage;
type ResultCode = Result<i32, Error>;
const FAILED: i32 = 2;
const EOF: i32 = 3;
const NEED_INPUT: i32 = 4;
const CANCELLED: i32 = 5;

#[derive(Debug)]
pub(crate) enum Error {
    InvalidInput(&'static str),
    InvalidState(&'static str),
    Operator(AggregateError),
    /// TiForth refused one step of binding a fragment, which binds `scope`
    /// of the host's request.
    Bind {
        scope: DeclineScope,
        error: AggregateError,
    },
    Transport(String),
    Cancelled,
    /// BP's `compile` rejected a pipeline this driver built.
    Compile(CompileError),
    /// An operator output broke the BP protocol (`PipelineTypes::protocol_error`).
    Protocol(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidInput(message) | Self::InvalidState(message) => f.write_str(message),
            Self::Operator(error) | Self::Bind { error, .. } => error.fmt(f),
            Self::Transport(message) => f.write_str(message),
            Self::Cancelled => f.write_str("native pipeline stopped"),
            Self::Compile(error) => write!(f, "BP rejected the pipeline: {error}"),
            Self::Protocol(message) => write!(f, "operator protocol violation: {message}"),
        }
    }
}

impl Error {
    fn memory(error: MemoryError) -> Self {
        AggregateError::from(error).into()
    }

    /// The error of a binding step for `scope` of the request.
    fn bind(scope: DeclineScope) -> impl FnOnce(AggregateError) -> Self {
        move |error| Self::Bind { scope, error }
    }

    /// A native quota refusal, which the host classifies itself: TiForth's
    /// own, or one a key, a function state or an Arrow error carries.
    fn denied(&self) -> bool {
        match self {
            Self::Operator(error) | Self::Bind { error, .. } => denied(error),
            _ => false,
        }
    }
}

fn denied(error: &AggregateError) -> bool {
    match error {
        AggregateError::Memory(MemoryError::Denied)
        | AggregateError::Key(SqlKeyError::Memory(MemoryError::Denied))
        | AggregateError::Distinct(DistinctCountError::Memory(MemoryError::Denied))
        | AggregateError::GroupConcat(GroupConcatError::Memory(MemoryError::Denied)) => true,
        AggregateError::Arrow(arrow_schema::ArrowError::ExternalError(inner)) => {
            inner.downcast_ref::<MemoryError>() == Some(&MemoryError::Denied)
                || inner.downcast_ref::<AggregateError>().is_some_and(denied)
        }
        _ => false,
    }
}

impl From<NativeError> for Error {
    fn from(error: NativeError) -> Self {
        match error {
            NativeError::InvalidSlice => Self::InvalidInput("invalid native slice"),
            NativeError::Memory(error) => Self::memory(error),
            NativeError::Transport(text) => Self::Transport(text),
        }
    }
}

impl From<AggregateError> for Error {
    fn from(error: AggregateError) -> Self {
        Self::Operator(error)
    }
}

impl From<arrow_schema::ArrowError> for Error {
    fn from(error: arrow_schema::ArrowError) -> Self {
        Self::Operator(error.into())
    }
}

impl From<tiforth_operator::expression_program::ProgramError> for Error {
    fn from(error: tiforth_operator::expression_program::ProgramError) -> Self {
        Self::from(arrow_schema::ArrowError::from(error))
    }
}

impl From<tiforth_pipeline::SourceStageError> for Error {
    fn from(_: tiforth_pipeline::SourceStageError) -> Self {
        Self::InvalidState("invalid native HashAgg source stage")
    }
}

struct Types;
impl PipelineTypes for Types {
    type Batch = Batch;
    type Error = Error;
    type Context = ();

    fn protocol_error(message: &str) -> Option<Error> {
        Some(Error::Protocol(message.to_owned()))
    }
}

fn prehashed_raw_value(bytes: &[u8]) -> u32 {
    // The host wrote the native unary value hash to this private input column.
    u32::from_le_bytes(
        bytes
            .try_into()
            .expect("expected a four-byte native value hash"),
    )
}

#[repr(C)]
pub struct CountCall {
    kind: u32,
    arguments: *const usize,
    width: usize,
    output_type: native_type::FieldType,
}

impl CountCall {
    unsafe fn resolve(&self, mode: CountMode) -> Result<AggregateCall, Error> {
        let arguments = unsafe { slice(self.arguments, self.width)? };
        let argument = match (self.kind, arguments) {
            (0, []) => CountArgument::Rows,
            (1, []) => CountArgument::Null,
            (2, [slot]) => CountArgument::Column(*slot),
            (3, [_, ..]) => {
                return Ok(AggregateCall::CountDistinct {
                    arguments: arguments.to_vec(),
                });
            }
            (4, [slot]) if mode == CountMode::Complete => {
                return Ok(AggregateCall::Count {
                    mode: CountMode::Final,
                    argument: CountArgument::Column(*slot),
                });
            }
            (5, [slot]) => return Ok(AggregateCall::Min { argument: *slot }),
            (6, [slot]) => return Ok(AggregateCall::Max { argument: *slot }),
            (7, [slot]) => return Ok(AggregateCall::FirstRow { argument: *slot }),
            (8, [slot]) => {
                return Ok(AggregateCall::ApproxCountDistinct {
                    input: ApproxDistinctInput::Bytes {
                        argument: *slot,
                        hash: prehashed_raw_value,
                    },
                    output: ApproxDistinctOutput::Sample,
                });
            }
            (9, [slot]) => {
                return Ok(AggregateCall::Decimal(DecimalAggregate {
                    input: DecimalAggregateInput::Values(*slot),
                    output: DecimalAggregateOutput::Sum,
                    declaration: self.output_type.logical(FieldPurpose::Result)?.sql_type,
                }));
            }
            (10, [slot]) => {
                return Ok(AggregateCall::SumInt {
                    argument: *slot,
                    distinct: false,
                });
            }
            _ => return Err(Error::InvalidInput("invalid native aggregate arguments")),
        };
        Ok(AggregateCall::Count { mode, argument })
    }
}

#[derive(Default)]
struct Slot {
    page: Option<Batch>,
    wait: Option<SharedResumer>,
    eof: bool,
    calls: usize,
}
struct Terminals {
    input: Box<[Mutex<Slot>]>,
    output: Box<[Mutex<Slot>]>,
}
impl Terminals {
    fn new(inputs: usize, outputs: usize) -> Self {
        let slots = |count| (0..count).map(|_| Mutex::new(Slot::default())).collect();
        Self {
            input: slots(inputs),
            output: slots(outputs),
        }
    }
}
impl SourceOperator<Types> for Terminals {
    fn name(&self) -> &str {
        "scheduled TiFlash build input"
    }
    fn source(&self, ctx: &TaskContext<Types>, lane: usize) -> Result<OpOutput<Batch>, Error> {
        let mut slot = self
            .input
            .get(lane)
            .ok_or(Error::InvalidState("unknown native COUNT input lane"))?
            .lock()
            .unwrap();
        if let Some(page) = slot.page.take() {
            Ok(OpOutput::SourcePipeHasMore(page))
        } else if slot.eof {
            Ok(OpOutput::Finished(None))
        } else {
            let wait = ctx.make_resumer()?;
            slot.wait = Some(wait.clone());
            Ok(OpOutput::Blocked(wait))
        }
    }
}

impl SinkOperator<Types> for Terminals {
    fn name(&self) -> &str {
        "scheduled TiFlash convergent output"
    }
    fn sink(
        &self,
        ctx: &TaskContext<Types>,
        lane: usize,
        page: Option<Batch>,
    ) -> Result<OpOutput<Batch>, Error> {
        let Some(page) = page else {
            return Ok(OpOutput::PipeSinkNeedsMore);
        };
        let mut slot = self
            .output
            .get(lane)
            .ok_or(Error::InvalidState("unknown native COUNT output lane"))?
            .lock()
            .unwrap();
        if slot.page.is_some() || slot.wait.is_some() {
            return Err(Error::InvalidState("unacknowledged result page"));
        }
        let wait = ctx.make_resumer()?;
        slot.page = Some(page);
        slot.wait = Some(wait.clone());
        Ok(OpOutput::Blocked(wait))
    }
}

struct NativeInput {
    schema: Arc<Schema>,
    declared_output: Arc<arrays::DeclaredOutput>,
    fsp: Box<[u8]>,
    memory: HostMemory,
    fit_decimal_results: bool,
}

impl NativeInput {
    fn import(&self, page: NonNull<arrays::Page>) -> Result<Batch, Error> {
        // A non-null native Block transfers its lease to the bridge.
        let owner = Arc::new(unsafe { page.as_ptr().read() });
        let batch = arrays::import(owner, &self.schema, &self.memory, &self.fsp)?;
        Ok(Batch::all(Arc::new(batch)))
    }
}

pub struct Fragment {
    lane: usize,
    input: NativeInput,
    terminals: Arc<Terminals>,
    stage: Stage,
    borrowed: usize,
    merges: usize,
    runnable_inputs: usize,
}

#[repr(C)]
#[derive(Default)]
pub struct Stats {
    borrowed: usize,
    merges: usize,
    reads: usize,
    runnable_inputs: usize,
}

#[repr(C)]
pub struct Page {
    columns: *const arrays::Output,
    width: usize,
    rows: usize,
    handle: *mut c_void,
    eof_after: bool,
    /// In: the host lane's receipt boundary, kept in the page; null without
    /// the route receipt.
    boundary: *mut Boundary,
}

struct OutputPage {
    batch: Arc<RecordBatch>,
    columns: Vec<arrays::Output>,
}

/// A quota refusal returns 1 without a reason: the host classifies it from its
/// own allocator error. Every other error or panic leaves its reason.
fn ffi(f: impl FnOnce() -> ResultCode) -> i32 {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(rc)) => rc,
        Ok(Err(error)) if error.denied() => 1,
        Ok(Err(error)) => failure::fail(format_args!("scheduled COUNT: {error}"), FAILED),
        Err(panic) => failure::panicked(&*panic, FAILED),
    }
}

/// How a fragment constructor's failure relates to the host's request,
/// read only from TiForth's [`AggregateErrorKind`] and from the binding step
/// that failed, never from the error's text. The host has already checked
/// its plan, so a step TiForth reports `Unsupported` declines that step's
/// [`DeclineScope`], and the host runs the aggregate natively. A memory
/// refusal or a cancellation stays an error. Anything else breaks the host
/// contract, including an error TiForth leaves `Other` or classifies in a
/// way this bridge does not know, and an operator error outside a binding
/// step: it is never a decline.
fn construction_kind(error: &Error) -> FailureKind {
    match error {
        Error::Bind { scope, error } if error.kind() == AggregateErrorKind::Unsupported => {
            FailureKind::Decline(*scope)
        }
        Error::Bind { error, .. } | Error::Operator(error) if resource_failure(error) => {
            FailureKind::Error
        }
        Error::Cancelled => FailureKind::Error,
        Error::Bind { .. }
        | Error::Operator(_)
        | Error::InvalidInput(_)
        | Error::InvalidState(_)
        | Error::Transport(_)
        | Error::Compile(_)
        | Error::Protocol(_) => FailureKind::Mismatch,
    }
}

/// Memory, or an Arrow error such as the cancellation check's: the request
/// was sound, but the statement could not run.
fn resource_failure(error: &AggregateError) -> bool {
    matches!(
        error,
        AggregateError::Memory(_)
            | AggregateError::Arrow(_)
            | AggregateError::Key(SqlKeyError::Memory(_))
            | AggregateError::Distinct(DistinctCountError::Memory(_))
            | AggregateError::GroupConcat(GroupConcatError::Memory(_))
    )
}

/// [`ffi`] for a fragment constructor: its failure also leaves the
/// [`construction_kind`], which the host reads before committing a route.
fn construct(f: impl FnOnce() -> ResultCode) -> i32 {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(rc)) => rc,
        Ok(Err(error)) if error.denied() => 1,
        Ok(Err(error)) => failure::fail_as(
            construction_kind(&error),
            format_args!("scheduled COUNT: {error}"),
            FAILED,
        ),
        Err(panic) => failure::panicked(&*panic, FAILED),
    }
}

/// Borrowed by each native lane only while constructing its fragment.
pub struct CountZone(CivilTimeZone);

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_zone(
    dag: crate::dag::DagSettings,
    needs_zone: bool,
    msg: crate::bound::Message,
) -> *mut CountZone {
    msg.run_settings(|| {
        let settings = unsafe { dag.settings(needs_zone) }?;
        Ok(Box::into_raw(Box::new(CountZone(settings.time_zone))))
    })
    .unwrap_or(std::ptr::null_mut())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_drop_zone(zone: *mut CountZone) {
    if !zone.is_null() {
        unsafe { drop(Box::from_raw(zone)) }
    }
}

enum CountOperator {
    Breaker(SharedSinkOp<Types>),
    Pipe(SharedPipeOp<Types>),
}

enum BoundCountPlan {
    Scalar(BoundScalarAggPlan),
    Hash(BoundHashAggPlan, HashAggRoute),
}

pub struct BoundCount {
    schema: Arc<Schema>,
    declared_output: Arc<arrays::DeclaredOutput>,
    fsp: Box<[u8]>,
    fit_decimal_results: bool,
    plan: BoundCountPlan,
    preaggregate_limit: Option<NonZeroUsize>,
}

fn shape_hash(
    plan: &BoundHashAggPlan,
    route: HashAggRoute,
    input_lanes: NonZeroUsize,
    merge_lanes: NonZeroUsize,
) -> Result<HashAgg, Error> {
    let shape = HashAggShape {
        route,
        merge_tasks: if route == HashAggRoute::Resident {
            merge_lanes
        } else {
            NonZeroUsize::MIN
        },
        ..HashAggShape::resident(input_lanes)
    };
    plan.with_shape(shape).map_err(plan_step)
}

impl BoundCount {
    fn open(
        &self,
        host: FlashCountHost,
        cancelled: unsafe extern "C" fn(*mut c_void) -> bool,
        input_lanes: NonZeroUsize,
        merge_lanes: NonZeroUsize,
    ) -> Result<(NativeInput, CountOperator, NonZeroUsize), Error> {
        let host = Arc::new(host);
        let check_host = host.clone();
        let memory = HostMemory::new(host);
        let check = move || check_cancelled(&check_host, cancelled);
        let (operator, outputs) = match &self.plan {
            BoundCountPlan::Scalar(plan) => {
                let bound = plan.with_input_tasks(input_lanes);
                let outputs = bound.output_tasks();
                let sink = bound
                    .sink_with_cancel::<Types>(memory.clone(), check)
                    .map_err(phase_step)?;
                (CountOperator::Breaker(sink), outputs)
            }
            BoundCountPlan::Hash(plan, route) => {
                let bound = shape_hash(plan, *route, input_lanes, merge_lanes)?;
                match route {
                    HashAggRoute::Resident => {
                        let outputs = bound.output_tasks();
                        let sink = bound
                            .sink_with_cancel::<Types>(memory.clone(), check)
                            .map_err(phase_step)?;
                        (CountOperator::Breaker(sink), outputs)
                    }
                    HashAggRoute::Local => {
                        let pipe = self
                            .local_pipe(
                                &bound,
                                std::iter::repeat_n(memory.clone(), input_lanes.get()),
                                check,
                            )
                            .map_err(phase_step)?;
                        (CountOperator::Pipe(pipe), NonZeroUsize::MIN)
                    }
                    HashAggRoute::ForceStreaming => {
                        let pipe = bound
                            .force_streaming::<Types>(memory.clone(), check)
                            .map_err(phase_step)?;
                        (CountOperator::Pipe(pipe), NonZeroUsize::MIN)
                    }
                    _ => {
                        return Err(Error::Protocol(format!(
                            "unhandled scheduled aggregation route {route:?}"
                        )));
                    }
                }
            }
        };
        Ok((
            NativeInput {
                schema: self.schema.clone(),
                declared_output: self.declared_output.clone(),
                fsp: self.fsp.clone(),
                memory,
                fit_decimal_results: self.fit_decimal_results,
            },
            operator,
            outputs,
        ))
    }

    fn local_pipe(
        &self,
        bound: &HashAgg,
        memories: impl ExactSizeIterator<Item = HostMemory>,
        check: impl Fn() -> Result<(), arrow_schema::ArrowError> + Send + Sync + 'static,
    ) -> Result<SharedPipeOp<Types>, AggregateError> {
        match self.preaggregate_limit {
            Some(limit) => bound.local_partial_with_task_memory(0, memories, limit, check),
            None => bound.local_partition_with_task_memory(0, memories, check),
        }
    }

    /// Attach all native lanes to one BP channel and one task group. Its
    /// terminals, waits and working state are indexed by the host lane.
    fn open_transform_group(
        &self,
        hosts: Vec<FlashCountHost>,
        cancelled: unsafe extern "C" fn(*mut c_void) -> bool,
    ) -> Result<Vec<Fragment>, Error> {
        let (BoundCountPlan::Hash(plan, route), Some(dop)) =
            (&self.plan, NonZeroUsize::new(hosts.len()))
        else {
            return Err(Error::InvalidInput(
                "COUNT requires grouped native transform lanes",
            ));
        };
        let bound = shape_hash(plan, *route, dop, NonZeroUsize::MIN)?;
        let lanes = dop.get();
        let hosts: Vec<_> = hosts.into_iter().map(Arc::new).collect();
        let check_host = hosts[0].clone();
        // Each host allocator is lane-owned. Cancellation belongs to the
        // common native PipelineExecutorContext, including during setup.
        let check = move || check_cancelled(&check_host, cancelled);
        let memories: Vec<_> = hosts
            .into_iter()
            .map(|host| HostMemory::new(host))
            .collect();
        let pipe = match route {
            HashAggRoute::Local => self.local_pipe(&bound, memories.iter().cloned(), check),
            HashAggRoute::ForceStreaming => bound.force_streaming_with_task_memory::<Types>(
                memories.clone().into_boxed_slice(),
                check,
            ),
            _ => {
                return Err(Error::InvalidInput(
                    "COUNT group requires a native pipe route",
                ));
            }
        }
        .map_err(phase_step)?;
        let terminals = Arc::new(Terminals::new(lanes, lanes));
        let tasks = Stage::compile_pipe(pipe, terminals.clone())?;
        Ok(memories
            .into_iter()
            .enumerate()
            .map(|(lane, memory)| {
                Fragment::new(
                    lane,
                    NativeInput {
                        schema: self.schema.clone(),
                        declared_output: self.declared_output.clone(),
                        fsp: self.fsp.clone(),
                        memory,
                        fit_decimal_results: self.fit_decimal_results,
                    },
                    terminals.clone(),
                    Stage::Piping(tasks.clone()),
                )
            })
            .collect())
    }
}

fn check_cancelled(
    host: &FlashCountHost,
    cancelled: unsafe extern "C" fn(*mut c_void) -> bool,
) -> Result<(), arrow_schema::ArrowError> {
    if unsafe { cancelled(host.origin) } {
        return Err(arrow_schema::ArrowError::ComputeError(
            "native Pipeline cancelled HashAgg".into(),
        ));
    }
    Ok(())
}

struct CountBinding<'a> {
    input: &'a [native_type::FieldType],
    groups: &'a [usize],
    output_groups: &'a [usize],
    calls: &'a [CountCall],
    page_rows: NonZeroUsize,
    zone: Option<&'a CountZone>,
    final_agg: bool,
}

/// Binds a call only to see whether TiForth binds it.
struct Probe;

impl Binder for Probe {
    type Output = ();

    fn bind<A: Aggregate>(self, _: A) {}
}

/// The part of the request a call is: COUNT and COUNT DISTINCT, or another
/// aggregate function.
fn call_scope(call: &AggregateCall) -> DeclineScope {
    match call {
        AggregateCall::Count { .. } | AggregateCall::CountDistinct { .. } => DeclineScope::Count,
        _ => DeclineScope::Function,
    }
}

/// The part of the request an operator refused once each call bound alone:
/// a grouping key's encoding, or otherwise the plan's execution shape.
fn plan_scope(error: &AggregateError) -> DeclineScope {
    match error {
        AggregateError::Key(_) => DeclineScope::Key,
        _ => DeclineScope::Phase,
    }
}

/// The error of binding `call` alone.
fn call_step(call: &AggregateCall) -> impl FnOnce(functions::Error) -> Error {
    let scope = call_scope(call);
    move |error| Error::bind(scope)(error.into())
}

/// The error of an operator binding its plan.
fn plan_step(error: AggregateError) -> Error {
    Error::bind(plan_scope(&error))(error)
}

/// The error of a step that selects the native execution mode.
fn phase_step(error: AggregateError) -> Error {
    Error::bind(DeclineScope::Phase)(error)
}

/// Check native descriptors, call shapes and types before allocating any
/// state from the native query's memory service.
unsafe fn bind_count(binding: CountBinding<'_>, execution: u32) -> Result<BoundCount, Error> {
    let CountBinding {
        input,
        groups,
        output_groups,
        calls: native_calls,
        page_rows,
        zone,
        final_agg,
    } = binding;
    let mode = if final_agg {
        CountMode::Complete
    } else {
        CountMode::Partial1
    };
    let calls = native_calls
        .iter()
        .map(|call| unsafe { call.resolve(mode) })
        .collect::<Result<Vec<_>, _>>()?;
    let outputs = output_groups
        .iter()
        .copied()
        .map(|index| HashAggOutput {
            column: HashAggColumn::Group(index),
            name: format!("group_{index}"),
        })
        .chain((0..calls.len()).map(|index| HashAggOutput {
            column: HashAggColumn::Aggregate(index),
            name: format!("aggregate_{index}"),
        }))
        .collect();
    let input_width = input.len();
    let names: Vec<_> = (0..input_width).map(|slot| slot.to_string()).collect();
    let fields = input
        .iter()
        .copied()
        .zip(&names)
        .enumerate()
        .map(|(slot, (native, name))| {
            let t = native.logical(FieldPurpose::InputColumn)?;
            Ok(LogicalField {
                id: slot as u64,
                name,
                sql_type: t.sql_type,
                nullable: t.nullable,
            })
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let input_fsp = fields
        .iter()
        .map(|f| match f.sql_type.kind {
            SqlKind::DateTime { fsp } => fsp,
            _ => 0,
        })
        .collect();
    // A DECIMAL SUM, MIN or MAX input crosses as working words (arrays.rs),
    // and MIN/MAX compare those words by value; every other slot keeps its
    // SQL default. The Arrow schema comes from the same bound layouts, so the
    // operator checks the storage it is handed.
    let layouts: Vec<_> = fields
        .iter()
        .enumerate()
        .map(|(slot, field)| {
            let aggregate_decimal = matches!(field.sql_type.kind, SqlKind::Decimal { .. })
                && calls.iter().any(|call| match call {
                    AggregateCall::Decimal(aggregate) => match aggregate.input {
                        DecimalAggregateInput::Values(input) => input == slot,
                        DecimalAggregateInput::Partials { sum, .. } => sum == slot,
                    },
                    AggregateCall::Min { argument } | AggregateCall::Max { argument } => {
                        *argument == slot
                    }
                    _ => false,
                });
            if aggregate_decimal {
                PhysicalLayout::DecimalIntermediate(DecimalIntermediateLayout::Words)
            } else {
                PhysicalLayout::Default
            }
        })
        .collect();
    // A working DECIMAL result, a SUM's or a MIN/MAX's, leaves as the native
    // DECIMAL of its declared precision and scale (arrays.rs).
    let fit_decimal_results = calls
        .iter()
        .any(|call| matches!(call, AggregateCall::Decimal(_)))
        || layouts
            .iter()
            .any(|layout| matches!(layout, PhysicalLayout::DecimalIntermediate(_)));
    let logical = LogicalSchema::new(&fields)
        .and_then(|logical| logical.with_layouts(&layouts))
        .map_err(AggregateError::from)?;
    let schema = Arc::new(Schema::new(
        (0..fields.len())
            .map(|slot| logical.arrow_field(slot).map_err(AggregateError::from))
            .collect::<Result<Vec<_>, _>>()?,
    ));
    // Bind each call alone first, so a call TiForth does not bind declines
    // as that call: a COUNT form or another aggregate function.
    let emit_default = groups.is_empty() && final_agg;
    for call in &calls {
        functions::bind(
            logical,
            call.clone(),
            functions::Binding { emit_default },
            Probe,
        )
        .map_err(call_step(call))?;
    }
    let (route, preaggregate_limit) = match execution {
        0 => (HashAggRoute::Resident, None),
        1 => (HashAggRoute::Local, None),
        2 => (HashAggRoute::ForceStreaming, None),
        // Native Auto measures the pre-hash and adjustment windows in one
        // max_block_size unit (AutoPassThroughHashAggContext). Use that
        // group's count as the partial table flush point in each lane.
        3 if !groups.is_empty() && !final_agg => (HashAggRoute::Local, Some(page_rows)),
        3 => {
            return Err(Error::InvalidInput(
                "TiFlash Auto requires a grouped partial aggregation",
            ));
        }
        _ => {
            return Err(Error::Protocol(format!(
                "unknown scheduled aggregation execution {execution}"
            )));
        }
    };
    let plan = if groups.is_empty() {
        if route == HashAggRoute::ForceStreaming {
            return Err(Error::InvalidInput(
                "TiFlash ForceStreaming requires a grouping key",
            ));
        }
        // Native Local completes each lane independently. Both native
        // ungrouped routes omit the empty group during the partial phase.
        let empty_input = if final_agg {
            ScalarAggEmptyInput::EmitDefault
        } else {
            ScalarAggEmptyInput::SkipEmpty
        };
        let bound = ScalarAgg::bind_plan(
            schema.clone(),
            logical,
            ScalarAggPlan { calls, outputs },
            empty_input,
        )
        .map_err(plan_step)?;
        BoundCountPlan::Scalar(bound)
    } else {
        let bound = HashAgg::bind_plan(
            schema.clone(),
            logical,
            HashAggPlan {
                groups: groups.to_vec(),
                calls,
                outputs,
            },
            zone.ok_or(Error::InvalidInput("missing grouping time zone"))?
                .0,
            page_rows,
        )
        .map_err(plan_step)?;
        // Refuse an incompatible SQL route before the host commits the
        // fragment. Actual task counts are applied when it opens.
        bound
            .check_shape(HashAggShape {
                route,
                ..HashAggShape::resident(NonZeroUsize::MIN)
            })
            .map_err(phase_step)?;
        BoundCountPlan::Hash(bound, route)
    };
    let output_types = match &plan {
        BoundCountPlan::Hash(bound, _) => bound.output_types(),
        BoundCountPlan::Scalar(bound) => bound.output_types(),
    };
    let declared_output = Arc::new(arrays::DeclaredOutput::new(
        output_types
            .iter()
            .take(output_groups.len())
            .map(|field| field.nullable)
            .chain(
                native_calls
                    .iter()
                    .map(|call| call.output_type.wire().declared_nullable()),
            )
            .collect(),
    ));
    Ok(BoundCount {
        schema,
        declared_output,
        fsp: input_fsp,
        fit_decimal_results,
        plan,
        preaggregate_limit,
    })
}

/// Host declarations are borrowed only until the SQL plan has been bound.
#[repr(C)]
pub struct NativeCountPlan {
    result_page_rows: usize,
    input: *const native_type::FieldType,
    input_width: usize,
    groups: *const usize,
    group_count: usize,
    output_groups: *const usize,
    output_group_count: usize,
    calls: *const CountCall,
    call_count: usize,
    zone: *const CountZone,
    execution: u32,
    final_agg: bool,
}

impl NativeCountPlan {
    unsafe fn bind(&self) -> Result<BoundCount, Error> {
        let binding = CountBinding {
            input: unsafe { slice(self.input, self.input_width)? },
            groups: unsafe { slice(self.groups, self.group_count)? },
            output_groups: unsafe { slice(self.output_groups, self.output_group_count)? },
            calls: unsafe { slice(self.calls, self.call_count)? },
            page_rows: NonZeroUsize::new(self.result_page_rows)
                .ok_or(Error::InvalidInput("invalid native result page size"))?,
            zone: unsafe { self.zone.as_ref() },
            final_agg: self.final_agg,
        };
        unsafe { bind_count(binding, self.execution) }
    }
}

#[cfg(test)]
impl NativeCountPlan {
    unsafe fn with_test_plan(self, run: impl FnOnce(&BoundCount) -> i32) -> i32 {
        let mut plan = std::ptr::null_mut();
        let status = unsafe { scheduled_count_bind(&self, &mut plan) };
        if status != 0 {
            return status;
        }
        let plan = unsafe { Box::from_raw(plan) };
        run(&plan)
    }

    unsafe fn test_open(
        self,
        host: FlashCountHost,
        cancelled: unsafe extern "C" fn(*mut c_void) -> bool,
        out: *mut *mut Fragment,
    ) -> i32 {
        unsafe { self.with_test_plan(|plan| scheduled_count_open(plan, host, cancelled, out)) }
    }

    unsafe fn test_open_parallel(
        self,
        host: FlashCountHost,
        lanes: usize,
        partitions: usize,
        cancelled: unsafe extern "C" fn(*mut c_void) -> bool,
        out: &mut *mut parallel::ParallelFragment,
        output_count: &mut usize,
    ) -> i32 {
        unsafe {
            self.with_test_plan(|plan| {
                parallel::scheduled_count_parallel_open(
                    plan,
                    std::ptr::null(),
                    host,
                    lanes,
                    partitions,
                    cancelled,
                    out,
                    output_count,
                )
            })
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_bind(
    declarations: &NativeCountPlan,
    out: &mut *mut BoundCount,
) -> i32 {
    construct(|| {
        let plan = unsafe { declarations.bind()? };
        *out = Box::into_raw(Box::new(plan));
        Ok(0)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_drop_plan(plan: *mut BoundCount) {
    unsafe { drop(Box::from_raw(plan)) };
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_open(
    plan: &BoundCount,
    host: FlashCountHost,
    cancelled: unsafe extern "C" fn(*mut c_void) -> bool,
    out: *mut *mut Fragment,
) -> i32 {
    construct(|| {
        let out = NonNull::new(out).ok_or(Error::InvalidInput("missing fragment destination"))?;
        let (input, operator, _) =
            plan.open(host, cancelled, NonZeroUsize::MIN, NonZeroUsize::MIN)?;
        let terminals = Arc::new(Terminals::new(1, 1));
        let stage = match operator {
            CountOperator::Breaker(sink) => Stage::new(sink, terminals.clone())?,
            CountOperator::Pipe(pipe) => Stage::new_pipe(pipe, terminals.clone())?,
        };
        let fragment = Box::new(Fragment::new(0, input, terminals, stage));
        unsafe { out.as_ptr().write(Box::into_raw(fragment)) };
        Ok(0)
    })
}

/// Transfer all of the native lane allocators and return one independent
/// handle per lane. The handles share the compiled BP tasks.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_transform_group_open(
    plan: &BoundCount,
    hosts: *const FlashCountHost,
    lanes: usize,
    cancelled: unsafe extern "C" fn(*mut c_void) -> bool,
    out: *mut *mut Fragment,
) -> i32 {
    construct(|| {
        let hosts = unsafe { slice(hosts, lanes)? }
            .iter()
            // The caller transfers each lease, including if opening fails.
            .map(|host| unsafe { std::ptr::from_ref(host).read() })
            .collect();
        if lanes == 0 {
            return Err(Error::InvalidInput("missing transform tasks"));
        }
        let out = NonNull::new(out).ok_or(Error::InvalidInput("missing transform destinations"))?;
        for (lane, fragment) in plan
            .open_transform_group(hosts, cancelled)?
            .into_iter()
            .enumerate()
        {
            unsafe {
                out.as_ptr()
                    .add(lane)
                    .write(Box::into_raw(Box::new(fragment)))
            };
        }
        Ok(0)
    })
}

impl Fragment {
    fn new(lane: usize, input: NativeInput, terminals: Arc<Terminals>, stage: Stage) -> Self {
        Self {
            lane,
            input,
            terminals,
            stage,
            borrowed: 0,
            merges: 0,
            runnable_inputs: 0,
        }
    }

    fn import(&mut self, page: NonNull<arrays::Page>) -> Result<Batch, Error> {
        let batch = self.input.import(page)?;
        self.borrowed += 1;
        Ok(batch)
    }

    fn supply_input(slot: &Mutex<Slot>, page: Option<Batch>) -> Result<(), Error> {
        let mut slot = slot.lock().unwrap();
        if slot.eof || slot.page.is_some() {
            return Err(Error::InvalidState("input still occupied"));
        }
        slot.eof = page.is_none();
        slot.page = page;
        let wait = slot.wait.take();
        drop(slot);
        if let Some(wait) = wait {
            wait.resume();
        }
        Ok(())
    }

    fn offer(&mut self, page: Option<Batch>) -> ResultCode {
        let eof = page.is_none();
        let Stage::Building { data, .. } = &mut self.stage else {
            return Err(Error::InvalidState("build closed"));
        };
        Self::supply_input(&self.terminals.input[0], page)?;
        loop {
            match data.step(0)? {
                TaskStatus::Continue | TaskStatus::Yield => {
                    if !eof && self.terminals.input[0].lock().unwrap().page.is_none() {
                        self.runnable_inputs += 1;
                        return Ok(0);
                    }
                }
                TaskStatus::Blocked(_) if !eof => {
                    let slot = self.terminals.input[0].lock().unwrap();
                    if slot.page.is_none() && slot.wait.is_some() {
                        return Ok(0);
                    }
                    return Err(Error::InvalidState(
                        "COUNT build parked outside native input",
                    ));
                }
                TaskStatus::Finished if eof => {
                    self.stage.seal()?;
                    return Ok(0);
                }
                TaskStatus::Cancelled => return Err(Error::Cancelled),
                _ => return Err(Error::InvalidState("unexpected COUNT build boundary")),
            }
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_offer(
    fragment: &mut Fragment,
    input: *const arrays::Page,
) -> i32 {
    ffi(|| {
        let input = NonNull::new(input.cast_mut())
            .ok_or(Error::InvalidInput("missing native Block owner"))?;
        let page = fragment.import(input)?;
        fragment.offer(Some(page))
    })
}

/// Offer one native transform page or its EOF. Read drives the compiled BP
/// data task to the next native terminal, keeping independent output demand.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_transform(
    fragment: &mut Fragment,
    input: *const arrays::Page,
) -> i32 {
    ffi(|| {
        let page = NonNull::new(input.cast_mut())
            .map(|input| fragment.import(input))
            .transpose()?;
        if !matches!(fragment.stage, Stage::Piping(_))
            || fragment.terminals.output[fragment.lane]
                .lock()
                .unwrap()
                .wait
                .is_some()
        {
            return Err(Error::InvalidState("unexpected native transform input"));
        }
        Fragment::supply_input(&fragment.terminals.input[fragment.lane], page)?;
        Ok(0)
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn scheduled_count_seal(fragment: &mut Fragment) -> i32 {
    ffi(|| fragment.offer(None))
}

#[unsafe(no_mangle)]
pub extern "C" fn scheduled_count_merge(fragment: &mut Fragment) -> i32 {
    ffi(|| {
        fragment.stage.merge(fragment.terminals.clone())?;
        fragment.merges += 1;
        Ok(0)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_read(fragment: &mut Fragment, page: &mut Page) -> i32 {
    ffi(|| {
        let transform = matches!(fragment.stage, Stage::Piping(_));
        let lane = fragment.lane;
        if transform
            && fragment.terminals.input[lane]
                .lock()
                .unwrap()
                .wait
                .is_some()
        {
            return Ok(NEED_INPUT);
        }
        let data: &driver::DataTasks = match &fragment.stage {
            Stage::Reading(data) => data,
            Stage::Piping(data) => data,
            Stage::Done => return Ok(EOF),
            _ => return Err(Error::InvalidState("output unavailable")),
        };
        let waiter = fragment.terminals.output[lane].lock().unwrap().wait.take();
        if let Some(waiter) = waiter {
            waiter.resume();
        }
        loop {
            match data.step(lane)? {
                TaskStatus::Continue | TaskStatus::Yield => continue,
                TaskStatus::Cancelled if transform => return Ok(CANCELLED),
                TaskStatus::Cancelled => return Err(Error::Cancelled),
                TaskStatus::Finished => {
                    fragment.stage = Stage::Done;
                    return Ok(EOF);
                }
                TaskStatus::Blocked(_)
                    if transform
                        && fragment.terminals.input[lane]
                            .lock()
                            .unwrap()
                            .wait
                            .is_some() =>
                {
                    return Ok(NEED_INPUT);
                }
                TaskStatus::Blocked(_) => {
                    let (batch, eof_after) = {
                        let mut output = fragment.terminals.output[lane].lock().unwrap();
                        output.calls += usize::from(transform);
                        let batch = output
                            .page
                            .take()
                            .ok_or(Error::InvalidState("output parked without a page"))?;
                        (batch, output.eof)
                    };
                    export_page(page, batch, eof_after, &fragment.input)?;
                    return Ok(0);
                }
            }
        }
    })
}

fn export_page(
    page: &mut Page,
    batch: Batch,
    eof_after: bool,
    input: &NativeInput,
) -> Result<(), Error> {
    // Gathering the rows the batch carries is TiForth's execution, timed
    // apart; the output boundary starts after it.
    let boundary = page.boundary;
    let batch = unsafe { Boundary::materializing(boundary, || materialize(&batch, &input.memory)) }
        .map_err(AggregateError::from)?;
    unsafe { Boundary::enter_output(boundary) };
    let batch = if input.fit_decimal_results {
        Arc::new(arrays::fit_aggregate_decimals(&batch, &input.memory)?)
    } else {
        batch
    };
    let declared = input
        .declared_output
        .schema(batch.schema_ref())
        .ok_or(Error::InvalidState("COUNT output width changed"))?;
    let batch = Arc::new(
        tiforth_types::slice_as_declared(declared, &batch, 0..batch.num_rows())
            .map_err(|code| Error::Transport(format!("TiFlash result block: {code:?}")))?,
    );
    let columns = batch
        .columns()
        .iter()
        .map(arrays::output)
        .collect::<Result<Vec<_>, _>>()?;
    let rows = batch.num_rows();
    let owner = Box::new(OutputPage { batch, columns });
    unsafe { Boundary::leave_output(boundary) };
    *page = Page {
        columns: owner.columns.as_ptr(),
        width: owner.columns.len(),
        rows,
        handle: Box::into_raw(owner).cast(),
        eof_after,
        boundary,
    };
    Ok(())
}

#[unsafe(no_mangle)]
pub extern "C" fn scheduled_count_stats(fragment: &Fragment, out: &mut Stats) {
    *out = Stats {
        borrowed: fragment.borrowed,
        merges: fragment.merges,
        reads: fragment.terminals.output[fragment.lane]
            .lock()
            .unwrap()
            .calls,
        runnable_inputs: fragment.runnable_inputs,
    };
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_retain(page: *const c_void) -> *mut c_void {
    // The previous experiment's slice-read/drop pair owns exactly Box<RecordBatch>.
    catch_unwind(AssertUnwindSafe(|| {
        let batch = &unsafe { &*page.cast::<OutputPage>() }.batch;
        Box::into_raw(Box::new(batch.slice(0, 1))).cast()
    }))
    .unwrap_or_else(|panic| failure::panicked(&*panic, std::ptr::null_mut()))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_drop_page(page: *mut c_void) {
    unsafe { drop(Box::from_raw(page.cast::<OutputPage>())) };
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_drop(fragment: *mut Fragment) {
    unsafe { drop(Box::from_raw(fragment)) };
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dag::tests::request;
    use crate::failure::tests::{assert_failed, assert_failed_as, take_through_abi};

    unsafe extern "C" fn running(_: *mut c_void) -> bool {
        false
    }

    /// Binding classifies its failure before the host commits a route:
    /// an execution shape or a call TiForth does not bind declines with the
    /// part of the request it is about, and a request the host should never
    /// send breaks the contract.
    #[test]
    fn a_failed_plan_binding_says_whether_it_declined() {
        let field = |tp, flags| native_type::FieldType {
            tp,
            flags,
            width: 20,
            decimal: 0,
            collate: 63,
            array: 0,
        };
        // BIGINT NOT NULL group key and a nullable BIGINT value.
        let input = [field(8, 1), field(8, 0)];
        let groups = [0usize];
        let arguments = [1usize];
        let call = |kind| CountCall {
            kind,
            arguments: arguments.as_ptr(),
            width: 1,
            output_type: field(8, 0),
        };
        let zone = CountZone(CivilTimeZone::UTC);
        let bind = |calls: &[CountCall], execution| {
            crate::failure::take();
            let declarations = NativeCountPlan {
                result_page_rows: 1,
                input: input.as_ptr(),
                input_width: input.len(),
                groups: groups.as_ptr(),
                group_count: groups.len(),
                output_groups: groups.as_ptr(),
                output_group_count: groups.len(),
                calls: calls.as_ptr(),
                call_count: calls.len(),
                zone: &zone,
                execution,
                final_agg: false,
            };
            let mut plan = std::ptr::null_mut();
            let status = unsafe { scheduled_count_bind(&declarations, &mut plan) };
            assert_eq!(status == 0, !plan.is_null());
            if !plan.is_null() {
                unsafe { scheduled_count_drop_plan(plan) };
            }
            status
        };
        // Native ForceStreaming (2) passes any aggregate through; TiForth's
        // streaming route handles COUNT subtotals, so a MAX declines.
        assert_eq!(bind(&[call(6)], 2), FAILED);
        assert_failed_as(
            FailureKind::Decline(DeclineScope::Phase),
            "ForceStreaming requires grouped scalar COUNT partial rows",
        );
        // The same MAX binds in a blocking aggregate.
        assert_eq!(bind(&[call(6)], 0), 0);
        assert_eq!(take_through_abi(), None);
        // A raw approximate DISTINCT state over a BIGINT is a call TiForth
        // does not bind, in any phase.
        for execution in [0, 2] {
            assert_eq!(bind(&[call(8)], execution), FAILED);
            assert_failed_as(
                FailureKind::Decline(DeclineScope::Function),
                "raw approximate DISTINCT requires a byte column",
            );
        }
        assert_eq!(bind(&[call(6)], 77), FAILED);
        assert_failed_as(
            FailureKind::Mismatch,
            "unknown scheduled aggregation execution 77",
        );
        // No host binding sends an unknown call kind.
        assert_eq!(bind(&[call(99)], 0), FAILED);
        assert_failed_as(FailureKind::Mismatch, "invalid native aggregate arguments");
        // Nor a MAX of a slot it did not declare.
        let missing = [7usize];
        let max_of_missing = CountCall {
            kind: 6,
            arguments: missing.as_ptr(),
            width: 1,
            output_type: field(8, 0),
        };
        assert_eq!(bind(&[max_of_missing], 0), FAILED);
        assert_failed_as(FailureKind::Mismatch, "MIN/MAX argument is out of range");
    }

    /// The kind comes from TiForth's classification and the binding step,
    /// so two errors with the same text classify by those alone.
    #[test]
    fn construction_kinds_follow_the_tiforth_kind_and_the_step() {
        use tiforth_collation::CollationError;
        let pinyin = || {
            AggregateError::Key(SqlKeyError::Collation(
                CollationError::UnimplementedPinyinKey,
            ))
        };
        assert_eq!(pinyin().kind(), AggregateErrorKind::Unsupported);
        for scope in [
            DeclineScope::Phase,
            DeclineScope::Key,
            DeclineScope::Function,
            DeclineScope::Count,
        ] {
            let bind = |error| construction_kind(&Error::bind(scope)(error));
            assert_eq!(bind(pinyin()), FailureKind::Decline(scope));
            // A contract error, or one TiForth leaves Other, never declines.
            assert_eq!(
                bind(AggregateError::Input(
                    tiforth_types::ErrorCode::TypeLayoutMismatch
                )),
                FailureKind::Mismatch
            );
            assert_eq!(
                bind(AggregateError::Input(
                    tiforth_types::ErrorCode::IntegerOutOfRange
                )),
                FailureKind::Mismatch
            );
            assert_eq!(
                bind(AggregateError::DecimalResultTruncated),
                FailureKind::Mismatch
            );
            // Memory and cancellation stay errors.
            assert_eq!(
                bind(AggregateError::Memory(MemoryError::HostClosing)),
                FailureKind::Error
            );
            assert_eq!(
                bind(AggregateError::Arrow(
                    arrow_schema::ArrowError::ComputeError(
                        "native Pipeline cancelled HashAgg".into()
                    )
                )),
                FailureKind::Error
            );
        }
        // Outside a binding step even an unsupported error is no decline.
        assert_eq!(
            construction_kind(&Error::Operator(pinyin())),
            FailureKind::Mismatch
        );
        // The same text as a ForceStreaming refusal, but TiForth's kind is
        // Contract: the text does not decide.
        let text = "ForceStreaming requires grouped scalar COUNT partial rows";
        let lookalike = AggregateError::PlanField {
            message: text,
            cause: tiforth_types::ErrorCode::TypeLayoutMismatch,
        };
        assert!(lookalike.to_string().contains(text));
        assert_eq!(
            construction_kind(&Error::bind(DeclineScope::Phase)(lookalike)),
            FailureKind::Mismatch
        );
        for error in [
            Error::InvalidInput("missing fragment destination"),
            Error::InvalidState("COUNT requires a blocking sink"),
            Error::Transport("unsupported bound TiFlash field type 245".into()),
            Error::Protocol("a sink returned a page".into()),
        ] {
            assert_eq!(construction_kind(&error), FailureKind::Mismatch, "{error}");
        }
        assert_eq!(construction_kind(&Error::Cancelled), FailureKind::Error);
        assert_eq!(
            construction_kind(&Error::Operator(AggregateError::Memory(
                MemoryError::HostClosing
            ))),
            FailureKind::Error
        );
    }

    #[test]
    fn local_count_binds_two_lanes_and_each_lane_drains_its_own_rows() {
        use arrow_array::Int64Array;

        let field = native_type::FieldType {
            tp: 8,
            flags: 1,
            width: 20,
            decimal: 0,
            collate: 63,
            array: 0,
        };
        let groups = [0];
        let zone = CountZone(CivilTimeZone::UTC);
        let bound = unsafe {
            bind_count(
                CountBinding {
                    input: &[field],
                    groups: &groups,
                    output_groups: &groups,
                    calls: &[CountCall {
                        kind: 0,
                        arguments: std::ptr::null(),
                        width: 0,
                        output_type: field,
                    }],
                    zone: Some(&zone),
                    page_rows: NonZeroUsize::MIN,
                    final_agg: false,
                },
                1,
            )
        }
        .unwrap();
        let fragments = bound
            .open_transform_group(
                vec![FlashCountHost::granting(), FlashCountHost::granting()],
                running,
            )
            .unwrap();
        let [first, second] = fragments.as_slice() else {
            panic!("Local should open two native lane handles");
        };
        assert_eq!((first.lane, second.lane), (0, 1));
        assert!(Arc::ptr_eq(&first.terminals, &second.terminals));
        let (Stage::Piping(tasks), Stage::Piping(other_tasks)) = (&first.stage, &second.stage)
        else {
            panic!("Local should compile to one pipe stage");
        };
        assert!(Arc::ptr_eq(tasks, other_tasks));
        let terminals = &first.terminals;
        let step_to_terminal = |lane| loop {
            let status = tasks.step(lane).unwrap();
            if !matches!(status, TaskStatus::Continue | TaskStatus::Yield) {
                break status;
            }
        };
        for (lane, values) in [(0, vec![7, 7]), (1, vec![9, 9, 9])] {
            let batch = RecordBatch::try_new(
                first.input.schema.clone(),
                vec![Arc::new(Int64Array::from(values))],
            )
            .unwrap();
            Fragment::supply_input(&terminals.input[lane], Some(Batch::all(Arc::new(batch))))
                .unwrap();
            assert!(matches!(step_to_terminal(lane), TaskStatus::Blocked(_)));
            assert!(terminals.output[lane].lock().unwrap().page.is_none());
        }
        // End one lane while the other remains parked waiting for input.
        for (lane, key, count) in [(1, 9, 3), (0, 7, 2)] {
            Fragment::supply_input(&terminals.input[lane], None).unwrap();
            assert!(matches!(step_to_terminal(lane), TaskStatus::Blocked(_)));
            let mut output = terminals.output[lane].lock().unwrap();
            let batch = output.page.take().unwrap();
            assert_eq!(batch.len(), 1);
            assert_eq!(batch.page().num_columns(), 2);
            for (column, expected) in batch.page().columns().iter().zip([key, count]) {
                let result = arrays::output(column).unwrap();
                let (_, values) = unsafe { arrays::native::values(&result, 1) };
                assert_eq!(values, [Some(arrow_buffer::i256::from_i128(expected))]);
            }
            output.wait.take().unwrap().resume();
            drop(output);
            assert!(matches!(step_to_terminal(lane), TaskStatus::Finished));
            assert!(terminals.output[1 - lane].lock().unwrap().page.is_none());
        }
    }

    const NOT_NULL_BIGINT: native_type::FieldType = native_type::FieldType {
        tp: 8,
        flags: 1,
        width: 20,
        decimal: 0,
        collate: 63,
        array: 0,
    };

    #[test]
    fn auto_count_flushes_full_partial_tables_then_accepts_more_input() {
        use arrow_array::Int64Array;
        use std::collections::BTreeMap;

        let groups = [0];
        let zone = CountZone(CivilTimeZone::UTC);
        let count = count_test_call(0, &[]);
        let bound = unsafe {
            bind_count(
                CountBinding {
                    input: &[NOT_NULL_BIGINT],
                    groups: &groups,
                    output_groups: &groups,
                    calls: &[count],
                    zone: Some(&zone),
                    page_rows: NonZeroUsize::new(2).unwrap(),
                    final_agg: false,
                },
                3,
            )
        }
        .unwrap();
        let mut fragment = bound
            .open_transform_group(vec![FlashCountHost::granting()], running)
            .unwrap()
            .pop()
            .unwrap();
        let mut merged = BTreeMap::new();
        let mut read = |fragment: &mut Fragment, terminal| -> usize {
            let mut pages = 0;
            loop {
                let mut page = Page {
                    columns: std::ptr::null(),
                    width: 0,
                    rows: 0,
                    handle: std::ptr::null_mut(),
                    eof_after: false,
                    boundary: std::ptr::null_mut(),
                };
                let status = unsafe { scheduled_count_read(fragment, &mut page) };
                if status == terminal {
                    return pages;
                }
                assert_eq!(status, 0);
                pages += 1;
                let output = unsafe { Box::from_raw(page.handle.cast::<OutputPage>()) };
                let [keys, counts] = output.batch.columns() else {
                    panic!("expected one key and one subtotal");
                };
                let keys = keys.as_any().downcast_ref::<Int64Array>().unwrap();
                let counts = counts.as_any().downcast_ref::<Int64Array>().unwrap();
                for (&key, &count) in keys.values().iter().zip(counts.values().iter()) {
                    *merged.entry(key).or_insert(0) += count;
                }
            }
        };
        for (keys, expected_pages) in [(vec![7, 7], 0), (vec![9, 11], 2), (vec![7, 7, 7], 0)] {
            let input = RecordBatch::try_new(
                fragment.input.schema.clone(),
                vec![Arc::new(Int64Array::from(keys))],
            )
            .unwrap();
            Fragment::supply_input(
                &fragment.terminals.input[0],
                Some(Batch::all(Arc::new(input))),
            )
            .unwrap();
            assert_eq!(read(&mut fragment, NEED_INPUT), expected_pages);
        }
        Fragment::supply_input(&fragment.terminals.input[0], None).unwrap();
        assert_eq!(read(&mut fragment, EOF), 1);
        assert_eq!(merged, BTreeMap::from([(7, 5), (9, 1), (11, 1)]));
    }

    fn count_test_call(kind: u32, arguments: &[usize]) -> CountCall {
        CountCall {
            kind,
            arguments: arguments.as_ptr(),
            width: arguments.len(),
            output_type: NOT_NULL_BIGINT,
        }
    }

    fn receive_count(
        groups: &[usize],
        calls: &[CountCall],
        columns: &[arrays::Column],
        filter_null: bool,
    ) -> Result<Vec<Option<arrow_buffer::i256>>, String> {
        let fields = vec![NOT_NULL_BIGINT; columns.len()];
        let zone = CountZone(CivilTimeZone::UTC);
        let grouped = !groups.is_empty();
        let bound = unsafe {
            bind_count(
                CountBinding {
                    input: &fields,
                    groups,
                    output_groups: groups,
                    calls,
                    zone: Some(&zone),
                    page_rows: NonZeroUsize::new(8).unwrap(),
                    final_agg: false,
                },
                u32::from(grouped),
            )
        }
        .unwrap();
        let (input, operator, _) = bound
            .open(
                FlashCountHost::granting(),
                running,
                NonZeroUsize::MIN,
                NonZeroUsize::MIN,
            )
            .unwrap();
        let terminals = Arc::new(Terminals::new(1, 1));
        let stage = match operator {
            CountOperator::Breaker(sink) => Stage::new(sink, terminals.clone()),
            CountOperator::Pipe(pipe) => Stage::new_pipe(pipe, terminals.clone()),
        }
        .unwrap();
        let fragment = &mut Fragment::new(0, input, terminals, stage);
        let page = arrays::testing::page(columns, 2);
        let mut batch = fragment
            .input
            .import(NonNull::from(&page))
            .unwrap_or_else(|error| panic!("native ingest rejected the physical NULL: {error}"));
        assert!(
            batch
                .page()
                .columns()
                .iter()
                .any(|column| column.is_null(0))
        );
        if filter_null {
            use broken_pipeline::PipeOperator;
            use tiforth_expression::BoundExpression;
            use tiforth_functions::scalar::{BIGINT, Scalar, ScalarFunction};
            use tiforth_operator::{TiForthTypes, selection::SelectionPipe};

            let layout: Vec<_> = (0..fields.len())
                .map(|slot| LogicalField {
                    id: slot as u64,
                    name: "",
                    sql_type: BIGINT,
                    nullable: false,
                })
                .collect();
            let logical = LogicalSchema::new(&layout).unwrap();
            let predicate = BoundExpression::call(
                ScalarFunction::GtI64,
                [
                    BoundExpression::column(layout.len() - 1, logical).unwrap(),
                    BoundExpression::literal(BIGINT, Scalar::I64(Some(0))).unwrap(),
                ],
            )
            .unwrap();
            let selection =
                SelectionPipe::try_new(&[predicate], logical, fragment.input.memory.clone())
                    .unwrap();
            let context = TaskContext::<TiForthTypes>::new(
                (),
                Arc::new(|| panic!("the filter cannot block")),
                Arc::new(|_| panic!("the filter cannot wait")),
            );
            let OpOutput::PipeEven(survivors) = selection.pipe(&context, 0, Some(batch)).unwrap()
            else {
                panic!("the second row must survive the filter");
            };
            assert_eq!(survivors.len(), 1);
            batch = survivors;
        }
        let mut output = Page {
            columns: std::ptr::null(),
            width: 0,
            rows: 0,
            handle: std::ptr::null_mut(),
            eof_after: false,
            boundary: std::ptr::null_mut(),
        };
        if grouped {
            Fragment::supply_input(&fragment.terminals.input[0], Some(batch)).unwrap();
            assert_eq!(
                unsafe { scheduled_count_read(fragment, &mut output) },
                NEED_INPUT
            );
            assert_eq!(
                unsafe { scheduled_count_transform(fragment, std::ptr::null()) },
                0
            );
        } else {
            assert_eq!(fragment.offer(Some(batch)).unwrap(), 0);
            assert_eq!(scheduled_count_seal(fragment), 0);
            assert_eq!(scheduled_count_merge(fragment), 0);
        }
        let status = unsafe { scheduled_count_read(fragment, &mut output) };
        if status != 0 {
            assert_eq!(status, FAILED);
            assert!(output.handle.is_null());
            return Err(take_through_abi().expect("the host rejection has a reason"));
        }
        let values = unsafe {
            let columns = std::slice::from_raw_parts(output.columns, output.width);
            let values = columns
                .iter()
                .flat_map(|column| arrays::native::values(column, output.rows).1)
                .collect();
            scheduled_count_drop_page(output.handle);
            values
        };
        Ok(values)
    }

    fn receive_local_count_with_null_key(
        filter_null: bool,
    ) -> Result<Vec<Option<arrow_buffer::i256>>, String> {
        let keys = [0, 7];
        let nulls = [1, 0];
        receive_count(
            &[0],
            &[count_test_call(0, &[])],
            &[arrays::testing::bigints(&keys, Some(&nulls))],
            filter_null,
        )
    }

    #[test]
    fn local_count_rejects_a_null_declared_key_at_host_receipt() {
        let reason =
            receive_local_count_with_null_key(false).expect_err("a NOT NULL key reached the host");
        assert!(reason.contains("NullabilityViolation"), "{reason}");
    }

    #[test]
    fn local_count_allows_a_physical_null_in_a_filtered_row() {
        use arrow_buffer::i256;

        assert_eq!(
            receive_local_count_with_null_key(true).unwrap(),
            [Some(i256::from_i128(7)), Some(i256::from_i128(1))]
        );
    }

    #[test]
    fn grouped_sum_and_max_read_physical_validity() {
        use arrow_buffer::i256;

        let keys = [23, 23];
        let values = [99, 7];
        let nulls = [1, 0];
        let columns = [
            arrays::testing::bigints(&keys, None),
            arrays::testing::bigints(&values, Some(&nulls)),
        ];
        let calls = [count_test_call(10, &[1]), count_test_call(6, &[1])];
        for filter_null in [false, true] {
            let result = receive_count(&[0], &calls, &columns, filter_null).unwrap();
            assert_eq!(result, [23, 7, 7].map(|value| Some(i256::from_i128(value))));
        }
    }

    #[test]
    fn scalar_sum_reads_physical_validity() {
        use arrow_buffer::i256;

        let values = [99, 7];
        let nulls = [1, 0];
        let columns = [arrays::testing::bigints(&values, Some(&nulls))];
        let calls = [count_test_call(10, &[0])];
        for filter_null in [false, true] {
            assert_eq!(
                receive_count(&[], &calls, &columns, filter_null).unwrap(),
                [Some(i256::from_i128(7))]
            );
        }
    }

    #[test]
    fn first_row_rejects_a_null_result_only_at_host_receipt() {
        use arrow_buffer::i256;

        let keys = [23, 23];
        let values = [0, 7];
        let nulls = [1, 0];
        let columns = [
            arrays::testing::bigints(&keys, None),
            arrays::testing::bigints(&values, Some(&nulls)),
        ];
        let calls = [count_test_call(7, &[1])];
        let reason = receive_count(&[0], &calls, &columns, false)
            .expect_err("FIRST_ROW delivered a NULL under NOT NULL");
        assert!(reason.contains("NullabilityViolation"), "{reason}");
        assert_eq!(
            receive_count(&[0], &calls, &columns, true).unwrap(),
            [23, 7].map(|value| Some(i256::from_i128(value)))
        );
    }

    #[test]
    fn max_uses_the_native_output_declaration_at_receipt() {
        let keys = [23, 23];
        let values = [99, 101];
        let nulls = [1, 1];
        let columns = [
            arrays::testing::bigints(&keys, None),
            arrays::testing::bigints(&values, Some(&nulls)),
        ];
        let mut max = count_test_call(6, &[1]);
        let reason = receive_count(&[0], std::slice::from_ref(&max), &columns, false)
            .expect_err("the host receives MAX under a NOT NULL declaration");
        assert!(reason.contains("NullabilityViolation"), "{reason}");
        max.output_type.flags = 0;
        assert_eq!(
            receive_count(&[0], &[max], &columns, false).unwrap(),
            [Some(arrow_buffer::i256::from_i128(23)), None]
        );
    }

    #[test]
    fn a_call_declines_as_a_count_or_as_a_function() {
        assert_eq!(
            call_scope(&AggregateCall::Count {
                mode: CountMode::Partial1,
                argument: CountArgument::Rows,
            }),
            DeclineScope::Count
        );
        assert_eq!(
            call_scope(&AggregateCall::CountDistinct { arguments: vec![0] }),
            DeclineScope::Count
        );
        for call in [
            AggregateCall::Max { argument: 0 },
            AggregateCall::FirstRow { argument: 0 },
            AggregateCall::SumInt {
                argument: 0,
                distinct: false,
            },
        ] {
            assert_eq!(call_scope(&call), DeclineScope::Function);
        }
        assert_eq!(
            plan_scope(&AggregateError::Key(SqlKeyError::BadNumber)),
            DeclineScope::Key
        );
        assert_eq!(
            plan_scope(&AggregateError::Plan("grouping keys are required")),
            DeclineScope::Phase
        );
    }

    #[test]
    fn an_empty_scalar_aggregate_fails_at_plan_binding() {
        let declarations = NativeCountPlan {
            result_page_rows: 1,
            input: std::ptr::null(),
            input_width: 0,
            groups: std::ptr::null(),
            group_count: 0,
            output_groups: std::ptr::null(),
            output_group_count: 0,
            calls: std::ptr::null(),
            call_count: 0,
            zone: std::ptr::null(),
            execution: 0,
            final_agg: false,
        };
        let mut plan = std::ptr::null_mut();
        let status = unsafe { scheduled_count_bind(&declarations, &mut plan) };
        assert_eq!(status, FAILED);
        assert!(plan.is_null());
        assert_failed_as(
            FailureKind::Mismatch,
            "scheduled COUNT: HashAgg: ScalarAgg requires aggregate calls",
        );
    }

    #[test]
    fn a_failed_count_call_leaves_its_reason() {
        let calls = [count_test_call(0, &[])];
        let status = unsafe {
            NativeCountPlan {
                result_page_rows: 1,
                input: std::ptr::null(),
                input_width: 0,
                groups: std::ptr::null(),
                group_count: 0,
                output_groups: std::ptr::null(),
                output_group_count: 0,
                calls: calls.as_ptr(),
                call_count: calls.len(),
                zone: std::ptr::null(),
                execution: 0,
                final_agg: true,
            }
            .test_open(FlashCountHost::refusing(), running, std::ptr::null_mut())
        };
        assert_eq!(status, FAILED);
        assert_failed_as(
            FailureKind::Mismatch,
            "scheduled COUNT: missing fragment destination",
        );
        assert_eq!(ffi(|| panic!("lost lane {}", 3)), FAILED);
        assert_failed("Rust panic at the TiFlash boundary: lost lane 3");
    }

    #[test]
    fn count_statuses_that_are_not_failures_leave_no_reason() {
        crate::failure::take();
        let denied = || Err(Error::Operator(AggregateError::Memory(MemoryError::Denied)));
        assert_eq!(ffi(denied), 1);
        assert_eq!(take_through_abi(), None);
        for status in [0, EOF, NEED_INPUT] {
            assert_eq!(ffi(|| Ok(status)), status);
            assert_eq!(take_through_abi(), None);
        }
    }

    /// A refusal a key, a function state or an Arrow error carries is still
    /// the host's own refusal (status 1), which the host reports itself.
    #[test]
    fn a_wrapped_quota_refusal_is_a_refusal() {
        crate::failure::take();
        let external = |inner: Box<dyn std::error::Error + Send + Sync>| {
            AggregateError::Arrow(arrow_schema::ArrowError::ExternalError(inner))
        };
        let refusals = [
            AggregateError::Key(SqlKeyError::Memory(MemoryError::Denied)),
            AggregateError::Distinct(DistinctCountError::Memory(MemoryError::Denied)),
            AggregateError::GroupConcat(GroupConcatError::Memory(MemoryError::Denied)),
            external(Box::new(MemoryError::Denied)),
            external(Box::new(AggregateError::Key(SqlKeyError::Memory(
                MemoryError::Denied,
            )))),
        ];
        for error in refusals {
            assert_eq!(ffi(|| Err(Error::Operator(error))), 1);
            assert_eq!(take_through_abi(), None);
        }
        let other = external(Box::new(arrow_schema::ArrowError::ComputeError(
            "not a refusal".into(),
        )));
        assert_eq!(ffi(|| Err(Error::Operator(other))), FAILED);
        assert!(take_through_abi().is_some());
    }

    /// A DECIMAL SUM input crosses as working words (arrays.rs), so the
    /// logical schema handed to HashAgg/ScalarAgg must bind the same layout.
    /// Both MPP stages hit this: the partial SUM over a column and the final
    /// SUM over the partial sums from ExchangeReceiver.
    #[test]
    fn decimal_sum_binds_the_working_word_layout_it_imports() {
        let field = |tp, flags, width, decimal| native_type::FieldType {
            tp,
            flags,
            width,
            decimal,
            collate: 63,
            array: 0,
        };
        // BIGINT NOT NULL group key, nullable DECIMAL(42,0) partial sum.
        let input = [field(8, 1, 20, 0), field(246, 0, 42, 0)];
        let arguments = [1usize];
        let calls = [CountCall {
            kind: 9,
            arguments: arguments.as_ptr(),
            width: 1,
            output_type: field(246, 0, 65, 0),
        }];
        let zone = CountZone(CivilTimeZone::UTC);
        for (groups, final_agg) in [
            (&[0usize][..], true),
            (&[0], false),
            (&[], true),
            (&[], false),
        ] {
            crate::failure::take();
            let mut fragment = std::ptr::null_mut();
            let status = unsafe {
                NativeCountPlan {
                    result_page_rows: 1,
                    input: input.as_ptr(),
                    input_width: input.len(),
                    groups: groups.as_ptr(),
                    group_count: groups.len(),
                    output_groups: groups.as_ptr(),
                    output_group_count: groups.len(),
                    calls: calls.as_ptr(),
                    call_count: calls.len(),
                    zone: &zone,
                    execution: 0,
                    final_agg,
                }
                .test_open(FlashCountHost::granting(), running, &mut fragment)
            };
            assert_eq!(
                (status, take_through_abi()),
                (0, None),
                "groups {groups:?} final {final_agg}"
            );
            unsafe { scheduled_count_drop(fragment) };
        }
    }

    #[test]
    fn grouped_count_resolves_zone_before_any_lane_is_created() {
        use crate::bound::Message;
        use tiforth_host_binding::Decline;
        let bind = |dag, needs_zone| {
            let mut error = String::new();
            let msg = Message::capture_settings_error(&mut error);
            let zone = unsafe { scheduled_count_zone(dag, needs_zone, msg) };
            let value = unsafe { zone.as_ref() }.map(|zone| zone.0);
            unsafe { scheduled_count_drop_zone(zone) };
            match value {
                Some(zone) => {
                    assert!(error.is_empty());
                    Ok(zone)
                }
                None => Err(error),
            }
        };
        assert_eq!(
            bind(request(b"America/New_York", 0), true),
            Ok(CivilTimeZone::named("America/New_York").unwrap())
        );
        assert_eq!(
            bind(request(b"", 20_700), true),
            Ok(CivilTimeZone::fixed(20_700).unwrap())
        );
        for (dag, key) in [
            (request(b"UTC\0tail", 0), "time zone name"),
            (request(b"", i64::MAX), "time zone offset"),
        ] {
            assert_eq!(
                bind(dag, true),
                Err(format!("statement_settings {}", Decline::Statement(key)))
            );
        }
        assert!(bind(request(b"UTC\0tail", 0), false).is_ok());
        assert_eq!(
            bind(crate::dag::tests::invalid_precision(), false),
            Err(format!(
                "statement_settings {}",
                Decline::Statement("div_precision_increment")
            ))
        );
    }

    /// With the receipt (plan #190 §10), exporting a result page stamps the
    /// output boundary's start on the host's clock, adds the bridge's own
    /// part and returns the boundary in the page; without it nothing is read.
    #[test]
    fn a_result_page_stamps_its_output_boundary() {
        use arrow_array::{Int64Array, RecordBatch};
        use arrow_schema::{DataType, Field};
        use tiforth_memory::SystemAllocator;

        let schema = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::Int64,
            false,
        )]));
        let input = NativeInput {
            schema: schema.clone(),
            declared_output: Arc::new(arrays::DeclaredOutput::new(vec![false])),
            fsp: Box::new([0]),
            memory: HostMemory::new(Arc::new(SystemAllocator)),
            fit_decimal_results: false,
        };
        let batch = || -> Batch {
            Batch::all(Arc::new(
                RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![3, 4]))])
                    .unwrap(),
            ))
        };
        let page = |boundary: *mut Boundary| Page {
            columns: std::ptr::null(),
            width: 0,
            rows: 0,
            handle: std::ptr::null_mut(),
            eof_after: false,
            boundary,
        };
        let live = Arc::new(crate::boundary::Live::default());
        let mut metered = Boundary::new(crate::boundary::testing::tick, &live);
        let mut out = page(&raw mut metered);
        export_page(&mut out, batch(), true, &input).unwrap();
        assert_eq!(out.boundary, &raw mut metered);
        assert_eq!((out.width, out.rows), (1, 2));
        drop(unsafe { Box::from_raw(out.handle.cast::<OutputPage>()) });
        assert!(metered.output_at > 0 && metered.output_ns > 0);
        assert_eq!((metered.import_ns, metered.borrowed_bytes), (0, 0));
        // Gathering the rows is timed apart and ends before the output
        // boundary starts.
        assert!(metered.materialize_ns > 0);
        let first = (metered.output_at, metered.output_ns);
        let mut out = page(&raw mut metered);
        export_page(&mut out, batch(), true, &input).unwrap();
        drop(unsafe { Box::from_raw(out.handle.cast::<OutputPage>()) });
        assert!(metered.output_at > first.0 && metered.output_ns > first.1);

        let mut out = page(std::ptr::null_mut());
        export_page(&mut out, batch(), true, &input).unwrap();
        assert!(out.boundary.is_null());
        drop(unsafe { Box::from_raw(out.handle.cast::<OutputPage>()) });
    }
}
