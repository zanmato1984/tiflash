//! One BP stage per TiFlash Pipeline group, with a BP task per host lane.
//! Each task owns the offered block and its native callbacks.
use super::{
    Failure, arrays,
    columns::{self, Composition, HostField},
    memory::FlashMemory,
    order::PlannedOrder,
    plan::Plan,
};
use crate::boundary::Boundary;
#[cfg(test)]
use crate::host_rows::testing;
use crate::host_rows::{PageRows, Rows, Sources};
use arrow_schema::{ArrowError, SchemaRef};
use broken_pipeline::{
    OpOutput, PipeOperator, Pipeline, PipelineChannel, PipelineTypes, SharedPipeOp, SharedSinkOp,
    SharedSourceOp, SinkOperator, SourceOperator, Task, TaskContext, TaskStatus, compile,
};
use std::{
    cell::RefCell,
    ffi::c_void,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicPtr, AtomicUsize, Ordering},
    },
    time::Instant,
};
use tiforth_collation::charset::CharsetCondition;
use tiforth_expression::ReadOnlyWarningBudget;
use tiforth_functions::{
    cast::IntegerCondition,
    scalar::{ConditionLevel, KernelError},
    statement::{StatementContext, StatementSettings},
};
use tiforth_memory::{HostAllocator, HostBlock, HostMemory, MemoryError, RetainedLayout, SiteId};
use tiforth_operator::{
    Batch, TiForthTypes,
    batch_rows::{host_rows, materialize},
    expression_program::{ExpressionConfig, ProgramError},
    limit::Limit,
    projection::Projection,
    selection::{SelectionPipe, SelectionPlan},
};
use tiforth_types::{
    DeferredError, HostPage, LogicalField, LogicalSchema, RecordBatchLayout,
    statement::RenderedCondition,
};

mod breaker;
use breaker::{Breaker, Execution, Next};

/// One call of a fragment's member, for the host's execution statistics of
/// that member.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct PipeCall {
    /// The member's position in the fragment, counted from the source.
    member: usize,
    /// The rows the call handed on.
    rows: usize,
    nanoseconds: u64,
}
impl PipeCall {
    /// A call that handed on `out`.
    fn new<E>(member: usize, since: Instant, out: &Result<OpOutput<Batch>, E>) -> Self {
        let rows = match out {
            Ok(
                OpOutput::PipeEven(batch)
                | OpOutput::SourcePipeHasMore(batch)
                | OpOutput::Finished(Some(batch)),
            ) => batch.rows().len(batch.page().num_rows()),
            _ => 0,
        };
        Self::of_rows(member, since, rows)
    }

    fn of_rows(member: usize, since: Instant, rows: usize) -> Self {
        Self {
            member,
            rows,
            nanoseconds: since.elapsed().as_nanos() as u64,
        }
    }
}

type Write =
    unsafe extern "C" fn(*mut c_void, *const arrays::Output, usize, usize, *const Rows) -> i32;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct Sink {
    state: *mut c_void,
    /// Receives one page: the results the host asked for, and the rows of each
    /// source.
    write: Write,
    /// Receives what each call of a member did.
    pipe: unsafe extern "C" fn(*mut c_void, PipeCall),
    condition: unsafe extern "C" fn(*mut c_void, bool, u16, *const u8, *const u8, usize),
}
unsafe impl Send for Sink {}
unsafe impl Sync for Sink {}
#[cfg(test)]
unsafe extern "C" fn refuse_write(
    _: *mut c_void,
    _: *const arrays::Output,
    _: usize,
    _: usize,
    _: *const Rows,
) -> i32 {
    1
}
#[cfg(test)]
unsafe extern "C" fn ignore_pipe(_: *mut c_void, _: PipeCall) {}
#[cfg(test)]
unsafe extern "C" fn ignore_condition(
    _: *mut c_void,
    _: bool,
    _: u16,
    _: *const u8,
    _: *const u8,
    _: usize,
) {
}
#[cfg(test)]
impl Sink {
    const DETACHED: Self = Self {
        state: std::ptr::null_mut(),
        write: refuse_write,
        pipe: ignore_pipe,
        condition: ignore_condition,
    };
}
pub(crate) fn display(condition: RenderedCondition<'_>) -> Result<Vec<u8>, KernelError> {
    let [limit, actual] = condition.template.signed_args;
    if condition.template.template_id == 1406
        && condition.template.mysql_code == 1406
        && condition.template.sqlstate == *b"22001"
        && condition.byte_args.is_empty()
        && limit >= 0
        && limit < actual
    {
        return Ok(format!("Data Too Long, field len {limit}, data len {actual}").into_bytes());
    }
    if let Some(integer) = IntegerCondition::from_report(condition) {
        return Ok(match integer {
            IntegerCondition::Truncated(value) => [
                b"Truncated incorrect INTEGER value: '".as_slice(),
                value,
                b"'",
            ]
            .concat(),
            IntegerCondition::OutOfRange { unsigned, prefix } => {
                let ty = if unsigned {
                    b"BIGINT UNSIGNED".as_slice()
                } else {
                    b"BIGINT".as_slice()
                };
                [ty, b" value is out of range in '", prefix, b"'"].concat()
            }
            IntegerCondition::SignedComplement => {
                b"Cast to signed converted positive out-of-range integer to its negative complement"
                    .to_vec()
            }
        });
    }
    if let Some(numeric) = tiforth_functions::cast::NumericCondition::from_report(condition) {
        return Ok(numeric.message());
    }
    match CharsetCondition::from_report(condition) {
        Some(CharsetCondition::CannotConvert { value, from, to }) => Ok([
            b"Cannot convert string '".as_slice(),
            value,
            b"' from ",
            from,
            b" to ",
            to,
        ]
        .concat()),
        Some(CharsetCondition::InvalidCharacter { charset, hex }) => {
            Ok([b"Incorrect ".as_slice(), charset, b" value: '", hex, b"'"].concat())
        }
        _ => Err(KernelError::DiagnosticSink),
    }
}
impl Sink {
    fn report(
        self,
        level: ConditionLevel,
        condition: RenderedCondition<'_>,
    ) -> Result<(), KernelError> {
        let message = display(condition)?;
        unsafe {
            (self.condition)(
                self.state,
                level == ConditionLevel::Warning,
                condition.template.mysql_code,
                condition.template.sqlstate.as_ptr(),
                message.as_ptr(),
                message.len(),
            )
        };
        Ok(())
    }
}
type Ctx = TaskContext<TiForthTypes>;
type Step = Result<OpOutput<Batch>, ArrowError>;
fn invalid(e: impl std::fmt::Display) -> ArrowError {
    ArrowError::ComputeError(e.to_string())
}
#[repr(C)]
pub struct HostLane {
    pub(super) memory: FlashMemory,
    pub(super) sink: Sink,
}

struct Lane {
    memory: Arc<FlashMemory>,
    sink: Sink,
    offered: Mutex<Option<Option<Batch>>>,
    boundary: AtomicPtr<Boundary>,
    /// The host has no further block for this lane.
    ended: AtomicBool,
    /// The host, or a breaker, received a page during this call.
    written: AtomicBool,
    /// The last call left work behind, which the host resumes.
    more: AtomicBool,
    /// The segment of the fragment that the lane runs.
    segment: AtomicUsize,
    /// The segment has no more rows, and the lane finishes its input of the
    /// breaker above it.
    finishing: AtomicBool,
    /// The pipes BP still has to resume for this lane, upstream first. BP
    /// resumes the last one next.
    pending: Mutex<Vec<Pending>>,
}

/// A pipe that returned `SourcePipeHasMore`.
struct Pending {
    /// Its position in the fragment, counted from the source.
    pipe: usize,
    /// The error its input batch carried, which it forwards on its output.
    input_error: Option<DeferredError>,
    /// Its own error, which its output carried and which it raises when it
    /// is resumed. Without one it has more rows of the same native block.
    raises: Option<DeferredError>,
}

impl From<HostLane> for Lane {
    fn from(host: HostLane) -> Self {
        Self {
            memory: Arc::new(host.memory),
            sink: host.sink,
            offered: Mutex::default(),
            boundary: AtomicPtr::default(),
            ended: AtomicBool::new(false),
            written: AtomicBool::new(false),
            more: AtomicBool::new(false),
            segment: AtomicUsize::new(0),
            finishing: AtomicBool::new(false),
            pending: Mutex::default(),
        }
    }
}

impl Lane {
    /// Whether the lane has no more rows of the offered block.
    ///
    /// Rows handed on ahead of a row's error are the last page of their
    /// block: the host emits them, and the next push raises the error
    /// (#187). Failing this call would discard the page the sink already
    /// wrote. Any other pending pipe still has rows to deliver from the
    /// same native block.
    fn done(&self) -> bool {
        self.offered.lock().unwrap().is_none()
            && self
                .pending
                .lock()
                .unwrap()
                .last()
                .is_none_or(|pipe| pipe.raises.is_some())
    }

    /// Report what a call of a member did.
    fn report(&self, call: PipeCall) {
        unsafe { (self.sink.pipe)(self.sink.state, call) }
    }
}

thread_local! {
    // BP runs this task on the caller's stack. Re-entry reinstates the
    // logical lane even if the host schedules it on a different thread.
    static ACTIVE_LANE: RefCell<Option<Arc<Lane>>> = const { RefCell::new(None) };
}

struct ActiveLane<'a> {
    slot: &'a RefCell<Option<Arc<Lane>>>,
    previous: Option<Arc<Lane>>,
}

impl Drop for ActiveLane<'_> {
    fn drop(&mut self) {
        self.slot.replace(self.previous.take());
    }
}

/// Charge the memory of `call` to `lane`, which also reports its warnings.
fn on_lane<R>(lane: &Arc<Lane>, call: impl FnOnce() -> R) -> R {
    ACTIVE_LANE.with(|slot| {
        let _active = ActiveLane {
            slot,
            previous: slot.replace(Some(lane.clone())),
        };
        call()
    })
}

#[derive(Default)]
struct LaneMemory {
    allocated_without_lane: AtomicBool,
}

impl LaneMemory {
    fn check_protocol(&self) -> Result<(), Failure> {
        if self.allocated_without_lane.load(Ordering::Relaxed) {
            return Err(Failure::protocol(
                "TiFlash expression allocation without an active lane",
            ));
        }
        Ok(())
    }
}

impl HostAllocator for LaneMemory {
    fn allocate(
        self: Arc<Self>,
        layout: RetainedLayout,
        site: SiteId,
    ) -> Result<HostBlock, MemoryError> {
        let memory =
            ACTIVE_LANE.with(|slot| slot.borrow().as_ref().map(|lane| lane.memory.clone()));
        let Some(memory) = memory else {
            // The allocator can only return MemoryError. Run::start reports
            // this misuse as a protocol error before crossing the bridge.
            self.allocated_without_lane.store(true, Ordering::Relaxed);
            return Err(MemoryError::InvalidLayout);
        };
        // FlashMemory retains the original account on the granted block.
        // The matching release can run without an active lane.
        memory.allocate(layout, site)
    }
}

struct End {
    lanes: Box<[Arc<Lane>]>,
    /// The columns of the last page that the host receives.
    exports: Box<[usize]>,
    /// The host's NOT NULL declaration of each. Every emitted block passes
    /// `tiforth_types::slice_as_declared` before the host copies it, so a NULL
    /// in a declared NOT NULL column is `NullabilityViolation` rather than a
    /// native default. See
    /// docs/requirements.md#declared-not-null-at-host-receipt.
    declared: arrays::DeclaredOutput,
    /// The host columns that the last page names the rows of.
    sources: Sources,
    /// Charged for the row numbers of the host's columns, for gathering the
    /// results of the kept rows, and for narrowing working DECIMAL results
    /// (`arrays::narrow_output_decimals`).
    memory: HostMemory,
}
impl End {
    fn lane(&self, task: usize) -> Result<&Lane, ArrowError> {
        self.lanes
            .get(task)
            .map(Arc::as_ref)
            .ok_or_else(|| invalid(format!("invalid TiFlash expression task {task}")))
    }
}

impl SourceOperator<TiForthTypes> for End {
    fn name(&self) -> &str {
        "TiFlash native block"
    }
    fn source(&self, _: &Ctx, task: usize) -> Step {
        match self.lane(task)?.offered.lock().unwrap().take() {
            Some(Some(b)) => Ok(OpOutput::SourcePipeHasMore(b)),
            Some(None) => Ok(OpOutput::Finished(None)),
            None => Err(invalid("BP read beyond its single native offer")),
        }
    }
}
impl SinkOperator<TiForthTypes> for End {
    fn name(&self) -> &str {
        "TiFlash result block"
    }
    fn sink(&self, _: &Ctx, task: usize, b: Option<Batch>) -> Step {
        let lane = self.lane(task)?;
        let b = b.ok_or_else(|| invalid("unexpected sink resumption"))?;
        // An empty page delivers nothing to the host: a Selection that
        // reports an error after its last survivor hands one on (#187).
        if b.is_empty() {
            return Ok(OpOutput::PipeSinkNeedsMore);
        }
        let host = host_rows(&b, &self.memory)?;
        if host.sources().len() != self.sources.len() {
            return Err(invalid("a TiFlash result block without its host rows"));
        }
        // Gathering the results of the kept rows is TiForth's execution, timed
        // apart; the output boundary starts after it.
        let boundary = lane.boundary.load(Ordering::Relaxed);
        let results = b
            .with_page(b.page().project(&self.exports)?)
            .map_err(invalid)?;
        let results =
            unsafe { Boundary::materializing(boundary, || materialize(&results, &self.memory)) }?;
        unsafe { Boundary::enter_output(boundary) };
        let results = arrays::narrow_output_decimals(&results, &self.memory)
            .map_err(|error| invalid(Failure::from(error)))?
            .map_or(results, Arc::new);
        let declared = self
            .declared
            .schema(results.schema_ref())
            .ok_or_else(|| invalid("bound output width changed"))?;
        let results = tiforth_types::slice_as_declared(declared, &results, 0..results.num_rows())
            .map_err(|code| invalid(format!("TiForth result block: {code:?}")))?;
        let cols = results
            .columns()
            .iter()
            .map(arrays::output)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| invalid(Failure::from(error)))?;
        unsafe { Boundary::leave_output(boundary) };
        let host = PageRows::new(host.sources());
        let written = unsafe {
            (lane.sink.write)(
                lane.sink.state,
                cols.as_ptr(),
                cols.len(),
                b.len(),
                host.as_ptr(),
            )
        };
        if written != 0 {
            return Err(invalid("native output failed"));
        }
        lane.written.store(true, Ordering::Relaxed);
        Ok(OpOutput::PipeSinkNeedsMore)
    }
}
struct Pipe {
    end: Arc<End>,
    index: usize,
    inner: SharedPipeOp<TiForthTypes>,
    /// The next pipe receives an output's deferred error with its rows.
    /// Otherwise that error fails the block here.
    forwards_errors: bool,
}

impl Pipe {
    /// Report a call that began at `since`, and raise the error its output
    /// carries unless the next pipe takes it.
    fn finish(&self, lane: &Lane, since: Instant, out: Step) -> Step {
        lane.report(PipeCall::new(self.index, since, &out));
        let out = out?;
        match deferred_error(&out) {
            Some(error) if !self.forwards_errors => Err(error.take()),
            _ => Ok(out),
        }
    }
}

fn deferred_error(out: &OpOutput<Batch>) -> Option<&DeferredError> {
    match out {
        OpOutput::PipeEven(batch) | OpOutput::SourcePipeHasMore(batch) => batch.deferred_error(),
        _ => None,
    }
}

impl PipeOperator<TiForthTypes> for Pipe {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn has_drain(&self) -> bool {
        self.inner.has_drain()
    }

    fn drain(&self, ctx: &Ctx, tid: usize) -> Step {
        let lane = self.end.lane(tid)?;
        let since = Instant::now();
        self.finish(lane, since, self.inner.drain(ctx, tid))
    }

    fn pipe(&self, ctx: &Ctx, tid: usize, input: Option<Batch>) -> Step {
        let lane = self.end.lane(tid)?;
        let since = Instant::now();
        let input_error = match &input {
            Some(batch) => batch.deferred_error().cloned(),
            None => {
                let resumed = lane.pending.lock().unwrap().pop();
                resumed
                    .ok_or_else(|| invalid("BP expression resumed without an offer"))?
                    .input_error
            }
        };
        let out = self.finish(lane, since, self.inner.pipe(ctx, tid, input))?;
        if matches!(out, OpOutput::SourcePipeHasMore(_)) {
            // An operator that fails on an earlier row settles its input's
            // error. Until then the output forwards that error.
            let raises = deferred_error(&out)
                .filter(|_| input_error.as_ref().is_none_or(DeferredError::is_settled))
                .cloned();
            lane.pending.lock().unwrap().push(Pending {
                pipe: self.index,
                input_error,
                raises,
            });
        }
        Ok(out)
    }
}
enum Operator {
    Selection(Arc<SelectionPlan>),
    Projection,
}

fn selection_pipe<T>(
    selection: Arc<SelectionPlan>,
    memory: HostMemory,
    config: ExpressionConfig,
    lanes: usize,
) -> Result<SharedPipeOp<T>, Failure>
where
    T: PipelineTypes<Batch = Batch>,
    T::Error: From<ArrowError>,
{
    let pipe = SelectionPipe::from_bound(selection, memory, lanes)
        .with_config(config)
        .map_err(Failure::transport)?;
    Ok(Arc::new(pipe))
}

fn expression_pipe<T>(
    planned: PlannedPipe<'_>,
    width: usize,
    memory: HostMemory,
    config: ExpressionConfig,
    lanes: usize,
) -> Result<SharedPipeOp<T>, Failure>
where
    T: PipelineTypes<Batch = Batch> + 'static,
    T::Error: From<ArrowError> + From<ProgramError>,
{
    let plan = planned.plan;
    let program = || -> Result<SharedPipeOp<T>, Failure> {
        match &plan.prepared.operator {
            Operator::Selection(selection) => {
                selection_pipe(selection.clone(), memory.clone(), config, lanes)
            }
            Operator::Projection => {
                let memory = memory.clone();
                let input = plan.prepared.input.schema().map_err(Failure::transport)?;
                let projection = Projection::<T>::build_bound(&plan.outputs, input, memory, 0)
                    .map_err(Failure::transport)?;
                Ok(Arc::new(
                    projection.with_config(config).map_err(Failure::transport)?,
                ))
            }
        }
    };
    columns::over_page(planned, width, memory.clone(), lanes, program)
}

/// The SQL declarations and the bound operator before building BP tasks.
pub struct Prepared {
    /// The columns the program reads.
    fields: Box<[HostField]>,
    input: RecordBatchLayout,
    statement: Arc<StatementContext>,
    operator: Operator,
}
impl Prepared {
    pub(super) fn filters(&self) -> bool {
        matches!(self.operator, Operator::Selection(_))
    }

    pub(super) fn host_fields(&self) -> &[HostField] {
        &self.fields
    }
}
/// Bind the plan. BP compiles its task graph once when the host opens it.
pub(super) fn prepare(
    fields: &[LogicalField<'_>],
    selection: Option<Arc<SelectionPlan>>,
    settings: StatementSettings,
) -> Result<Prepared, Failure> {
    let logical = LogicalSchema::new(fields).map_err(Failure::transport)?;
    let fields = fields
        .iter()
        .map(|field| HostField::new(field.name, field.sql_type, field.nullable))
        .collect::<Result<_, _>>()?;
    let statement = Arc::new(StatementContext::try_from(settings).map_err(Failure::transport)?);
    let operator = selection.map_or(Operator::Projection, Operator::Selection);
    Ok(Prepared {
        fields,
        input: RecordBatchLayout::new(logical),
        statement,
        operator,
    })
}
/// The BP task of one segment, for each of `lanes`.
fn stage(
    source: SharedSourceOp<TiForthTypes>,
    pipes: Vec<SharedPipeOp<TiForthTypes>>,
    sink: SharedSinkOp<TiForthTypes>,
    lanes: usize,
) -> Result<Task<TiForthTypes>, Failure> {
    let compiled = compile(
        &Pipeline::new(
            "TiFlash host expression fragment",
            vec![PipelineChannel::new(source, pipes)],
            sink,
        ),
        lanes,
    )
    .map_err(Failure::transport)?;
    let [stage] = compiled.pipelinexes() else {
        return Err(Failure::transport("expected streaming expression stage"));
    };
    let tasks = stage.pipe_exec().task_group();
    if tasks.num_tasks() != lanes {
        return Err(Failure::transport_text(
            "unexpected TiFlash expression task count".into(),
        ));
    }
    Ok(tasks.task().clone())
}
#[repr(i32)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum PushStatus {
    /// The lane takes the next block. The host may have received a page.
    Complete = 0,
    Cancelled = 2,
    /// The lane has more to do, and the host resumes it. The host may have
    /// received a page.
    More = 3,
}

/// A LIMIT and its position in the fragment, counted from the source.
struct PlacedLimit(usize, Arc<Limit>);

/// The position of the last LIMIT that has all its rows.
fn last_satisfied(limits: &[PlacedLimit]) -> Option<usize> {
    limits
        .iter()
        .rev()
        .find(|PlacedLimit(_, limit)| limit.remaining_input() == 0)
        .map(|&PlacedLimit(member, _)| member)
}

/// A member as a run executes it.
enum Placed {
    Pipe(SharedPipeOp<TiForthTypes>),
    Breaker(Box<[Execution]>),
}

/// The members from the source, or from a breaker, up to the next breaker or
/// the end of the fragment. A lane runs one segment after the other.
struct Segment {
    task: Task<TiForthTypes>,
    /// The breaker that takes the rows of the segment, and hands them to the
    /// next one.
    above: Option<Arc<Breaker>>,
}

/// The columns a fragment takes from the host and hands back, and those that
/// stay there.
struct Exchange {
    schema: SchemaRef,
    fsp: Vec<u8>,
    /// The columns of the last page that the host receives, and whether it
    /// declares each nullable.
    exports: Box<[usize]>,
    nullable: Vec<bool>,
    sources: Sources,
}

pub struct Run {
    segments: Box<[Segment]>,
    context: Ctx,
    input: Arc<End>,
    limits: Arc<[PlacedLimit]>,
    schema: SchemaRef,
    memory: HostMemory,
    fsp: Vec<u8>,
    /// A lane has failed, which ends the others in whatever segment.
    failed: AtomicBool,
}
const _: fn() = || {
    fn shared<T: Send + Sync>() {}
    shared::<Run>();
};

#[derive(Clone, Copy)]
pub(super) struct PlannedPipe<'a> {
    pub plan: &'a Plan,
    pub budget: Option<ReadOnlyWarningBudget>,
    /// The page columns the program reads, in its slot order.
    pub inputs: &'a [usize],
    /// The page columns a Projection keeps, ahead of its results.
    pub carried: &'a [usize],
}

impl<'a> PlannedPipe<'a> {
    /// `plan` reading the whole page, of which a Projection keeps nothing.
    #[cfg(test)]
    pub(super) fn over_whole_page(plan: &'a Plan) -> Self {
        const SLOTS: &[usize] = &[0, 1, 2, 3, 4, 5, 6, 7];
        Self {
            plan,
            budget: None,
            inputs: &SLOTS[..plan.prepared.host_fields().len()],
            carried: &[],
        }
    }

    /// The columns of the page handed on for a page of `width` columns.
    fn width_after(&self, width: usize) -> usize {
        if self.plan.prepared.filters() {
            width
        } else {
            self.carried.len() + self.plan.outputs.len()
        }
    }
}

/// One TiFlash executor of a streaming fragment, from its source upward.
#[derive(Clone, Copy)]
pub(super) enum Member<'a> {
    Expression(PlannedPipe<'a>),
    /// The rows all lanes of the run may pass together.
    Limit(u64),
    /// A TopN or a Sort, which hands on rows after it has seen all of them.
    Order(PlannedOrder<'a>),
}

struct PrefixPipe<T: PipelineTypes, O> {
    index: usize,
    inner: SharedPipeOp<T>,
    observe: O,
}

impl<T, O> PipeOperator<T> for PrefixPipe<T, O>
where
    T: PipelineTypes<Batch = Batch>,
    T::Error: From<ArrowError> + From<ProgramError>,
    O: Fn(usize, PipeCall) + Send + Sync,
{
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn pipe(
        &self,
        ctx: &TaskContext<T>,
        lane: usize,
        input: Option<Batch>,
    ) -> Result<OpOutput<Batch>, T::Error> {
        let since = Instant::now();
        let output = self.inner.pipe(ctx, lane, input);
        (self.observe)(lane, PipeCall::new(self.index, since, &output));
        let output = output?;
        if let OpOutput::PipeEven(batch) | OpOutput::SourcePipeHasMore(batch) = &output
            && let Some(error) = batch.deferred_error()
        {
            // Every expression here is inside a fragment. An operator
            // must finish the host's block before the next sees its rows.
            return Err(error.take().into());
        }
        Ok(output)
    }
}

pub(super) fn input_prefix<T>(
    members: &[Member<'_>],
    width: usize,
    memory: HostMemory,
    lanes: usize,
    report: impl Fn(ConditionLevel, RenderedCondition<'_>) -> Result<(), KernelError>
    + Copy
    + Send
    + Sync
    + 'static,
    observe: impl Fn(usize, PipeCall) + Copy + Send + Sync + 'static,
) -> Result<Vec<SharedPipeOp<T>>, Failure>
where
    T: PipelineTypes<Batch = Batch> + 'static,
    T::Error: From<ArrowError> + From<ProgramError>,
{
    let mut width = width;
    members
        .iter()
        .enumerate()
        .map(|(index, member)| {
            let Member::Expression(planned) = *member else {
                return Err(Failure::protocol(
                    "a TiFlash aggregation takes the rows of expressions only",
                ));
            };
            let mut config = ExpressionConfig::default()
                .context(planned.plan.prepared.statement.clone())
                .diagnostics(move |_, level, condition| report(level, condition));
            if let Some(budget) = planned.budget {
                config = config.warning_budget(budget);
            }
            let inner = expression_pipe(planned, width, memory.clone(), config, lanes)?;
            width = planned.width_after(width);
            Ok(Arc::new(PrefixPipe {
                index,
                inner,
                observe,
            }) as SharedPipeOp<T>)
        })
        .collect()
}

impl Run {
    /// The host offers blocks of the `width` columns the members read, which
    /// may be none, and receives the columns `exports` of the last page with
    /// the rows of each of the `sources`.
    pub(super) fn start_fragment(
        members: &[Member<'_>],
        width: usize,
        exports: &[usize],
        sources: Sources,
        host_lanes: Vec<HostLane>,
    ) -> Result<Self, Failure> {
        if members.is_empty() {
            return Err(Failure::protocol("empty TiFlash fragment"));
        }
        let lanes: Box<[_]> = host_lanes
            .into_iter()
            .map(|host| Arc::new(Lane::from(host)))
            .collect();
        let composition = Composition::new(width, members)?;
        let (schema, fsp) = composition.import()?;
        let columns = Exchange {
            schema,
            fsp,
            exports: exports.into(),
            nullable: exports
                .iter()
                .map(|&exported| composition.nullable(exported))
                .collect::<Result<_, _>>()?,
            sources,
        };
        let lane_memory = Arc::new(LaneMemory::default());
        let memory = HostMemory::new(lane_memory.clone());
        let mut placed = Vec::with_capacity(members.len());
        let mut limits = Vec::new();
        let mut width = width;
        let mut orders = 0;
        let mut one_lane = false;
        for (index, &member) in members.iter().enumerate() {
            let planned = match member {
                Member::Expression(planned) => planned,
                Member::Limit(rows) => {
                    let limit = Arc::new(Limit::new(0, rows));
                    limits.push(PlacedLimit(index, limit.clone()));
                    placed.push(Placed::Pipe(limit));
                    continue;
                }
                Member::Order(planned) => {
                    let input = composition.ordered(orders)?;
                    placed.push(Placed::Breaker(Execution::start(
                        planned, input, &memory, &lanes, one_lane,
                    )?));
                    orders += 1;
                    one_lane |= !planned.order.per_lane;
                    width = planned.carried.len();
                    continue;
                }
            };
            let mut config = ExpressionConfig::default()
                .context(planned.plan.prepared.statement.clone())
                .diagnostics(|_, level, condition| {
                    let sink = ACTIVE_LANE
                        .with(|slot| slot.borrow().as_ref().map(|lane| lane.sink))
                        .ok_or(KernelError::DiagnosticSink)?;
                    sink.report(level, condition)
                });
            // Each budget belongs to the statement's evaluation of this
            // operator. The budgets and bound programs are shared by lanes.
            if let Some(budget) = planned.budget {
                config = config.warning_budget(budget);
            }
            placed.push(Placed::Pipe(expression_pipe(
                planned,
                width,
                memory.clone(),
                config,
                lanes.len(),
            )?));
            lane_memory.check_protocol()?;
            width = planned.width_after(width);
        }
        let run = Self::assemble(placed, limits, columns, memory, lanes);
        lane_memory.check_protocol()?;
        run
    }

    /// Whether a LIMIT of the fragment has all its rows, on whichever lane.
    /// The host then offers no further block and ends each lane.
    pub(super) fn limit_satisfied(&self) -> bool {
        last_satisfied(&self.limits).is_some()
    }

    /// A satisfied LIMIT never reaches the rows after its last one, so the
    /// errors held below it are not raised, whichever lane took that row. An
    /// operator above it still raises the error of a row that passed.
    fn settle_beyond_limit(&self, lane: &Lane) {
        let Some(limit) = last_satisfied(&self.limits) else {
            return;
        };
        for pending in lane.pending.lock().unwrap().iter() {
            if pending.pipe < limit
                && let Some(error) = &pending.raises
            {
                error.settle();
            }
        }
    }

    /// The BP tasks that run all members between a native offer and the output
    /// sink, one for each segment.
    fn assemble(
        members: Vec<Placed>,
        limits: Vec<PlacedLimit>,
        columns: Exchange,
        memory: HostMemory,
        lanes: Box<[Arc<Lane>]>,
    ) -> Result<Self, Failure> {
        let Exchange {
            schema,
            fsp,
            exports,
            nullable,
            sources,
        } = columns;
        let limits: Arc<[_]> = limits.into();
        let count = lanes.len();
        let end = Arc::new(End {
            lanes,
            exports,
            declared: arrays::DeclaredOutput::new(nullable),
            sources,
            memory: memory.clone(),
        });
        // TiFlash evaluates a native block through one whole operator before
        // the next sees any rows, so an operator's error comes ahead of the
        // next one. A LIMIT is the exception: the rows ahead of the error
        // must reach it first, since they can satisfy it.
        let metered = |pipes: Vec<(usize, SharedPipeOp<TiForthTypes>)>| {
            let limited = limits
                .iter()
                .any(|PlacedLimit(limit, _)| pipes.iter().any(|(index, _)| index == limit));
            let last = pipes.last().map(|&(index, _)| index);
            pipes
                .into_iter()
                .map(|(index, inner)| {
                    Arc::new(Pipe {
                        end: end.clone(),
                        index,
                        inner,
                        forwards_errors: limited || Some(index) == last,
                    }) as SharedPipeOp<TiForthTypes>
                })
                .collect::<Vec<_>>()
        };
        let mut segments = Vec::new();
        let mut source: SharedSourceOp<TiForthTypes> = end.clone();
        let mut pipes = Vec::new();
        for (index, member) in members.into_iter().enumerate() {
            match member {
                Placed::Pipe(pipe) => pipes.push((index, pipe)),
                Placed::Breaker(executions) => {
                    let breaker = Arc::new(Breaker {
                        member: index,
                        executions,
                        end: end.clone(),
                        limits: limits.clone(),
                    });
                    let below = metered(std::mem::take(&mut pipes));
                    segments.push(Segment {
                        task: stage(source, below, breaker.clone(), count)?,
                        above: Some(breaker.clone()),
                    });
                    source = breaker;
                }
            }
        }
        segments.push(Segment {
            task: stage(source, metered(pipes), end.clone(), count)?,
            above: None,
        });
        let context = Ctx::new(
            (),
            Arc::new(|| Err(invalid("unexpected block"))),
            Arc::new(|_| Err(invalid("unexpected wait"))),
        );
        Ok(Self {
            segments: segments.into(),
            context,
            input: end,
            limits,
            schema,
            memory,
            fsp,
            failed: AtomicBool::new(false),
        })
    }

    /// As [`Self::assemble`], for a fragment without an order.
    #[cfg(test)]
    fn of_pipes(
        pipes: Vec<SharedPipeOp<TiForthTypes>>,
        limits: Vec<PlacedLimit>,
        columns: Exchange,
        memory: HostMemory,
        lanes: Vec<HostLane>,
    ) -> Result<Self, Failure> {
        let members = pipes.into_iter().map(Placed::Pipe).collect();
        let lanes = lanes.into_iter().map(|host| Arc::new(host.into()));
        Self::assemble(members, limits, columns, memory, lanes.collect())
    }

    pub(super) fn sources(&self) -> &Sources {
        &self.input.sources
    }

    /// As [`Self::offer`], for a host that keeps no column.
    #[cfg(test)]
    pub(super) fn push(
        &self,
        task: usize,
        input: Option<arrays::Page>,
    ) -> Result<PushStatus, Failure> {
        self.offer(task, input.map(|page| (page, HostPage::default())))
    }

    /// Offer a native block with the rows of its host columns, or the end of
    /// the lane's input, and run to the first page of output or the first step
    /// of an order. The host resumes the lane until the block is done before it
    /// offers the next.
    pub(super) fn offer(
        &self,
        task: usize,
        input: Option<(arrays::Page, HostPage)>,
    ) -> Result<PushStatus, Failure> {
        self.enter(task, |lane| {
            if lane.more.load(Ordering::Relaxed) {
                return Err(Failure::protocol(
                    "a TiFlash block ahead of the pages of the last one",
                ));
            }
            self.settle_beyond_limit(lane);
            if let Some((page, _)) = &input {
                lane.boundary.store(page.boundary(), Ordering::Relaxed);
            }
            let batch = input
                .map(|(page, host)| {
                    let page =
                        arrays::import(Arc::new(page), &self.schema, &self.memory, &self.fsp)?;
                    Batch::from(page)
                        .with_host(host)
                        .map_err(Failure::transport)
                })
                .transpose()?;
            lane.ended.store(batch.is_none(), Ordering::Relaxed);
            *lane.offered.lock().unwrap() = Some(batch);
            self.advance(task, lane)
        })
    }

    /// Run on to the next page of output, or the next step, after
    /// [`PushStatus::More`].
    pub(super) fn resume(&self, task: usize) -> Result<PushStatus, Failure> {
        self.enter(task, |lane| {
            if !lane.more.load(Ordering::Relaxed) {
                return Err(Failure::protocol("a TiFlash lane without a page to resume"));
            }
            self.settle_beyond_limit(lane);
            self.advance(task, lane)
        })
    }

    /// Offer, and resume the lane until it takes the next block.
    #[cfg(test)]
    fn offer_all_pages(
        &self,
        task: usize,
        input: Option<(arrays::Page, HostPage)>,
    ) -> Result<(), Failure> {
        let mut status = self.offer(task, input)?;
        while status == PushStatus::More {
            status = self.resume(task)?;
        }
        Ok(())
    }

    fn enter(
        &self,
        task: usize,
        call: impl FnOnce(&Lane) -> Result<PushStatus, Failure>,
    ) -> Result<PushStatus, Failure> {
        let lane = self.input.lanes.get(task).ok_or_else(|| {
            Failure::transport_text(format!("invalid TiFlash expression task {task}"))
        })?;
        let status = on_lane(lane, || call(lane))?;
        lane.more
            .store(status == PushStatus::More, Ordering::Relaxed);
        Ok(status)
    }

    fn advance(&self, task: usize, lane: &Lane) -> Result<PushStatus, Failure> {
        if self.failed.load(Ordering::Relaxed) {
            return Ok(PushStatus::Cancelled);
        }
        let status = self.step(task, lane);
        if status.is_err() {
            self.failed.store(true, Ordering::Relaxed);
        }
        status
    }

    /// Run the lane until the host or a breaker has a page, or the lane needs
    /// input, or one step to finish the lane's input of a breaker. One BP step
    /// hands at most one page to the sink.
    fn step(&self, task: usize, lane: &Lane) -> Result<PushStatus, Failure> {
        let at = lane.segment.load(Ordering::Relaxed);
        let segment = &self.segments[at];
        if let Some(breaker) = &segment.above
            && lane.finishing.load(Ordering::Relaxed)
        {
            return match breaker
                .finish(&self.context, task)
                .map_err(Failure::run)?
            {
                Next::Finish => Ok(PushStatus::More),
                Next::HandOn => {
                    lane.finishing.store(false, Ordering::Relaxed);
                    lane.segment.store(at + 1, Ordering::Relaxed);
                    Ok(PushStatus::More)
                }
                Next::End => Ok(PushStatus::Complete),
            };
        }
        let eof = lane.ended.load(Ordering::Relaxed);
        lane.written.store(false, Ordering::Relaxed);
        loop {
            let status = segment.task.run(&self.context, task);
            match status.map_err(Failure::run)? {
                TaskStatus::Finished if eof => {
                    let rows_go_on = segment
                        .above
                        .as_ref()
                        .is_some_and(|breaker| !breaker.beyond_limit());
                    lane.finishing.store(rows_go_on, Ordering::Relaxed);
                    return Ok(if rows_go_on {
                        PushStatus::More
                    } else {
                        PushStatus::Complete
                    });
                }
                TaskStatus::Continue if !eof && lane.done() => {
                    return Ok(PushStatus::Complete);
                }
                TaskStatus::Continue if lane.written.load(Ordering::Relaxed) => {
                    return Ok(PushStatus::More);
                }
                TaskStatus::Cancelled => return Ok(PushStatus::Cancelled),
                TaskStatus::Continue => {}
                status => {
                    return Err(Failure::transport(format_args!(
                        "unexpected BP expression transition: {status}; eof={eof}"
                    )));
                }
            }
        }
    }
}

/// The results a run writes back, each as its output kind and values.
#[cfg(test)]
pub(super) type Written = Vec<(u32, Vec<Option<arrow_buffer::i256>>)>;

/// The results a run of `plan` writes back for one native page, for tests
/// of the native boundary.
#[cfg(test)]
pub(super) fn execute(
    plan: &Plan,
    columns: &[arrays::Column],
    rows: usize,
) -> Result<Written, Failure> {
    let (written, _, failure) = execute_written(plan, columns, rows);
    failure.map_or(Ok(written), Err)
}

/// The conditions a run reports to the native boundary: whether each is a
/// warning, its code, SQLSTATE and rendered message.
#[cfg(test)]
pub(super) type Conditions = Vec<(bool, u16, [u8; 5], Vec<u8>)>;

/// As [`execute`], keeping what the run wrote back and the conditions it
/// reported, as the native boundary receives them, up to a failure.
#[cfg(test)]
pub(super) fn execute_written(
    plan: &Plan,
    columns: &[arrays::Column],
    rows: usize,
) -> (Written, Conditions, Option<Failure>) {
    execute_fragment_written(
        &[Member::Expression(PlannedPipe::over_whole_page(plan))],
        columns,
        rows,
    )
}

/// The results a run of the composed `plans` writes back for one native page.
#[cfg(test)]
pub(super) fn execute_fragment(
    plans: &[PlannedPipe<'_>],
    columns: &[arrays::Column],
    rows: usize,
) -> Result<Written, Failure> {
    let members: Vec<_> = plans.iter().copied().map(Member::Expression).collect();
    let (written, _, failure) = execute_fragment_written(&members, columns, rows);
    failure.map_or(Ok(written), Err)
}

/// As [`execute_fragment`], keeping what the run wrote back and the
/// conditions it reported, up to a failure. The host asks for every column of
/// the last page.
#[cfg(test)]
pub(super) fn execute_fragment_written(
    members: &[Member<'_>],
    columns: &[arrays::Column],
    rows: usize,
) -> (Written, Conditions, Option<Failure>) {
    struct Received {
        written: Written,
        conditions: Conditions,
    }
    unsafe extern "C" fn write(
        state: *mut c_void,
        outputs: *const arrays::Output,
        width: usize,
        rows: usize,
        _: *const Rows,
    ) -> i32 {
        let received = unsafe { &mut *state.cast::<Received>() };
        for output in unsafe { std::slice::from_raw_parts(outputs, width) } {
            received
                .written
                .push(unsafe { arrays::native::values(output, rows) });
        }
        0
    }
    unsafe extern "C" fn condition(
        state: *mut c_void,
        warning: bool,
        code: u16,
        sqlstate: *const u8,
        message: *const u8,
        len: usize,
    ) {
        let received = unsafe { &mut *state.cast::<Received>() };
        let sqlstate = unsafe { std::ptr::read(sqlstate.cast::<[u8; 5]>()) };
        let message = unsafe { std::slice::from_raw_parts(message, len) }.to_vec();
        received.conditions.push((warning, code, sqlstate, message));
    }
    let mut received = Received {
        written: Written::new(),
        conditions: Conditions::new(),
    };
    let sink = Sink {
        state: std::ptr::from_mut(&mut received).cast(),
        write,
        pipe: ignore_pipe,
        condition,
    };
    let failure = (|| {
        let exports = Composition::new(columns.len(), members)?.page.len();
        let run = Run::start_fragment(
            members,
            columns.len(),
            &(0..exports).collect::<Vec<_>>(),
            Sources::default(),
            vec![HostLane {
                memory: FlashMemory::system(),
                sink,
            }],
        )?;
        let page = arrays::native::page(columns, rows);
        run.offer_all_pages(0, Some((page, HostPage::default())))?;
        run.offer_all_pages(0, None)?;
        drop(run);
        Ok::<_, Failure>(())
    })()
    .err();
    (received.written, received.conditions, failure)
}

/// The positions of the rows of one native page that `members` keep, for a
/// host that keeps every column.
#[cfg(test)]
pub(super) fn kept_rows(
    members: &[Member<'_>],
    columns: &[arrays::Column],
    rows: usize,
) -> Result<Vec<usize>, Failure> {
    unsafe extern "C" fn write(
        state: *mut c_void,
        _: *const arrays::Output,
        width: usize,
        rows: usize,
        sources: *const Rows,
    ) -> i32 {
        let kept = unsafe { testing::numbers(&*sources) };
        assert_eq!((width, kept.len()), (0, rows));
        let received = unsafe { &mut *state.cast::<Vec<usize>>() };
        received.extend(kept.iter().map(|row| row.unwrap() as usize));
        0
    }
    let mut received = Vec::new();
    let sink = Sink {
        state: std::ptr::from_mut(&mut received).cast(),
        write,
        ..Sink::DETACHED
    };
    let lane = HostLane {
        memory: FlashMemory::system(),
        sink,
    };
    let host = testing::Host::default();
    let run = Run::start_fragment(members, columns.len(), &[], host.sources(false), vec![lane])?;
    let positions = host.page(run.sources(), (0..rows as i64).map(Some).collect());
    run.offer_all_pages(0, Some((arrays::native::page(columns, rows), positions)))?;
    // The chunk goes with the last rows of its block.
    assert_eq!(host.held(), run.sources().len());
    run.offer_all_pages(0, None)?;
    drop(run);
    assert_eq!(host.held(), 0);
    Ok(received)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host_rows;
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::DataType;
    use tiforth_expression::BoundExpression;
    use tiforth_types::ErrorCode;

    fn block(values: Vec<Option<i64>>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("0", DataType::Int64, true)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values))]).unwrap()
    }

    #[test]
    fn allocation_without_active_lane_is_a_protocol_error() {
        let allocator = Arc::new(LaneMemory::default());
        let layout = RetainedLayout::new(8, 8, 0).unwrap();
        assert!(allocator.clone().allocate(layout, SiteId::host(0)).is_err());
        let failure = allocator.check_protocol().unwrap_err();
        assert_eq!(failure.origin, b"tiforth_protocol\0");
        assert_eq!(failure.code, 0);
        assert_eq!(
            failure.text,
            "TiFlash expression allocation without an active lane"
        );
    }

    #[test]
    fn renders_data_too_long_with_full_character_count() {
        for (signed_args, expected) in [
            ([3, 4], "Data Too Long, field len 3, data len 4"),
            ([6, 26], "Data Too Long, field len 6, data len 26"),
        ] {
            let condition = RenderedCondition::new(
                tiforth_types::statement::SqlCondition {
                    mysql_code: 1406,
                    sqlstate: *b"22001",
                    template_id: 1406,
                    signed_args,
                },
                &[],
            );
            assert_eq!(display(condition).unwrap(), expected.as_bytes());
        }
    }

    #[test]
    fn rejects_inconsistent_data_too_long_arguments() {
        for (signed_args, byte_args) in [
            ([-1, 26], &[][..]),
            ([26, 26], &[][..]),
            ([27, 26], &[][..]),
            ([21, 26], &[b"unexpected".as_slice()][..]),
        ] {
            let condition = RenderedCondition::new(
                tiforth_types::statement::SqlCondition {
                    mysql_code: 1406,
                    sqlstate: *b"22001",
                    template_id: 1406,
                    signed_args,
                },
                byte_args,
            );
            assert!(matches!(
                display(condition),
                Err(KernelError::DiagnosticSink)
            ));
        }
    }

    #[test]
    fn projection_result_honours_the_declared_not_null_flag() {
        let declared = arrays::DeclaredOutput::new(vec![false]);
        let valid = block(vec![Some(1), Some(2)]);
        let schema = declared.schema(valid.schema_ref()).unwrap();
        let received = tiforth_types::slice_as_declared(schema, &valid, 0..2).unwrap();
        assert!(!received.schema_ref().field(0).is_nullable());
        let null = block(vec![Some(1), None]);
        let schema = declared.schema(null.schema_ref()).unwrap();
        assert_eq!(
            tiforth_types::slice_as_declared(schema, &null, 0..2).err(),
            Some(ErrorCode::NullabilityViolation)
        );
        let nullable = arrays::DeclaredOutput::new(vec![true]);
        let schema = nullable.schema(null.schema_ref()).unwrap();
        assert!(tiforth_types::slice_as_declared(schema, &null, 0..2).is_ok());
    }

    const ROW_ERROR: &str = "row 2: Truncated incorrect DOUBLE value: 'zz'";

    /// A Selection as the core contract describes it (#187): a page whose
    /// row fails hands on the rows before that row as a batch carrying the
    /// error, and raises the error when BP re-enters it with `None`, unless a
    /// LIMIT has settled it.
    struct FailsAfter {
        /// Rows of each page handed on ahead of its error.
        ahead: usize,
        pending: Box<[Mutex<Option<tiforth_types::DeferredError>>]>,
    }
    impl PipeOperator<TiForthTypes> for FailsAfter {
        fn name(&self) -> &str {
            "fails after"
        }
        fn pipe(&self, _: &Ctx, task: usize, input: Option<Batch>) -> Step {
            let pending = self
                .pending
                .get(task)
                .ok_or_else(|| invalid("unexpected test task"))?;
            let Some(page) = input else {
                return match pending.lock().unwrap().take() {
                    Some(error) if !error.is_settled() => Err(error.take()),
                    _ => Ok(OpOutput::PipeSinkNeedsMore),
                };
            };
            let error = tiforth_types::DeferredError::new(invalid(ROW_ERROR));
            *pending.lock().unwrap() = Some(error.clone());
            let ahead = page.narrow(0, self.ahead).map_err(invalid)?;
            Ok(OpOutput::SourcePipeHasMore(
                ahead.with_deferred_error(Some(error)),
            ))
        }
    }

    type Rows = Vec<Vec<Option<arrow_buffer::i256>>>;

    unsafe extern "C" fn record(
        state: *mut c_void,
        outputs: *const arrays::Output,
        width: usize,
        rows: usize,
        _: *const host_rows::Rows,
    ) -> i32 {
        let written = unsafe { &mut *state.cast::<Rows>() };
        for output in unsafe { std::slice::from_raw_parts(outputs, width) } {
            written.push(unsafe { arrays::native::values(output, rows) }.1);
        }
        0
    }

    fn one_column(schema: SchemaRef) -> Exchange {
        Exchange {
            nullable: vec![schema.field(0).is_nullable()],
            schema,
            fsp: vec![0],
            exports: [0].into(),
            sources: Sources::default(),
        }
    }

    static DECLARED_VALUE: [LogicalField<'static>; 1] = [LogicalField {
        id: 0,
        name: "0",
        sql_type: tiforth_functions::scalar::BIGINT,
        nullable: false,
    }];

    fn receive_physical_null(
        memory: HostMemory,
        build: impl FnOnce(LogicalSchema<'static>, HostMemory) -> SharedPipeOp<TiForthTypes>,
        written: &mut Rows,
    ) -> Result<(), Failure> {
        let schema = Arc::new(Schema::new(vec![Field::new("0", DataType::Int64, false)]));
        let logical = LogicalSchema::new(&DECLARED_VALUE).unwrap();
        let run = Run::of_pipes(
            vec![build(logical, memory.clone())],
            Vec::new(),
            one_column(schema),
            memory,
            vec![HostLane {
                memory: FlashMemory::system(),
                sink: Sink {
                    state: std::ptr::from_mut(written).cast(),
                    write: record,
                    ..Sink::DETACHED
                },
            }],
        )?;
        let values = [7, 99];
        let nulls = [0, 1];
        let columns = [arrays::testing::bigints(&values, Some(&nulls))];
        run.push(0, Some(arrays::testing::page(&columns, values.len())))?;
        run.push(0, None)?;
        Ok(())
    }

    #[test]
    fn selection_filters_a_physical_null_before_native_receipt() {
        use tiforth_functions::scalar::{BIGINT, Scalar, ScalarFunction};

        let memory = HostMemory::new(Arc::new(LaneMemory::default()));
        let mut written = Rows::new();
        receive_physical_null(
            memory,
            |logical, memory| {
                let predicate = BoundExpression::call(
                    ScalarFunction::GtI64,
                    [
                        BoundExpression::column(0, logical).unwrap(),
                        BoundExpression::literal(BIGINT, Scalar::I64(Some(0))).unwrap(),
                    ],
                )
                .unwrap();
                let plan = SelectionPlan::compile(&[predicate], logical).unwrap();
                selection_pipe(plan, memory, ExpressionConfig::default(), 1).unwrap()
            },
            &mut written,
        )
        .unwrap();
        assert_eq!(written, [values(&[7])]);
    }

    #[test]
    fn limit_can_stop_before_a_physical_null_reaches_the_host() {
        let memory = HostMemory::new(Arc::new(LaneMemory::default()));
        let mut written = Rows::new();
        receive_physical_null(memory, |_, _| Arc::new(Limit::new(0, 1)), &mut written).unwrap();
        assert_eq!(written, [values(&[7])]);
    }

    fn failing_run(ahead: usize, written: &mut [&mut Rows]) -> Run {
        failing_run_under(ahead, None, written)
    }

    /// Each page fails after `ahead` rows; `limit` counts over all lanes.
    fn failing_run_under(ahead: usize, limit: Option<u64>, written: &mut [&mut Rows]) -> Run {
        let mut pipes: Vec<SharedPipeOp<TiForthTypes>> = vec![fails_after(ahead, written.len())];
        let mut limits = Vec::new();
        if let Some(rows) = limit {
            let limit = Arc::new(Limit::new(0, rows));
            pipes.push(limit.clone());
            limits.push(PlacedLimit(1, limit));
        }
        one_column_run(pipes, limits, written)
    }

    fn fails_after(ahead: usize, lanes: usize) -> Arc<FailsAfter> {
        let pending = (0..lanes).map(|_| Mutex::default()).collect();
        Arc::new(FailsAfter { ahead, pending })
    }

    /// Passes one BIGINT column through `pipes`, on a lane for each `written`.
    fn one_column_run(
        pipes: Vec<SharedPipeOp<TiForthTypes>>,
        limits: Vec<PlacedLimit>,
        written: &mut [&mut Rows],
    ) -> Run {
        let schema = Arc::new(Schema::new(vec![Field::new("0", DataType::Int64, true)]));
        let memory = HostMemory::new(Arc::new(LaneMemory::default()));
        let lanes = written
            .iter_mut()
            .map(|written| HostLane {
                memory: FlashMemory::system(),
                sink: Sink {
                    state: std::ptr::from_mut(*written).cast(),
                    write: record,
                    ..Sink::DETACHED
                },
            })
            .collect();
        Run::of_pipes(pipes, limits, one_column(schema), memory, lanes)
            .unwrap_or_else(|failure| panic!("{failure:?}"))
    }

    #[test]
    fn upstream_error_wins_before_the_next_pipe_sees_the_block() {
        struct FailAtThirdRow(Arc<AtomicBool>);
        impl PipeOperator<TiForthTypes> for FailAtThirdRow {
            fn name(&self) -> &str {
                "fails at the third row"
            }

            fn pipe(&self, _: &Ctx, _: usize, _: Option<Batch>) -> Step {
                self.0.store(true, Ordering::Relaxed);
                Err(invalid("downstream row 3"))
            }
        }

        for failing_row in [4097, 8193] {
            let schema = Arc::new(Schema::new(vec![Field::new("0", DataType::Int64, true)]));
            let memory = HostMemory::new(Arc::new(LaneMemory::default()));
            let downstream_called = Arc::new(AtomicBool::new(false));
            let upstream = Arc::new(FailsAfter {
                ahead: failing_row - 1,
                pending: [Mutex::default()].into(),
            });
            let downstream = Arc::new(FailAtThirdRow(downstream_called.clone()));
            let mut written = Rows::new();
            let run = Run::of_pipes(
                vec![upstream, downstream],
                Vec::new(),
                one_column(schema),
                memory,
                vec![HostLane {
                    memory: FlashMemory::system(),
                    sink: Sink {
                        state: std::ptr::from_mut(&mut written).cast(),
                        write: record,
                        ..Sink::DETACHED
                    },
                }],
            )
            .unwrap();
            let input = vec![1; failing_row + 1];
            let failure = push(&run, 0, &input).unwrap_err();
            assert!(failure.text.contains(ROW_ERROR), "{failure:?}");
            assert!(!downstream_called.load(Ordering::Relaxed));
            assert!(written.is_empty());
        }
    }

    fn push(run: &Run, lane: usize, values: &[i64]) -> Result<PushStatus, Failure> {
        let columns = [arrays::native::column(values.as_ptr().cast(), 0, None, 4)];
        run.push(lane, Some(arrays::native::page(&columns, values.len())))
    }

    fn values(values: &[i64]) -> Vec<Option<arrow_buffer::i256>> {
        values
            .iter()
            .map(|&v| Some(arrow_buffer::i256::from_i128(i128::from(v))))
            .collect()
    }

    fn assert_row_error(result: Result<PushStatus, Failure>) {
        let failure = result.expect_err("the push after the rows raises the row's error");
        assert!(failure.text.contains(ROW_ERROR), "{failure:?}");
    }

    /// The rows ahead of a row's error end their push: the host emits them
    /// as that block's output (a failed push discards the block,
    /// BoundTransform::checkPush), and the next push raises the error.
    #[test]
    fn rows_ahead_of_a_row_error_end_their_push() {
        let mut written = Rows::new();
        let run = failing_run(1, &mut [&mut written]);
        push(&run, 0, &[1, 2, 3]).unwrap_or_else(|failure| panic!("{failure:?}"));
        assert_eq!(written, [values(&[1])]);
        assert_row_error(push(&run, 0, &[4, 5]));
        drop(run);
        assert_eq!(written, [values(&[1])]);
    }

    #[test]
    fn two_native_lanes_keep_their_outputs_and_cancel_on_a_siblings_error() {
        let mut first = Rows::new();
        let mut second = Rows::new();
        let run = failing_run(1, &mut [&mut first, &mut second]);
        push(&run, 0, &[1, 2]).unwrap();
        assert_eq!(first, [values(&[1])]);
        assert!(second.is_empty());
        push(&run, 1, &[8, 9]).unwrap();
        assert_eq!(second, [values(&[8])]);
        assert_row_error(run.push(0, None));
        assert_eq!(second, [values(&[8])]);
        // The first failing task cancels the shared BP stage. The sibling
        // must report cancellation without replacing the original SQL error.
        assert_eq!(run.push(1, None).unwrap(), PushStatus::Cancelled);
        assert_eq!(first, [values(&[1])]);
    }

    /// On the last block, the end-of-input push raises the error.
    #[test]
    fn end_of_input_raises_the_error_of_the_last_block() {
        let mut written = Rows::new();
        let run = failing_run(1, &mut [&mut written]);
        push(&run, 0, &[1, 2, 3]).unwrap_or_else(|failure| panic!("{failure:?}"));
        assert_row_error(run.push(0, None));
        drop(run);
        assert_eq!(written, [values(&[1])]);
    }

    /// When the first kept row fails, the push writes nothing and the next
    /// push raises the error.
    #[test]
    fn an_error_on_the_first_kept_row_follows_an_empty_push() {
        let mut written = Rows::new();
        let run = failing_run(0, &mut [&mut written]);
        push(&run, 0, &[1, 2, 3]).unwrap_or_else(|failure| panic!("{failure:?}"));
        assert!(written.is_empty());
        assert_row_error(push(&run, 0, &[4]));
        drop(run);
        assert!(written.is_empty());
    }

    /// The rows ahead of the error are exactly the LIMIT's: the error is
    /// settled, and nothing is left to raise (Raft #refine:#189, 708ad974).
    #[test]
    fn a_limit_satisfied_ahead_of_a_row_error_settles_it() {
        let mut written = Rows::new();
        let run = failing_run_under(2, Some(2), &mut [&mut written]);
        assert!(!run.limit_satisfied());
        push(&run, 0, &[1, 2, 3]).unwrap_or_else(|failure| panic!("{failure:?}"));
        assert!(run.limit_satisfied());
        assert_eq!(run.push(0, None).unwrap(), PushStatus::Complete);
        drop(run);
        assert_eq!(written, [values(&[1, 2])]);
    }

    /// One row short: the rows reach the host, then the error.
    #[test]
    fn a_limit_one_row_short_hands_on_its_rows_before_the_error() {
        let mut written = Rows::new();
        let run = failing_run_under(2, Some(3), &mut [&mut written]);
        push(&run, 0, &[1, 2, 3]).unwrap_or_else(|failure| panic!("{failure:?}"));
        assert!(!run.limit_satisfied());
        assert_row_error(run.push(0, None));
        drop(run);
        assert_eq!(written, [values(&[1, 2])]);
    }

    /// One lane holds an error when another takes the last row, so ending the
    /// lanes does not raise it.
    #[test]
    fn lanes_share_the_rows_of_one_limit() {
        for (limit, satisfied) in [(4, true), (5, false)] {
            let mut first = Rows::new();
            let mut second = Rows::new();
            let run = failing_run_under(2, Some(limit), &mut [&mut first, &mut second]);
            push(&run, 0, &[1, 2, 3]).unwrap();
            assert!(!run.limit_satisfied());
            push(&run, 1, &[4, 5, 6]).unwrap();
            assert_eq!(run.limit_satisfied(), satisfied);
            if satisfied {
                assert_eq!(run.push(0, None).unwrap(), PushStatus::Complete);
                assert_eq!(run.push(1, None).unwrap(), PushStatus::Complete);
            } else {
                assert_row_error(run.push(0, None));
            }
            drop(run);
            assert_eq!(first, [values(&[1, 2])]);
            assert_eq!(second, [values(&[4, 5])]);
        }
    }

    /// Passes each batch on with its error, in pages of two rows. A pipe that
    /// waits `at_end` keeps its only batch until its lane has no more input.
    struct Pairs {
        at_end: bool,
        rest: Box<[Mutex<Option<Batch>>]>,
    }
    impl Pairs {
        fn new(at_end: bool, lanes: usize) -> Arc<Self> {
            let rest = (0..lanes).map(|_| Mutex::default()).collect();
            Arc::new(Self { at_end, rest })
        }
    }
    impl PipeOperator<TiForthTypes> for Pairs {
        fn name(&self) -> &str {
            "pairs"
        }
        fn pipe(&self, _: &Ctx, task: usize, input: Option<Batch>) -> Step {
            let mut rest = self.rest[task].lock().unwrap();
            if self.at_end {
                assert!(rest.is_none());
                *rest = input;
                return Ok(OpOutput::PipeSinkNeedsMore);
            }
            let batch = input.or_else(|| rest.take()).unwrap();
            if batch.len() <= 2 {
                return Ok(OpOutput::PipeEven(batch));
            }
            *rest = Some(batch.narrow(2, batch.len() - 2).map_err(invalid)?);
            Ok(OpOutput::SourcePipeHasMore(
                batch.narrow(0, 2).map_err(invalid)?,
            ))
        }
        fn has_drain(&self) -> bool {
            self.at_end
        }
        fn drain(&self, _: &Ctx, task: usize) -> Step {
            let mut rest = self.rest[task].lock().unwrap();
            let Some(batch) = rest.take().filter(|batch| !batch.is_empty()) else {
                return Ok(OpOutput::Finished(None));
            };
            let pair = batch.len().min(2);
            *rest = Some(batch.narrow(pair, batch.len() - pair).map_err(invalid)?);
            Ok(OpOutput::SourcePipeHasMore(
                batch.narrow(0, pair).map_err(invalid)?,
            ))
        }
    }

    /// The host makes one Block of each page, so a call ends at each. It may
    /// neither offer a block ahead of the last one's pages nor resume a lane
    /// that owes none.
    #[test]
    fn a_block_gives_one_page_for_each_call() {
        let mut written = Rows::new();
        let run = one_column_run(vec![Pairs::new(false, 1)], Vec::new(), &mut [&mut written]);
        assert_eq!(push(&run, 0, &[1, 2, 3, 4, 5]).unwrap(), PushStatus::More);
        for early in [push(&run, 0, &[6]), run.push(0, None)] {
            assert_eq!(early.unwrap_err().origin, b"tiforth_protocol\0");
        }
        assert_eq!(run.resume(0).unwrap(), PushStatus::More);
        assert_eq!(run.resume(0).unwrap(), PushStatus::Complete);
        assert_eq!(run.resume(0).unwrap_err().origin, b"tiforth_protocol\0");
        assert_eq!(push(&run, 0, &[6]).unwrap(), PushStatus::Complete);
        assert_eq!(run.push(0, None).unwrap(), PushStatus::Complete);
        drop(run);
        let pages = [&[1, 2][..], &[3, 4], &[5], &[6]];
        assert_eq!(written, pages.map(values));
    }

    /// The end of a lane's input gives pages in the same way, and its last
    /// call none.
    #[test]
    fn the_end_of_a_lane_gives_one_page_for_each_call() {
        let mut written = Rows::new();
        let run = one_column_run(vec![Pairs::new(true, 1)], Vec::new(), &mut [&mut written]);
        assert_eq!(push(&run, 0, &[1, 2, 3]).unwrap(), PushStatus::Complete);
        assert_eq!(run.push(0, None).unwrap(), PushStatus::More);
        assert_eq!(run.resume(0).unwrap(), PushStatus::More);
        assert_eq!(run.resume(0).unwrap(), PushStatus::Complete);
        drop(run);
        assert_eq!(written, [values(&[1, 2]), values(&[3])]);
    }

    /// Below the pipe with several pages a satisfied LIMIT ends the input, but
    /// not the pages of the rows it passed. Above that pipe it cuts them.
    #[test]
    fn a_satisfied_limit_ends_only_the_pages_below_it() {
        for limit_first in [true, false] {
            let limit = Arc::new(Limit::new(0, 3));
            let mut pipes: Vec<SharedPipeOp<TiForthTypes>> = vec![Pairs::new(false, 1)];
            let at = usize::from(!limit_first);
            pipes.insert(at, limit.clone());
            let mut written = Rows::new();
            let run = one_column_run(pipes, vec![PlacedLimit(at, limit)], &mut [&mut written]);
            let offered = [1, 2, 3, 4, 5, 6, 7];
            assert_eq!(push(&run, 0, &offered).unwrap(), PushStatus::More);
            assert_eq!(run.limit_satisfied(), limit_first);
            let second = run.resume(0).unwrap();
            assert!(run.limit_satisfied());
            if limit_first {
                assert_eq!(second, PushStatus::Complete);
            } else {
                // The pipe still hands on rows, which the LIMIT drops.
                assert_eq!(second, PushStatus::More);
                assert_eq!(run.resume(0).unwrap(), PushStatus::Complete);
            }
            assert_eq!(run.push(0, None).unwrap(), PushStatus::Complete);
            drop(run);
            assert_eq!(written, [values(&[1, 2]), values(&[3])]);
        }
    }

    /// A pipe that only forwards its input's error still owes the rest of
    /// that input's rows, and they precede the error.
    #[test]
    fn a_forwarded_error_waits_for_the_rows_ahead_of_it() {
        let limit = Arc::new(Limit::new(0, 9));
        let mut written = Rows::new();
        let run = one_column_run(
            vec![fails_after(4, 1), Pairs::new(false, 1), limit.clone()],
            vec![PlacedLimit(2, limit)],
            &mut [&mut written],
        );
        assert_eq!(push(&run, 0, &[1, 2, 3, 4, 5]).unwrap(), PushStatus::More);
        assert_eq!(run.resume(0).unwrap(), PushStatus::Complete);
        assert_row_error(run.push(0, None));
        drop(run);
        assert_eq!(written, [values(&[1, 2]), values(&[3, 4])]);
    }

    /// Between two pages of a lane another one can take the last rows of a
    /// LIMIT, which settles the first lane's error, or fail.
    #[test]
    fn another_lane_acts_between_two_pages() {
        for (rows, satisfied) in [(6, true), (7, false)] {
            let limit = Arc::new(Limit::new(0, rows));
            let mut first = Rows::new();
            let mut second = Rows::new();
            let run = one_column_run(
                vec![fails_after(4, 2), Pairs::new(false, 2), limit.clone()],
                vec![PlacedLimit(2, limit)],
                &mut [&mut first, &mut second],
            );
            let offered = [1, 2, 3, 4, 5];
            assert_eq!(push(&run, 0, &offered).unwrap(), PushStatus::More);
            assert_eq!(push(&run, 1, &offered).unwrap(), PushStatus::More);
            assert_eq!(run.resume(1).unwrap(), PushStatus::Complete);
            assert_eq!(run.limit_satisfied(), satisfied);
            if satisfied {
                assert_eq!(run.resume(0).unwrap(), PushStatus::Complete);
                assert_eq!(run.push(0, None).unwrap(), PushStatus::Complete);
                assert_eq!(run.push(1, None).unwrap(), PushStatus::Complete);
            } else {
                assert_row_error(run.push(1, None));
                assert_eq!(run.resume(0).unwrap(), PushStatus::Cancelled);
            }
            drop(run);
            assert_eq!(first, [values(&[1, 2])]);
            assert_eq!(second, [values(&[1, 2]), values(&[3, 4])]);
        }
    }

    unsafe extern "C" fn record_host(
        state: *mut c_void,
        _: *const arrays::Output,
        _: usize,
        rows: usize,
        sources: *const host_rows::Rows,
    ) -> i32 {
        let page = unsafe { testing::numbers(&*sources) };
        assert_eq!(page.len(), rows);
        unsafe { &mut *state.cast::<Vec<testing::Numbers>>() }.push(page);
        0
    }

    fn numbers(values: impl IntoIterator<Item = i64>) -> testing::Numbers {
        values.into_iter().map(Some).collect()
    }

    /// A fragment of LIMITs reads no column: a page is its row count, and the
    /// host cuts its own block to the rows that pass.
    #[test]
    fn a_limit_only_fragment_counts_rows_without_columns() {
        let mut lanes = [Vec::<testing::Numbers>::new(), Vec::new()];
        let host = testing::Host::default();
        let run = Run::start_fragment(
            &[Member::Limit(7), Member::Limit(9)],
            0,
            &[],
            host.sources(false),
            lanes
                .iter_mut()
                .map(|passed| HostLane {
                    memory: FlashMemory::system(),
                    sink: Sink {
                        state: std::ptr::from_mut(passed).cast(),
                        write: record_host,
                        ..Sink::DETACHED
                    },
                })
                .collect(),
        )
        .unwrap();
        let offer = |lane, values: std::ops::Range<i64>| {
            let page = arrays::native::page(&[], values.clone().count());
            let kept = host.page(run.sources(), numbers(values));
            run.offer(lane, Some((page, kept))).unwrap();
        };
        offer(0, 10..14);
        offer(1, 20..25);
        assert!(run.limit_satisfied());
        // Another lane took the rest between the host's check and its push.
        offer(0, 30..35);
        drop(run);
        assert_eq!(lanes, [vec![numbers(10..14)], vec![numbers(20..23)]]);
        assert_eq!(host.held(), 0);
        let run = Run::start_fragment(&[], 0, &[], Sources::default(), Vec::new());
        assert_eq!(run.err().unwrap().origin, b"tiforth_protocol\0");
    }

    /// The host keeps statistics for every member, so each pipe call names its
    /// member and the rows it handed on, also when a LIMIT cut them.
    #[test]
    fn each_pipe_call_reports_its_member_and_rows() {
        #[derive(Default)]
        struct Host {
            written: Rows,
            calls: Vec<(usize, usize)>,
        }
        unsafe extern "C" fn write(
            state: *mut c_void,
            outputs: *const arrays::Output,
            width: usize,
            rows: usize,
            sources: *const host_rows::Rows,
        ) -> i32 {
            let written = std::ptr::from_mut(&mut unsafe { &mut *state.cast::<Host>() }.written);
            unsafe { record(written.cast(), outputs, width, rows, sources) }
        }
        unsafe extern "C" fn called(state: *mut c_void, call: PipeCall) {
            unsafe { &mut *state.cast::<Host>() }
                .calls
                .push((call.member, call.rows));
        }
        let schema = Arc::new(Schema::new(vec![Field::new("0", DataType::Int64, true)]));
        let limit = Arc::new(Limit::new(0, 3));
        let mut host = Host::default();
        let run = Run::of_pipes(
            vec![
                Arc::new(FailsAfter {
                    ahead: 4,
                    pending: [Mutex::default()].into(),
                }) as _,
                limit.clone() as _,
            ],
            vec![PlacedLimit(1, limit)],
            one_column(schema),
            HostMemory::new(Arc::new(LaneMemory::default())),
            vec![HostLane {
                memory: FlashMemory::system(),
                sink: Sink {
                    state: std::ptr::from_mut(&mut host).cast(),
                    write,
                    pipe: called,
                    ..Sink::DETACHED
                },
            }],
        )
        .unwrap();
        push(&run, 0, &[1, 2, 3, 4, 5]).unwrap();
        drop(run);
        assert_eq!(host.written, [values(&[1, 2, 3])]);
        assert_eq!(host.calls, [(0, 4), (1, 3)]);
    }

    /// Passes one BIGINT column and a column of `host` through `pipe`, on one
    /// lane.
    fn host_run(
        host: &testing::Host,
        pipe: SharedPipeOp<TiForthTypes>,
        written: &mut Vec<testing::Numbers>,
    ) -> Run {
        let schema = Arc::new(Schema::new(vec![Field::new("0", DataType::Int64, true)]));
        let columns = Exchange {
            sources: host.sources(false),
            ..one_column(schema)
        };
        let lane = HostLane {
            memory: FlashMemory::system(),
            sink: Sink {
                state: std::ptr::from_mut(written).cast(),
                write: record_host,
                ..Sink::DETACHED
            },
        };
        let memory = HostMemory::new(Arc::new(LaneMemory::default()));
        Run::of_pipes(vec![pipe], Vec::new(), columns, memory, vec![lane]).unwrap()
    }

    fn offer(run: &Run, host: &testing::Host, kept: &[i64]) -> Result<PushStatus, Failure> {
        let values = vec![0; kept.len()];
        let columns = [arrays::testing::bigints(&values, None)];
        let page = arrays::testing::page(&columns, kept.len());
        let kept = host.page(run.sources(), numbers(kept.iter().copied()));
        run.offer(0, Some((page, kept)))
    }

    /// Each page names the rows of its own block, also a page that comes after
    /// the lane has no more input. The chunk goes with the last one.
    #[test]
    fn a_page_names_the_hosts_rows_whenever_it_comes() {
        for at_end in [false, true] {
            let host = testing::Host::default();
            let mut written = Vec::new();
            let run = host_run(&host, Pairs::new(at_end, 1), &mut written);
            let mut status = offer(&run, &host, &[10, 11, 12]).unwrap();
            if at_end {
                assert_eq!(status, PushStatus::Complete);
                status = run.offer(0, None).unwrap();
            }
            while status == PushStatus::More {
                status = run.resume(0).unwrap();
            }
            assert_eq!(host.held(), run.sources().len());
            drop(run);
            assert_eq!(written, [numbers([10, 11]), numbers([12])]);
            assert_eq!(host.held(), 0);
        }
    }

    /// A page of no rows only carries the error of a row on. It reaches no
    /// host and holds none of its chunks.
    #[test]
    fn an_error_without_rows_holds_nothing_of_the_host() {
        let host = testing::Host::default();
        let mut written = Vec::new();
        let run = host_run(&host, fails_after(0, 1), &mut written);
        assert_eq!(offer(&run, &host, &[10, 11]).unwrap(), PushStatus::Complete);
        assert_eq!(host.held(), run.sources().len());
        assert_row_error(run.offer(0, None));
        drop(run);
        assert!(written.is_empty());
        assert_eq!(host.held(), 0);
    }

    /// The host reads what stopped it in its own words. An operator that loses
    /// the host's rows is an error, not a result.
    #[test]
    fn a_run_ends_with_the_reason_of_the_host() {
        enum Act {
            Gather,
            Lose,
        }
        impl PipeOperator<TiForthTypes> for Act {
            fn name(&self) -> &str {
                "act"
            }
            fn pipe(&self, _: &Ctx, _: usize, input: Option<Batch>) -> Step {
                let batch = input.unwrap();
                Ok(OpOutput::PipeEven(match self {
                    Self::Gather => {
                        let rows = &batch.host().sources()[0];
                        match rows.columns().gather(rows) {
                            Err(tiforth_types::HostError::Failed(error)) => return Err(error),
                            other => panic!("{:?}", other.err()),
                        }
                    }
                    Self::Lose => batch.with_host(HostPage::default()).map_err(invalid)?,
                }))
            }
        }
        for (act, reason) in [
            (Act::Gather, "a broken block"),
            (Act::Lose, "a TiFlash result block without its host rows"),
        ] {
            let host = testing::Host::default();
            let mut written = Vec::new();
            let run = host_run(&host, Arc::new(act), &mut written);
            let failure = offer(&run, &host, &[7, testing::BROKEN]).unwrap_err();
            assert!(failure.text.contains(reason), "{failure:?}");
            assert_eq!(failure.text == reason, failure.origin != b"host_adapter\0");
            drop(run);
            assert!(written.is_empty());
            assert_eq!(host.held(), 0);
        }
    }
}
