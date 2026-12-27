//! TiFlash host adapter for complete, already bound expression programs.

use super::{
    arrays, host_rows, memory,
    native_error::{NativeError, slice},
    native_type,
};
mod columns;
mod expand;
mod join;
mod order;
mod plan;
mod stream;
mod window;
use crate::stages::HostBarriers;
use arrow_schema::ArrowError;
pub(crate) use columns::{ColumnSource, Composition, HostField};
use std::{
    cell::Cell,
    ffi::{c_char, c_void},
    panic::{AssertUnwindSafe, catch_unwind},
    ptr,
    sync::Arc,
};
pub(crate) use stream::PipeCall;
use tiforth_functions::scalar::RegistryError;
use tiforth_host_binding::Decline;
use tiforth_operator::{
    UnsupportedOperator, expression_program::ProgramError, hash_join::HashJoinError,
};
/// The code of an error Go raises without one.
pub(crate) const UNCODED: u16 = 1105;
/// Go's text of such an error, if a row of the program raised one.
pub(crate) fn client_text(error: &ArrowError) -> Option<String> {
    match error {
        ArrowError::ExternalError(cause) => {
            let error = match cause.downcast_ref::<HashJoinError>() {
                Some(HashJoinError::Predicate(error)) => error,
                _ => cause.downcast_ref::<ProgramError>()?,
            };
            error.client_text()
        }
        _ => None,
    }
}
#[derive(Debug)]
pub(crate) struct Failure {
    code: u16,
    state: &'static str,
    origin: &'static [u8],
    text: String,
}
impl Failure {
    fn transport(e: impl std::fmt::Debug) -> Self {
        Self::transport_text(format!("{e:?}"))
    }
    fn transport_text(text: String) -> Self {
        Self {
            code: 0,
            state: "HY000",
            origin: b"host_adapter\0",
            text,
        }
    }
    pub(crate) fn protocol(text: &str) -> Self {
        Self {
            code: 0,
            state: "HY000",
            origin: b"tiforth_protocol\0",
            text: text.into(),
        }
    }

    /// Why a run ended: TiFlash's own failure as it was, an error for the
    /// client ([`client_text`]), or the core's error.
    fn run(error: ArrowError) -> Self {
        if let Some(text) = client_text(&error) {
            return Self {
                code: UNCODED,
                state: "HY000",
                origin: b"statement\0",
                text,
            };
        }
        match error {
            ArrowError::ExternalError(error) => match error.downcast() {
                Ok(failure) => *failure,
                Err(error) => Self::transport(ArrowError::ExternalError(error)),
            },
            error => Self::transport(error),
        }
    }

    // The C++ caller must see the original settings failure even at bind.
    fn settings(error: Decline) -> Self {
        Self {
            code: 0,
            state: "HY000",
            origin: b"statement_settings\0",
            text: error.to_string(),
        }
    }
    fn operator(e: UnsupportedOperator) -> Self {
        Self {
            code: UnsupportedOperator::ERROR_CODE,
            state: UnsupportedOperator::SQLSTATE,
            origin: b"tiforth_operator\0",
            text: e.to_string(),
        }
    }
    /// The shared binding declined part of the plan: the host keeps its
    /// native operator.
    fn declined(decline: &Decline) -> Self {
        let text = match decline {
            // TiFlash tipb 7adb3bb0 knows this extra signature. Preserve its
            // previous F11 diagnostic without registering a new core function.
            Decline::UnknownScalar(5250) => {
                "TiForth does not support the resolved call localmatchagainstboolean".into()
            }
            Decline::UnknownScalar(raw) => {
                return Self {
                    origin: b"unknown_scalar\0",
                    ..Self::decline(raw.to_string())
                };
            }
            Decline::Catalog(RegistryError::Unregistered(name)) => {
                format!("TiForth does not support the resolved call {name}")
            }
            decline => decline.to_string(),
        };
        Self::decline(text)
    }
    /// TiForth does not take this stage: BoundPlan.cpp records the text as the
    /// stage's catalog decline and TiFlash plans the stage natively.
    fn decline(text: String) -> Self {
        Self {
            code: 0,
            state: "HY000",
            origin: b"tiforth_catalog_decline\0",
            text,
        }
    }
}
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

impl std::error::Error for Failure {}

/// For a failure of TiFlash that passes through an operator.
impl From<Failure> for ArrowError {
    fn from(failure: Failure) -> Self {
        Self::ExternalError(Box::new(failure))
    }
}

impl From<NativeError> for Failure {
    fn from(error: NativeError) -> Self {
        match error {
            NativeError::InvalidSlice => Self::transport("invalid native slice"),
            NativeError::Memory(error) => Self::transport(error),
            NativeError::Transport(text) => Self::transport_text(text),
        }
    }
}

#[repr(C)]
pub struct Message {
    state: *mut c_void,
    write:
        unsafe extern "C" fn(*mut c_void, u16, *const c_char, *const c_char, *const c_char, usize),
}
impl Message {
    /// Puts what TiFlash writes into `failure`.
    pub(crate) fn receiver(failure: &mut Option<Failure>) -> Self {
        unsafe extern "C" fn receive(
            state: *mut c_void,
            code: u16,
            _sqlstate: *const c_char,
            _origin: *const c_char,
            text: *const c_char,
            len: usize,
        ) {
            let text = unsafe { std::slice::from_raw_parts(text.cast::<u8>(), len) };
            let failure = Failure {
                code,
                state: "HY000",
                origin: b"tiflash_host_columns\0",
                text: String::from_utf8_lossy(text).into_owned(),
            };
            unsafe { *state.cast::<Option<Failure>>() = Some(failure) };
        }
        Self {
            state: ptr::from_mut(failure).cast(),
            write: receive,
        }
    }

    pub(crate) fn run<T>(&self, f: impl FnOnce() -> Result<T, Failure>) -> Option<T> {
        match catch_unwind(AssertUnwindSafe(f))
            .unwrap_or_else(|_| Err(Failure::transport("Rust panic at TiFlash boundary")))
        {
            Ok(value) => Some(value),
            Err(e) => {
                unsafe {
                    (self.write)(
                        self.state,
                        e.code,
                        e.state.as_ptr().cast(),
                        e.origin.as_ptr().cast(),
                        e.text.as_ptr().cast(),
                        e.text.len(),
                    )
                };
                None
            }
        }
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_bind_plan(
    fields: *const native_type::FieldType,
    below: *const plan::Below<'_>,
    width: usize,
    exprs: *const plan::Expr,
    nodes: usize,
    roots: *const usize,
    outputs: usize,
    filter: bool,
    dag: crate::dag::DagSettings,
    msg: Message,
) -> *mut plan::Plan {
    msg.run(|| unsafe {
        plan::bind_over(
            slice(fields, width)?,
            slice(below, width)?,
            slice(exprs, nodes)?,
            slice(roots, outputs)?,
            filter,
            &dag,
        )
    })
    .map_or(ptr::null_mut(), |p| Box::into_raw(Box::new(p)))
}
#[unsafe(no_mangle)]
pub extern "C" fn tiflash_plan_may_report(plan: &plan::Plan) -> bool {
    plan.outputs.iter().any(|(_, expr)| expr.may_report())
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_drop_plan(p: *mut plan::Plan) {
    if !p.is_null() {
        drop(unsafe { Box::from_raw(p) })
    }
}
/// `limit` is null for a Sort.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_bind_order(
    types: *const native_type::FieldType,
    below: *const plan::Below<'_>,
    descending: *const bool,
    keys: usize,
    limit: *const u64,
    per_lane: bool,
    page_rows: usize,
    msg: Message,
) -> *mut order::Order {
    msg.run(|| unsafe {
        order::bind(
            slice(types, keys)?,
            slice(below, keys)?,
            slice(descending, keys)?,
            limit.as_ref().copied(),
            per_lane,
            page_rows,
        )
    })
    .map_or(ptr::null_mut(), |order| Box::into_raw(Box::new(order)))
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_drop_order(order: *mut order::Order) {
    if !order.is_null() {
        drop(unsafe { Box::from_raw(order) })
    }
}
/// The columns are those of `tiflash_bind_plan`. `window` names them and the
/// expressions by their places.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_bind_window(
    window: &window::NativeWindow,
    fields: *const native_type::FieldType,
    below: *const plan::Below<'_>,
    width: usize,
    exprs: *const plan::Expr,
    nodes: usize,
    page_rows: usize,
    dag: crate::dag::DagSettings,
    msg: Message,
) -> *mut window::Window {
    msg.run(|| unsafe {
        window::bind(
            window,
            slice(fields, width)?,
            slice(below, width)?,
            slice(exprs, nodes)?,
            page_rows,
            &dag,
        )
    })
    .map_or(ptr::null_mut(), |window| Box::into_raw(Box::new(window)))
}
/// The results as those of a plan, for the members above. They live as long as
/// `window`.
#[unsafe(no_mangle)]
pub extern "C" fn tiflash_window_results(window: &window::Window) -> *const plan::Plan {
    window.results()
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_drop_window(window: *mut window::Window) {
    if !window.is_null() {
        drop(unsafe { Box::from_raw(window) })
    }
}
#[repr(C)]
pub struct FragmentPipe {
    plan: *const plan::Plan,
    /// The page columns the plan or the window reads, in its slot order, or those
    /// of the keys of the order.
    input_slots: *const usize,
    input_count: usize,
    /// The page columns that a Projection or a window keeps, ahead of its results,
    /// or an order.
    carried_slots: *const usize,
    carried_count: usize,
    /// A LIMIT without a plan: the rows it passes over all lanes.
    limit: *const u64,
    /// An Expand without a plan.
    levels: expand::NativeLevels,
    /// The probe of a join without a plan.
    join: *const Arc<join::Join>,
    /// A TopN or a Sort without a plan.
    order: *const order::Order,
    /// Null for one that keeps all its rows in memory.
    order_spill: *const order::NativeSpill,
    /// A Window, whose results `plan` has.
    window: *const window::Window,
    /// A Filter that keeps every row and appends whether it passed.
    flags: bool,
}

/// `BoundFlashFragmentColumns`: the width of the host's pages, the columns of
/// the last page that go to the host, the sources of those that the host keeps
/// of its own pages, and the columns of the last page that go into a join.
#[repr(C)]
pub struct FragmentColumns {
    input_width: usize,
    exports: *const usize,
    export_count: usize,
    sources: *const *const host_rows::Columns,
    source_count: usize,
    /// The join that the fragment builds, or null.
    build: *const Arc<join::Join>,
    built: *const usize,
    built_count: usize,
}

impl FragmentPipe {
    /// Call it once.
    unsafe fn take_spill(&self) -> Option<order::NativeSpill> {
        (!self.order_spill.is_null()).then(|| unsafe { ptr::read(self.order_spill) })
    }

    /// `spill` has the files of an order.
    unsafe fn member<'a>(
        &'a self,
        spill: Option<&'a Cell<Option<order::NativeSpill>>>,
    ) -> Result<stream::Member<'a>, Failure> {
        if let Some(levels) = unsafe { self.levels.get() }? {
            return Ok(stream::Member::Expand(levels));
        }
        if let Some(join) = unsafe { self.join.as_ref() } {
            return Ok(stream::Member::Join(join));
        }
        if let Some(order) = unsafe { self.order.as_ref() } {
            return Ok(stream::Member::Order(order::PlannedOrder {
                order,
                keys: unsafe { slice(self.input_slots, self.input_count) }?,
                carried: unsafe { slice(self.carried_slots, self.carried_count) }?,
                spill,
            }));
        }
        if let Some(window) = unsafe { self.window.as_ref() } {
            return Ok(stream::Member::Window(window::PlannedWindow {
                window,
                inputs: unsafe { slice(self.input_slots, self.input_count) }?,
                carried: unsafe { slice(self.carried_slots, self.carried_count) }?,
            }));
        }
        match unsafe { self.limit.as_ref() } {
            Some(&rows) => Ok(stream::Member::Limit(rows)),
            None => unsafe { self.planned() }.map(stream::Member::Expression),
        }
    }

    unsafe fn planned(&self) -> Result<stream::PlannedPipe<'_>, Failure> {
        let plan = unsafe { self.plan.as_ref() }
            .ok_or_else(|| Failure::protocol("missing TiFlash expression pipe plan"))?;
        Ok(stream::PlannedPipe {
            plan,
            inputs: unsafe { slice(self.input_slots, self.input_count) }?,
            carried: unsafe { slice(self.carried_slots, self.carried_count) }?,
            flags: self.flags,
        })
    }
}

/// The members of a fragment and the pages they hand on.
pub(crate) struct Prefix<'a> {
    members: Vec<stream::Member<'a>>,
    width: usize,
    pub composition: Composition<'a>,
}

/// The expressions `pipes` below an aggregation, over a host page of `width`
/// columns.
pub(crate) unsafe fn prefix(pipes: &[FragmentPipe], width: usize) -> Result<Prefix<'_>, Failure> {
    let members = pipes
        .iter()
        .map(|pipe| unsafe { pipe.member(None) })
        .collect::<Result<Vec<_>, _>>()?;
    let composition = Composition::new(width, &members)?;
    Ok(Prefix {
        members,
        width,
        composition,
    })
}

pub(crate) fn input_prefix<T>(
    prefix: &Prefix<'_>,
    memory: tiforth_memory::HostMemory,
    lanes: usize,
    report: impl Fn(
        tiforth_functions::scalar::ConditionLevel,
        tiforth_types::statement::RenderedCondition<'_>,
    ) -> Result<(), tiforth_functions::scalar::KernelError>
    + Copy
    + Send
    + Sync
    + 'static,
    observe: impl Fn(usize, PipeCall) + Copy + Send + Sync + 'static,
) -> Result<Vec<broken_pipeline::SharedPipeOp<T>>, Failure>
where
    T: broken_pipeline::PipelineTypes<Batch = tiforth_pipeline::types::Batch> + 'static,
    T::Error:
        From<arrow_schema::ArrowError> + From<tiforth_operator::expression_program::ProgramError>,
{
    stream::input_prefix(
        &prefix.members,
        prefix.width,
        memory,
        lanes,
        report,
        observe,
    )
}

pub(crate) use stream::display;
/// The host gives up `source`. TiForth drops it when this handle is gone and
/// the last join and run that has it.
#[unsafe(no_mangle)]
pub extern "C" fn tiflash_share_source(source: host_rows::Source) -> *mut host_rows::Columns {
    Box::into_raw(Box::new(source.into()))
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_drop_source(source: *mut host_rows::Columns) {
    if !source.is_null() {
        drop(unsafe { Box::from_raw(source) })
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_make_join(
    join: &join::NativeJoin,
    left: &join::NativePage<'_>,
    right: &join::NativePage<'_>,
    page_rows: usize,
    spill: *const join::NativeSpill,
    msg: Message,
) -> *mut Arc<join::Join> {
    // The host transfers the files whatever comes of the join.
    let spill = (!spill.is_null()).then(|| unsafe { ptr::read(spill) });
    msg.run(|| unsafe { join::Join::new(join, [left, right], page_rows, spill) })
        .map_or(ptr::null_mut(), |join| {
            Box::into_raw(Box::new(Arc::new(join)))
        })
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_join_stats(join: &Arc<join::Join>, stats: &mut join::Stats) {
    *stats = join.stats();
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_drop_join(join: *mut Arc<join::Join>) {
    if !join.is_null() {
        drop(unsafe { Box::from_raw(join) })
    }
}
/// `stages` receives how many stages `barriers` can see. The host prepares for
/// them before a lane runs.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_start_expression_fragment(
    pipes: *const FragmentPipe,
    pipe_count: usize,
    columns: FragmentColumns,
    barriers: HostBarriers,
    stages: &mut usize,
    lanes: *const stream::HostLane,
    lane_count: usize,
    msg: Message,
) -> *mut stream::Run {
    msg.run(|| {
        if lanes.is_null() || lane_count == 0 {
            return Err(Failure::transport_text(
                "missing TiFlash expression lanes".into(),
            ));
        }
        // The host transfers every memory lease even if opening fails.
        let lanes = (0..lane_count)
            .map(|index| unsafe { ptr::read(lanes.add(index)) })
            .collect();
        let pipes = unsafe { slice(pipes, pipe_count) }?;
        // As it transfers the files of every order.
        let spills: Vec<_> = (pipes.iter())
            .map(|pipe| Cell::new(unsafe { pipe.take_spill() }))
            .collect();
        let members = (pipes.iter().zip(&spills))
            .map(|(pipe, spill)| unsafe { pipe.member(Some(spill)) })
            .collect::<Result<Vec<_>, Failure>>()?;
        let built = unsafe { slice(columns.built, columns.built_count) }?;
        let fragment = stream::Fragment {
            members: &members,
            width: columns.input_width,
            exports: unsafe { slice(columns.exports, columns.export_count) }?,
            sources: unsafe { host_rows::Sources::new(columns.sources, columns.source_count) }?,
            build: unsafe { columns.build.as_ref() }.map(|join| (join, built)),
        };
        let run = stream::Run::start_fragment(fragment, Some(barriers), lanes)?;
        *stages = run.most_stages();
        Ok(run)
    })
    .map_or(ptr::null_mut(), |r| Box::into_raw(Box::new(r)))
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_push_plan(
    p: *const stream::Run,
    task: usize,
    page: *const arrays::Page,
    chunks: *const host_rows::Chunks,
    msg: Message,
) -> i32 {
    let page = (!page.is_null()).then(|| unsafe { ptr::read(page) });
    msg.run(|| {
        let run = unsafe { p.as_ref() }
            .ok_or_else(|| Failure::transport_text("missing TiFlash expression run".into()))?;
        let input = page
            .map(|page| {
                let host = unsafe { run.sources().take_page(chunks, page.rows()) }?;
                Ok::<_, Failure>((page, host))
            })
            .transpose()?;
        run.offer(task, input)
    })
    .map_or(1, |status| status as i32)
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_resume_plan(
    p: *const stream::Run,
    task: usize,
    msg: Message,
) -> i32 {
    msg.run(|| {
        unsafe { p.as_ref() }
            .ok_or_else(|| Failure::transport_text("missing TiFlash expression run".into()))?
            .resume(task)
    })
    .map_or(1, |status| status as i32)
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_run_io(p: *const stream::Run, task: usize, msg: Message) -> i32 {
    msg.run(|| {
        unsafe { p.as_ref() }
            .ok_or_else(|| Failure::transport_text("missing TiFlash expression run".into()))?
            .run_io(task)
    })
    .map_or(1, |()| 0)
}
#[unsafe(no_mangle)]
pub extern "C" fn tiflash_limit_satisfied(run: &stream::Run) -> bool {
    run.limit_satisfied()
}
#[unsafe(no_mangle)]
pub extern "C" fn tiflash_join_settled(run: &stream::Run) -> bool {
    run.settled()
}
#[unsafe(no_mangle)]
pub extern "C" fn tiflash_stop_run(run: &stream::Run) {
    run.stop();
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_drop_plan_run(p: *mut stream::Run) {
    if !p.is_null() {
        drop(unsafe { Box::from_raw(p) })
    }
}
