//! TiFlash host adapter for complete, already bound expression programs.

use super::{
    arrays, host_rows, memory,
    native_error::{NativeError, slice},
    native_type,
};
mod columns;
mod order;
mod plan;
mod stream;
use arrow_schema::ArrowError;
pub(crate) use columns::{ColumnSource, Composition, HostField};
use std::{
    ffi::{c_char, c_void},
    panic::{AssertUnwindSafe, catch_unwind},
    ptr,
};
pub(crate) use stream::PipeCall;
use tiforth_functions::scalar::RegistryError;
use tiforth_host_binding::Decline;
use tiforth_operator::UnsupportedOperator;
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

    /// Why a run ended: TiFlash's own failure as it was, or the core's error.
    fn run(error: ArrowError) -> Self {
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

    pub(crate) fn run_settings<T>(&self, f: impl FnOnce() -> Result<T, Decline>) -> Option<T> {
        self.run(|| f().map_err(Failure::settings))
    }

    #[cfg(test)]
    pub(crate) fn capture_settings_error(output: &mut String) -> Self {
        unsafe extern "C" fn capture(
            state: *mut c_void,
            _code: u16,
            _sqlstate: *const c_char,
            origin: *const c_char,
            text: *const c_char,
            len: usize,
        ) {
            let origin = unsafe { std::ffi::CStr::from_ptr(origin) };
            let text = unsafe { std::slice::from_raw_parts(text.cast::<u8>(), len) };
            unsafe {
                *state.cast::<String>() = format!(
                    "{} {}",
                    origin.to_string_lossy(),
                    String::from_utf8_lossy(text)
                )
            };
        }
        Self {
            state: std::ptr::from_mut(output).cast(),
            write: capture,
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
        plan::bind(
            slice(fields, width)?,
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
/// `out` is a writable slot supplied by the native planner.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_plan_warning_bound(plan: &plan::Plan, out: &mut usize) -> bool {
    let per_row = plan.outputs.iter().try_fold(0usize, |total, (_, expr)| {
        total.checked_add(expr.warning_bound_per_row(plan.flags)?)
    });
    if let Some(per_row) = per_row {
        *out = per_row;
        true
    } else {
        false
    }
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
    keys: *const order::Key,
    key_count: usize,
    limit: *const u64,
    per_lane: bool,
    page_rows: usize,
    msg: Message,
) -> *mut order::Order {
    msg.run(|| unsafe {
        let limit = limit.as_ref().copied();
        order::bind(slice(keys, key_count)?, limit, per_lane, page_rows)
    })
    .map_or(ptr::null_mut(), |order| Box::into_raw(Box::new(order)))
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_drop_order(order: *mut order::Order) {
    if !order.is_null() {
        drop(unsafe { Box::from_raw(order) })
    }
}
#[repr(C)]
pub struct WarningBudget {
    slots: usize,
    max_rows: usize,
}
#[repr(C)]
pub struct FragmentPipe {
    plan: *const plan::Plan,
    warning_budget: *const WarningBudget,
    /// The page columns the plan reads, in its slot order, or those of the
    /// keys of the order.
    input_slots: *const usize,
    input_count: usize,
    /// The page columns that a Projection keeps, ahead of its results, or an
    /// order.
    carried_slots: *const usize,
    carried_count: usize,
    /// A LIMIT without a plan: the rows it passes over all lanes.
    limit: *const u64,
    /// A TopN or a Sort without a plan.
    order: *const order::Order,
}

/// `BoundFlashFragmentColumns`: the width of the host's pages, the columns of
/// the last page the host receives, and the sources of those it keeps.
#[repr(C)]
pub struct FragmentColumns {
    input_width: usize,
    exports: *const usize,
    export_count: usize,
    sources: *const host_rows::Source,
    source_count: usize,
}

impl FragmentPipe {
    unsafe fn member(&self) -> Result<stream::Member<'_>, Failure> {
        if let Some(order) = unsafe { self.order.as_ref() } {
            return Ok(stream::Member::Order(order::PlannedOrder {
                order,
                keys: unsafe { slice(self.input_slots, self.input_count) }?,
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
        let budget = unsafe { self.warning_budget.as_ref() }.map(|budget| {
            tiforth_expression::ReadOnlyWarningBudget::Remaining {
                slots: budget.slots,
                max_rows: budget.max_rows,
            }
        });
        Ok(stream::PlannedPipe {
            plan,
            budget,
            inputs: unsafe { slice(self.input_slots, self.input_count) }?,
            carried: unsafe { slice(self.carried_slots, self.carried_count) }?,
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
        .map(|pipe| unsafe { pipe.member() })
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
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_start_expression_fragment(
    pipes: *const FragmentPipe,
    pipe_count: usize,
    columns: FragmentColumns,
    lanes: *const stream::HostLane,
    lane_count: usize,
    msg: Message,
) -> *mut stream::Run {
    msg.run(|| {
        // The host transfers the sources and every memory lease even if opening
        // fails.
        let sources = unsafe { host_rows::Sources::take(columns.sources, columns.source_count) };
        if lanes.is_null() || lane_count == 0 {
            return Err(Failure::transport_text(
                "missing TiFlash expression lanes".into(),
            ));
        }
        let lanes = (0..lane_count)
            .map(|index| unsafe { ptr::read(lanes.add(index)) })
            .collect();
        let members = unsafe { slice(pipes, pipe_count) }?
            .iter()
            .map(|pipe| unsafe { pipe.member() })
            .collect::<Result<Vec<_>, Failure>>()?;
        let exports = unsafe { slice(columns.exports, columns.export_count) }?;
        stream::Run::start_fragment(&members, columns.input_width, exports, sources, lanes)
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
pub extern "C" fn tiflash_limit_satisfied(run: &stream::Run) -> bool {
    run.limit_satisfied()
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_drop_plan_run(p: *mut stream::Run) {
    if !p.is_null() {
        drop(unsafe { Box::from_raw(p) })
    }
}
