//! A TiFlash native expression parent drives bound Rust BP Selection tasks.

use super::{failure, integer_input as input, invalid, memory};

use arrow_array::Int64Array;
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use broken_pipeline::types::PipelineTypes;
use broken_pipeline::{
    OpOutput, PipeOperator, Pipeline, PipelineChannel, SinkOperator, SourceOperator, Task,
    TaskContext, TaskStatus, compile,
};
use input::{FlashField, FlashInput};
use memory::FlashMemory;
use std::ffi::c_void;
use std::mem::MaybeUninit;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use tiforth_expression::BoundExpression;
use tiforth_functions::scalar::ScalarFunction;
use tiforth_memory::HostMemory;
use tiforth_operator::selection::{SelectionPipe, SelectionPlan};
use tiforth_pipeline::types::{Batch, Page};
use tiforth_types::{LogicalField, LogicalSchema, SqlKind, SqlType};

const SOFT_STOP: i32 = 3;

// The pinned BP executor cancels on callback errors. Cancelled is an executor
// outcome, not a legal source return. Keep this native stop distinct from EOF
// and from query errors when it crosses back to the TiFlash reader.
#[derive(Debug)]
struct NativeSoftStop;

impl std::fmt::Display for NativeSoftStop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("native stream stopped")
    }
}

impl std::error::Error for NativeSoftStop {}

enum BridgePage {
    Source(Batch),
    Selected { input: Page, rows: Range<usize> },
}

struct BridgeTypes;

impl PipelineTypes for BridgeTypes {
    type Batch = BridgePage;
    type Error = ArrowError;
    type Context = ();

    /// As BP's `ArrowTypes`: a protocol violation fails the query.
    fn protocol_error(message: &str) -> Option<ArrowError> {
        Some(ArrowError::InvalidArgumentError(format!(
            "operator protocol violation: {message}"
        )))
    }
}

type Context = TaskContext<BridgeTypes>;
type Output = Result<OpOutput<BridgePage>, ArrowError>;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct Terminals {
    stream: *mut c_void,
    read: unsafe extern "C" fn(*mut c_void, *mut FlashInput) -> i32,
    accept: unsafe extern "C" fn(*mut c_void, *const *const i64, usize, usize, usize) -> i32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct Counts {
    inputs: usize,
    continuations: usize,
    needs_more: usize,
    has_more: usize,
    even: usize,
    sink_pages: usize,
    finishes: usize,
}

// One exclusive DOP-one Task::run can visit this pipe and its synchronous
// sink once each. Record their actual outcomes here, then update the cumulative
// native audit on the caller after BP has returned.
#[derive(Default)]
struct StepEvents {
    pipe: AtomicU8,
    resumed: AtomicBool,
    accepted: AtomicBool,
    operator: AtomicUsize,
    comparisons: [AtomicUsize; 2],
}

impl StepEvents {
    const NO_PIPE: u8 = 0;
    const NEEDS_MORE: u8 = 1;
    const HAS_MORE: u8 = 2;
    const EVEN: u8 = 3;

    fn begin(&self) {
        self.pipe.store(Self::NO_PIPE, Relaxed);
        self.accepted.store(false, Relaxed);
    }
}

struct InputState {
    batch: Option<Page>,
    // The C++ sink reads these addresses only during its synchronous callback.
    // Retain capacity across survivor runs from the same and later pages.
    result_addresses: Vec<*const i64>,
}

struct TaskSlot {
    native: Terminals,
    input: Mutex<InputState>,
    events: StepEvents,
    counts: Mutex<Counts>,
}

struct Endpoints {
    schema: SchemaRef,
    memory: HostMemory,
    slots: Box<[TaskSlot]>,
}

// SAFETY: Each BP task id has a distinct native terminal and exclusive driver.
// The native group retains every terminal and its borrowed block until the
// entire BP execution group is destroyed.
unsafe impl Send for Endpoints {}
unsafe impl Sync for Endpoints {}

impl SourceOperator<BridgeTypes> for Endpoints {
    fn name(&self) -> &str {
        "TiFlash block source"
    }

    fn source(&self, _: &Context, thread: usize) -> Output {
        let slot = &self.slots[thread];
        let mut current = slot.input.lock().unwrap();
        current.batch = None;
        let mut raw = MaybeUninit::uninit();
        match unsafe { (slot.native.read)(slot.native.stream, raw.as_mut_ptr()) } {
            1 => return Ok(OpOutput::Finished(None)),
            SOFT_STOP => return Err(ArrowError::ExternalError(Box::new(NativeSoftStop))),
            0 => {}
            _ => return Err(invalid("native child read failed")),
        }
        let page = input::import(
            &self.schema,
            &self.memory,
            Arc::new(unsafe { raw.assume_init() }),
        )?;
        current.batch = Some(page.clone());
        let page = BridgePage::Source(Batch::all(page));
        Ok(OpOutput::SourcePipeHasMore(page))
    }
}

impl SinkOperator<BridgeTypes> for Endpoints {
    fn name(&self) -> &str {
        "TiFlash filtered block"
    }

    fn sink(&self, _: &Context, thread: usize, page: Option<BridgePage>) -> Output {
        let slot = &self.slots[thread];
        let Some(BridgePage::Selected { input, rows }) = page else {
            return Err(invalid("missing Selection output range"));
        };
        let mut state = slot.input.lock().unwrap();
        let InputState {
            batch,
            result_addresses: values,
        } = &mut *state;
        let original = batch
            .as_ref()
            .ok_or_else(|| invalid("no current native block"))?;
        if !Arc::ptr_eq(original, &input) || rows.is_empty() || rows.end > input.num_rows() {
            return Err(invalid(
                "Selection range does not refer to the current native input",
            ));
        }
        // Only metadata moves through this private BP connection. The
        // actual batch remains the original borrowed Arrow RecordBatch.
        values.clear();
        for column in input.columns() {
            let ints = column
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| invalid("expected a signed native column"))?;
            values.push(ints.values().as_ptr().wrapping_add(rows.start));
        }
        if unsafe {
            (slot.native.accept)(
                slot.native.stream,
                values.as_ptr(),
                values.len(),
                rows.start,
                rows.len(),
            )
        } != 0
        {
            return Err(invalid("native result failed"));
        }
        if slot.events.accepted.load(Relaxed) {
            return Err(invalid("multiple BP sink calls in one task step"));
        }
        slot.events.accepted.store(true, Relaxed);
        Ok(OpOutput::PipeSinkNeedsMore)
    }
}

struct Observed {
    selection: SelectionPipe,
    endpoints: Arc<Endpoints>,
    observe_comparisons: bool,
}

impl PipeOperator<BridgeTypes> for Observed {
    fn name(&self) -> &str {
        "selection"
    }

    fn pipe(&self, ctx: &Context, thread: usize, input: Option<BridgePage>) -> Output {
        let input = match input {
            Some(BridgePage::Source(batch)) => Some(batch),
            None => None,
            _ => return Err(invalid("Selection did not get its source batch")),
        };
        let continuation = input.is_none();
        let events = &self.endpoints.slots[thread].events;
        let observed = self.observe_comparisons.then_some(&events.comparisons);
        let out = self.selection.emit_run_with_context(
            ctx,
            thread,
            input,
            |index, predicate| {
                if let Some(ids) = observed {
                    ids[index].store(ptr::from_ref(predicate).addr(), Relaxed);
                }
            },
            |batch, rows| BridgePage::Selected {
                input: batch.clone(),
                rows,
            },
        )?;
        let movement = match out {
            OpOutput::PipeSinkNeedsMore => StepEvents::NEEDS_MORE,
            OpOutput::SourcePipeHasMore(_) => StepEvents::HAS_MORE,
            OpOutput::PipeEven(_) => StepEvents::EVEN,
            _ => return Err(invalid("unexpected Selection transition")),
        };
        if events.pipe.load(Relaxed) != StepEvents::NO_PIPE {
            return Err(invalid("multiple BP pipe calls in one task step"));
        }
        events.operator.store(ptr::from_ref(self).addr(), Relaxed);
        events.resumed.store(continuation, Relaxed);
        events.pipe.store(movement, Relaxed);
        Ok(out)
    }
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct Binding {
    pipelines: usize,
    operators: usize,
    functions: usize,
    executed_operator: usize,
    executed_comparisons: [usize; 2],
}

pub struct FlashSelection {
    binding: Binding,
    task: Task<BridgeTypes>,
    ctx: Context,
    endpoints: Arc<Endpoints>,
}

struct Comparisons {
    first: [usize; 2],
    second: Option<[usize; 2]>,
    observe: bool,
}

fn bind(
    fields: &[FlashField],
    comparisons: Comparisons,
    terminals: &[Terminals],
    account: FlashMemory,
) -> Result<FlashSelection, ArrowError> {
    let Comparisons {
        first,
        second,
        observe: observe_comparisons,
    } = comparisons;
    let mut binding = Binding::default();
    let signed = SqlType::new(SqlKind::Signed {
        original_bits: 64,
        display_width: None,
    })
    .map_err(|e| invalid(format!("{e:?}")))?;
    let logical = fields
        .iter()
        .enumerate()
        .map(|(index, field)| {
            if field.kind != 0 || field.node != index {
                return Err(invalid("unexpected physical input field"));
            }
            Ok(LogicalField {
                id: index as u64,
                name: field.name()?,
                sql_type: signed,
                nullable: field.nullable != 0,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let schema = LogicalSchema::new(&logical).map_err(|e| invalid(format!("{e:?}")))?;
    let memory = HostMemory::new(Arc::new(account));
    let predicates = std::iter::once(first)
        .chain(second)
        .map(|slots| {
            let [left, right] = slots.map(|slot| BoundExpression::column(slot, schema));
            let operands = [
                left.map_err(|e| invalid(format!("{e:?}")))?,
                right.map_err(|e| invalid(format!("{e:?}")))?,
            ];
            BoundExpression::call(ScalarFunction::LtI64, operands)
                .map_err(|e| invalid(format!("signed Selection: {e:?}")))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let plan = SelectionPlan::compile_local(&predicates, schema)?;
    let selection = SelectionPipe::from_bound(plan, memory.clone(), terminals.len());
    binding.functions = predicates.len();
    binding.operators += 1;
    let endpoints = Arc::new(Endpoints {
        schema: Arc::new(Schema::new(
            logical
                .iter()
                .map(|field| Field::new(field.name, DataType::Int64, field.nullable))
                .collect::<Vec<_>>(),
        )),
        memory,
        slots: terminals
            .iter()
            .map(|&native| TaskSlot {
                native,
                input: Mutex::new(InputState {
                    batch: None,
                    result_addresses: Vec::with_capacity(fields.len()),
                }),
                events: StepEvents::default(),
                counts: Mutex::default(),
            })
            .collect(),
    });
    let observed = Arc::new(Observed {
        selection,
        endpoints: endpoints.clone(),
        observe_comparisons,
    });
    let pipeline = Pipeline::new(
        "TiFlash physical Selection",
        vec![PipelineChannel::new(endpoints.clone(), vec![observed])],
        endpoints.clone(),
    );
    let compiled = compile(&pipeline, terminals.len())
        .map_err(|e| invalid(format!("BP rejected the pipeline: {e}")))?;
    binding.pipelines += 1;
    let [stage] = compiled.pipelinexes() else {
        return Err(invalid("expected one streaming BP stage"));
    };
    let ctx = Context::new(
        (),
        Arc::new(|| Err(invalid("unexpected resumer"))),
        Arc::new(|_| Err(invalid("unexpected in-memory wait"))),
    );
    Ok(FlashSelection {
        binding,
        task: stage.pipe_exec().task_group().task().clone(),
        ctx,
        endpoints,
    })
}

/// # Safety
/// The group is live and the caller supplies writable metadata. The operator
/// identity comes from the pipe actually called on this BP task id.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_selection_binding(
    group: *const FlashSelection,
    thread: usize,
    out: *mut Binding,
) -> bool {
    let (Some(group), Some(out)) = (unsafe { group.as_ref() }, unsafe { out.as_mut() }) else {
        return failure::fail("Selection binding: missing group or output", false);
    };
    let Some(slot) = group.endpoints.slots.get(thread) else {
        return failure::fail("Selection binding: unknown BP task id", false);
    };
    *out = Binding {
        executed_operator: slot.events.operator.load(Relaxed),
        executed_comparisons: std::array::from_fn(|i| slot.events.comparisons[i].load(Relaxed)),
        ..group.binding
    };
    true
}

/// # Safety
/// The field array and its names are live for this call. The stream remains live
/// for the task's lifetime. The account transfers even on bind failure.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_selection_bind(
    fields: *const FlashField,
    width: usize,
    left: usize,
    right: usize,
    native: Terminals,
    account: FlashMemory,
) -> *mut FlashSelection {
    unsafe { flash_selection_bind_group(fields, width, left, right, &native, 1, account) }
}

/// # Safety
/// Bind the resolved expression and BP topology once for this query group.
/// The caller supplies one distinct live terminal per task id. All terminal
/// owners, including ones canceled early, outlive the common handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_selection_bind_group(
    fields: *const FlashField,
    width: usize,
    left: usize,
    right: usize,
    terminals: *const Terminals,
    tasks: usize,
    account: FlashMemory,
) -> *mut FlashSelection {
    unsafe {
        bind_from_host(
            fields,
            width,
            Comparisons {
                first: [left, right],
                second: None,
                observe: false,
            },
            terminals,
            tasks,
            account,
        )
    }
}

/// Observe the bound comparison actually invoked by each task of the native
/// in-process two-partition fixture. The fields are the finalized LT operands.
///
/// # Safety
/// The two fields, per-task terminals and account follow the same contract as
/// `flash_selection_bind_group`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_selection_bind_observed_lt_group(
    fields: *const FlashField,
    terminals: *const Terminals,
    tasks: usize,
    account: FlashMemory,
) -> *mut FlashSelection {
    unsafe {
        bind_from_host(
            fields,
            2,
            Comparisons {
                first: [0, 1],
                second: None,
                observe: true,
            },
            terminals,
            tasks,
            account,
        )
    }
}

/// # Safety
/// Same inputs and ownership as `flash_selection_bind_group`. The four fields
/// are in the order of the finalized two signed comparison calls.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_selection_bind_ordered_group(
    fields: *const FlashField,
    terminals: *const Terminals,
    tasks: usize,
    observe_comparisons: bool,
    account: FlashMemory,
) -> *mut FlashSelection {
    unsafe {
        bind_from_host(
            fields,
            4,
            Comparisons {
                first: [0, 1],
                second: Some([2, 3]),
                observe: observe_comparisons,
            },
            terminals,
            tasks,
            account,
        )
    }
}

unsafe fn bind_from_host(
    fields: *const FlashField,
    width: usize,
    comparisons: Comparisons,
    terminals: *const Terminals,
    tasks: usize,
    account: FlashMemory,
) -> *mut FlashSelection {
    match catch_unwind(AssertUnwindSafe(|| {
        if fields.is_null() || width == 0 || terminals.is_null() || tasks == 0 {
            return Err(invalid("missing physical fields"));
        }
        bind(
            unsafe { std::slice::from_raw_parts(fields, width) },
            comparisons,
            unsafe { std::slice::from_raw_parts(terminals, tasks) },
            account,
        )
    })) {
        Ok(Ok(run)) => Box::into_raw(Box::new(run)),
        Ok(Err(err)) => failure::fail(err, ptr::null_mut()),
        Err(panic) => failure::panicked(&*panic, ptr::null_mut()),
    }
}

// One increment of the actual BP task. Its continuation stack and only source
// read live inside BP. Native PipelineExec re-enters tryOutput only when this
// step reports pending work on the existing input.
#[repr(i32)]
enum Step {
    NeedInput = 0,
    Output = 1,
    OutputWithContinuation = 2,
    Finished = 3,
    Error = 4,
}

impl FlashSelection {
    fn step_batch(
        &self,
        thread: usize,
        counts: &mut Counts,
        max_steps: usize,
    ) -> Result<Step, ArrowError> {
        if max_steps == 0 {
            return Err(invalid("expected a nonzero BP step limit"));
        }
        let slot = self
            .endpoints
            .slots
            .get(thread)
            .ok_or_else(|| invalid("unknown BP task id"))?;
        let mut audit = slot.counts.lock().unwrap();
        let result = if audit.finishes != 0 {
            Ok(Step::Finished)
        } else {
            let mut result = self.step_once(thread, slot, &mut audit);
            for _ in 1..max_steps {
                if !matches!(result, Ok(Step::OutputWithContinuation)) {
                    break;
                }
                result = self.step_once(thread, slot, &mut audit);
            }
            result
        };
        // Include observations from a step that reported a native failure.
        *counts = *audit;
        result
    }

    fn step_once(
        &self,
        thread: usize,
        slot: &TaskSlot,
        audit: &mut Counts,
    ) -> Result<Step, ArrowError> {
        let events = &slot.events;
        events.begin();
        let status = self.task.run(&self.ctx, thread);
        let movement = events.pipe.load(Relaxed);
        let accepted = events.accepted.load(Relaxed);
        if movement != StepEvents::NO_PIPE {
            if events.resumed.load(Relaxed) {
                audit.continuations += 1;
            } else {
                audit.inputs += 1;
            }
            match movement {
                StepEvents::NEEDS_MORE => audit.needs_more += 1,
                StepEvents::HAS_MORE => audit.has_more += 1,
                StepEvents::EVEN => audit.even += 1,
                _ => return Err(invalid("unexpected BP observation")),
            }
        }
        audit.sink_pages += usize::from(accepted);
        let result = match (status?, movement, accepted) {
            (TaskStatus::Continue, StepEvents::NEEDS_MORE, false) => Step::NeedInput,
            (TaskStatus::Continue, StepEvents::HAS_MORE, true) => Step::OutputWithContinuation,
            (TaskStatus::Continue, StepEvents::EVEN, true) => Step::Output,
            (TaskStatus::Finished, StepEvents::NO_PIPE, false) => {
                audit.finishes += 1;
                Step::Finished
            }
            _ => return Err(invalid("unexpected BP task transition")),
        };
        Ok(result)
    }
}

/// # Safety
/// The caller owns the task exclusively and passes writable counters. For a
/// fresh input its read terminal transfers precisely one page or EOF. For a
/// continuation the executor re-enters the pipe without invoking that terminal.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_selection_step(
    run: *mut FlashSelection,
    counts: *mut Counts,
) -> i32 {
    unsafe { flash_selection_step_task(run, 0, counts) }
}

/// # Safety
/// The group is live, this task id is driven exclusively, and the audit is
/// writable by this caller. Other task ids may progress independently.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_selection_step_task(
    run: *const FlashSelection,
    thread: usize,
    counts: *mut Counts,
) -> i32 {
    unsafe { flash_selection_step_batch(run, thread, counts, 1) }
}

/// # Safety
/// The group is live and the caller drives this task id exclusively. The output
/// terminal can accept up to max_steps slices from the current input. Audits
/// must be writable for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_selection_step_batch(
    run: *const FlashSelection,
    thread: usize,
    counts: *mut Counts,
    max_steps: usize,
) -> i32 {
    let (Some(run), Some(counts)) = (unsafe { run.as_ref() }, unsafe { counts.as_mut() }) else {
        return failure::fail(
            "Selection step: missing task or counters",
            Step::Error as i32,
        );
    };
    // This ABI has no soft stop: every error, a native stop included, is a failure.
    match catch_unwind(AssertUnwindSafe(|| {
        run.step_batch(thread, counts, max_steps)
    })) {
        Ok(Ok(step)) => step as i32,
        Ok(Err(err)) => failure::fail(err, Step::Error as i32),
        Err(panic) => failure::panicked(&*panic, Step::Error as i32),
    }
}

/// # Safety
/// The host has an exclusive handle for the duration of this call and writable
/// counters. After a terminal failure the host destroys the task before rethrowing.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_selection_next(
    run: *mut FlashSelection,
    counts: *mut Counts,
) -> i32 {
    let (Some(run), Some(counts)) = (unsafe { run.as_ref() }, unsafe { counts.as_mut() }) else {
        return failure::fail("Selection next: missing task or counters", 2);
    };
    // This legacy ABI uses 3 for a stopped stream. Translate the typed source
    // error here before flattening outcomes into the separate Pipeline Model ABI.
    match catch_unwind(AssertUnwindSafe(|| {
        loop {
            match run.step_batch(0, counts, 1)? {
                Step::NeedInput => continue,
                Step::Output | Step::OutputWithContinuation => return Ok(0),
                Step::Finished => return Ok(1),
                Step::Error => return Err(invalid("unexpected Selection step")),
            }
        }
    })) {
        Ok(Ok(status)) => status,
        Ok(Err(ArrowError::ExternalError(err))) if err.is::<NativeSoftStop>() => SOFT_STOP,
        Ok(Err(err)) => failure::fail(err, 2),
        Err(panic) => failure::panicked(&*panic, 2),
    }
}

/// # Safety
/// Consume one exclusively owned, live handle exactly once after the last read.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_selection_drop(run: *mut FlashSelection) {
    if !run.is_null() {
        drop(unsafe { Box::from_raw(run) });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::failure::tests::{assert_failed, take_through_abi};

    /// The native read terminal answers every read with the status it holds.
    unsafe extern "C" fn read(stream: *mut c_void, _: *mut FlashInput) -> i32 {
        unsafe { *stream.cast::<i32>() }
    }

    unsafe extern "C" fn accept(
        _: *mut c_void,
        _: *const *const i64,
        _: usize,
        _: usize,
        _: usize,
    ) -> i32 {
        0
    }

    /// Bind `a < b` over a native child whose reads all return `status`.
    fn bound(status: &mut i32) -> *mut FlashSelection {
        let fields = [(c"a", 0), (c"b", 1)].map(|(name, node)| FlashField {
            name: name.as_ptr(),
            node,
            kind: 0,
            nullable: 0,
            display_width: -1,
        });
        let native = Terminals {
            stream: std::ptr::from_mut(status).cast(),
            read,
            accept,
        };
        let run = unsafe {
            flash_selection_bind(fields.as_ptr(), 2, 0, 1, native, FlashMemory::refusing())
        };
        assert!(!run.is_null());
        run
    }

    #[test]
    fn every_failed_selection_call_leaves_its_reason() {
        let unbound = unsafe {
            flash_selection_bind_group(
                ptr::null(),
                0,
                0,
                1,
                ptr::null(),
                0,
                FlashMemory::refusing(),
            )
        };
        assert!(unbound.is_null());
        assert_failed("missing physical fields");

        let mut counts = Counts::default();
        let mut status = 2;
        let run = bound(&mut status);
        assert_eq!(
            unsafe { flash_selection_step_batch(run, 0, &mut counts, 0) },
            Step::Error as i32
        );
        assert_failed("expected a nonzero BP step limit");
        assert_eq!(unsafe { flash_selection_next(run, &mut counts) }, 2);
        assert_failed("native child read failed");
        unsafe { flash_selection_drop(run) };

        assert_eq!(
            unsafe { flash_selection_step_batch(ptr::null(), 0, &mut counts, 1) },
            Step::Error as i32
        );
        assert_failed("Selection step: missing task or counters");
        assert_eq!(
            unsafe { flash_selection_next(ptr::null_mut(), &mut counts) },
            2
        );
        assert_failed("Selection next: missing task or counters");
        let mut binding = MaybeUninit::uninit();
        assert!(!unsafe { flash_selection_binding(ptr::null(), 0, binding.as_mut_ptr()) });
        assert_failed("Selection binding: missing group or output");
    }

    #[test]
    fn selection_eof_and_soft_stop_leave_no_reason() {
        crate::failure::take();
        let mut counts = Counts::default();
        for (read_status, next_status) in [(1, 1), (SOFT_STOP, SOFT_STOP)] {
            let mut status = read_status;
            let run = bound(&mut status);
            assert_eq!(
                unsafe { flash_selection_next(run, &mut counts) },
                next_status
            );
            assert_eq!(take_through_abi(), None);
            unsafe { flash_selection_drop(run) };
        }
        let mut status = 1;
        let run = bound(&mut status);
        assert_eq!(
            unsafe { flash_selection_step_batch(run, 0, &mut counts, 1) },
            Step::Finished as i32
        );
        assert_eq!(take_through_abi(), None);
        unsafe { flash_selection_drop(run) };
    }
}
