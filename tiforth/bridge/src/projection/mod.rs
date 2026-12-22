//! One synchronous BP task for a bound TiFlash expression stream.

use super::{failure, integer_input as input, invalid, memory};
use input::{FlashField, FlashInput};
use std::ffi::c_void;
use std::mem::MaybeUninit;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};

use arrow_array::{Array, BooleanArray};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use broken_pipeline::{
    OpOutput, PipeOperator, Pipeline, PipelineChannel, SinkOperator, SourceOperator, Task,
    TaskContext, TaskStatus, compile,
};
use memory::FlashMemory;
use tiforth_expression::BoundExpression;
use tiforth_functions::scalar::{IntegerComparison, ScalarFunction};
use tiforth_memory::HostMemory;
use tiforth_operator::{batch_rows::materialize, projection::Projection};
use tiforth_pipeline::types::{Batch, Page, TiForthTypes};
use tiforth_types::{LogicalField, LogicalSchema, SqlKind, SqlType};

type Context = TaskContext<TiForthTypes>;
type Output = Result<OpOutput<Batch>, ArrowError>;

#[repr(C)]
pub struct FlashCall {
    op: u8,
    left: usize,
    right: usize,
}

#[repr(C)]
struct FlashResult {
    input_slot: usize,
    values: *const u8,
    validity: *const u8,
    value_bit_offset: usize,
    validity_bit_offset: usize,
}
#[repr(C)]
pub struct FlashTerminals {
    stream: *mut c_void,
    read: unsafe extern "C" fn(*mut c_void, *mut FlashInput) -> i32,
    accept: unsafe extern "C" fn(*mut c_void, *const FlashResult, usize, usize) -> i32,
}

#[derive(Default, Clone, Copy)]
#[repr(C)]
pub struct FlashCounts {
    pipe_calls: usize,
    sink_pages: usize,
    borrowed_columns: usize,
    reused_columns: usize,
}

struct Endpoints {
    native: FlashTerminals,
    reader: Mutex<Option<ThreadId>>,
    schema: SchemaRef,
    memory: HostMemory,
    input: Mutex<Option<Page>>,
    counts: Mutex<FlashCounts>,
}
// SAFETY: native reads/accepts are synchronous and check the active, exclusive
// next() caller before using its stream pointer. No callback outlives the call.
unsafe impl Send for Endpoints {}
unsafe impl Sync for Endpoints {}

struct ActiveRead<'a>(&'a Mutex<Option<ThreadId>>);
impl Drop for ActiveRead<'_> {
    fn drop(&mut self) {
        *self.0.lock().unwrap() = None;
    }
}

impl Endpoints {
    fn enter_read(&self) -> Result<ActiveRead<'_>, ArrowError> {
        let mut reader = self.reader.lock().unwrap();
        if reader.is_some() {
            return Err(invalid("TiFlash read already active"));
        }
        *reader = Some(thread::current().id());
        Ok(ActiveRead(&self.reader))
    }
    fn check_thread(&self) -> Result<(), ArrowError> {
        if *self.reader.lock().unwrap() != Some(thread::current().id()) {
            return Err(invalid("callback outside its TiFlash read"));
        }
        Ok(())
    }
}
impl SourceOperator<TiForthTypes> for Endpoints {
    fn name(&self) -> &str {
        "TiFlash block source"
    }
    fn source(&self, _: &Context, _: usize) -> Output {
        self.check_thread()?;
        let mut raw = MaybeUninit::uninit();
        match unsafe { (self.native.read)(self.native.stream, raw.as_mut_ptr()) } {
            1 => return Ok(OpOutput::Finished(None)),
            0 => {}
            _ => return Err(invalid("native child read failed")),
        }
        // Only success transfers a fully initialized input descriptor.
        let page = input::import(
            &self.schema,
            &self.memory,
            Arc::new(unsafe { raw.assume_init() }),
        )?;
        self.counts.lock().unwrap().borrowed_columns += page.num_columns();
        *self.input.lock().unwrap() = Some(page.clone());
        Ok(OpOutput::SourcePipeHasMore(Batch::all(page)))
    }
}
impl SinkOperator<TiForthTypes> for Endpoints {
    fn name(&self) -> &str {
        "TiFlash result block"
    }
    fn sink(&self, _: &Context, _: usize, page: Option<Batch>) -> Output {
        self.check_thread()?;
        let page = page.ok_or_else(|| invalid("missing BP output"))?;
        let page = materialize(&page, &self.memory)?;
        let input = self
            .input
            .lock()
            .unwrap()
            .take()
            .ok_or_else(|| invalid("missing originating block"))?;
        if input.num_rows() != page.num_rows() {
            return Err(invalid("projection changed row count"));
        }
        let mut columns = Vec::with_capacity(page.num_columns());
        let mut reused = 0;
        for array in page.columns() {
            if let Some(slot) = input.columns().iter().position(|a| Arc::ptr_eq(a, array)) {
                let data = array.to_data();
                if !matches!(data.data_type(), DataType::Int64 | DataType::UInt64) {
                    return Err(invalid("expected borrowed 64-bit integer"));
                }
                columns.push(FlashResult {
                    input_slot: slot,
                    values: data.buffers()[0].as_ptr(),
                    validity: ptr::null(),
                    value_bit_offset: 0,
                    validity_bit_offset: 0,
                });
                reused += 1;
            } else {
                let bits = array
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| invalid("unexpected computed output type"))?;
                let (validity, validity_bit_offset) = bits
                    .nulls()
                    .map_or((ptr::null(), 0), |n| (n.validity().as_ptr(), n.offset()));
                columns.push(FlashResult {
                    input_slot: usize::MAX,
                    values: bits.values().values().as_ptr(),
                    validity,
                    value_bit_offset: bits.values().offset(),
                    validity_bit_offset,
                });
            }
        }
        // Page and input live until the native stream has retained its original
        // columns and expanded Boolean bitmaps into TiFlash UInt8 storage.
        if unsafe {
            (self.native.accept)(
                self.native.stream,
                columns.as_ptr(),
                columns.len(),
                page.num_rows(),
            )
        } != 0
        {
            return Err(invalid("native result failed"));
        }
        let mut counts = self.counts.lock().unwrap();
        counts.sink_pages += 1;
        counts.reused_columns += reused;
        Ok(OpOutput::PipeSinkNeedsMore)
    }
}

struct Observed {
    pipe: Projection<TiForthTypes>,
    endpoints: Arc<Endpoints>,
}
impl PipeOperator<TiForthTypes> for Observed {
    fn name(&self) -> &str {
        self.pipe.name()
    }
    fn pipe(&self, ctx: &Context, thread: usize, input: Option<Batch>) -> Output {
        let out = self.pipe.pipe(ctx, thread, input)?;
        if !matches!(out, OpOutput::PipeEven(_)) {
            return Err(invalid("unexpected projection transition"));
        }
        self.endpoints.counts.lock().unwrap().pipe_calls += 1;
        Ok(out)
    }
}

pub struct FlashProjection {
    task: Task<TiForthTypes>,
    ctx: Context,
    endpoints: Arc<Endpoints>,
    finished: bool,
}
fn bind(
    fields: &[FlashField],
    calls: &[FlashCall],
    outputs: &[FlashField],
    native: FlashTerminals,
    account: FlashMemory,
) -> Result<FlashProjection, ArrowError> {
    let logical: Vec<_> = fields
        .iter()
        .enumerate()
        .map(|(index, field)| {
            if field.node != index {
                return Err(invalid("unexpected input slot"));
            }
            let display_width = u32::try_from(field.display_width).ok();
            let kind = match field.kind {
                0 => SqlKind::Signed {
                    original_bits: 64,
                    display_width,
                },
                2 => SqlKind::Unsigned {
                    original_bits: 64,
                    display_width,
                },
                _ => return Err(invalid("unexpected input type")),
            };
            let sql_type = SqlType::new(kind).map_err(|e| invalid(format!("{e:?}")))?;
            Ok(LogicalField {
                id: index as u64,
                name: field.name()?,
                sql_type,
                nullable: field.nullable != 0,
            })
        })
        .collect::<Result<_, _>>()?;
    let schema = LogicalSchema::new(&logical).map_err(|e| invalid(format!("{e:?}")))?;
    let mut nodes = (0..logical.len())
        .map(|i| BoundExpression::column(i, schema))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| invalid(format!("{e:?}")))?;
    for call in calls {
        let get = |i| {
            nodes
                .get(i)
                .cloned()
                .ok_or_else(|| invalid("invalid operand position"))
        };
        let children = [get(call.left)?, get(call.right)?];
        let types = children.each_ref().map(|arg| arg.result_type());
        let function = match call.op {
            0 => IntegerComparison::Less.bind(&types),
            1 => ScalarFunction::And.bind(&types),
            2 => IntegerComparison::Greater.bind(&types),
            _ => return Err(invalid("invalid comparison opcode")),
        }
        .map_err(|error| invalid(format!("{error:?}")))?;
        nodes.push(
            BoundExpression::from_bound_call(function, children)
                .map_err(|e| invalid(format!("{e:?}")))?,
        );
    }
    let outputs_bound: Vec<_> = outputs
        .iter()
        .map(|o| {
            Ok((
                o.name()?.to_owned(),
                nodes
                    .get(o.node)
                    .cloned()
                    .ok_or_else(|| invalid("invalid output position"))?,
            ))
        })
        .collect::<Result<_, ArrowError>>()?;
    let result =
        Projection::<TiForthTypes>::bound_output_schema(&outputs_bound).map_err(invalid)?;
    for (arrow, host) in result.fields.iter().zip(outputs) {
        let ty = match host.kind {
            0 => DataType::Int64,
            1 => DataType::Boolean,
            2 => DataType::UInt64,
            _ => return Err(invalid("unexpected result type")),
        };
        if arrow.name() != host.name()? || arrow.data_type() != &ty {
            return Err(invalid("bound schema differs from TiFlash"));
        }
    }
    let memory = HostMemory::new(Arc::new(account));
    let output_nullable: Vec<_> = outputs.iter().map(|output| output.nullable != 0).collect();
    let pipe = Projection::build_bound(&outputs_bound, schema, memory.clone(), 0, &output_nullable)
        .map_err(invalid)?;
    let arrow_schema = Schema::new(
        logical
            .iter()
            .map(|f| {
                Field::new(
                    f.name,
                    if matches!(f.sql_type.kind, SqlKind::Signed { .. }) {
                        DataType::Int64
                    } else {
                        DataType::UInt64
                    },
                    f.nullable,
                )
            })
            .collect::<Vec<_>>(),
    );
    let endpoints = Arc::new(Endpoints {
        native,
        reader: Mutex::default(),
        schema: Arc::new(arrow_schema),
        memory,
        input: Mutex::default(),
        counts: Mutex::default(),
    });
    let measured = Arc::new(Observed {
        pipe,
        endpoints: endpoints.clone(),
    });
    let pipeline = Pipeline::new(
        "TiFlash projection",
        vec![PipelineChannel::new(endpoints.clone(), vec![measured])],
        endpoints.clone(),
    );
    let compiled =
        compile(&pipeline, 1).map_err(|e| invalid(format!("BP rejected the pipeline: {e}")))?;
    let [stage] = compiled.pipelinexes() else {
        return Err(invalid("expected one streaming BP stage"));
    };
    let ctx = Context::new(
        (),
        Arc::new(|| Err(invalid("unexpected resumer for in-memory stream"))),
        Arc::new(|_| Err(invalid("unexpected blocked in-memory stream"))),
    );
    Ok(FlashProjection {
        task: stage.pipe_exec().task_group().task().clone(),
        ctx,
        endpoints,
        finished: false,
    })
}

/// # Safety
/// Nonempty descriptors (including their UTF-8 field names) are live through
/// this call. Callbacks obey ProjectionBridge.h; ownership of account transfers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_projection_bind(
    fields: *const FlashField,
    width: usize,
    calls: *const FlashCall,
    n_calls: usize,
    outputs: *const FlashField,
    n_outputs: usize,
    native: FlashTerminals,
    account: FlashMemory,
) -> *mut FlashProjection {
    let result = catch_unwind(AssertUnwindSafe(|| {
        if fields.is_null() || outputs.is_null() || (calls.is_null() && n_calls > 0) {
            return Err(invalid("null descriptors"));
        }
        let calls = if n_calls == 0 {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(calls, n_calls) }
        };
        bind(
            unsafe { std::slice::from_raw_parts(fields, width) },
            calls,
            unsafe { std::slice::from_raw_parts(outputs, n_outputs) },
            native,
            account,
        )
    }));
    match result {
        Ok(Ok(fragment)) => Box::into_raw(Box::new(fragment)),
        Ok(Err(err)) => failure::fail(err, ptr::null_mut()),
        Err(panic) => failure::panicked(&*panic, ptr::null_mut()),
    }
}

/// # Safety
/// A live exclusively owned handle and writable counts. Calls and destruction
/// must never overlap. The host may hand a stream to another reader thread
/// between calls using synchronization. Both native callbacks run on this caller.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_projection_next(
    fragment: *mut FlashProjection,
    counts: *mut FlashCounts,
) -> i32 {
    let (Some(run), Some(counts)) = (unsafe { fragment.as_mut() }, unsafe { counts.as_mut() })
    else {
        return failure::fail("projection next: missing fragment or counters", 2);
    };
    match catch_unwind(AssertUnwindSafe(|| {
        if run.finished {
            return Ok(1);
        }
        let _read = run.endpoints.enter_read()?;
        let previous = run.endpoints.counts.lock().unwrap().sink_pages;
        let status = run.task.run(&run.ctx, 0)?;
        *counts = *run.endpoints.counts.lock().unwrap();
        match status {
            TaskStatus::Continue if counts.sink_pages == previous + 1 => Ok(0),
            TaskStatus::Finished if counts.sink_pages == previous => {
                run.finished = true;
                Ok(1)
            }
            _ => Err(invalid("unexpected BP task or sink status")),
        }
    })) {
        Ok(Ok(rc)) => rc,
        Ok(Err(err)) => {
            run.finished = true;
            failure::fail(err, 2)
        }
        Err(panic) => {
            run.finished = true;
            failure::panicked(&*panic, 2)
        }
    }
}

/// # Safety
/// Takes the unique handle returned by bind, after its final next() call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_projection_drop(fragment: *mut FlashProjection) {
    if !fragment.is_null() {
        drop(unsafe { Box::from_raw(fragment) })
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

    unsafe extern "C" fn accept(_: *mut c_void, _: *const FlashResult, _: usize, _: usize) -> i32 {
        0
    }

    fn field() -> FlashField {
        FlashField {
            name: c"a".as_ptr(),
            node: 0,
            kind: 0,
            nullable: 0,
            display_width: -1,
        }
    }

    /// Project column `a` of a native child whose reads all return `status`.
    fn bound(status: &mut i32) -> *mut FlashProjection {
        let (input, output) = (field(), field());
        let native = FlashTerminals {
            stream: ptr::from_mut(status).cast(),
            read,
            accept,
        };
        let fragment = unsafe {
            flash_projection_bind(
                &input,
                1,
                ptr::null(),
                0,
                &output,
                1,
                native,
                FlashMemory::refusing(),
            )
        };
        assert!(!fragment.is_null());
        fragment
    }

    #[test]
    fn every_failed_projection_call_leaves_its_reason() {
        let mut status = 2;
        let native = FlashTerminals {
            stream: ptr::from_mut(&mut status).cast(),
            read,
            accept,
        };
        let unbound = unsafe {
            flash_projection_bind(
                ptr::null(),
                0,
                ptr::null(),
                0,
                ptr::null(),
                0,
                native,
                FlashMemory::refusing(),
            )
        };
        assert!(unbound.is_null());
        assert_failed("null descriptors");

        let mut counts = FlashCounts::default();
        let fragment = bound(&mut status);
        assert_eq!(unsafe { flash_projection_next(fragment, &mut counts) }, 2);
        assert_failed("native child read failed");
        unsafe { flash_projection_drop(fragment) };

        assert_eq!(
            unsafe { flash_projection_next(ptr::null_mut(), &mut counts) },
            2
        );
        assert_failed("projection next: missing fragment or counters");
    }

    #[test]
    fn projection_eof_leaves_no_reason() {
        crate::failure::take();
        let mut status = 1;
        let mut counts = FlashCounts::default();
        let fragment = bound(&mut status);
        for _ in 0..2 {
            assert_eq!(unsafe { flash_projection_next(fragment, &mut counts) }, 1);
            assert_eq!(take_through_abi(), None);
        }
        unsafe { flash_projection_drop(fragment) };
    }
}
