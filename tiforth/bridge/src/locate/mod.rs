//! One host-scheduled DOP-one BP fragment for an already-bound binary LOCATE projection.

mod dual;
mod input;
use super::memory;
mod pipe;
#[cfg(test)]
mod tests;
use arrow_array::{Array, Int64Array};
use arrow_schema::ArrowError;
use broken_pipeline::{
    CompileError, OpOutput, PipeExec, PipeOperator, Pipeline, PipelineChannel, PipelineExec,
    SinkOperator, SourceOperator, TaskContext, TaskStatus, compile,
};
use bytes::Bytes;
use input::LocatePage;
use memory::FlashMemory;
use pipe::{BoundPipe, Dispatch, LocateExpression, LocateTypes, ObservedPipe, Page, Positions};
use std::ffi::c_void;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::{Arc, LazyLock, Mutex};
use tiforth_collation::{Collation, CollationMode};
use tiforth_functions::scalar::{CallOptions, ResultType, ScalarFunction};
use tiforth_memory::HostMemory;
use tiforth_types::{LogicalField, SqlKind, SqlType};

type Ctx = TaskContext<LocateTypes>;
type Out = Result<OpOutput<Page>, ArrowError>;
const HAYSTACK: &str = "haystack";

// Both immutable graphs contain only stateless BP operators. Every query gets a
// fresh pipe executor, expression, memory account and native transfer slots.
static ORDINARY: LazyLock<Result<PipelineExec<LocateTypes>, CompileError>> =
    LazyLock::new(|| compile_graph(Arc::new(BoundPipe)));
static OBSERVED: LazyLock<Result<PipelineExec<LocateTypes>, CompileError>> =
    LazyLock::new(|| compile_graph(Arc::new(ObservedPipe)));
static RESUMER: LazyLock<broken_pipeline::task::ResumerFactory<LocateTypes>> =
    LazyLock::new(|| Arc::new(|| Err(invalid("unexpected resumer"))));
static AWAITER: LazyLock<broken_pipeline::task::AwaiterFactory<LocateTypes>> =
    LazyLock::new(|| Arc::new(|_| Err(invalid("unexpected wait"))));

fn compile_graph(
    pipe: Arc<dyn PipeOperator<LocateTypes>>,
) -> Result<PipelineExec<LocateTypes>, CompileError> {
    let ends = Arc::new(NativeEndpoint);
    let pipeline = Pipeline::new(
        "TiFlash binary LOCATE",
        vec![PipelineChannel::new(ends.clone(), vec![pipe])],
        ends,
    );
    compile(&pipeline, 1)
}
type Emit = unsafe extern "C" fn(*mut c_void, *const i64, *const u8, usize, usize, usize) -> i32;
fn invalid(detail: impl std::fmt::Display) -> ArrowError {
    ArrowError::ComputeError(detail.to_string())
}
#[repr(C)]
#[derive(Default, Clone, Copy)]
pub struct Trace {
    pipe_calls: usize,
    sink_pages: usize,
    dispatch: Dispatch,
    overload_calls: [usize; 2],
    bound_projection: usize,
    bound_calls: [usize; 2],
    task_state: usize,
}

#[derive(Default)]
struct Transfer {
    offered: Option<Option<Page>>,
    returned: Option<Positions>,
    trace: Trace,
}
enum Expression {
    Literal(Box<LocateExpression>),
    Dual(dual::DualExpression),
}

pub struct Query {
    expression: Expression,
    transfer: Mutex<Transfer>,
    tracing: bool,
}
impl Query {
    fn literal(&self) -> Result<&LocateExpression, ArrowError> {
        match &self.expression {
            Expression::Literal(expression) => Ok(expression),
            Expression::Dual(_) => Err(invalid("expected a literal LOCATE binding")),
        }
    }
}
struct NativeEndpoint;
impl SourceOperator<LocateTypes> for NativeEndpoint {
    fn name(&self) -> &str {
        "TiFlash binary column source"
    }
    fn source(&self, ctx: &Ctx, _: usize) -> Out {
        match ctx.context().transfer.lock().unwrap().offered.take() {
            Some(Some(page)) => Ok(OpOutput::SourcePipeHasMore(page)),
            Some(None) => Ok(OpOutput::Finished(None)),
            None => Err(invalid("BP read beyond the single native offer")),
        }
    }
}
impl SinkOperator<LocateTypes> for NativeEndpoint {
    fn name(&self) -> &str {
        "TiFlash LOCATE result sink"
    }
    fn sink(&self, ctx: &Ctx, _: usize, page: Option<Page>) -> Out {
        let Some(Page::Positions(page)) = page else {
            return Err(invalid("BP sink needs LOCATE positions"));
        };
        let query = ctx.context();
        let mut transfer = query.transfer.lock().unwrap();
        if transfer.returned.replace(page).is_some() {
            return Err(invalid("duplicate BP result"));
        }
        if query.tracing {
            transfer.trace.sink_pages += 1;
        }
        Ok(OpOutput::PipeSinkNeedsMore)
    }
}
pub struct FlashLocate {
    executor: PipeExec<LocateTypes>,
    context: Ctx,
    error: Option<ArrowError>,
    finished: bool,
}
#[repr(C)]
pub struct NativeLiteral {
    data: *const u8,
    size: usize,
    owner: *mut c_void,
    drop_owner: unsafe extern "C" fn(*mut c_void),
}
// SAFETY: the immutable TiFlash ColumnPtr holds these bytes and supports final release on any thread.
unsafe impl Send for NativeLiteral {}
unsafe impl Sync for NativeLiteral {}
impl AsRef<[u8]> for NativeLiteral {
    fn as_ref(&self) -> &[u8] {
        if self.size == 0 {
            return &[];
        }
        // SAFETY: nonempty length and pointer are checked by the single FFI binding entry point.
        unsafe { std::slice::from_raw_parts(self.data, self.size) }
    }
}
impl Drop for NativeLiteral {
    fn drop(&mut self) {
        unsafe { (self.drop_owner)(self.owner) };
    }
}

fn build(
    literal: NativeLiteral,
    collation: i32,
    memory: HostMemory,
    tracing: bool,
) -> Result<FlashLocate, ArrowError> {
    let mode = match collation {
        63 => CollationMode::Legacy,
        -63 => CollationMode::New,
        _ => return Err(invalid("expected binary collation")),
    };
    let semantics =
        Collation::semantics(63, mode).ok_or_else(|| invalid("unregistered binary collation"))?;
    let ty = SqlType::new(SqlKind::Binary(semantics)).map_err(|e| invalid(format!("{e:?}")))?;
    let fields = [LogicalField {
        id: 0,
        name: HAYSTACK,
        sql_type: ty,
        nullable: true,
    }];
    let native_address = literal.data;
    let bytes = Bytes::from_owner(literal);
    if !bytes.is_empty() && bytes.as_ptr() != native_address {
        return Err(invalid("the bound native literal was copied"));
    }
    let arguments = [false, fields[0].nullable].map(|nullable| ResultType {
        sql_type: ty,
        nullable,
    });
    let call = ScalarFunction::Locate2Args
        .bind_with_options(&arguments, CallOptions::collation(semantics))
        .map_err(|e| invalid(format!("{e:?}")))?;
    let result = call.result_type();
    if !result.nullable
        || !matches!(
            result.sql_type.kind,
            SqlKind::Signed {
                original_bits: 64,
                display_width: Some(20)
            }
        )
    {
        return Err(invalid(
            "bound LOCATE result differs from native nullable signed BIGINT(20)",
        ));
    }
    let graph = if tracing { &*OBSERVED } else { &*ORDINARY };
    make_fragment(
        Expression::Literal(Box::new(LocateExpression::new(call, bytes, fields, memory))),
        graph,
        tracing,
    )
}

fn make_fragment(
    expression: Expression,
    graph: &Result<PipelineExec<LocateTypes>, CompileError>,
    tracing: bool,
) -> Result<FlashLocate, ArrowError> {
    let graph = graph
        .as_ref()
        .map_err(|e| invalid(format!("BP rejected the LOCATE graph: {e}")))?;
    let [stage] = graph.pipelinexes() else {
        return Err(invalid("expected one BP stage"));
    };
    let query = Query {
        expression,
        transfer: Mutex::default(),
        tracing,
    };
    Ok(FlashLocate {
        executor: stage.pipe_exec(),
        context: Ctx::new(query, RESUMER.clone(), AWAITER.clone()),
        error: None,
        finished: false,
    })
}
/// # Safety
/// The native scalar owner and bytes are valid. The native memory service transfers even on failure.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_locate_bind(
    literal: NativeLiteral,
    collation: i32,
    memory: FlashMemory,
    tracing: bool,
) -> *mut FlashLocate {
    let formed = catch_unwind(AssertUnwindSafe(|| {
        if literal.owner.is_null()
            || literal.size > isize::MAX as usize
            || (literal.size > 0 && literal.data.is_null())
        {
            return Err(invalid("invalid native binding"));
        }
        build(
            literal,
            collation,
            HostMemory::new(Arc::new(memory)),
            tracing,
        )
    }));
    match formed {
        Ok(Ok(f)) => Box::into_raw(Box::new(f)),
        Ok(Err(e)) => {
            eprintln!("{e}");
            ptr::null_mut()
        }
        Err(_) => ptr::null_mut(),
    }
}
impl FlashLocate {
    fn step(
        &mut self,
        input: Option<&LocatePage>,
        caller: *mut c_void,
        emit: Emit,
        trace: Option<&mut Trace>,
    ) -> Result<i32, ArrowError> {
        let page = input
            .map(|raw| {
                let expression = self.context.context().literal()?;
                let array = unsafe { input::pack(raw, &expression.memory) }?;
                Ok::<_, ArrowError>(Page::Haystack {
                    array,
                    rows: raw.rows,
                    constant: raw.constant,
                })
            })
            .transpose()?;
        match (input, self.drive(page, trace)?) {
            (Some(raw), Some(positions)) => {
                let rc = match positions {
                    Positions::Constant { value, rows } if raw.constant && raw.rows == rows => {
                        let validity = u8::from(value.is_some());
                        unsafe { emit(caller, &value.unwrap_or(0), &validity, 0, 1, rows) }
                    }
                    Positions::Dense(array) if !raw.constant && array.len() == raw.rows => {
                        let result = array
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .ok_or_else(|| invalid("expected signed LOCATE result"))?;
                        let (nulls, offset) = result
                            .nulls()
                            .map_or((ptr::null(), 0), |n| (n.validity().as_ptr(), n.offset()));
                        unsafe {
                            emit(
                                caller,
                                result.values().as_ptr(),
                                nulls,
                                offset,
                                raw.rows,
                                raw.rows,
                            )
                        }
                    }
                    _ => return Err(invalid("LOCATE sink shape differs from native input")),
                };
                if rc != 0 {
                    return Err(invalid("native result receiver failed"));
                }
                Ok(0)
            }
            (None, None) => Ok(1),
            _ => Err(invalid("unexpected LOCATE BP execution status")),
        }
    }

    fn drive(
        &mut self,
        page: Option<Page>,
        trace: Option<&mut Trace>,
    ) -> Result<Option<Positions>, ArrowError> {
        if self.finished {
            return Err(invalid("LOCATE fragment already finished"));
        }
        let query = self.context.context();
        if query.tracing != trace.is_some() {
            return Err(invalid("inconsistent LOCATE observation mode"));
        }
        let eof = page.is_none();
        query.transfer.lock().unwrap().offered = Some(page);
        let status = self.executor.step(&self.context, 0)?;
        let mut ends = query.transfer.lock().unwrap();
        if let Some(trace) = trace {
            *trace = ends.trace;
        }
        if ends.offered.is_some() {
            return Err(invalid("native offer was not consumed"));
        }
        match (status, eof, ends.returned.take()) {
            (TaskStatus::Continue, false, Some(result)) => Ok(Some(result)),
            (TaskStatus::Finished, true, None) => {
                self.finished = true;
                Ok(None)
            }
            _ => Err(invalid("unexpected LOCATE BP execution status")),
        }
    }
}
/// # Safety
/// The exclusive native caller and all its borrowed descriptors remain live until this returns.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_locate_next(
    handle: *mut FlashLocate,
    page: *const LocatePage,
    caller: *mut c_void,
    emit: Emit,
    trace: *mut Trace,
) -> i32 {
    let Some(h) = (unsafe { handle.as_mut() }) else {
        return 2;
    };
    match catch_unwind(AssertUnwindSafe(|| {
        h.step(unsafe { page.as_ref() }, caller, emit, unsafe {
            trace.as_mut()
        })
    })) {
        Ok(Ok(rc)) => rc,
        Ok(Err(e)) => {
            h.finished = true;
            h.error = Some(e);
            2
        }
        Err(_) => {
            h.finished = true;
            2
        }
    }
}
/// Report a Rust protocol error only when no originating host exception is available.
/// # Safety
/// The handle is borrowed from the native caller and remains live during this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_locate_report_error(handle: *const FlashLocate) {
    if let Some(error) = unsafe { handle.as_ref() }.and_then(|h| h.error.as_ref()) {
        eprintln!("{error}");
    }
}
/// # Safety
/// Drops the returned unique handle after its final synchronous step.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_locate_drop(handle: *mut FlashLocate) {
    if !handle.is_null() {
        drop(unsafe { Box::from_raw(handle) })
    }
}
