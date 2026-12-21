//! Two bytewise calls over the same native page, with one BP result handoff.
use super::{
    Ctx, Expression, FlashLocate, LocateTypes, Out, Trace, compile_graph, failure, input, invalid,
    make_fragment,
};
use arrow_array::{Array, Int32Array, Int64Array};
use arrow_schema::ArrowError;
use broken_pipeline::{CompileError, OpOutput, PipeOperator, PipelineExec};
use std::ffi::c_void;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::{Arc, LazyLock};
use tiforth_collation::{Collation, CollationMode};
use tiforth_functions::scalar::{
    BatchResult, BoundFunction, CallArg, CallOptions, ResultType, ScalarFunction,
};
use tiforth_memory::{BitmapLayout, HostMemory, ScalarLayout, SiteId};
use tiforth_types::{
    BatchView, ColumnArg, LogicalField, LogicalSchema, RowDomain, Selection, SqlKind, SqlType,
};

use super::memory::FlashMemory;
use super::pipe::{Page, Positions};

static GRAPH: LazyLock<Result<PipelineExec<LocateTypes>, CompileError>> =
    LazyLock::new(|| compile_graph(Arc::new(DualPipe)));

pub(super) struct DualBinding {
    calls: [BoundFunction; 2],
    fields: [LogicalField<'static>; 3],
}

pub(super) struct DualExpression {
    binding: Arc<DualBinding>,
    memory: HostMemory,
}

impl DualBinding {
    fn bind(collation: i32) -> Result<Self, ArrowError> {
        let mode = match collation {
            63 => CollationMode::Legacy,
            -63 => CollationMode::New,
            _ => return Err(invalid("expected binary collation")),
        };
        let collation =
            Collation::semantics(63, mode).ok_or_else(|| invalid("missing binary collation"))?;
        let binary = SqlType::new(SqlKind::Binary(collation)).map_err(debug_error)?;
        let start = SqlType::new(SqlKind::Signed {
            original_bits: 24,
            display_width: Some(9),
        })
        .map_err(debug_error)?;
        let descriptors = [(binary, "needle"), (binary, "haystack"), (start, "start")];
        let fields = std::array::from_fn(|i| LogicalField {
            id: i as u64,
            name: descriptors[i].1,
            sql_type: descriptors[i].0,
            nullable: true,
        });
        let arguments = fields.map(|field| ResultType {
            sql_type: field.sql_type,
            nullable: field.nullable,
        });
        let options = CallOptions::collation(collation);
        let calls = [
            ScalarFunction::Locate2Args
                .bind_with_options(&arguments[..2], options)
                .map_err(debug_error)?,
            ScalarFunction::Locate3Args
                .bind_with_options(&arguments, options)
                .map_err(debug_error)?,
        ];
        if !calls.iter().all(|call| {
            call.result_type().nullable
                && matches!(
                    call.result_type().sql_type.kind,
                    SqlKind::Signed {
                        original_bits: 64,
                        display_width: Some(20)
                    }
                )
        }) {
            return Err(invalid(
                "LOCATE output differs from the two native signed BIGINT(20) fields",
            ));
        }
        Ok(Self { calls, fields })
    }
}

impl DualExpression {
    fn evaluate<'a, const N: usize>(
        &self,
        index: usize,
        view: BatchView<'a>,
        arguments: [CallArg<'a, 'a>; N],
        identity: Option<&mut usize>,
    ) -> Result<Int64Array, ArrowError> {
        let call = &self.binding.calls[index];
        if let Some(identity) = identity {
            let expected = [ScalarFunction::Locate2Args, ScalarFunction::Locate3Args][index];
            if call.signature().function != expected {
                return Err(invalid("wrong bound LOCATE overload"));
            }
            *identity = ptr::from_ref(call) as usize;
        }
        let BatchResult::Dense(array) = call
            .invoke_batch(
                view,
                arguments,
                &self.memory,
                0,
                tiforth_types::OccurrenceSelection::all(view.len()),
                None,
            )
            .and_then(|(output, stop)| match stop {
                Some((_, error)) => Err(error.into()),
                None => Ok(output),
            })
            .map_err(debug_error)?
        else {
            return Err(invalid("expected a dense LOCATE result"));
        };
        array
            .as_any()
            .downcast_ref::<Int64Array>()
            .filter(|a| a.len() == view.len())
            .cloned()
            .ok_or_else(|| invalid("wrong LOCATE result type or length"))
    }
}

fn debug_error(error: impl std::fmt::Debug) -> ArrowError {
    invalid(format!("{error:?}"))
}

struct DualPipe;

impl PipeOperator<LocateTypes> for DualPipe {
    fn name(&self) -> &str {
        "TiForth bound binary LOCATE overloads"
    }

    fn pipe(&self, ctx: &Ctx, _: usize, input: Option<Page>) -> Out {
        let query = ctx.context();
        let Expression::Dual(plan) = &query.expression else {
            return Err(invalid("expected the dual LOCATE binding"));
        };
        let Some(Page::Overloads { strings, starts }) = input else {
            return Err(invalid("expected three native LOCATE columns"));
        };
        let rows = starts.len();
        let schema = LogicalSchema::new(&plan.binding.fields).map_err(debug_error)?;
        let columns = [
            ColumnArg::Dense(&strings[0]),
            ColumnArg::Dense(&strings[1]),
            ColumnArg::Dense(&starts),
        ];
        let domain = RowDomain::new(rows, Selection::All).map_err(debug_error)?;
        let view = BatchView::new(schema, &columns, domain).map_err(debug_error)?;
        let mut identities = [0; 2];
        let output = [
            plan.evaluate(
                0,
                view,
                [CallArg::Column(0), CallArg::Column(1)],
                query.tracing.then_some(&mut identities[0]),
            )?,
            plan.evaluate(
                1,
                view,
                [CallArg::Column(0), CallArg::Column(1), CallArg::Column(2)],
                query.tracing.then_some(&mut identities[1]),
            )?,
        ];
        if query.tracing {
            let mut transfer = query.transfer.lock().unwrap();
            if transfer.trace.pipe_calls != 0 && transfer.trace.bound_calls != identities {
                return Err(invalid("LOCATE call identity changed between native pages"));
            }
            transfer.trace.pipe_calls += 1;
            transfer.trace.overload_calls[0] += 1;
            transfer.trace.overload_calls[1] += 1;
            transfer.trace.bound_projection = Arc::as_ptr(&plan.binding) as usize;
            transfer.trace.bound_calls = identities;
            transfer.trace.task_state = ptr::from_ref(query) as usize;
        }
        Ok(OpOutput::PipeEven(Page::Positions(Positions::Dual(output))))
    }
}

#[repr(C)]
pub struct DualPage {
    strings: [input::LocatePage; 2],
    starts: *const i32,
    start_nulls: *const u8,
}

impl DualPage {
    // The synchronous C++ caller owns every buffer until the result is delivered.
    unsafe fn pack(&self, memory: &HostMemory) -> Result<Page, ArrowError> {
        let [needle, haystack] = &self.strings;
        let rows = needle.rows;
        if needle.constant
            || haystack.constant
            || haystack.rows != rows
            || rows == 0
            || self.starts.is_null()
            || !self.starts.is_aligned()
            || rows > isize::MAX as usize / size_of::<i32>()
        {
            return Err(invalid("invalid dense LOCATE operands"));
        }
        let starts = unsafe { std::slice::from_raw_parts(self.starts, rows) };
        let nulls = if self.start_nulls.is_null() {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(self.start_nulls, rows) }
        };
        // The MEDIUMINT start crosses at its declared Int32 width
        // (#bootstrap:#130), the native column's own width.
        let mut values = ScalarLayout::<i32>::try_new(rows, 0)
            .and_then(|layout| layout.try_allocate(memory, SiteId::host(0x512b)))
            .map_err(invalid)?;
        for (dst, &start) in values.as_mut_bytes().chunks_exact_mut(4).zip(starts) {
            dst.copy_from_slice(&start.to_ne_bytes());
        }
        let validity = if nulls.iter().any(|&n| n != 0) {
            let mut bitmap = BitmapLayout::try_new(rows, 0)
                .and_then(|layout| layout.try_allocate(memory, SiteId::host(0x512c)))
                .map_err(invalid)?;
            for (i, &is_null) in nulls.iter().enumerate() {
                if is_null == 0 {
                    bitmap.as_mut_bytes()[i / 8] |= 1 << (i % 8);
                }
            }
            Some(bitmap.freeze().into())
        } else {
            None
        };
        Ok(Page::Overloads {
            strings: [unsafe { input::pack(needle, memory)? }, unsafe {
                input::pack(haystack, memory)?
            }],
            starts: Int32Array::new(values.freeze(), validity),
        })
    }
}

#[repr(C)]
struct ColumnResult {
    values: *const i64,
    validity: *const u8,
    offset: usize,
}

type Emit = unsafe extern "C" fn(*mut c_void, *const ColumnResult, usize) -> i32;

#[unsafe(no_mangle)]
extern "C" fn flash_locate_dual_bind(collation: i32) -> *mut Arc<DualBinding> {
    match catch_unwind(|| DualBinding::bind(collation)) {
        Ok(Ok(binding)) => Box::into_raw(Box::new(Arc::new(binding))),
        Ok(Err(error)) => failure::fail(error, ptr::null_mut()),
        Err(panic) => failure::panicked(&*panic, ptr::null_mut()),
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn flash_locate_dual_drop(binding: *mut Arc<DualBinding>) {
    if !binding.is_null() {
        drop(unsafe { Box::from_raw(binding) });
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn flash_locate_dual_start(
    binding: *const Arc<DualBinding>,
    memory: FlashMemory,
    tracing: bool,
) -> *mut FlashLocate {
    let formed = catch_unwind(AssertUnwindSafe(|| {
        let memory = HostMemory::new(Arc::new(memory));
        let binding =
            unsafe { binding.as_ref() }.ok_or_else(|| invalid("missing dual LOCATE binding"))?;
        make_fragment(
            Expression::Dual(DualExpression {
                binding: Arc::clone(binding),
                memory,
            }),
            &GRAPH,
            tracing,
        )
    }));
    match formed {
        Ok(Ok(fragment)) => Box::into_raw(Box::new(fragment)),
        Ok(Err(error)) => failure::fail(error, ptr::null_mut()),
        Err(panic) => failure::panicked(&*panic, ptr::null_mut()),
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn flash_locate_dual_next(
    handle: *mut FlashLocate,
    page: *const DualPage,
    caller: *mut c_void,
    emit: Emit,
    trace: *mut Trace,
) -> i32 {
    let Some(fragment) = (unsafe { handle.as_mut() }) else {
        return failure::fail("dual LOCATE next: missing fragment", 2);
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let Expression::Dual(plan) = &fragment.context.context().expression else {
            return Err(invalid("expected the dual LOCATE binding"));
        };
        let page = unsafe {
            page.as_ref()
                .map(|page| page.pack(&plan.memory))
                .transpose()?
        };
        match fragment.drive(page, unsafe { trace.as_mut() })? {
            None => Ok(1),
            Some(Positions::Dual(columns)) => {
                let rows = columns[0].len();
                let result = columns.each_ref().map(|column| {
                    let (validity, offset) = column
                        .nulls()
                        .map_or((ptr::null(), 0), |n| (n.validity().as_ptr(), n.offset()));
                    ColumnResult {
                        values: column.values().as_ptr(),
                        validity,
                        offset,
                    }
                });
                if unsafe { emit(caller, result.as_ptr(), rows) } != 0 {
                    return Err(invalid("native dual LOCATE receiver failed"));
                }
                Ok(0)
            }
            _ => Err(invalid("wrong dual LOCATE output")),
        }
    }));
    match result {
        Ok(Ok(status)) => status,
        Ok(Err(error)) => {
            fragment.finished = true;
            failure::fail(error, 2)
        }
        Err(panic) => {
            fragment.finished = true;
            failure::panicked(&*panic, 2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::failure::tests::{assert_failed, take_through_abi};

    unsafe extern "C" fn refuse(_: *mut c_void, _: *const ColumnResult, _: usize) -> i32 {
        1
    }

    #[test]
    fn every_failed_dual_locate_call_leaves_its_reason() {
        assert!(flash_locate_dual_bind(0).is_null());
        assert_failed("expected binary collation");
        let unstarted =
            unsafe { flash_locate_dual_start(ptr::null(), FlashMemory::refusing(), false) };
        assert!(unstarted.is_null());
        assert_failed("missing dual LOCATE binding");

        let binding = flash_locate_dual_bind(63);
        assert!(!binding.is_null());
        let handle = unsafe { flash_locate_dual_start(binding, FlashMemory::refusing(), false) };
        assert!(!handle.is_null());
        crate::failure::take();
        let next = || unsafe {
            flash_locate_dual_next(
                handle,
                ptr::null(),
                ptr::null_mut(),
                refuse,
                ptr::null_mut(),
            )
        };
        assert_eq!(next(), 1);
        assert_eq!(take_through_abi(), None);
        assert_eq!(next(), 2);
        assert_failed("LOCATE fragment already finished");
        unsafe {
            super::super::flash_locate_drop(handle);
            flash_locate_dual_drop(binding);
        }

        let missing = unsafe {
            flash_locate_dual_next(
                ptr::null_mut(),
                ptr::null(),
                ptr::null_mut(),
                refuse,
                ptr::null_mut(),
            )
        };
        assert_eq!(missing, 2);
        assert_failed("dual LOCATE next: missing fragment");
    }
}
