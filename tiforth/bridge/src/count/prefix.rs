//! Expression pipes and the column view feeding a scheduled aggregate.

use std::{ffi::c_void, sync::Arc};

use arrow_schema::SchemaRef;
use broken_pipeline::{OpOutput, PipeOperator, SharedPipeOp, TaskContext};
use tiforth_functions::scalar::{ConditionLevel, KernelError};
use tiforth_operator::expression_program::ProgramError;
use tiforth_types::{record_batch_with_source_validity, statement::ReportedCondition};

use super::{Batch, BoundCount, Error, NativeInput, Types};
use crate::{bound, native_error::slice};

#[repr(C)]
#[derive(Clone, Copy)]
struct Diagnostics {
    state: *mut c_void,
    report: unsafe extern "C" fn(*mut c_void, bool, u16, *const u8, *const u8, usize) -> i32,
}

// The host owns this callback through execution of every task and provides
// an origin that accepts simultaneous reports from multiple lanes.
unsafe impl Send for Diagnostics {}
unsafe impl Sync for Diagnostics {}

impl Diagnostics {
    fn report(
        self,
        level: ConditionLevel,
        condition: ReportedCondition<'_>,
    ) -> Result<(), KernelError> {
        let message = bound::display(condition)?;
        let status = unsafe {
            (self.report)(
                self.state,
                level == ConditionLevel::Warning,
                condition.template.mysql_code,
                condition.template.sqlstate.as_ptr(),
                message.as_ptr(),
                message.len(),
            )
        };
        if status == 0 {
            Ok(())
        } else {
            Err(KernelError::DiagnosticSink)
        }
    }
}

/// The physical planner keeps these expressions and positions alive until
/// the bridge has compiled the aggregate's input channel.
#[repr(C)]
pub struct NativeCountPrefix {
    pipes: *const bound::FragmentPipe,
    pipe_count: usize,
    slots: *const usize,
    width: usize,
    diagnostics: Diagnostics,
}

/// Check the input carriers before the planner replaces the native edge.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_prefix_matches(
    count: &BoundCount,
    output: &bound::FragmentPipe,
    slots: *const usize,
    width: usize,
) -> bool {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let Ok(slots) = (unsafe { slice(slots, width) }) else {
            return false;
        };
        let Ok(output) = (unsafe { bound::prefix_output_schema(output) }) else {
            return false;
        };
        width == count.schema.fields().len()
            && slots
                .iter()
                .zip(count.schema.fields())
                .all(|(&slot, expected)| {
                    output.fields().get(slot).is_some_and(|field| {
                        field.data_type() == expected.data_type()
                            && field.metadata() == expected.metadata()
                    })
                })
    }))
    .unwrap_or(false)
}

impl NativeCountPrefix {
    pub(super) unsafe fn compile(
        &self,
        input: &mut NativeInput,
        lanes: usize,
    ) -> Result<Vec<SharedPipeOp<Types>>, Error> {
        let pipes = unsafe { slice(self.pipes, self.pipe_count)? };
        let slots = unsafe { slice(self.slots, self.width)? };
        if slots.len() != input.schema.fields().len() {
            return Err(Error::InvalidInput("wrong aggregate prefix width"));
        }
        let diagnostics = self.diagnostics;
        let mut prefix = unsafe {
            bound::input_prefix::<Types>(
                pipes,
                input.memory.clone(),
                lanes,
                move |level, condition| diagnostics.report(level, condition),
            )
        }
        .map_err(|failure| Error::Transport(failure.to_string()))?;
        prefix.pipes.push(Arc::new(AggregateInput {
            schema: std::mem::replace(&mut input.schema, prefix.schema),
            slots: slots.into(),
        }));
        input.fsp = prefix.fsp;
        Ok(prefix.pipes)
    }
}

/// Alias and order the already computed columns to the dense argument
/// slots. This keeps both their array owners and the selected row positions.
struct AggregateInput {
    schema: SchemaRef,
    slots: Box<[usize]>,
}

impl PipeOperator<Types> for AggregateInput {
    fn name(&self) -> &str {
        "TiFlash aggregate input columns"
    }

    fn pipe(
        &self,
        _: &TaskContext<Types>,
        _: usize,
        input: Option<Batch>,
    ) -> Result<OpOutput<Batch>, Error> {
        let input = input.ok_or(Error::InvalidState("missing aggregate prefix page"))?;
        let page = input.page();
        let columns = self
            .slots
            .iter()
            .map(|&slot| {
                page.columns()
                    .get(slot)
                    .cloned()
                    .ok_or(Error::InvalidState("aggregate prefix omitted a column"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let page = record_batch_with_source_validity(&self.schema, columns, page.num_rows())?;
        let output = input
            .with_page(Arc::new(page))
            .map_err(ProgramError::Layout)?;
        Ok(OpOutput::PipeEven(output))
    }
}
