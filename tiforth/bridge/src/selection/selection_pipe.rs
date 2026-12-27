//! The native TiFlash bridge evaluates plan-bound signed comparisons in order.
use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_schema::ArrowError;
use broken_pipeline::{OpOutput, traits::arrow::Batch};
use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use tiforth_functions::scalar::{
    BatchResult, BoundFunction, CallArg, InvocationError, ResultType, ScalarFunction,
};
use tiforth_memory::HostMemory;
use tiforth_types::{BatchView, LogicalSchema, RecordBatchLayout};

struct SurvivorRun {
    batch: Batch,
    masks: (BooleanArray, Option<BooleanArray>),
    offset: usize,
}

struct Comparison {
    function: BoundFunction,
    slots: [usize; 2],
}

pub(super) struct SelectionPipe {
    first: Comparison,
    second: Option<Comparison>,
    input: RecordBatchLayout,
    memory: HostMemory,
    pending: Vec<Mutex<Option<SurvivorRun>>>,
}

impl Comparison {
    fn bind(input: LogicalSchema<'_>, slots: [usize; 2]) -> Result<Self, ArrowError> {
        let [Some(left), Some(right)] = slots.map(|slot| input.fields().get(slot)) else {
            return Err(ArrowError::SchemaError("missing signed operand".into()));
        };
        let args = [left, right].map(|field| ResultType {
            sql_type: field.sql_type,
            nullable: field.nullable,
        });
        let function = ScalarFunction::LtI64
            .bind(&args)
            .map_err(|e| ArrowError::SchemaError(format!("signed Selection: {e:?}")))?;
        Ok(Self { function, slots })
    }

    fn evaluate(
        &self,
        view: BatchView<'_>,
        memory: &HostMemory,
        observed: Option<&AtomicUsize>,
    ) -> Result<BooleanArray, ArrowError> {
        let result = self
            .function
            .invoke_batch(
                view,
                self.slots.map(CallArg::Column),
                memory,
                0,
                tiforth_types::OccurrenceSelection::all(view.len()),
                None,
            )
            .and_then(|(output, stop)| match stop {
                Some((_, error)) => Err(error.into()),
                None => Ok(output),
            })
            .map_err(|e| match e {
                InvocationError::Memory(cause) => ArrowError::MemoryError(format!("{cause:?}")),
                _ => ArrowError::ComputeError(format!("signed Selection: {e:?}")),
            })?;
        if let Some(identity) = observed {
            identity.store(std::ptr::from_ref(&self.function).addr(), Relaxed);
        }
        let BatchResult::Dense(mask) = result else {
            return Err(ArrowError::SchemaError("expected dense predicate".into()));
        };
        mask.as_any()
            .downcast_ref::<BooleanArray>()
            .cloned()
            .ok_or_else(|| ArrowError::SchemaError("expected Boolean predicate".into()))
    }
}

impl SelectionPipe {
    pub(super) fn try_new(
        input: LogicalSchema<'_>,
        first: [usize; 2],
        second: Option<[usize; 2]>,
        memory: HostMemory,
        dop: usize,
    ) -> Result<Self, ArrowError> {
        Ok(Self {
            first: Comparison::bind(input, first)?,
            second: second
                .map(|pair| Comparison::bind(input, pair))
                .transpose()?,
            input: RecordBatchLayout::new(input),
            memory,
            pending: (0..dop).map(|_| Mutex::default()).collect(),
        })
    }

    fn evaluate(
        &self,
        batch: &RecordBatch,
        observed: Option<&[AtomicUsize; 2]>,
    ) -> Result<(BooleanArray, Option<BooleanArray>), ArrowError> {
        self.input
            .with_view(batch, |view| {
                let first = self
                    .first
                    .evaluate(view, &self.memory, observed.map(|ids| &ids[0]))?;
                // Finalized operands are already typed Int64. Both comparisons
                // are total on those columns, including NULL, so only pairs of
                // TRUE results survive the physical filter.
                let second = self
                    .second
                    .as_ref()
                    .map(|compare| {
                        compare.evaluate(view, &self.memory, observed.map(|ids| &ids[1]))
                    })
                    .transpose()?;
                Ok((first, second))
            })
            .map_err(|e| ArrowError::SchemaError(e.to_string()))?
    }

    pub(super) fn emit_run<T>(
        &self,
        task: usize,
        input: Option<Batch>,
        observed: Option<&[AtomicUsize; 2]>,
        output: impl FnOnce(&Batch, Range<usize>) -> T,
    ) -> Result<OpOutput<T>, ArrowError> {
        let mut pending = self
            .pending
            .get(task)
            .ok_or_else(|| {
                ArrowError::ComputeError(format!("Selection has no state for BP task {task}"))
            })?
            .lock()
            .unwrap();
        let SurvivorRun {
            batch,
            masks,
            offset,
        } = match (input, pending.take()) {
            (Some(batch), None) => {
                let masks = self.evaluate(&batch, observed)?;
                SurvivorRun {
                    batch,
                    masks,
                    offset: 0,
                }
            }
            (None, Some(run)) => run,
            _ => {
                return Err(ArrowError::ComputeError(
                    "invalid selection continuation".into(),
                ));
            }
        };
        let (first, second) = &masks;
        let selected = |i| {
            first.is_valid(i)
                && first.value(i)
                && second
                    .as_ref()
                    .is_none_or(|mask| mask.is_valid(i) && mask.value(i))
        };
        let Some(start) = (offset..first.len()).find(|&i| selected(i)) else {
            return Ok(OpOutput::PipeSinkNeedsMore);
        };
        let end = (start + 1..first.len())
            .find(|&i| !selected(i))
            .unwrap_or(first.len());
        let page = output(&batch, start..end);
        if end == first.len() {
            Ok(OpOutput::PipeEven(page))
        } else {
            *pending = Some(SurvivorRun {
                batch,
                masks,
                offset: end + 1,
            });
            Ok(OpOutput::SourcePipeHasMore(page))
        }
    }
}
