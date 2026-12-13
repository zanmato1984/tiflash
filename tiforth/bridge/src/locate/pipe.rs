//! The native fragment transports scalar columns as one Arrow slot plus logical length.
//! Its normal pipe evaluates the bound TiForth expression on that very view.
use super::{Ctx, Out, Query, invalid};
use arrow_array::{Array, ArrayRef, BinaryArray, Int64Array};
use arrow_schema::ArrowError;
use broken_pipeline::{OpOutput, PipeOperator, PipelineTypes};
use bytes::Bytes;
use tiforth_functions::scalar::{BatchResult, BoundFunction, CallArg, Scalar};
use tiforth_memory::HostMemory;
use tiforth_types::{BatchView, ColumnArg, LogicalField, LogicalSchema, RowDomain, Selection};

pub struct LocateTypes;
impl PipelineTypes for LocateTypes {
    type Batch = Page;
    type Error = ArrowError;
    type Context = Query;

    /// As BP's `ArrowTypes`: a protocol violation fails the query.
    fn protocol_error(message: &str) -> Option<ArrowError> {
        Some(ArrowError::InvalidArgumentError(format!(
            "operator protocol violation: {message}"
        )))
    }
}

pub enum Positions {
    Dense(ArrayRef),
    Constant { value: Option<i64>, rows: usize },
    Dual([Int64Array; 2]),
}

pub enum Page {
    Haystack {
        array: BinaryArray,
        rows: usize,
        constant: bool,
    },
    Overloads {
        strings: [BinaryArray; 2],
        starts: Int64Array,
    },
    Positions(Positions),
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct Dispatch {
    pub logical_rows: usize,
    pub physical_rows: usize,
    pub scalar: bool,
    pub physical_nulls: usize,
    pub payload_bytes: usize,
    pub first_slot: usize,
    pub last_slot: usize,
}

pub struct LocateExpression {
    bound: BoundFunction,
    needle: Bytes,
    fields: [LogicalField<'static>; 1],
    pub memory: HostMemory,
}

impl LocateExpression {
    pub fn new(
        bound: BoundFunction,
        needle: Bytes,
        fields: [LogicalField<'static>; 1],
        memory: HostMemory,
    ) -> Self {
        Self {
            bound,
            needle,
            fields,
            memory,
        }
    }

    fn evaluate(
        &self,
        input: Option<Page>,
        observe: impl FnOnce(BatchView<'_>) -> Result<(), ArrowError>,
    ) -> Out {
        let Some(Page::Haystack {
            array,
            rows,
            constant,
        }) = input
        else {
            return Err(invalid("LOCATE pipe needs a haystack page"));
        };
        let schema =
            LogicalSchema::new(&self.fields, [0; 32]).map_err(|e| invalid(format!("{e:?}")))?;
        let columns = [if constant {
            ColumnArg::Scalar(&array)
        } else {
            ColumnArg::Dense(&array)
        }];
        let domain = RowDomain::new(0, 0, 0, 0, rows, Selection::All)
            .map_err(|e| invalid(format!("{e:?}")))?;
        let view =
            BatchView::new(schema, &columns, domain).map_err(|e| invalid(format!("{e:?}")))?;
        observe(view)?;
        let result = self
            .bound
            .invoke_batch(
                view,
                [CallArg::SharedBytes(&self.needle), CallArg::Column(0)],
                &self.memory,
                0,
                tiforth_types::OccurrenceSelection::all(view.len()),
                None,
            )
            .and_then(|(output, stop)| match stop {
                Some((_, error)) => Err(error.into()),
                None => Ok(output),
            })
            .map_err(|e| invalid(format!("{e:?}")))?;
        let positions = match result {
            BatchResult::Scalar {
                value: Scalar::I64(value),
                len,
            } if constant && len == rows => Positions::Constant { value, rows },
            BatchResult::Dense(array) if !constant && array.len() == rows => {
                Positions::Dense(array)
            }
            _ => {
                return Err(invalid(
                    "bound LOCATE returned the wrong scalar/dense shape",
                ));
            }
        };
        Ok(OpOutput::PipeEven(Page::Positions(positions)))
    }
}

pub struct BoundPipe;
impl PipeOperator<LocateTypes> for BoundPipe {
    fn name(&self) -> &str {
        "TiForth bound LOCATE expression"
    }
    fn pipe(&self, ctx: &Ctx, _: usize, input: Option<Page>) -> Out {
        ctx.context().literal()?.evaluate(input, |_| Ok(()))
    }
}

/// Only untimed queries install a probe. Inspect the typed argument of the actual
/// BatchView passed to the bound call, including its active-to-physical mapping.
pub struct ObservedPipe;
impl PipeOperator<LocateTypes> for ObservedPipe {
    fn name(&self) -> &str {
        BoundPipe.name()
    }
    fn pipe(&self, ctx: &Ctx, _: usize, input: Option<Page>) -> Out {
        let query = ctx.context();
        let mut dispatch = Dispatch::default();
        let result = query.literal()?.evaluate(input, |view| {
            let arg = view
                .function_arg::<BinaryArray>(0)
                .map_err(|e| invalid(format!("{e:?}")))?;
            let slot = |i| arg.value_index(i).map_err(|e| invalid(format!("{e:?}")));
            dispatch = Dispatch {
                logical_rows: view.len(),
                physical_rows: arg.array().len(),
                scalar: arg.is_scalar(),
                physical_nulls: arg.array().null_count(),
                payload_bytes: arg.array().value_data().len(),
                first_slot: slot(0)?,
                last_slot: slot(view.len() - 1)?,
            };
            Ok(())
        })?;
        let mut ends = query.transfer.lock().unwrap();
        ends.trace.pipe_calls += 1;
        ends.trace.dispatch = dispatch;
        Ok(result)
    }
}
