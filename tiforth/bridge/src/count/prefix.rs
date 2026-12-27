//! Expression pipes and the column view feeding a scheduled aggregate.

use std::{convert::Infallible, ffi::c_void, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Decimal256Array, PrimitiveArray, StructArray,
    UInt64Array,
};
use arrow_buffer::i256;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use broken_pipeline::{OpOutput, PipeOperator, SharedPipeOp, TaskContext};
use tiforth_functions::scalar::{ConditionLevel, KernelError};
use tiforth_memory::{HostMemory, ScalarLayout, SiteId};
use tiforth_operator::{
    aggregate::AggregateError, batch_rows::materialized, expression_program::ProgramError,
};
use tiforth_types::{
    BatchPage, DecimalIntermediateLayout, IntegerStorage, IntegerWord, PageColumn, SqlKind,
    SqlType, statement::RenderedCondition, with_integer_storage,
};

use super::{Batch, BoundCount, Error, NativeInput, Types};
use crate::{
    arrays::pack_decimal_intermediate,
    bound::{self, ColumnSource, Composition, HostField},
    native_error::slice,
};

#[repr(C)]
#[derive(Clone, Copy)]
struct Observer {
    state: *mut c_void,
    report: unsafe extern "C" fn(*mut c_void, bool, u16, *const u8, *const u8, usize) -> i32,
    /// Receives what each call of an expression's pipe did on a lane.
    pipe: unsafe extern "C" fn(*mut c_void, usize, bound::PipeCall),
}

// The host owns these callbacks through execution of every task and provides
// an origin that accepts simultaneous reports from multiple lanes.
unsafe impl Send for Observer {}
unsafe impl Sync for Observer {}

impl Observer {
    fn called(self, lane: usize, call: bound::PipeCall) {
        unsafe { (self.pipe)(self.state, lane, call) }
    }

    fn report(
        self,
        level: ConditionLevel,
        condition: RenderedCondition<'_>,
    ) -> Result<(), KernelError> {
        let message = bound::display(condition)?;
        self.send(
            level == ConditionLevel::Warning,
            condition.template.mysql_code,
            condition.template.sqlstate,
            &message,
        )
    }

    fn send(
        self,
        warning: bool,
        code: u16,
        sqlstate: [u8; 5],
        text: &[u8],
    ) -> Result<(), KernelError> {
        let status = unsafe {
            (self.report)(
                self.state,
                warning,
                code,
                sqlstate.as_ptr(),
                text.as_ptr(),
                text.len(),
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
    /// The columns of the host's pages, which the expressions or the
    /// aggregate read.
    input_width: usize,
    /// The column of the last expression's page for each aggregate input.
    slots: *const usize,
    width: usize,
    observer: Observer,
}

/// Check the input carriers before the planner replaces the native edge.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_prefix_matches(
    count: &BoundCount,
    pipes: *const bound::FragmentPipe,
    pipe_count: usize,
    input_width: usize,
    slots: *const usize,
    width: usize,
) -> bool {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let Ok(slots) = (unsafe { slice(slots, width) }) else {
            return false;
        };
        let Ok(pipes) = (unsafe { slice(pipes, pipe_count) }) else {
            return false;
        };
        let Ok(mut prefix) = (unsafe { bound::prefix(pipes, input_width) }) else {
            return false;
        };
        prefix_columns(&mut prefix.composition, &count.schema, &count.fsp, slots).is_ok()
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
        let transport = |failure: bound::Failure| Error::Transport(failure.to_string());
        let mut prefix = unsafe { bound::prefix(pipes, self.input_width) }.map_err(transport)?;
        let columns = prefix_columns(&mut prefix.composition, &input.schema, &input.fsp, slots)?;
        let (schema, fsp) = prefix.composition.import().map_err(transport)?;
        let observer = self.observer;
        let pipes = bound::input_prefix::<Types>(
            &prefix,
            input.memory.clone(),
            lanes,
            move |level, condition| observer.report(level, condition),
            move |lane, call| observer.called(lane, call),
        )
        .map_err(transport)?;
        let mut pipes: Vec<SharedPipeOp<Types>> = pipes
            .into_iter()
            .map(|inner| Arc::new(Reported { inner, observer }) as _)
            .collect();
        pipes.push(Arc::new(AggregateInput {
            schema: std::mem::replace(&mut input.schema, schema),
            columns,
            memory: input.memory.clone(),
        }));
        input.fsp = fsp.into();
        Ok(pipes)
    }
}

/// An expression pipe before the aggregate. It gives the host the text of an
/// error without a MySQL code, as a separate expression stage does.
struct Reported {
    inner: SharedPipeOp<Types>,
    observer: Observer,
}

impl PipeOperator<Types> for Reported {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn pipe(
        &self,
        ctx: &TaskContext<Types>,
        lane: usize,
        input: Option<Batch>,
    ) -> Result<OpOutput<Batch>, Error> {
        self.inner.pipe(ctx, lane, input).inspect_err(|error| {
            if let Error::Operator(AggregateError::Arrow(error)) = error
                && let Some(text) = bound::client_text(error)
            {
                // The run fails either way; the host raises the first error it
                // was given.
                let _ = self
                    .observer
                    .send(false, bound::UNCODED, *b"HY000", text.as_bytes());
            }
        })
    }
}

/// Normalize the few expression carriers the native aggregate used to read
/// through a host column of another layout. Layouts that already agree keep
/// the original owner.
enum Carrier {
    Shared,
    BooleanAsInteger(IntegerStorage),
    PackedCivil,
    DecimalIntermediate {
        scale: u8,
        layout: DecimalIntermediateLayout,
    },
}

impl Carrier {
    fn plan(output: &Field, expected: &Field) -> Option<Self> {
        if let Ok(Some((layout, ty))) = DecimalIntermediateLayout::from_arrow_field(expected)
            && let SqlKind::Decimal { scale, .. } = ty.kind
        {
            let fitted = ty.arrow_field(output.name(), output.is_nullable()).ok()?;
            if *output == fitted {
                return Some(Self::DecimalIntermediate { scale, layout });
            }
        }
        if output.metadata() != expected.metadata() {
            return None;
        }
        if output.data_type() == expected.data_type() {
            return Some(Self::Shared);
        }
        if output.data_type() == &DataType::Boolean {
            return IntegerStorage::from_data_type(expected.data_type())
                .map(Self::BooleanAsInteger);
        }
        if expected.data_type() == &DataType::UInt64
            && SqlType::new(SqlKind::Date)
                .and_then(SqlType::arrow_data_type)
                .is_ok_and(|civil| &civil == output.data_type())
        {
            return Some(Self::PackedCivil);
        }
        None
    }

    fn column(&self, source: &ArrayRef, memory: &HostMemory) -> Result<ArrayRef, Error> {
        match self {
            Self::Shared => Ok(source.clone()),
            Self::BooleanAsInteger(storage) => {
                let bits =
                    source
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .ok_or(Error::InvalidState(
                            "expected Boolean aggregate prefix column",
                        ))?;
                with_integer_storage!(*storage, T => widen_boolean::<T>(bits, memory))
            }
            Self::PackedCivil => {
                let civil =
                    source
                        .as_any()
                        .downcast_ref::<StructArray>()
                        .ok_or(Error::InvalidState(
                            "expected civil aggregate prefix column",
                        ))?;
                let packed = civil
                    .column(0)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or(Error::InvalidState(
                        "expected packed aggregate prefix child",
                    ))?;
                Ok(Arc::new(UInt64Array::new(
                    packed.values().clone(),
                    civil.nulls().cloned(),
                )))
            }
            Self::DecimalIntermediate { scale, layout } => {
                const DECIMAL_PREFIX_SITE: SiteId = SiteId::host(0x5188);
                let nulls = source.nulls().cloned();
                let packed = if let Some(values) = source.as_any().downcast_ref::<Decimal128Array>()
                {
                    pack_decimal_intermediate(
                        values.values().iter().copied().map(i256::from_i128),
                        nulls,
                        *scale,
                        *layout,
                        memory,
                        DECIMAL_PREFIX_SITE,
                    )
                } else if let Some(values) = source.as_any().downcast_ref::<Decimal256Array>() {
                    pack_decimal_intermediate(
                        values.values().iter().copied(),
                        nulls,
                        *scale,
                        *layout,
                        memory,
                        DECIMAL_PREFIX_SITE,
                    )
                } else {
                    return Err(Error::InvalidState(
                        "expected fitted DECIMAL aggregate prefix column",
                    ));
                }?;
                Ok(Arc::new(packed))
            }
        }
    }
}

/// The native Boolean export expands bits to integer zero or one. Do the
/// same without a native column, preserving both the bitmap and its offset.
fn widen_boolean<T: IntegerWord>(
    source: &BooleanArray,
    memory: &HostMemory,
) -> Result<ArrayRef, Error> {
    const BOOLEAN_PREFIX_SITE: SiteId = SiteId::host(0x5187);
    let words = (0..source.len()).map(|row| {
        Ok::<_, Infallible>(T::store(i64::from(
            source.is_valid(row) && source.value(row),
        )))
    });
    let (values, _) = ScalarLayout::<T::Native>::try_new(source.len(), 0)
        .and_then(|layout| layout.try_collect(memory, BOOLEAN_PREFIX_SITE, words))
        .map_err(Error::memory)?;
    Ok(Arc::new(PrimitiveArray::<T>::new(
        values.freeze(),
        source.nulls().cloned(),
    )))
}

/// How each aggregate input is read from the expressions' last page. A host
/// column that only the aggregate reads is imported as the aggregate declares
/// it, as without the expressions.
fn prefix_columns(
    composition: &mut Composition<'_>,
    aggregate: &Schema,
    fsp: &[u8],
    slots: &[usize],
) -> Result<Box<[(usize, Carrier)]>, Error> {
    if slots.len() != aggregate.fields().len() || slots.len() != fsp.len() {
        return Err(Error::InvalidInput("wrong aggregate prefix width"));
    }
    let incompatible = || Error::InvalidInput("incompatible aggregate prefix carrier");
    slots
        .iter()
        .zip(aggregate.fields().iter().zip(fsp))
        .map(|(&slot, (expected, &fsp))| {
            let placed = composition.page.get(slot).ok_or_else(incompatible)?;
            let carrier = match placed.source {
                ColumnSource::Host(host) => match &composition.hosts[host] {
                    Some(read) => Carrier::plan(&read.field, expected),
                    None => {
                        composition.hosts[host] = Some(HostField {
                            field: expected.clone(),
                            fsp,
                        });
                        Some(Carrier::Shared)
                    }
                },
                ColumnSource::Result(plan, index) => {
                    let results = plan.result_schema().map_err(|_| incompatible())?;
                    Carrier::plan(results.field(index), expected)
                }
                ColumnSource::Added { .. } => None,
            };
            carrier
                .map(|carrier| (slot, carrier))
                .ok_or_else(incompatible)
        })
        .collect()
}

/// Alias and order the already computed columns to the dense argument
/// slots. This keeps the selected row positions and compatible owners.
struct AggregateInput {
    schema: SchemaRef,
    columns: Box<[(usize, Carrier)]>,
    memory: HostMemory,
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
        let mut input = input.ok_or(Error::InvalidState("missing aggregate prefix page"))?;
        // Convert only the rows the aggregate reads.
        if self
            .columns
            .iter()
            .any(|(_, carrier)| !matches!(carrier, Carrier::Shared))
        {
            input = materialized(input, &self.memory)?;
        }
        let page = input.page();
        let columns = self
            .columns
            .iter()
            .map(|(slot, carrier)| {
                if *slot >= page.num_columns() {
                    return Err(Error::InvalidState("aggregate prefix omitted a column"));
                }
                let source = page.column(*slot);
                let column = carrier.column(source.into_array(), &self.memory)?;
                Ok(if source.is_constant() {
                    PageColumn::Constant(column)
                } else {
                    PageColumn::Dense(column)
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let page = BatchPage::with_source_validity(&self.schema, columns, page.num_rows())?;
        let output = input.with_page(page).map_err(ProgramError::Layout)?;
        Ok(OpOutput::PipeEven(output))
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{FixedSizeBinaryArray, Int8Array, UInt8Array};
    use arrow_buffer::NullBuffer;
    use tiforth_memory::SystemAllocator;
    use tiforth_types::DecimalIntermediate;

    use super::*;

    /// The aggregate's own declaration imports a host column that no
    /// expression reads; one that is read keeps the expression's.
    #[test]
    fn a_column_only_the_aggregate_reads_is_imported_as_it_declares_it() {
        let read = Arc::new(Field::new("0", DataType::Int64, true));
        let expected = Arc::new(Field::new("sum", DataType::UInt64, false));
        let page = vec![ColumnSource::Host(0).into(), ColumnSource::Host(1).into()];
        let compose = || Composition {
            hosts: vec![
                Some(HostField {
                    field: read.clone(),
                    fsp: 0,
                }),
                None,
            ],
            page: page.clone(),
        };
        let aggregate = Schema::new(vec![expected.clone(), read.clone()]);
        let mut composition = compose();
        let columns = prefix_columns(&mut composition, &aggregate, &[3, 0], &[1, 0]).unwrap();
        assert!(matches!(
            &columns[..],
            [(1, Carrier::Shared), (0, Carrier::Shared)]
        ));
        let (schema, fsp) = composition.import().ok().unwrap();
        assert_eq!(schema.fields()[..], [read.clone(), expected]);
        assert_eq!(fsp, [0, 3]);
        // The expression reads it with another layout.
        assert!(prefix_columns(&mut compose(), &aggregate, &[3, 0], &[0, 1]).is_err());
        assert!(prefix_columns(&mut compose(), &aggregate, &[3, 0], &[1, 2]).is_err());
    }

    #[test]
    fn boolean_prefix_keeps_the_visible_validity_bits() {
        let source: ArrayRef = Arc::new(BooleanArray::from(vec![
            Some(false),
            Some(true),
            None,
            Some(false),
            Some(true),
        ]));
        let source = source.slice(1, 3);
        let input = Field::new("boolean", DataType::Boolean, true);
        let output = Field::new("argument", DataType::Int8, true);
        let memory = HostMemory::new(Arc::new(SystemAllocator));
        let result = Carrier::plan(&input, &output)
            .unwrap()
            .column(&source, &memory)
            .unwrap();
        let result = result.as_any().downcast_ref::<Int8Array>().unwrap();
        assert_eq!(result.iter().collect::<Vec<_>>(), [Some(1), None, Some(0)]);
    }

    #[test]
    fn civil_prefix_borrows_the_packed_child_of_the_visible_slice() {
        let date = SqlType::new(SqlKind::Date).unwrap();
        let input = date.arrow_field("date", true).unwrap();
        let DataType::Struct(fields) = input.data_type() else {
            panic!("civil Arrow layout must be a struct");
        };
        let source: ArrayRef = Arc::new(
            StructArray::try_new(
                fields.clone(),
                vec![
                    Arc::new(UInt64Array::from(vec![10, 20, 30, 40])),
                    Arc::new(UInt8Array::from(vec![0; 4])),
                ],
                Some(NullBuffer::from(vec![true, true, false, true])),
            )
            .unwrap(),
        );
        let source = source.slice(1, 3);
        let civil = source.as_any().downcast_ref::<StructArray>().unwrap();
        let values = civil
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let output = Field::new("packed_key", DataType::UInt64, true);
        let memory = HostMemory::new(Arc::new(SystemAllocator));
        let packed = Carrier::plan(&input, &output)
            .unwrap()
            .column(&source, &memory)
            .unwrap();
        let packed = packed.as_any().downcast_ref::<UInt64Array>().unwrap();
        assert_eq!(packed.values().as_ptr(), values.values().as_ptr());
        assert_eq!(
            packed.iter().collect::<Vec<_>>(),
            [Some(20), None, Some(40)]
        );
    }

    #[test]
    fn fitted_decimal_prefix_packs_visible_values_without_changing_scale() {
        let wide = i256::from_i128(i128::MAX) * i256::from_i128(10);
        let cases: [(u8, ArrayRef, i256); 2] = [
            (
                10,
                Arc::new(
                    Decimal128Array::from(vec![Some(10), Some(-123), None])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
                i256::from_i128(-123),
            ),
            (
                50,
                Arc::new(
                    Decimal256Array::from(vec![Some(i256::ONE), Some(wide), None])
                        .with_precision_and_scale(50, 2)
                        .unwrap(),
                ),
                wide,
            ),
        ];
        let memory = HostMemory::new(Arc::new(SystemAllocator));
        let layout = DecimalIntermediateLayout::Words;
        for (precision, array, coefficient) in cases {
            let ty = SqlType::new(SqlKind::Decimal {
                precision,
                scale: 2,
            })
            .unwrap();
            let input = ty.arrow_field("projection", true).unwrap();
            let output = layout.arrow_field("sum_argument", true, ty).unwrap();
            let words = Carrier::plan(&input, &output)
                .unwrap()
                .column(&array.slice(1, 2), &memory)
                .unwrap();
            let words = words
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap();
            let value = DecimalIntermediate::decode(words.value(0), layout).unwrap();
            assert_eq!(value.coefficient().unwrap(), coefficient);
            assert_eq!(value.words().unwrap().3, 2);
            assert_eq!(words.len(), 2);
            assert!(words.is_null(1));

            let different_scale = SqlType::new(SqlKind::Decimal {
                precision,
                scale: 3,
            })
            .unwrap();
            let other = layout
                .arrow_field("different", true, different_scale)
                .unwrap();
            assert!(Carrier::plan(&input, &other).is_none());
        }
    }
}
