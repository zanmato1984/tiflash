//! What a run of `bound` hands to the aggregate at its end.

use std::{convert::Infallible, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Decimal256Array, PrimitiveArray, StructArray,
    UInt64Array,
};
use arrow_buffer::i256;
use arrow_schema::{ArrowError, DataType, Field, FieldRef, Schema, SchemaRef};
use broken_pipeline::{OpOutput, SharedSinkOp, SinkOperator, TaskContext, TaskGroup};
use tiforth_memory::{HostMemory, ScalarLayout, SiteId};
use tiforth_operator::{batch_rows::materialized, expression_program::ProgramError};
use tiforth_pipeline::types::TiForthTypes;
use tiforth_types::{
    BatchPage, DecimalIntermediateLayout, IntegerStorage, IntegerWord, PageColumn, SqlKind,
    SqlType, with_integer_storage,
};

use super::{Batch, BoundCount, Error, NativeInput, ParallelFragment};
use crate::{
    arrays::pack_decimal_intermediate,
    bound::{self, Below, HostField},
    native_error::slice,
    native_type::FieldType,
};

/// Whether an aggregate can read what the members below it compute. `types` are
/// its inputs as it was bound to them, each with an entry in `below`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_takes(
    count: &BoundCount,
    types: *const FieldType,
    below: *const Below<'_>,
    width: usize,
) -> bool {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let (Ok(types), Ok(below)) = (unsafe { (slice(types, width), slice(below, width)) }) else {
            return false;
        };
        bound::fields_over(types, below)
            .is_ok_and(|page| carriers(&page, &count.schema, 0..width).is_ok())
    }))
    .unwrap_or(false)
}

/// The end of a run that builds an aggregate from the pages of its last member.
struct Build {
    input: AggregateInput,
    aggregate: SharedSinkOp<TiForthTypes>,
}

impl ParallelFragment {
    /// How the aggregate declares its inputs. A host column that only the
    /// aggregate reads is imported that way.
    pub(crate) fn host_fields(&self) -> impl ExactSizeIterator<Item = HostField> + '_ {
        let NativeInput { schema, fsp, .. } = self.input();
        (0..fsp.len()).map(|column| HostField {
            field: schema.fields()[column].clone(),
            fsp: fsp[column],
        })
    }

    /// The sink of the run on `lanes` lanes that builds the aggregate, from the
    /// columns `slots` of pages of the columns `page`.
    pub(crate) fn sink(
        &self,
        lanes: usize,
        page: &[FieldRef],
        slots: &[usize],
    ) -> Result<SharedSinkOp<TiForthTypes>, ArrowError> {
        let aggregate = self.fed_by_run(lanes)?;
        let input = self.input();
        Ok(Arc::new(Build {
            input: AggregateInput {
                columns: carriers(page, &input.schema, slots.iter().copied())?,
                schema: input.schema.clone(),
                memory: input.memory.clone(),
            },
            aggregate,
        }))
    }
}

impl SinkOperator<TiForthTypes> for Build {
    fn name(&self) -> &str {
        self.aggregate.name()
    }

    fn sink(
        &self,
        ctx: &TaskContext<TiForthTypes>,
        lane: usize,
        batch: Option<Batch>,
    ) -> Result<OpOutput<Batch>, ArrowError> {
        let batch = batch.map(|batch| self.input.of(batch)).transpose()?;
        self.aggregate.sink(ctx, lane, batch)
    }

    fn frontend(&self) -> Vec<TaskGroup<TiForthTypes>> {
        self.aggregate.frontend()
    }

    fn backend(&self) -> Option<TaskGroup<TiForthTypes>> {
        self.aggregate.backend()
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
                            "expected Boolean aggregate input column",
                        ))?;
                with_integer_storage!(*storage, T => widen_boolean::<T>(bits, memory))
            }
            Self::PackedCivil => {
                let civil = source
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or(Error::InvalidState("expected civil aggregate input column"))?;
                let packed = civil
                    .column(0)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or(Error::InvalidState("expected packed aggregate input child"))?;
                Ok(Arc::new(UInt64Array::new(
                    packed.values().clone(),
                    civil.nulls().cloned(),
                )))
            }
            Self::DecimalIntermediate { scale, layout } => {
                const DECIMAL_INPUT_SITE: SiteId = SiteId::host(0x5188);
                let nulls = source.nulls().cloned();
                let packed = if let Some(values) = source.as_any().downcast_ref::<Decimal128Array>()
                {
                    pack_decimal_intermediate(
                        values
                            .values()
                            .iter()
                            .map(|&value| Ok(i256::from_i128(value))),
                        nulls,
                        *scale,
                        *layout,
                        memory,
                        DECIMAL_INPUT_SITE,
                    )
                } else if let Some(values) = source.as_any().downcast_ref::<Decimal256Array>() {
                    pack_decimal_intermediate(
                        values.values().iter().copied().map(Ok),
                        nulls,
                        *scale,
                        *layout,
                        memory,
                        DECIMAL_INPUT_SITE,
                    )
                } else {
                    return Err(Error::InvalidState(
                        "expected fitted DECIMAL aggregate input column",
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
    const BOOLEAN_INPUT_SITE: SiteId = SiteId::host(0x5187);
    let words = (0..source.len()).map(|row| {
        Ok::<_, Infallible>(T::store(i64::from(
            source.is_valid(row) && source.value(row),
        )))
    });
    let (values, _) = ScalarLayout::<T::Native>::try_new(source.len(), 0)
        .and_then(|layout| layout.try_collect(memory, BOOLEAN_INPUT_SITE, words))
        .map_err(Error::memory)?;
    Ok(Arc::new(PrimitiveArray::<T>::new(
        values.freeze(),
        source.nulls().cloned(),
    )))
}

/// How the aggregate reads each of its inputs, the columns `slots` of a page of
/// the columns `page`.
fn carriers(
    page: &[FieldRef],
    aggregate: &Schema,
    slots: impl ExactSizeIterator<Item = usize>,
) -> Result<Box<[(usize, Carrier)]>, Error> {
    if slots.len() != aggregate.fields().len() {
        return Err(Error::InvalidInput("wrong aggregate input width"));
    }
    slots
        .zip(aggregate.fields())
        .map(|(slot, expected)| {
            page.get(slot)
                .and_then(|field| Carrier::plan(field, expected))
                .map(|carrier| (slot, carrier))
                .ok_or(Error::InvalidInput("incompatible aggregate input carrier"))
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

impl AggregateInput {
    fn of(&self, mut input: Batch) -> Result<Batch, Error> {
        // The copy of its rows would lose the error that follows them.
        if let Some(error) = input.unsettled_error() {
            return Err(error.take().into());
        }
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
                    return Err(Error::InvalidState("a page without an aggregate input"));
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
        let output = input.with_page(page).map_err(ProgramError::Layout);
        Ok(output.map_err(ArrowError::from)?)
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{FixedSizeBinaryArray, Int8Array, UInt8Array};
    use arrow_buffer::NullBuffer;
    use tiforth_memory::SystemAllocator;
    use tiforth_types::DecimalIntermediate;

    use super::*;

    #[test]
    fn boolean_input_keeps_the_visible_validity_bits() {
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
    fn civil_input_borrows_the_packed_child_of_the_visible_slice() {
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
    fn fitted_decimal_input_packs_visible_values_without_changing_scale() {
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
