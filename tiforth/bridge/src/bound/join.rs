//! A TiFlash join as TiForth's HashJoin takes it.
//!
//! A place counts the columns of the left page and then those of the right one.
//! A key and a filter count within the page of their own input.
use super::{Failure, plan::Plan, slice};
use crate::native_type::collation;
use arrow_schema::SchemaRef;
use std::collections::HashMap;
use tiforth_operator::hash_join::{
    BuildSide, HashJoinPlan, InputColumn, JoinConditions, JoinKey, JoinMode, JoinPredicate,
    KeyEquality, OutputColumn, PairCondition,
};
use tiforth_types::{ByteSemantics, RecordBatchLayout, SqlKind, SqlType};

/// `BoundFlashJoinKey`
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Key {
    left: usize,
    right: usize,
    equality: u32,
    /// Of the comparison of two strings. The columns may be declared with
    /// others.
    collate: i32,
}

/// `BoundFlashJoin`
#[repr(C)]
pub struct NativeJoin {
    mode: u32,
    build_left: bool,
    keys: *const Key,
    key_count: usize,
    /// The Boolean column of an input with what the conditions on that input
    /// alone gave, or `NO_COLUMN`.
    left_filter: usize,
    right_filter: usize,
    /// The conditions on a pair as a Filter, null without one, and the place
    /// of each column it reads.
    conditions: *const Plan,
    condition_places: *const usize,
    condition_place_count: usize,
    /// How many of the conditions, from the first one, are the `=` of an IN.
    in_equalities: usize,
    /// The places of the columns the join returns, `NO_COLUMN` for the mark.
    output: *const usize,
    output_count: usize,
}

const NO_COLUMN: usize = usize::MAX;

/// `BoundFlashJoinMode`
const MODES: [JoinMode; 10] = [
    JoinMode::Inner,
    JoinMode::ProbeOuter,
    JoinMode::BuildOuter,
    JoinMode::FullOuter,
    JoinMode::Semi,
    JoinMode::Anti,
    JoinMode::Mark,
    JoinMode::AntiMark,
    JoinMode::BuildSemi,
    JoinMode::BuildAnti,
];

/// `BoundFlashKeyEquality`
const EQUALITIES: [KeyEquality; 3] = [KeyEquality::Equal, KeyEquality::NullSafe, KeyEquality::In];

fn numbered<T: Copy>(values: &[T], number: u32) -> Result<T, Failure> {
    (values.get(number as usize).copied())
        .ok_or_else(|| Failure::protocol("unknown kind of a TiFlash join"))
}

/// The pages of one input.
pub(super) struct JoinInput {
    pub schema: SchemaRef,
    /// Their SQL types and layouts.
    pub declared: RecordBatchLayout,
}

impl JoinInput {
    /// The type under which `column` is compared: strings compare under the
    /// collation of the comparison, not under their own.
    fn compared(&self, column: usize, collation: ByteSemantics) -> Result<SqlType, Failure> {
        let declared = self.declared.schema().map_err(Failure::transport)?;
        let field = (declared.fields().get(column))
            .ok_or_else(|| Failure::protocol("a TiFlash join key is outside its page"))?;
        Ok(match field.sql_type.kind {
            SqlKind::Binary(_) => SqlType {
                kind: SqlKind::Binary(collation),
            },
            _ => field.sql_type,
        })
    }
}

impl Key {
    fn bind(&self, [left, right]: [&JoinInput; 2]) -> Result<JoinKey, Failure> {
        let semantics = collation(self.collate)?;
        let types = [
            left.compared(self.left, semantics)?,
            right.compared(self.right, semantics)?,
        ];
        Ok(JoinKey {
            left: self.left,
            right: self.right,
            equality: numbered(&EQUALITIES, self.equality)?,
            collation: matches!(types[0].kind, SqlKind::Binary(_)).then_some(semantics),
            types: Some(types),
        })
    }
}

impl NativeJoin {
    /// The core's plan of this join over pages of the left and right input.
    pub(super) unsafe fn plan(&self, inputs: [JoinInput; 2]) -> Result<HashJoinPlan, Failure> {
        let left_width = inputs[0].schema.fields().len();
        let column = |place: usize| match place.checked_sub(left_width) {
            None => InputColumn::left(place),
            Some(slot) => InputColumn::right(slot),
        };
        let keys = unsafe { slice(self.keys, self.key_count) }?;
        let keys = (keys.iter())
            .map(|key| key.bind(inputs.each_ref()))
            .collect::<Result<_, _>>()?;
        let mut pairs = Vec::new();
        if let Some(plan) = unsafe { self.conditions.as_ref() } {
            let places = unsafe { slice(self.condition_places, self.condition_place_count) }?;
            let columns: Box<[_]> = places.iter().map(|&place| column(place)).collect();
            let input = plan.prepared.input().schema().map_err(Failure::transport)?;
            for (at, (_, root)) in plan.outputs.iter().enumerate() {
                let predicate = JoinPredicate::from_bound(columns.clone(), input, root.clone())
                    .map_err(Failure::transport)?;
                pairs.push(if at < self.in_equalities {
                    PairCondition::in_equality(predicate)
                } else {
                    PairCondition::filter(predicate)
                });
            }
        }
        let output = unsafe { slice(self.output, self.output_count) }?;
        let output = output.iter().enumerate().map(|(at, &place)| {
            let column = match place {
                NO_COLUMN => OutputColumn::Match,
                place => OutputColumn::Input(column(place)),
            };
            (column, at.to_string())
        });
        let filter = |column| (column != NO_COLUMN).then_some(column);
        let build_side = if self.build_left {
            BuildSide::Left
        } else {
            BuildSide::Right
        };
        let [left, right] = inputs;
        let conditions = JoinConditions {
            left_filter: filter(self.left_filter),
            right_filter: filter(self.right_filter),
            pairs,
            declared_inputs: [left.declared, right.declared],
        };
        HashJoinPlan::try_new(
            numbered(&MODES, self.mode)?,
            build_side,
            [left.schema, right.schema],
            keys,
            conditions,
            output,
            HashMap::new(),
        )
        .map_err(Failure::transport)
    }
}

#[cfg(test)]
mod tests {
    use super::super::plan::tests::{bigint, conditions};
    use super::*;
    use crate::native_type::FieldType;
    use arrow_schema::{Field, Schema};
    use std::mem::{offset_of, size_of};
    use std::sync::Arc;
    use tiforth_host_binding::ScalarSig;
    use tiforth_operator::hash_join::NullCondition;
    use tiforth_types::{LogicalField, LogicalSchema};

    const NOT_NULL: i32 = 1;
    const UNSIGNED: i32 = 32;
    const BINARY: i32 = 63;
    const UTF8MB4_GENERAL_CI: i32 = -45;
    const UTF8MB4_BIN: i32 = -46;

    fn text(collate: i32) -> FieldType {
        FieldType {
            tp: 15,
            collate,
            ..bigint(0)
        }
    }

    /// A page of `columns` and, with `filter`, the outcome of a condition.
    fn input(columns: &[FieldType], filter: bool) -> JoinInput {
        let columns = columns.iter().map(|ty| ty.logical().unwrap());
        let columns = columns.map(|ty| (ty.sql_type, ty.nullable));
        let boolean = SqlType::new(SqlKind::Boolean).unwrap();
        let fields: Vec<_> = (columns.chain(filter.then_some((boolean, true))))
            .enumerate()
            .map(|(id, (sql_type, nullable))| LogicalField {
                id: id as u64,
                name: "",
                sql_type,
                nullable,
            })
            .collect();
        let arrow = |field: &LogicalField<'_>| -> Field {
            field.sql_type.arrow_field("", field.nullable).unwrap()
        };
        JoinInput {
            schema: Arc::new(Schema::new(fields.iter().map(arrow).collect::<Vec<_>>())),
            declared: RecordBatchLayout::new(LogicalSchema::new(&fields).unwrap()),
        }
    }

    fn equal(left: usize, right: usize) -> Key {
        Key {
            left,
            right,
            equality: 0,
            collate: BINARY,
        }
    }

    /// An inner join that builds its right input and has no conditions.
    fn join(keys: &[Key], output: &[usize]) -> NativeJoin {
        NativeJoin {
            mode: 0,
            build_left: false,
            keys: keys.as_ptr(),
            key_count: keys.len(),
            left_filter: NO_COLUMN,
            right_filter: NO_COLUMN,
            conditions: std::ptr::null(),
            condition_places: std::ptr::null(),
            condition_place_count: 0,
            in_equalities: 0,
            output: output.as_ptr(),
            output_count: output.len(),
        }
    }

    // BoundBridge.h checks the same sizes when compiling the C++ adapter.
    #[test]
    fn bound_flash_join_layout() {
        assert_eq!(size_of::<Key>(), 24);
        assert_eq!(offset_of!(Key, equality), 16);
        assert_eq!(size_of::<NativeJoin>(), 88);
        assert_eq!(offset_of!(NativeJoin, keys), 8);
        assert_eq!(offset_of!(NativeJoin, output), 72);
    }

    #[test]
    fn every_mode_builds_either_input_and_returns_its_columns() {
        use JoinMode::*;
        let columns = [bigint(NOT_NULL), bigint(NOT_NULL)];
        let inputs = || [input(&columns, false), input(&columns[..1], false)];
        let keys = [equal(1, 0)];
        // The number of BoundFlashJoinMode, and whether the columns of the
        // probed and of the built input can be NULL, if it returns them.
        let modes = [
            (Inner, Some(false), Some(false)),
            (ProbeOuter, Some(false), Some(true)),
            (BuildOuter, Some(true), Some(false)),
            (FullOuter, Some(true), Some(true)),
            (Semi, Some(false), None),
            (Anti, Some(false), None),
            (Mark, Some(false), None),
            (AntiMark, Some(false), None),
            (BuildSemi, None, Some(false)),
            (BuildAnti, None, Some(false)),
        ];
        for (number, (mode, probed, built)) in modes.into_iter().enumerate() {
            for build_left in [false, true] {
                let [left, right] = if build_left {
                    [built, probed]
                } else {
                    [probed, built]
                };
                let left = left.map(|null| (0, OutputColumn::Input(InputColumn::left(0)), null));
                let right = right.map(|null| (2, OutputColumn::Input(InputColumn::right(0)), null));
                let mark = matches!(mode, Mark | AntiMark).then_some((
                    NO_COLUMN,
                    OutputColumn::Match,
                    false,
                ));
                let returned: Vec<_> = [right, left, mark].into_iter().flatten().collect();
                let places: Vec<_> = returned.iter().map(|column| column.0).collect();
                let native = NativeJoin {
                    mode: number as u32,
                    build_left,
                    ..join(&keys, &places)
                };
                let plan = unsafe { native.plan(inputs()) }.unwrap();
                assert_eq!(plan.mode, mode);
                assert_eq!(plan.build_side == BuildSide::Left, build_left);
                assert_eq!((plan.keys[0].left, plan.keys[0].right), (1, 0));
                assert!(
                    plan.output
                        .iter()
                        .eq(returned.iter().map(|column| &column.1))
                );
                let nullable = plan
                    .output_schema
                    .fields()
                    .iter()
                    .map(|field| field.is_nullable());
                assert!(
                    nullable.eq(returned.iter().map(|column| column.2)),
                    "{mode:?}, builds left: {build_left}"
                );
            }
        }
        let unknown = NativeJoin {
            mode: modes.len() as u32,
            ..join(&keys, &[0])
        };
        let failure = unsafe { unknown.plan(inputs()) }.err().unwrap();
        assert_eq!(failure.origin, b"tiforth_protocol\0");
    }

    /// Strings compare under the collation of the key, whatever their columns
    /// declare. Every other column compares as what it is.
    #[test]
    fn a_key_states_the_types_it_compares() {
        let inputs = || {
            let left = input(&[text(UTF8MB4_BIN), bigint(0)], false);
            [left, input(&[bigint(UNSIGNED), text(BINARY)], false)]
        };
        let ignoring_case = Key {
            collate: UTF8MB4_GENERAL_CI,
            ..equal(0, 1)
        };
        let null_safe = Key {
            equality: 1,
            ..equal(1, 0)
        };
        let keys = [ignoring_case, null_safe];
        let plan = unsafe { join(&keys, &[0]).plan(inputs()) }.unwrap();
        let semantics = collation(UTF8MB4_GENERAL_CI).unwrap();
        assert_eq!(plan.keys[0].collation, Some(semantics));
        assert_eq!(plan.keys[0].equality, KeyEquality::Equal);
        let compared = plan.keys[0].types.unwrap().map(|ty| ty.kind);
        assert_eq!(compared, [SqlKind::Binary(semantics); 2]);

        assert_eq!(plan.keys[1].collation, None);
        assert_eq!(plan.keys[1].equality, KeyEquality::NullSafe);
        let declared = [bigint(0), bigint(UNSIGNED)].map(|ty| ty.logical().unwrap().sql_type);
        assert_eq!(plan.keys[1].types, Some(declared));

        let of_an_in = [Key {
            equality: 2,
            ..equal(1, 0)
        }];
        let native = NativeJoin {
            mode: 5,
            ..join(&of_an_in, &[0])
        };
        let plan = unsafe { native.plan(inputs()) }.unwrap();
        assert_eq!(plan.keys[0].equality, KeyEquality::In);

        for wrong in [
            equal(2, 0),
            Key {
                equality: 3,
                ..equal(1, 0)
            },
        ] {
            let failure = unsafe { join(&[wrong], &[0]).plan(inputs()) }
                .err()
                .unwrap();
            assert_eq!(failure.origin, b"tiforth_protocol\0");
        }
    }

    #[test]
    fn the_equalities_of_an_in_come_before_the_other_conditions() {
        let columns = [bigint(0), bigint(0)];
        // Its columns 0 and 1 are the last of the left and the first of the
        // right page, which lie around the filter column of the left one.
        let program = conditions(&[ScalarSig::EQ_INT, ScalarSig::LT_INT]);
        let places = [1, 3];
        let keys = [equal(0, 1)];
        let native = NativeJoin {
            mode: 7,
            left_filter: 2,
            conditions: &program,
            condition_places: places.as_ptr(),
            condition_place_count: places.len(),
            in_equalities: 1,
            ..join(&keys, &[0, NO_COLUMN])
        };
        let inputs = || [input(&columns, true), input(&columns, false)];
        let plan = unsafe { native.plan(inputs()) }.unwrap();
        assert_eq!(plan.mode, JoinMode::AntiMark);
        assert_eq!(plan.conditions.left_filter, Some(2));
        assert_eq!(plan.conditions.right_filter, None);
        let null: Vec<_> = plan.conditions.pairs.iter().map(|pair| pair.null).collect();
        assert_eq!(null, [NullCondition::Unknown, NullCondition::NoMatch]);

        let short = NativeJoin {
            condition_place_count: 1,
            ..native
        };
        assert!(unsafe { short.plan(inputs()) }.is_err());
    }
}
