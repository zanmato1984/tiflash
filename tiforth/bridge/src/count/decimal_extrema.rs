//! DECIMAL MIN and MAX through the scheduled aggregate, as TiFlash drives
//! it: the native coefficients cross as working words, MIN/MAX compare them
//! by value, and each result leaves as the native DECIMAL of the argument's
//! declared precision and scale. The partial, final and complete phases
//! consume and emit that same type, so an MPP final stage reads the partial
//! stage's output as its input.

use std::{collections::BTreeMap, ffi::c_void, mem::ManuallyDrop};

use arrow_array::{Array, RecordBatch, cast::AsArray};
use arrow_buffer::i256;
use arrow_schema::DataType;

use super::parallel::{
    ParallelFragment, scheduled_count_parallel_drop, scheduled_count_parallel_merge,
    scheduled_count_parallel_offer, scheduled_count_parallel_publish,
    scheduled_count_parallel_read,
};
use super::*;
use crate::arrays::testing;

unsafe extern "C" fn running(_: *mut c_void) -> bool {
    false
}

const MIN: u32 = 5;
const MAX: u32 = 6;

/// A DECIMAL declaration as TiFlash's nativeType describes it.
#[derive(Clone, Copy, Debug)]
struct Decimal {
    precision: u8,
    scale: i8,
    unsigned: bool,
}

impl Decimal {
    fn field(self) -> native_type::FieldType {
        native_type::FieldType {
            tp: 246,
            flags: if self.unsigned { 32 } else { 0 },
            width: self.precision.into(),
            decimal: self.scale.into(),
            collate: 63,
            array: 0,
        }
    }

    /// The Arrow type of the native result: Decimal128 up to precision 38.
    fn native(self) -> DataType {
        if self.precision <= 38 {
            DataType::Decimal128(self.precision, self.scale)
        } else {
            DataType::Decimal256(self.precision, self.scale)
        }
    }
}

const KEY: native_type::FieldType = native_type::FieldType {
    tp: 8,
    flags: 1,
    width: 20,
    decimal: 0,
    collate: 63,
    array: 0,
};

fn coefficient(text: &str) -> i256 {
    i256::from_string(text).unwrap()
}

/// One page: each row's group key and its DECIMAL columns' coefficients.
type Rows = Vec<(i64, Vec<Option<i256>>)>;

/// The native buffers of one page, alive until the fragment is dropped.
struct NativePage {
    keys: Vec<i64>,
    values: Vec<Vec<[u8; 32]>>,
    nulls: Vec<Vec<u8>>,
    columns: Vec<crate::arrays::Column>,
}

impl NativePage {
    fn new(rows: &Rows, width: usize) -> Box<Self> {
        let mut page = Box::new(Self {
            keys: rows.iter().map(|(key, _)| *key).collect(),
            values: (0..width)
                .map(|slot| {
                    rows.iter()
                        .map(|(_, values)| values[slot].unwrap_or(i256::ZERO).to_le_bytes())
                        .collect()
                })
                .collect(),
            nulls: (0..width)
                .map(|slot| {
                    rows.iter()
                        .map(|(_, values)| u8::from(values[slot].is_none()))
                        .collect()
                })
                .collect(),
            columns: vec![],
        });
        let mut columns = vec![testing::bigints(&page.keys, None)];
        for (values, nulls) in page.values.iter().zip(&page.nulls) {
            columns.push(testing::decimals(values, Some(nulls)));
        }
        page.columns = columns;
        page
    }

    /// The page the bridge takes over; its buffers stay with `self`.
    fn offer(&self) -> ManuallyDrop<crate::arrays::Page> {
        ManuallyDrop::new(testing::page(&self.columns, self.keys.len()))
    }
}

/// A grouped or ungrouped aggregate of MIN and MAX: one call per DECIMAL
/// input slot, MIN for the even calls and MAX for the odd ones.
struct Plan {
    decimal: Decimal,
    grouped: bool,
    final_agg: bool,
    /// MIN, MAX of slot 1, or of the slots after the key in a final stage.
    calls: Vec<(u32, usize)>,
}

impl Plan {
    fn new(decimal: Decimal, grouped: bool, final_agg: bool) -> Self {
        Self {
            decimal,
            grouped,
            final_agg,
            calls: vec![(MIN, 1), (MAX, 1)],
        }
    }

    /// The MPP final stage over the partial stage's (key, MIN, MAX) rows.
    fn merging(decimal: Decimal, grouped: bool) -> Self {
        Self {
            decimal,
            grouped,
            final_agg: true,
            calls: vec![(MIN, 1), (MAX, 2)],
        }
    }

    fn width(&self) -> usize {
        self.calls.iter().map(|&(_, slot)| slot).max().unwrap()
    }

    fn fields(&self) -> Vec<native_type::FieldType> {
        std::iter::once(KEY)
            .chain((0..self.width()).map(|_| self.decimal.field()))
            .collect()
    }

    fn groups(&self) -> &'static [usize] {
        if self.grouped { &[0] } else { &[] }
    }

    /// Run on one native lane and return the result rows.
    fn run(&self, pages: &[Rows]) -> Vec<RecordBatch> {
        let fields = self.fields();
        let arguments: Vec<[usize; 1]> = self.calls.iter().map(|&(_, slot)| [slot]).collect();
        let calls: Vec<_> = self
            .calls
            .iter()
            .zip(&arguments)
            .map(|(&(kind, _), argument)| CountCall {
                kind,
                arguments: argument.as_ptr(),
                width: 1,
                output_type: self.decimal.field(),
                concat: std::ptr::null(),
            })
            .collect();
        let zone = CountZone(CivilTimeZone::UTC);
        let groups = self.groups();
        crate::failure::take();
        let mut fragment = std::ptr::null_mut();
        let status = unsafe {
            NativeCountPlan {
                result_page_rows: 2,
                input: fields.as_ptr(),
                input_width: fields.len(),
                groups: groups.as_ptr(),
                group_count: groups.len(),
                output_groups: groups.as_ptr(),
                output_group_count: groups.len(),
                calls: calls.as_ptr(),
                call_count: calls.len(),
                zone: &zone,
                execution: 0,
                final_agg: self.final_agg,
            }
            .test_open(FlashCountHost::granting(), running, &mut fragment)
        };
        assert_eq!(status, 0, "{:?}", crate::failure::take());
        let fragment = unsafe { &mut *fragment };
        // Each DECIMAL argument crosses as working words, which MIN and MAX
        // compare by value; the key keeps its BIGINT words.
        let schema = &fragment.input.schema;
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        for slot in 1..=self.width() {
            assert!(
                matches!(schema.field(slot).data_type(), DataType::FixedSizeBinary(_)),
                "{:?}",
                schema.field(slot)
            );
        }
        let native: Vec<_> = pages
            .iter()
            .map(|rows| NativePage::new(rows, self.width()))
            .collect();
        for page in &native {
            let page = page.offer();
            assert_eq!(unsafe { scheduled_count_offer(fragment, &*page) }, 0);
        }
        assert_eq!(scheduled_count_seal(fragment), 0);
        assert_eq!(scheduled_count_merge(fragment), 0);
        let mut batches = vec![];
        loop {
            let mut page = empty_page();
            let status = unsafe { scheduled_count_read(fragment, &mut page) };
            if status == EOF {
                break;
            }
            assert_eq!(status, 0, "{:?}", crate::failure::take());
            batches.push(take_page(page));
        }
        unsafe { scheduled_count_drop(fragment) };
        drop(native);
        batches
    }

    /// Run on `lanes` native build lanes, `pages` dealt round robin, and
    /// return the result rows of every output lane.
    fn run_parallel(&self, pages: &[Rows], lanes: usize) -> Vec<RecordBatch> {
        let fields = self.fields();
        let arguments: Vec<[usize; 1]> = self.calls.iter().map(|&(_, slot)| [slot]).collect();
        let calls: Vec<_> = self
            .calls
            .iter()
            .zip(&arguments)
            .map(|(&(kind, _), argument)| CountCall {
                kind,
                arguments: argument.as_ptr(),
                width: 1,
                output_type: self.decimal.field(),
                concat: std::ptr::null(),
            })
            .collect();
        let zone = CountZone(CivilTimeZone::UTC);
        let groups = self.groups();
        crate::failure::take();
        let mut fragment: *mut ParallelFragment = std::ptr::null_mut();
        let mut outputs = 0;
        let status = unsafe {
            NativeCountPlan {
                result_page_rows: 2,
                input: fields.as_ptr(),
                input_width: fields.len(),
                groups: groups.as_ptr(),
                group_count: groups.len(),
                output_groups: groups.as_ptr(),
                output_group_count: groups.len(),
                calls: calls.as_ptr(),
                call_count: calls.len(),
                zone: &zone,
                execution: 0,
                final_agg: self.final_agg,
            }
            .test_open_parallel(
                FlashCountHost::granting(),
                lanes,
                lanes,
                running,
                &mut fragment,
                &mut outputs,
            )
        };
        assert_eq!(status, 0, "{:?}", crate::failure::take());
        let fragment = unsafe { &mut *fragment };
        let native: Vec<_> = pages
            .iter()
            .map(|rows| NativePage::new(rows, self.width()))
            .collect();
        for (index, page) in native.iter().enumerate() {
            let page = page.offer();
            let status = unsafe { scheduled_count_parallel_offer(fragment, index % lanes, &*page) };
            assert_eq!(status, 0, "{:?}", crate::failure::take());
        }
        for lane in 0..lanes {
            let status =
                unsafe { scheduled_count_parallel_offer(fragment, lane, std::ptr::null()) };
            assert_eq!(status, 0, "{:?}", crate::failure::take());
        }
        for partition in 0..outputs {
            assert_eq!(scheduled_count_parallel_merge(fragment, partition), 0);
        }
        assert_eq!(scheduled_count_parallel_publish(fragment), 0);
        let mut batches = vec![];
        for lane in 0..outputs {
            loop {
                let mut page = empty_page();
                let status = scheduled_count_parallel_read(fragment, lane, &mut page);
                if status == EOF {
                    break;
                }
                assert_eq!(status, 0, "{:?}", crate::failure::take());
                batches.push(take_page(page));
            }
        }
        unsafe { scheduled_count_parallel_drop(std::ptr::from_ref(fragment).cast_mut()) };
        drop(native);
        batches
    }
}

fn empty_page() -> Page {
    Page {
        columns: std::ptr::null(),
        width: 0,
        rows: 0,
        handle: std::ptr::null_mut(),
        eof_after: false,
        boundary: std::ptr::null_mut(),
    }
}

fn take_page(page: Page) -> RecordBatch {
    let owner = unsafe { Box::from_raw(page.handle.cast::<OutputPage>()) };
    assert_eq!(owner.columns.len(), page.width);
    owner.batch.as_ref().clone()
}

/// A result row: the group key, if grouped, and each call's value.
type ResultRow = (Option<i64>, Vec<Option<i256>>);

/// The rows of `batches`, sorted, checking each DECIMAL column's type.
fn rows(batches: &[RecordBatch], plan: &Plan) -> Vec<ResultRow> {
    let mut rows = vec![];
    for batch in batches {
        let keys = usize::from(plan.grouped);
        assert_eq!(batch.num_columns(), keys + plan.calls.len());
        for column in &batch.columns()[keys..] {
            assert_eq!(column.data_type(), &plan.decimal.native());
        }
        for row in 0..batch.num_rows() {
            let key = plan.grouped.then(|| {
                batch
                    .column(0)
                    .as_primitive::<arrow_array::types::Int64Type>()
                    .value(row)
            });
            let values = batch.columns()[keys..]
                .iter()
                .map(|column| {
                    column.is_valid(row).then(|| match column.data_type() {
                        DataType::Decimal128(..) => i256::from_i128(
                            column
                                .as_primitive::<arrow_array::types::Decimal128Type>()
                                .value(row),
                        ),
                        _ => column
                            .as_primitive::<arrow_array::types::Decimal256Type>()
                            .value(row),
                    })
                })
                .collect();
            rows.push((key, values));
        }
    }
    rows.sort();
    rows
}

/// What native TiFlash returns: MIN and MAX of the non-NULL values of each
/// group, NULL for an all-NULL group. An empty ungrouped input has no
/// partial row and one all-NULL final row.
fn expected(pages: &[Rows], grouped: bool, final_agg: bool) -> Vec<ResultRow> {
    let mut groups: BTreeMap<Option<i64>, Vec<Option<i256>>> = BTreeMap::new();
    for (key, values) in pages.iter().flatten() {
        groups
            .entry(grouped.then_some(*key))
            .or_default()
            .push(values[0]);
    }
    if !grouped && groups.is_empty() && final_agg {
        groups.insert(None, vec![]);
    }
    groups
        .into_iter()
        .map(|(key, values)| {
            let values = values.into_iter().flatten();
            (key, vec![values.clone().min(), values.max()])
        })
        .collect()
}

/// The partial stage's output rows as the final stage's input page.
fn exchanged(partial: &[ResultRow]) -> Rows {
    partial
        .iter()
        .map(|(key, values)| (key.unwrap_or(0), values.clone()))
        .collect()
}

fn cases() -> Vec<(Decimal, Vec<Rows>)> {
    let ten_two = Decimal {
        precision: 10,
        scale: 2,
        unsigned: false,
    };
    let wide = Decimal {
        precision: 65,
        scale: 30,
        unsigned: false,
    };
    let unsigned = Decimal {
        precision: 20,
        scale: 0,
        unsigned: true,
    };
    let c = coefficient;
    let widest = c(&"9".repeat(65));
    let neg_widest = widest.wrapping_neg();
    vec![
        (
            ten_two,
            vec![
                vec![
                    (1, vec![Some(c("150"))]),
                    (1, vec![Some(c("-225"))]),
                    (2, vec![None]),
                    (3, vec![Some(c("9999999999"))]),
                ],
                vec![
                    (1, vec![None]),
                    (3, vec![Some(c("-9999999999"))]),
                    (2, vec![None]),
                    (1, vec![Some(c("0"))]),
                ],
            ],
        ),
        (
            wide,
            vec![
                vec![
                    (1, vec![Some(widest)]),
                    (1, vec![Some(c("1"))]),
                    (2, vec![None]),
                ],
                vec![
                    (1, vec![Some(c("-1"))]),
                    (3, vec![Some(neg_widest)]),
                    (3, vec![None]),
                    (1, vec![Some(neg_widest)]),
                ],
            ],
        ),
        (
            unsigned,
            vec![
                vec![
                    (1, vec![Some(c("18446744073709551615"))]),
                    (1, vec![Some(c("1"))]),
                    (2, vec![None]),
                ],
                vec![
                    (1, vec![Some(c("18446744073709551614"))]),
                    (3, vec![Some(c("0"))]),
                    (1, vec![None]),
                    (3, vec![Some(c("18446744073709551615"))]),
                ],
            ],
        ),
    ]
}

#[test]
fn decimal_min_max_complete_and_partial_return_the_native_decimal() {
    for (decimal, pages) in cases() {
        for grouped in [true, false] {
            for final_agg in [true, false] {
                let plan = Plan::new(decimal, grouped, final_agg);
                let trace = format!("{decimal:?} grouped {grouped} final {final_agg}");
                assert_eq!(
                    rows(&plan.run(&pages), &plan),
                    expected(&pages, grouped, final_agg),
                    "{trace}"
                );
                // An empty input, and an input of NULLs only.
                assert_eq!(
                    rows(&plan.run(&[]), &plan),
                    expected(&[], grouped, final_agg),
                    "{trace} empty"
                );
                let nulls = vec![vec![(2, vec![None]), (2, vec![None])]];
                assert_eq!(
                    rows(&plan.run(&nulls), &plan),
                    expected(&nulls, grouped, final_agg),
                    "{trace} NULLs"
                );
            }
        }
    }
}

/// MPP: two partial stages each see part of the rows; the final stage MINs
/// the partial MINs and MAXes the partial MAXes over the same DECIMAL type.
#[test]
fn decimal_min_max_final_stage_merges_partial_stage_output() {
    for (decimal, pages) in cases() {
        for grouped in [true, false] {
            let partial = Plan::new(decimal, grouped, false);
            let exchanged: Vec<_> = pages
                .iter()
                .map(|page| exchanged(&rows(&partial.run(std::slice::from_ref(page)), &partial)))
                .collect();
            let merge = Plan::merging(decimal, grouped);
            assert_eq!(
                rows(&merge.run(&exchanged), &merge),
                expected(&pages, grouped, true),
                "{decimal:?} grouped {grouped}"
            );
        }
    }
}

#[test]
fn decimal_min_max_merges_across_native_build_lanes() {
    for (decimal, pages) in cases() {
        // More lanes than pages leaves a lane empty.
        let pages: Vec<_> = pages.into_iter().chain([vec![]]).collect();
        for grouped in [true, false] {
            for final_agg in [true, false] {
                let plan = Plan::new(decimal, grouped, final_agg);
                assert_eq!(
                    rows(&plan.run_parallel(&pages, 4), &plan),
                    expected(&pages, grouped, final_agg),
                    "{decimal:?} grouped {grouped} final {final_agg}"
                );
            }
        }
    }
}
