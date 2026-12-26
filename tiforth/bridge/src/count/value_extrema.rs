//! FLOAT, DOUBLE, DATE and DATETIME MIN and MAX through the scheduled
//! aggregate, as TiFlash drives it. Aggregate.cpp's nativeType declares FLOAT
//! and DOUBLE as themselves, and DATE and DATETIME (any fsp) as the BIGINT
//! UNSIGNED packed civil words its grouping keys use; NativeBlock.h lends the
//! ColumnFloat32, ColumnFloat64 or ColumnUInt64 words. The partial, final and
//! complete phases consume and emit that same type, so an MPP final stage
//! reads the partial stage's output as its input.
//!
//! Native MIN/MAX (AggregateFunctionMinMaxAny.h, SingleValueDataFixed)
//! replaces its value only on a strict `<` or `>`, in rows and in merges. Of
//! equal values it keeps the first it sees, so of a tied `-0.0` and `0.0` it
//! returns whichever came first, sign included. A DATE or DATETIME orders by
//! its packed word: the zero date `0000-00-00` packs to 0 and orders first,
//! and DATETIME(3) values differing only in milliseconds order by their
//! microsecond field. TiDB stores no infinity or NaN in FLOAT or DOUBLE, so
//! neither appears here.

use std::{cmp::Ordering, collections::BTreeMap, ffi::c_void, mem::ManuallyDrop};

use arrow_array::{
    Array, RecordBatch,
    cast::AsArray,
    types::{Float32Type, Float64Type, Int64Type, UInt64Type},
};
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

/// A MIN/MAX argument type and its native carrier. Every value is held as a
/// 64-bit word: a FLOAT's or DOUBLE's bits, or a packed civil word.
#[derive(Clone, Copy, Debug)]
enum Carrier {
    Float,
    Double,
    Date,
    /// DATETIME(3); the fsp does not change the packed carrier.
    DateTime,
}

impl Carrier {
    /// The declaration Aggregate.cpp's nativeType gives a nullable column.
    fn field(self) -> native_type::FieldType {
        let (tp, flags) = match self {
            Self::Float => (4, 0),
            Self::Double => (5, 0),
            // A packed civil word crosses as BIGINT UNSIGNED.
            Self::Date | Self::DateTime => (8, 32),
        };
        native_type::FieldType {
            tp,
            flags,
            width: -1,
            decimal: -1,
            collate: 0,
            array: 0,
        }
    }

    /// The Arrow type of the input and of the native result.
    fn native(self) -> DataType {
        match self {
            Self::Float => DataType::Float32,
            Self::Double => DataType::Float64,
            Self::Date | Self::DateTime => DataType::UInt64,
        }
    }

    /// How native TiFlash orders two values: IEEE order for floats, where
    /// `-0.0` equals `0.0`, and the unsigned packed word for DATE/DATETIME.
    fn order(self, left: u64, right: u64) -> Option<Ordering> {
        match self {
            Self::Float => f32_of(left).partial_cmp(&f32_of(right)),
            Self::Double => f64::from_bits(left).partial_cmp(&f64::from_bits(right)),
            Self::Date | Self::DateTime => Some(left.cmp(&right)),
        }
    }

    /// Native MIN (`replace` Less) or MAX (Greater) of `values`: a value
    /// replaces the kept one only when strictly beyond it, so the first of
    /// equal extremes stays. NULL for no non-NULL value.
    fn extreme(self, values: &[Option<u64>], replace: Ordering) -> Option<u64> {
        values
            .iter()
            .flatten()
            .fold(None, |kept, &value| match kept {
                Some(kept) if self.order(value, kept) != Some(replace) => Some(kept),
                _ => Some(value),
            })
    }

    /// `word` with a negative float zero read as the positive one.
    fn unsigned_zero(self, word: u64) -> u64 {
        match self {
            Self::Float if f32_of(word) == 0.0 => float(0.0),
            Self::Double if f64::from_bits(word) == 0.0 => double(0.0),
            _ => word,
        }
    }

    /// The native column of one slot's words.
    fn words(self, words: impl Iterator<Item = u64>) -> Words {
        match self {
            Self::Float => Words::Float(words.map(f32_of).collect()),
            Self::Double => Words::Double(words.map(f64::from_bits).collect()),
            Self::Date | Self::DateTime => Words::Packed(words.collect()),
        }
    }
}

/// The value buffer of one native column.
enum Words {
    Float(Vec<f32>),
    Double(Vec<f64>),
    Packed(Vec<u64>),
}

impl Words {
    fn column(&self, nulls: &[u8]) -> crate::arrays::Column {
        match self {
            Self::Float(values) => testing::floats(values, Some(nulls)),
            Self::Double(values) => testing::floats(values, Some(nulls)),
            Self::Packed(values) => testing::unsigned_words(values, Some(nulls)),
        }
    }
}

fn f32_of(word: u64) -> f32 {
    f32::from_bits(u32::try_from(word).expect("a FLOAT word"))
}

fn float(value: f32) -> u64 {
    u64::from(value.to_bits())
}

fn double(value: f64) -> u64 {
    value.to_bits()
}

/// TiFlash's packed civil word (MyTimeBase::toPackedUInt).
fn civil(year: u64, month: u64, day: u64, hour: u64, minute: u64, second: u64, micro: u64) -> u64 {
    let ymd = ((year * 13 + month) << 5) | day;
    let hms = (hour << 12) | (minute << 6) | second;
    (((ymd << 17) | hms) << 24) | micro
}

fn date(year: u64, month: u64, day: u64) -> u64 {
    civil(year, month, day, 0, 0, 0, 0)
}

const KEY: native_type::FieldType = native_type::FieldType {
    tp: 8,
    flags: 1,
    width: 20,
    decimal: 0,
    collate: 63,
    array: 0,
};

/// One page: each row's group key and its value columns' words.
type Rows = Vec<(i64, Vec<Option<u64>>)>;

/// The native buffers of one page, alive until the fragment is dropped. The
/// columns point into the vectors' heap buffers, which a move keeps.
struct NativePage {
    keys: Vec<i64>,
    values: Vec<Words>,
    nulls: Vec<Vec<u8>>,
    columns: Vec<crate::arrays::Column>,
}

impl NativePage {
    fn new(rows: &Rows, width: usize, carrier: Carrier) -> Self {
        let mut page = Self {
            keys: rows.iter().map(|(key, _)| *key).collect(),
            values: (0..width)
                .map(|slot| carrier.words(rows.iter().map(|(_, values)| values[slot].unwrap_or(0))))
                .collect(),
            nulls: (0..width)
                .map(|slot| {
                    rows.iter()
                        .map(|(_, values)| u8::from(values[slot].is_none()))
                        .collect()
                })
                .collect(),
            columns: vec![],
        };
        let mut columns = vec![testing::bigints(&page.keys, None)];
        for (values, nulls) in page.values.iter().zip(&page.nulls) {
            columns.push(values.column(nulls));
        }
        page.columns = columns;
        page
    }

    /// The page the bridge takes over; its buffers stay with `self`.
    fn offer(&self) -> ManuallyDrop<crate::arrays::Page> {
        ManuallyDrop::new(testing::page(&self.columns, self.keys.len()))
    }
}

/// A grouped or ungrouped aggregate of MIN and MAX of one value type.
struct Plan {
    carrier: Carrier,
    grouped: bool,
    final_agg: bool,
    /// MIN, MAX of slot 1, or of the slots after the key in a final stage.
    calls: Vec<(u32, usize)>,
}

impl Plan {
    fn new(carrier: Carrier, grouped: bool, final_agg: bool) -> Self {
        Self {
            carrier,
            grouped,
            final_agg,
            calls: vec![(MIN, 1), (MAX, 1)],
        }
    }

    /// The MPP final stage over the partial stage's (key, MIN, MAX) rows.
    fn merging(carrier: Carrier, grouped: bool) -> Self {
        Self {
            carrier,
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
            .chain((0..self.width()).map(|_| self.carrier.field()))
            .collect()
    }

    fn groups(&self) -> &'static [usize] {
        if self.grouped { &[0] } else { &[] }
    }

    fn native_pages(&self, pages: &[Rows]) -> Vec<NativePage> {
        pages
            .iter()
            .map(|rows| NativePage::new(rows, self.width(), self.carrier))
            .collect()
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
                output_type: self.carrier.field(),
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
        // Each argument crosses as its native words.
        let schema = &fragment.input.schema;
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        for slot in 1..=self.width() {
            assert_eq!(schema.field(slot).data_type(), &self.carrier.native());
        }
        let native = self.native_pages(pages);
        for page in &native {
            let page = page.offer();
            let status = unsafe { scheduled_count_offer(fragment, &*page) };
            assert_eq!(status, 0, "{:?}", crate::failure::take());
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
                output_type: self.carrier.field(),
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
        let native = self.native_pages(pages);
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

/// A result row: the group key, if grouped, and each call's value word.
type ResultRow = (Option<i64>, Vec<Option<u64>>);

/// The rows of `batches`, sorted, checking that each result column has the
/// argument's native type.
fn rows(batches: &[RecordBatch], plan: &Plan) -> Vec<ResultRow> {
    let mut rows = vec![];
    for batch in batches {
        let keys = usize::from(plan.grouped);
        assert_eq!(batch.num_columns(), keys + plan.calls.len());
        for column in &batch.columns()[keys..] {
            assert_eq!(column.data_type(), &plan.carrier.native());
        }
        for row in 0..batch.num_rows() {
            let key = plan
                .grouped
                .then(|| batch.column(0).as_primitive::<Int64Type>().value(row));
            let values = batch.columns()[keys..]
                .iter()
                .map(|column| {
                    column.is_valid(row).then(|| match column.data_type() {
                        DataType::Float32 => float(column.as_primitive::<Float32Type>().value(row)),
                        DataType::Float64 => {
                            double(column.as_primitive::<Float64Type>().value(row))
                        }
                        _ => column.as_primitive::<UInt64Type>().value(row),
                    })
                })
                .collect();
            rows.push((key, values));
        }
    }
    rows.sort();
    rows
}

/// What native TiFlash returns over `pages` read in order: MIN and MAX of
/// the non-NULL values of each group, keeping the first of equal extremes,
/// NULL for an all-NULL group. An empty ungrouped input has no partial row
/// and one all-NULL final row.
fn expected(carrier: Carrier, pages: &[Rows], grouped: bool, final_agg: bool) -> Vec<ResultRow> {
    let mut groups: BTreeMap<Option<i64>, Vec<Option<u64>>> = BTreeMap::new();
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
            (
                key,
                vec![
                    carrier.extreme(&values, Ordering::Less),
                    carrier.extreme(&values, Ordering::Greater),
                ],
            )
        })
        .collect()
}

/// `rows` with every negative float zero read as the positive one.
fn unsigned_zeros(carrier: Carrier, rows: Vec<ResultRow>) -> Vec<ResultRow> {
    rows.into_iter()
        .map(|(key, values)| {
            let values = values
                .into_iter()
                .map(|value| value.map(|word| carrier.unsigned_zero(word)))
                .collect();
            (key, values)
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

/// One input of one value type.
struct Case {
    carrier: Carrier,
    name: &'static str,
    pages: Vec<Rows>,
    /// Equal extremes of one group sit on different pages, so on several
    /// build lanes which one is kept depends on the order the lanes merge,
    /// natively as well. One lane and the MPP stages read pages in order.
    ties_across_pages: bool,
}

fn row(key: i64, value: Option<u64>) -> (i64, Vec<Option<u64>>) {
    (key, vec![value])
}

fn float_cases() -> Vec<Case> {
    let f = |value: f32| Some(float(value));
    let tiny = f32::from_bits(1);
    let d = |value: f64| Some(double(value));
    let dtiny = f64::from_bits(1);
    let mut cases = vec![];
    for (carrier, zero, negative_zero) in [
        (Carrier::Float, f(0.0), f(-0.0)),
        (Carrier::Double, d(0.0), d(-0.0)),
    ] {
        let (max, min_positive, smallest, one_and_half) = match carrier {
            Carrier::Float => (
                [f(f32::MAX), f(-f32::MAX)],
                [f(f32::MIN_POSITIVE), f(-f32::MIN_POSITIVE)],
                [f(tiny), f(-tiny)],
                f(1.5),
            ),
            _ => (
                [d(f64::MAX), d(-f64::MAX)],
                [d(f64::MIN_POSITIVE), d(-f64::MIN_POSITIVE)],
                [d(dtiny), d(-dtiny)],
                d(1.5),
            ),
        };
        cases.push(Case {
            carrier,
            name: "extremes, signed zeros and NULLs",
            pages: vec![
                vec![
                    // 0.0 first: MIN and MAX are 0.0.
                    row(1, zero),
                    row(1, negative_zero),
                    // -0.0 first: MIN and MAX are -0.0.
                    row(2, negative_zero),
                    row(2, zero),
                    row(3, max[0]),
                    row(3, max[1]),
                    row(3, smallest[0]),
                    row(4, None),
                    row(5, min_positive[0]),
                    row(5, smallest[1]),
                    row(5, smallest[0]),
                ],
                vec![
                    row(4, None),
                    row(5, min_positive[1]),
                    row(6, one_and_half),
                    row(6, None),
                    row(6, negative_zero),
                    row(3, None),
                    row(7, smallest[1]),
                    row(7, zero),
                ],
            ],
            ties_across_pages: false,
        });
        // Only signed zeros: the ungrouped result is a tie too.
        for (first, second) in [(zero, negative_zero), (negative_zero, zero)] {
            cases.push(Case {
                carrier,
                name: "signed zeros on one page",
                pages: vec![vec![
                    row(1, first),
                    row(2, second),
                    row(1, second),
                    row(2, first),
                    row(3, None),
                ]],
                ties_across_pages: false,
            });
            cases.push(Case {
                carrier,
                name: "signed zeros on two pages",
                pages: vec![
                    vec![row(1, first), row(2, None)],
                    vec![row(1, second), row(2, second)],
                ],
                ties_across_pages: true,
            });
        }
    }
    cases
}

fn civil_cases() -> Vec<Case> {
    let zero = Some(0);
    let first_day = Some(date(1000, 1, 1));
    let last_day = Some(date(9999, 12, 31));
    let millis = |milli: u64| Some(civil(2024, 1, 1, 0, 0, 0, milli * 1000));
    vec![
        Case {
            carrier: Carrier::Date,
            name: "zero date, boundaries and NULLs",
            pages: vec![
                vec![
                    row(1, zero),
                    row(1, Some(date(2024, 1, 1))),
                    row(2, None),
                    row(3, last_day),
                    row(3, first_day),
                    row(4, Some(date(2024, 2, 29))),
                ],
                vec![
                    row(1, first_day),
                    row(2, None),
                    row(3, zero),
                    // A zero month and day pack below any day of the year.
                    row(4, Some(date(2024, 0, 0))),
                    row(4, None),
                    row(5, Some(date(2024, 1, 31))),
                    row(5, Some(date(2024, 2, 1))),
                ],
            ],
            ties_across_pages: false,
        },
        Case {
            carrier: Carrier::DateTime,
            name: "zero datetime, milliseconds, boundaries and NULLs",
            pages: vec![
                vec![
                    row(1, millis(1)),
                    row(1, millis(0)),
                    row(2, None),
                    row(3, zero),
                    row(3, Some(civil(9999, 12, 31, 23, 59, 59, 999_000))),
                    row(5, Some(civil(2024, 1, 1, 0, 0, 1, 0))),
                ],
                vec![
                    row(1, millis(2)),
                    row(2, None),
                    row(3, Some(civil(1000, 1, 1, 0, 0, 0, 0))),
                    row(4, millis(2)),
                    row(4, millis(0)),
                    row(4, millis(1)),
                    row(5, Some(civil(2024, 1, 1, 0, 0, 0, 999_000))),
                ],
            ],
            ties_across_pages: false,
        },
    ]
}

fn cases() -> Vec<Case> {
    float_cases().into_iter().chain(civil_cases()).collect()
}

/// An empty input, and an input of NULLs only (an all-NULL group).
fn edge_inputs() -> [(&'static str, Vec<Rows>); 2] {
    [
        ("empty", vec![]),
        ("NULLs", vec![vec![row(2, None), row(2, None)]]),
    ]
}

const CARRIERS: [Carrier; 4] = [
    Carrier::Float,
    Carrier::Double,
    Carrier::Date,
    Carrier::DateTime,
];

#[test]
fn value_min_max_complete_and_partial_return_the_native_value() {
    for case in cases() {
        for grouped in [true, false] {
            for final_agg in [true, false] {
                let plan = Plan::new(case.carrier, grouped, final_agg);
                assert_eq!(
                    rows(&plan.run(&case.pages), &plan),
                    expected(case.carrier, &case.pages, grouped, final_agg),
                    "{:?} {} grouped {grouped} final {final_agg}",
                    case.carrier,
                    case.name
                );
            }
        }
    }
    for carrier in CARRIERS {
        for (name, pages) in edge_inputs() {
            for grouped in [true, false] {
                for final_agg in [true, false] {
                    let plan = Plan::new(carrier, grouped, final_agg);
                    assert_eq!(
                        rows(&plan.run(&pages), &plan),
                        expected(carrier, &pages, grouped, final_agg),
                        "{carrier:?} {name} grouped {grouped} final {final_agg}"
                    );
                }
            }
        }
    }
}

/// The same answers written out: a tied `-0.0` and `0.0` keep the first, and
/// the zero date orders below every real date.
#[test]
fn value_min_max_keep_the_first_signed_zero_and_order_the_zero_date_first() {
    let plan = Plan::new(Carrier::Double, true, true);
    let pages = vec![vec![
        row(1, Some(double(0.0))),
        row(1, Some(double(-0.0))),
        row(2, Some(double(-0.0))),
        row(2, Some(double(0.0))),
    ]];
    assert_eq!(
        rows(&plan.run(&pages), &plan),
        vec![
            (Some(1), vec![Some(double(0.0)), Some(double(0.0))]),
            (Some(2), vec![Some(double(-0.0)), Some(double(-0.0))]),
        ]
    );
    let plan = Plan::new(Carrier::Float, false, true);
    let pages = vec![vec![row(1, Some(float(-0.0))), row(1, Some(float(0.0)))]];
    assert_eq!(
        rows(&plan.run(&pages), &plan),
        vec![(None, vec![Some(float(-0.0)), Some(float(-0.0))])]
    );
    let plan = Plan::new(Carrier::DateTime, false, true);
    let pages = vec![vec![
        row(1, Some(civil(2024, 1, 1, 0, 0, 0, 2000))),
        row(1, Some(0)),
        row(1, Some(civil(2024, 1, 1, 0, 0, 0, 1000))),
    ]];
    assert_eq!(
        rows(&plan.run(&pages), &plan),
        vec![(None, vec![Some(0), Some(civil(2024, 1, 1, 0, 0, 0, 2000))])]
    );
}

/// MPP: two partial stages each see part of the rows; the final stage MINs
/// the partial MINs and MAXes the partial MAXes over the same type, reading
/// the first stage's output first.
#[test]
fn value_min_max_final_stage_merges_partial_stage_output() {
    let edges = CARRIERS.into_iter().flat_map(|carrier| {
        edge_inputs().into_iter().map(move |(name, pages)| Case {
            carrier,
            name,
            // Two partial stages: the second sees an empty page.
            pages: pages.into_iter().chain([vec![]]).collect(),
            ties_across_pages: false,
        })
    });
    for case in cases().into_iter().chain(edges) {
        for grouped in [true, false] {
            let partial = Plan::new(case.carrier, grouped, false);
            let exchanged: Vec<_> = case
                .pages
                .iter()
                .map(|page| exchanged(&rows(&partial.run(std::slice::from_ref(page)), &partial)))
                .collect();
            let merge = Plan::merging(case.carrier, grouped);
            assert_eq!(
                rows(&merge.run(&exchanged), &merge),
                expected(case.carrier, &case.pages, grouped, true),
                "{:?} {} grouped {grouped}",
                case.carrier,
                case.name
            );
        }
    }
}

#[test]
fn value_min_max_merges_across_native_build_lanes() {
    let edges = CARRIERS.into_iter().flat_map(|carrier| {
        edge_inputs().into_iter().map(move |(name, pages)| Case {
            carrier,
            name,
            pages,
            ties_across_pages: false,
        })
    });
    for case in cases().into_iter().chain(edges) {
        // More lanes than pages leaves a lane empty.
        let pages: Vec<_> = case.pages.iter().cloned().chain([vec![]]).collect();
        for grouped in [true, false] {
            for final_agg in [true, false] {
                let plan = Plan::new(case.carrier, grouped, final_agg);
                let mut actual = rows(&plan.run_parallel(&pages, 4), &plan);
                let mut wanted = expected(case.carrier, &pages, grouped, final_agg);
                if case.ties_across_pages {
                    // Either tied zero, as natively; its sign is not fixed.
                    actual = unsigned_zeros(case.carrier, actual);
                    wanted = unsigned_zeros(case.carrier, wanted);
                }
                assert_eq!(
                    actual, wanted,
                    "{:?} {} grouped {grouped} final {final_agg}",
                    case.carrier, case.name
                );
            }
        }
    }
}
