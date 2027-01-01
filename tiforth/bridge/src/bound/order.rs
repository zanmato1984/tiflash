//! A TopN or a Sort of a fragment, as TiFlash describes it.
//!
//! Its keys are columns of the page below. A Projection of its own computes the
//! others ahead of it. It takes the pages of all lanes and then hands on their
//! rows from an implicit source, which starts a stage of the run.
use super::{
    Failure,
    columns::{DeclaredPage, HostField},
    plan::Below,
    stream,
};
use crate::native_type::{FieldType, compared};
use crate::spill::{Spill, files::FlashSpillFiles, service::Service};
use arrow_schema::{ArrowError, FieldRef, Schema};
use broken_pipeline::{
    OpOutput, PipeOperator, SharedPipeOp, SharedSinkOp, SharedSourceOp, SourceOperator,
    TaskContext, TaskGroup,
};
use std::cell::Cell;
use std::ffi::c_void;
use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock};
use tiforth_memory::HostMemory;
use tiforth_operator::{
    Batch, TiForthTypes,
    ordering::{
        Held, HostSlot, NullPlacement, OrderPlan, OrderScope, OrderingError, OrderingSpill,
        SealRun, SortDirection, SortKey, SortKeyType,
        sort::Sort,
        topn::{TopN, TopNCount},
    },
};
use tiforth_types::SqlType;

/// `BoundFlashOrder`: the operator that hands on the rows of its input in the
/// order of their keys.
pub struct Order {
    keys: Box<[Key]>,
    /// How a page of the host has the column of each key.
    fields: Box<[HostField]>,
    /// The rows a TopN hands on. A Sort hands on all of them.
    limit: Option<usize>,
    /// Each lane orders its own rows. Otherwise the rows of all lanes come in
    /// one order, on the first lane.
    per_lane: bool,
    page_rows: NonZeroUsize,
}

struct Key {
    ty: SqlType,
    descending: bool,
}

/// Bind a TopN with a `limit`, or a Sort. The keys are columns as
/// `tiflash_bind_plan` takes them, and strings compare as those are declared.
/// TiForth declines keys that it has no order for.
pub(super) fn bind(
    types: &[FieldType],
    below: &[Below<'_>],
    descending: &[bool],
    limit: Option<u64>,
    per_lane: bool,
    page_rows: usize,
) -> Result<Order, Failure> {
    let page = DeclaredPage::over(types, below)?;
    let declared = page.declared.schema().map_err(Failure::transport)?;
    let keys =
        (declared.fields().iter().zip(types).zip(descending)).map(|((field, ty), &descending)| {
            let ty = compared(field.sql_type, ty.collate)?;
            Ok(Key { ty, descending })
        });
    let keys = keys.collect::<Result<_, Failure>>()?;
    let limit = limit.map(usize::try_from).transpose();
    let order = Order {
        keys,
        fields: stream::host_fields(&page.schema, &stream::types(declared.fields())).collect(),
        limit: limit.map_err(Failure::transport)?,
        per_lane,
        page_rows: NonZeroUsize::new(page_rows)
            .ok_or_else(|| Failure::protocol("a TiFlash order with pages of no row"))?,
    };
    let slots: Vec<_> = (0..types.len()).collect();
    let plan = order.plan(&slots, &[], OrderScope::Local);
    Sort::plan_schema(&page.schema, &plan)
        .map_err(|error| Failure::decline(format!("TiForth does not order by a key: {error}")))?;
    Ok(order)
}

impl Order {
    fn plan<Global>(
        &self,
        keys: &[usize],
        output: &[usize],
        scope: OrderScope<Global>,
    ) -> OrderPlan<Global> {
        let order = keys.iter().zip(&self.keys).map(|(&slot, key)| {
            // NULL is the smallest value.
            let (direction, nulls) = if key.descending {
                (SortDirection::Descending, NullPlacement::Last)
            } else {
                (SortDirection::Ascending, NullPlacement::First)
            };
            SortKey {
                slot,
                value_type: SortKeyType::Sql(key.ty),
                direction,
                nulls,
            }
        });
        OrderPlan {
            order: order.collect(),
            output: output.into(),
            scope,
        }
    }
}

/// `BoundFlashOrderSpill`: where the lanes of an order put the rows that they
/// do not keep in memory. The host hands the files over.
#[repr(C)]
pub struct NativeSpill {
    files: FlashSpillFiles,
    pressure: Pressure,
}

/// Which lanes write their rows now.
#[repr(C)]
struct Pressure {
    state: *mut c_void,
    requested:
        unsafe extern "C" fn(*mut c_void, lane: usize, held_bytes: usize, ended: bool) -> bool,
    ended: unsafe extern "C" fn(*mut c_void, lane: usize),
}

// SAFETY: `state` is a token that only the functions read, which every lane may
// call.
unsafe impl Send for Pressure {}
unsafe impl Sync for Pressure {}

impl Pressure {
    /// Whether a lane writes the rows it has.
    fn requested(&self, held: Held) -> bool {
        unsafe { (self.requested)(self.state, held.task, held.bytes, held.ended) }
    }

    /// `lane` has all its input.
    fn ended(&self, lane: usize) {
        unsafe { (self.ended)(self.state, lane) }
    }
}

/// An [`Order`] in a fragment.
#[derive(Clone, Copy)]
pub(super) struct PlannedOrder<'a> {
    pub order: &'a Order,
    /// The page column of each key.
    pub keys: &'a [usize],
    /// The page columns that it hands on.
    pub carried: &'a [usize],
    /// The run that starts takes it. Without it, all rows stay in memory.
    pub spill: Option<&'a Cell<Option<NativeSpill>>>,
}

impl PlannedOrder<'_> {
    pub(super) fn host_fields(&self) -> impl ExactSizeIterator<Item = HostField> + '_ {
        self.order.fields.iter().cloned()
    }

    /// The operator over pages of the fields `page`, which `lanes` lanes feed.
    /// The sources of the pages have the columns `kept` too.
    pub(super) fn operator(
        &self,
        page: Vec<FieldRef>,
        kept: Vec<HostSlot>,
        lanes: usize,
    ) -> Result<Operator, Failure> {
        let input = Arc::new(Schema::new(page));
        let lanes = NonZeroUsize::new(lanes)
            .ok_or_else(|| Failure::protocol("a TiFlash order without a lane"))?;
        let Order {
            limit,
            per_lane,
            page_rows,
            ..
        } = *self.order;
        let rows = match limit {
            None => {
                let scope = match per_lane {
                    true => OrderScope::Local,
                    false => OrderScope::Global(()),
                };
                let plan = self.order.plan(self.keys, self.carried, scope);
                Sort::bind(input, plan, page_rows, lanes)
                    .map(|sort| Rows::All(sort.with_host_slots(kept)))
            }
            Some(limit) => {
                let scope = match per_lane {
                    true => OrderScope::Local,
                    false => OrderScope::Global(0),
                };
                let plan = self.order.plan(self.keys, self.carried, scope);
                let limit = TopNCount::Limited(limit);
                TopN::bind_plan(input, plan, limit, page_rows, lanes)
                    .map(|topn| Rows::First(topn.with_host_slots(kept)))
            }
        };
        Ok(Operator {
            rows: rows.map_err(Failure::transport)?,
            spill: self.spill.and_then(Cell::take),
        })
    }
}

pub(super) struct Operator {
    rows: Rows,
    spill: Option<NativeSpill>,
}

/// Which rows an order hands on.
enum Rows {
    First(TopN),
    All(Sort),
}

type Ctx = TaskContext<TiForthTypes>;
type Step = Result<OpOutput<Batch>, ArrowError>;

impl Operator {
    pub(super) fn output_schema(&self) -> &Schema {
        match &self.rows {
            Rows::First(topn) => topn.output_schema(),
            Rows::All(sort) => sort.output_schema(),
        }
    }

    /// The pipe of the one execution.
    pub(super) fn pipe(
        self,
        memory: HostMemory,
    ) -> Result<SharedPipeOp<TiForthTypes>, OrderingError> {
        let (files, pressure) = self
            .spill
            .map(|NativeSpill { files, pressure }| (files, Arc::new(pressure)))
            .unzip();
        let spill = files
            .zip(pressure.clone())
            .map(|(files, pressure)| OrderingSpill {
                // The buffers of the files come from the same memory.
                service: Arc::new(Service(Spill::new(files, memory.clone()))),
                seal: SealRun::ByHost(Arc::new(move |held| pressure.requested(held))),
            });
        let (sink, output_lanes) = match self.rows {
            Rows::First(topn) => {
                let sink = match spill {
                    Some(spill) => topn.sink_with_spill(memory, spill),
                    None => topn.sink(memory),
                };
                (sink, topn.output_tasks())
            }
            Rows::All(sort) => (sort.sink(memory, spill)?, sort.output_tasks()),
        };
        Ok(Arc::new(Ordered {
            sink,
            output_lanes: output_lanes.get(),
            pressure,
        }))
    }
}

struct Ordered {
    sink: SharedSinkOp<TiForthTypes>,
    /// The first lanes, which hand on the rows.
    output_lanes: usize,
    /// Set if the lanes write rows to files.
    pressure: Option<Arc<Pressure>>,
}

impl PipeOperator<TiForthTypes> for Ordered {
    fn name(&self) -> &str {
        self.sink.name()
    }

    fn pipe(&self, ctx: &Ctx, lane: usize, input: Option<Batch>) -> Step {
        self.sink.sink(ctx, lane, input)
    }

    fn has_drain(&self) -> bool {
        self.pressure.is_some()
    }

    fn drain(&self, _: &Ctx, lane: usize) -> Step {
        if let Some(pressure) = &self.pressure {
            pressure.ended(lane);
        }
        Ok(OpOutput::Finished(None))
    }

    fn implicit_source(&self) -> Option<SharedSourceOp<TiForthTypes>> {
        Some(Arc::new(OrderedRows {
            sink: self.sink.clone(),
            output_lanes: self.output_lanes,
            rows: OnceLock::new(),
        }))
    }
}

struct OrderedRows {
    sink: SharedSinkOp<TiForthTypes>,
    output_lanes: usize,
    /// The sink has them when its task groups have ended.
    rows: OnceLock<Option<SharedSourceOp<TiForthTypes>>>,
}

impl SourceOperator<TiForthTypes> for OrderedRows {
    fn name(&self) -> &str {
        self.sink.name()
    }

    fn frontend(&self) -> Vec<TaskGroup<TiForthTypes>> {
        self.sink.frontend()
    }

    fn source(&self, ctx: &Ctx, lane: usize) -> Step {
        if lane >= self.output_lanes {
            return Ok(OpOutput::Finished(None));
        }
        let rows = self.rows.get_or_init(|| self.sink.implicit_source());
        rows.as_ref()
            .ok_or(OrderingError::Protocol("a TiFlash order without its rows"))?
            .source(ctx, lane)
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::join::runs::{Received, Row, Table, drive, start};
    use super::super::plan::tests::{bigint, plus_one};
    use super::super::stream::{Fragment, Member, PlannedPipe, Run};
    use super::*;
    use crate::arrays;
    use crate::bound::Message;
    use crate::host_rows::{
        Kept, KeptColumns,
        testing::{self, Host},
    };
    use crate::spill::files::mock::Disk;
    use crate::stages::testing::Threads;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    /// Orders by BIGINT columns, on pages of 5 rows.
    pub(in super::super) fn order(
        descending: &[bool],
        limit: Option<u64>,
        per_lane: bool,
    ) -> Order {
        let types = vec![bigint(0); descending.len()];
        bind(
            &types,
            &vec![Below::HOST; descending.len()],
            descending,
            limit,
            per_lane,
            5,
        )
        .unwrap()
    }

    pub(in super::super) fn member<'a>(
        order: &'a Order,
        keys: &'a [usize],
        carried: &'a [usize],
    ) -> Member<'a> {
        Member::Order(PlannedOrder {
            order,
            keys,
            carried,
            spill: None,
        })
    }

    /// A host that has the lanes write their rows after some pages, and `last`
    /// those that are left at the end.
    struct Writes {
        every: usize,
        last: bool,
        asked: AtomicUsize,
        /// Lanes that said so when they had all their input, and those that
        /// asked for the last time.
        fed: AtomicUsize,
        ended: AtomicUsize,
    }

    impl Writes {
        fn every(every: usize, last: bool) -> Self {
            Self {
                every,
                last,
                asked: AtomicUsize::new(0),
                fed: AtomicUsize::new(0),
                ended: AtomicUsize::new(0),
            }
        }

        fn spill(&self, disk: &Arc<Disk>) -> NativeSpill {
            unsafe extern "C" fn requested(
                state: *mut c_void,
                _: usize,
                held: usize,
                ended: bool,
            ) -> bool {
                let writes = unsafe { &*state.cast::<Writes>() };
                if ended {
                    writes.ended.fetch_add(1, SeqCst);
                    return writes.last;
                }
                assert!(held > 0);
                (writes.asked.fetch_add(1, SeqCst) + 1).is_multiple_of(writes.every)
            }
            unsafe extern "C" fn ended(state: *mut c_void, _: usize) {
                let writes = unsafe { &*state.cast::<Writes>() };
                assert_eq!(writes.ended.load(SeqCst), 0);
                writes.fed.fetch_add(1, SeqCst);
            }
            NativeSpill {
                files: disk.files(0),
                pressure: Pressure {
                    state: std::ptr::from_ref(self).cast_mut().cast(),
                    requested,
                    ended,
                },
            }
        }
    }

    /// What each of `lanes` lanes receives for the rows of `table`: the columns
    /// `exports` and the number of the host's row.
    fn run(
        members: &[Member<'_>],
        exports: &[usize],
        lanes: usize,
        table: &Table,
    ) -> Vec<Received> {
        let (host, threads) = (Host::default(), Threads::default());
        let mut received = Received::lanes(lanes, 1);
        let fragment = Fragment {
            sources: host.sources(&[false]),
            ..Fragment::of(members, 2, exports)
        };
        let run = start(fragment, &threads, &mut received);
        let failure = drive(&run, lanes, &host, table, 7);
        assert_eq!(failure.map(|failure| failure.text), None);
        drop::<Run>(run);
        assert_eq!(host.held(), 0);
        received
    }

    /// The rows of `table` by its columns, the first one descending. The number
    /// of the row makes the order total.
    fn ordered(table: &Table) -> Vec<Row> {
        let mut rows: Vec<_> = table.rows().collect();
        rows.sort_by_key(|row| (std::cmp::Reverse(row[0]), row[1], row[2]));
        rows
    }

    /// Rows with equal keys come in any order, so compare them by their keys
    /// and, all together, by their numbers.
    fn assert_same_order(rows: &[Row], expected: &[Row], context: &str) {
        let keys = |rows: &[Row]| rows.iter().map(|row| row[..2].to_vec()).collect::<Vec<_>>();
        assert_eq!(keys(rows), keys(expected), "{context}");
    }

    #[test]
    fn one_lane_hands_on_the_rows_of_all() {
        for lanes in [1, 3, 8] {
            for (rows, limit) in [
                (100, None),
                (100, Some(12)),
                (100, Some(1000)),
                (100, Some(0)),
                (9, None),
                (0, None),
                (0, Some(3)),
            ] {
                let context = format!("{lanes} lanes, {rows} rows, limit {limit:?}");
                let table = Table::new(rows, 13, 1000);
                let order = order(&[true, false], limit, false);
                let received = run(&[member(&order, &[0, 1], &[0, 1])], &[0, 1], lanes, &table);
                let mut expected = ordered(&table);
                expected.truncate(limit.map_or(usize::MAX, |limit| limit as usize));
                assert_same_order(&received[0].rows, &expected, &context);
                // Each row still has the host's columns of its own.
                let mut all: Vec<_> = table.rows().collect();
                all.retain(|row| received[0].rows.contains(row));
                assert_eq!(all.len(), expected.len(), "{context}");
                assert!(received[0].pages.iter().all(|&rows| rows <= 5), "{context}");
                assert!(received[1..].iter().all(|lane| lane.rows.is_empty()));
            }
        }
    }

    /// If the host's blocks hold much more than their rows need, the lanes keep
    /// copies of the rows. A key that the host keeps too is copied with its rows.
    #[test]
    fn the_rows_of_loose_blocks_are_copied() {
        static VIEWS: AtomicUsize = AtomicUsize::new(0);
        unsafe extern "C" fn view(
            chunks: *const c_void,
            column: usize,
            out: *mut arrays::Page,
            message: Message,
        ) -> i32 {
            VIEWS.fetch_add(1, SeqCst);
            unsafe { testing::view(chunks, column, out, message) }
        }
        // A lane copies the runs of 65,536 rows that are not its only one.
        let mut table = Table::new(160_000, 90, 1000);
        // The host's own column is the number of the row.
        table.columns[1] = table.rows().map(|row| row[2]).collect();
        let kept = [Kept::NO_SOURCE, 0].map(|source| Kept { source, column: 0 });
        for (lanes, limit) in [(1, None), (2, Some(100_000))] {
            let order = order(&[true, false], limit, false);
            let mut expected = ordered(&table);
            expected.truncate(limit.map_or(usize::MAX, |limit| limit as usize));
            // The order carries the columns swapped, and the exports swap them back.
            let members = [member(&order, &[0, 1], &[1, 0])];
            for (loose, shares) in [(false, true), (true, false), (true, true)] {
                table.loose = loose;
                let before = VIEWS.load(SeqCst);
                let (host, threads) = (Host::default(), Threads::default());
                let mut received = Received::lanes(lanes, 1);
                let kept = KeptColumns {
                    columns: &kept,
                    view,
                };
                let fragment = Fragment {
                    sources: host.sources(&[false]),
                    kept: shares.then_some(kept),
                    ..Fragment::of(&members, 2, &[1, 0])
                };
                let run = start(fragment, &threads, &mut received);
                let failure = drive(&run, lanes, &host, &table, 5000);
                assert_eq!(failure.map(|failure| failure.text), None);
                drop::<Run>(run);
                assert_eq!(host.held(), 0);
                let context = format!("{lanes} lanes, limit {limit:?}, {loose}, {shares}");
                let rows = received[0].rows.iter();
                assert!(rows.eq(&expected), "{context}");
                let viewed = VIEWS.load(SeqCst) > before;
                assert_eq!(viewed, loose && shares, "{context}");
            }
        }
    }

    /// Whatever goes to the files, the lanes hand on the rows of a run that keeps
    /// all in memory. The host's rows go along.
    #[test]
    fn the_rows_can_go_through_files() {
        let table = Table::new(400, 90, 1000);
        for (lanes, limit, per_lane) in [
            (1, None, false),
            (3, None, false),
            (3, None, true),
            (3, Some(150), false),
        ] {
            let order = order(&[true, false], limit, per_lane);
            let resident = run(&[member(&order, &[0, 1], &[0, 1])], &[0, 1], lanes, &table);
            // The first of them writes more runs than a merge reads.
            for (every, last) in [(1, false), (5, false), (5, true), (usize::MAX, true)] {
                let context = format!("{lanes} lanes, limit {limit:?}, every {every}, {last}");
                let (disk, writes) = (Arc::new(Disk::default()), Writes::every(every, last));
                let spill = Cell::new(Some(writes.spill(&disk)));
                let members = [Member::Order(PlannedOrder {
                    order: &order,
                    keys: &[0, 1],
                    carried: &[0, 1],
                    spill: Some(&spill),
                })];
                let received = run(&members, &[0, 1], lanes, &table);
                assert!(spill.take().is_none(), "{context}");
                for (received, resident) in received.iter().zip(&resident) {
                    assert_same_order(&received.rows, &resident.rows, &context);
                    let mut numbers: Vec<_> = received.rows.iter().map(|row| row[2]).collect();
                    let rows: Vec<_> = table.rows().collect();
                    assert!(
                        received.rows.iter().all(|row| rows.contains(row)),
                        "{context}"
                    );
                    numbers.sort();
                    numbers.dedup();
                    assert_eq!(numbers.len(), received.rows.len(), "{context}");
                }
                assert!(disk.appends.load(SeqCst) > 0, "{context}");
                assert_eq!(disk.extents(), 0, "{context}");
                assert_eq!(writes.fed.load(SeqCst), lanes, "{context}");
                assert_eq!(writes.ended.load(SeqCst), lanes, "{context}");
            }
        }
    }

    /// The run fails, and gives back the files and its memory.
    #[test]
    fn a_failing_file_fails_the_run() {
        let table = Table::new(100, 13, 1000);
        let order = order(&[true, false], None, false);
        for appends in [0, 7] {
            let disk = Arc::new(Disk::failing_after(appends));
            let writes = Writes::every(1, true);
            let spill = Cell::new(Some(writes.spill(&disk)));
            let members = [Member::Order(PlannedOrder {
                order: &order,
                keys: &[0, 1],
                carried: &[0, 1],
                spill: Some(&spill),
            })];
            let (host, threads) = (Host::default(), Threads::default());
            let mut received = Received::lanes(1, 0);
            let run = start(Fragment::of(&members, 2, &[0]), &threads, &mut received);
            assert!(drive(&run, 1, &host, &table, 7).is_some());
            drop(run);
            assert!(received[0].rows.is_empty());
            assert_eq!(disk.extents(), 0);
        }
    }

    #[test]
    fn a_lane_can_keep_its_own_rows() {
        let table = Table::new(100, 13, 1000);
        let order = order(&[true, false], None, true);
        let received = run(&[member(&order, &[0, 1], &[0, 1])], &[0, 1], 3, &table);
        let rows: Vec<_> = table.rows().collect();
        for (lane, received) in received.iter().enumerate() {
            let blocks = rows.chunks(7).skip(lane).step_by(3);
            let mut expected: Vec<_> = blocks.flatten().cloned().collect();
            expected.sort_by_key(|row| (std::cmp::Reverse(row[0]), row[1]));
            assert_same_order(&received.rows, &expected, &format!("lane {lane}"));
        }
    }

    /// The members above run on the ordered rows. A LIMIT among them ends the
    /// order.
    #[test]
    fn other_members_stand_on_either_side_of_an_order() {
        let table = Table::new(100, 13, 1000);
        let plus_one = plus_one();
        let ascending = order(&[false], None, false);
        let top = order(&[true, false], Some(20), false);
        for lanes in [1, 4] {
            // key + 1, of which the order hands on nothing else.
            let members = [
                Member::Expression(PlannedPipe::new(&plus_one, &[0], &[1])),
                member(&top, &[1, 0], &[1]),
                member(&ascending, &[0], &[0]),
                Member::Expression(PlannedPipe::new(&plus_one, &[0], &[])),
                Member::Limit(8),
            ];
            let received = run(&members, &[0], lanes, &table);
            let mut keys: Vec<_> = table.rows().map(|row| row[0]).collect();
            keys.sort();
            let expected: Vec<_> = keys[80..88]
                .iter()
                .map(|key| key.map(|key| key + 2))
                .collect();
            let rows = received[0].rows.iter().map(|row| row[0]);
            assert_eq!(rows.collect::<Vec<_>>(), expected, "{lanes} lanes");
        }
    }

    /// Without columns of TiForth, the host's rows still come in order.
    #[test]
    fn the_keys_need_not_be_handed_on() {
        let table = Table::new(50, 60, 1000);
        let order = order(&[false, false], None, false);
        let received = run(&[member(&order, &[0, 1], &[])], &[], 2, &table);
        let numbers = received[0].rows.iter().map(|row| row[0].unwrap());
        let keys = numbers.map(|number| {
            let row = (number - 1000) as usize;
            table.columns.each_ref().map(|column| column[row])
        });
        let keys: Vec<_> = keys.collect();
        assert_eq!(keys.len(), 50);
        assert!(keys.is_sorted());
    }

    #[test]
    fn a_failing_row_below_an_order_fails_the_run() {
        let mut table = Table::new(30, 13, 1000);
        table.columns[0][17] = Some(i64::MAX);
        let plus_one = plus_one();
        let order = order(&[false, false], Some(3), false);
        let members = [
            Member::Expression(PlannedPipe::new(&plus_one, &[0], &[1])),
            member(&order, &[1, 0], &[1]),
        ];
        let (host, threads) = (Host::default(), Threads::default());
        let mut received = Received::lanes(1, 0);
        let run = start(Fragment::of(&members, 2, &[0]), &threads, &mut received);
        assert!(drive(&run, 1, &host, &table, 7).is_some());
        drop(run);
        assert_eq!(received[0].conditions, [(1690, false)]);
        assert!(received[0].rows.is_empty());
    }

    #[test]
    fn a_key_without_an_order_is_declined() {
        // A geometry has no order, and no carrier either.
        let geometry = FieldType {
            tp: 255,
            ..bigint(0)
        };
        let failure = bind(&[geometry], &[Below::HOST], &[false], None, false, 5);
        assert_eq!(failure.err().unwrap().origin, b"tiforth_catalog_decline\0");
    }
}
