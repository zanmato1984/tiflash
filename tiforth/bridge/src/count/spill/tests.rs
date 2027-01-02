//! Keyed aggregates whose lanes put their groups into temporary files.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::thread;

use arrow_array::{ArrayRef, BinaryArray, Int64Array, RecordBatch};
use tiforth_pipeline::types::Batch;

use super::super::parallel::ParallelFragment;
use super::super::{
    BoundCount, CountCall, EOF, Error, FAILED, NativeCountPlan, OutputPage, Page, READS, WAITS,
    WRITES, input::scheduled_count_takes, scheduled_count_bind,
};
use super::*;
use crate::bound::Below;
use crate::failure::tests::{assert_failed, assert_failed_as};
use crate::failure::{FailureKind, take};
use crate::native_host::Granted;
use crate::native_type::FieldType;
use crate::spill::files::mock::Disk;
use crate::stages::{HostBarriers, testing::Threads};

/// A key and a value.
pub(crate) type Row = (Option<i64>, Option<i64>);
/// COUNT(*), COUNT(value), COUNT(DISTINCT value) and MAX(value) of a key.
pub(crate) type Totals = BTreeMap<Option<i64>, (i64, i64, i64, Option<i64>)>;

/// A host that tells every `every`-th caller to write.
pub(crate) struct Memory {
    every: usize,
    /// What the groups of a lane may take, or 0.
    lane_bytes: usize,
    pub asked: AtomicUsize,
    most: AtomicUsize,
    last: AtomicUsize,
    /// Pages that a lane has taken, and the ends of all input.
    pub written: AtomicUsize,
    pub ended: AtomicUsize,
}

impl Memory {
    pub fn new(every: usize) -> Self {
        Self {
            every,
            lane_bytes: 0,
            asked: AtomicUsize::new(0),
            most: AtomicUsize::new(0),
            last: AtomicUsize::new(0),
            written: AtomicUsize::new(0),
            ended: AtomicUsize::new(0),
        }
    }

    /// A host that tells a lane to write when its groups take more than
    /// `lane_bytes`.
    fn within(lane_bytes: usize) -> Self {
        Self {
            lane_bytes,
            ..Self::new(usize::MAX)
        }
    }

    pub fn spill(&self, disk: &Arc<Disk>) -> NativeCountSpill {
        unsafe extern "C" fn requested(state: *mut c_void, _: usize, held: usize) -> bool {
            let memory = unsafe { &*state.cast::<Memory>() };
            assert_eq!(memory.ended.load(SeqCst), 0);
            memory.most.fetch_max(held, SeqCst);
            memory.last.store(held, SeqCst);
            if memory.lane_bytes != 0 && held > memory.lane_bytes {
                return true;
            }
            (memory.asked.fetch_add(1, SeqCst) + 1).is_multiple_of(memory.every)
        }
        unsafe extern "C" fn written(state: *mut c_void, _: usize) {
            let memory = unsafe { &*state.cast::<Memory>() };
            assert_eq!(memory.ended.load(SeqCst), 0);
            memory.written.fetch_add(1, SeqCst);
        }
        unsafe extern "C" fn ended(state: *mut c_void) {
            let memory = unsafe { &*state.cast::<Memory>() };
            memory.ended.fetch_add(1, SeqCst);
        }
        NativeCountSpill {
            files: disk.files(0),
            lane_bytes: self.lane_bytes,
            pressure: Pressure {
                state: std::ptr::from_ref(self).cast_mut().cast(),
                requested,
                written,
                ended,
            },
        }
    }
}

pub(crate) unsafe extern "C" fn running(_: *mut c_void) -> bool {
    false
}

pub(crate) const BIGINT: FieldType = FieldType {
    tp: 8,
    flags: 0,
    width: 20,
    decimal: 0,
    collate: 63,
    array: 0,
};
/// The counts are NOT NULL.
const COUNT: FieldType = FieldType { flags: 1, ..BIGINT };

/// An aggregate over a key and a value, with result pages of 7 rows.
pub(crate) struct Opening<'a> {
    pub host: FlashCountHost,
    pub cancelled: unsafe extern "C" fn(*mut c_void) -> bool,
    pub execution: u32,
    pub groups: &'a [usize],
    pub value: FieldType,
    /// The kind of each function in [`CountCall`], and its result. All but COUNT(*)
    /// read the value.
    pub calls: &'a [(u32, FieldType)],
    /// What computes the key and the value in the fragment, if a member does.
    pub below: &'a [Below<'a>],
    /// Without them a run of `bound` feeds the lanes.
    pub barriers: Option<HostBarriers>,
    pub spill: Option<NativeCountSpill>,
}

impl Default for Opening<'_> {
    /// The aggregate of [`Totals`].
    fn default() -> Self {
        Self {
            host: FlashCountHost::granting(),
            cancelled: running,
            execution: 0,
            groups: &[0],
            value: BIGINT,
            calls: &[(0, COUNT), (2, COUNT), (3, COUNT), (6, BIGINT)],
            below: &[],
            barriers: None,
            spill: None,
        }
    }
}

impl Opening<'_> {
    /// The aggregate on `lanes` lanes, and the number of its output lanes.
    pub fn open(self, lanes: usize) -> Result<(Box<ParallelFragment>, usize), i32> {
        let (value, input) = ([1usize], [BIGINT, self.value]);
        let call = |&(kind, output_type): &(u32, FieldType)| CountCall {
            kind,
            arguments: value.as_ptr(),
            width: usize::from(kind != 0),
            output_type,
            concat: std::ptr::null(),
        };
        let calls: Vec<_> = self.calls.iter().map(call).collect();
        let outputs: Vec<_> = (0..self.groups.len()).collect();
        take();
        let declarations = NativeCountPlan {
            result_page_rows: 7,
            input: input.as_ptr(),
            input_width: input.len(),
            groups: self.groups.as_ptr(),
            group_count: self.groups.len(),
            output_groups: outputs.as_ptr(),
            output_group_count: self.groups.len(),
            calls: calls.as_ptr(),
            call_count: calls.len(),
            execution: self.execution,
            final_agg: self.execution != 3,
        };
        let mut plan: *mut BoundCount = std::ptr::null_mut();
        let status = unsafe { scheduled_count_bind(&declarations, &mut plan) };
        if status != 0 {
            return Err(status);
        }
        let mut plan = unsafe { Box::from_raw(plan) };
        if !self.below.is_empty() {
            assert_eq!(self.below.len(), input.len());
            let below = self.below.as_ptr();
            assert!(unsafe { scheduled_count_takes(&mut plan, &declarations, below) });
        }
        unsafe { plan.test_open(self.host, lanes, self.cancelled, self.barriers, self.spill) }
    }
}

/// Open the aggregate for the host to feed.
fn open(
    execution: u32,
    groups: &[usize],
    lanes: usize,
    threads: &Threads,
    spill: Option<NativeCountSpill>,
) -> Result<(Box<ParallelFragment>, usize), i32> {
    let all = Opening::default();
    Opening {
        execution,
        groups,
        // Auto (3) has no COUNT(DISTINCT).
        calls: if execution == 3 {
            &all.calls[3..]
        } else {
            all.calls
        },
        barriers: Some(threads.barriers()),
        spill,
        ..all
    }
    .open(lanes)
}

/// Run a lane on, with its storage jobs on another thread, as long as it waits.
fn settle(
    fragment: &ParallelFragment,
    lane: usize,
    mut status: Result<i32, Error>,
    again: &mut dyn FnMut() -> Result<i32, Error>,
) -> Result<i32, Error> {
    loop {
        match status? {
            READS | WRITES => {
                let io = thread::scope(|scope| {
                    let io = scope.spawn(|| fragment.run_io(lane).unwrap());
                    io.join().unwrap()
                });
                assert_eq!(io, 0);
            }
            WAITS => (),
            status => return Ok(status),
        }
        status = again();
    }
}

fn page_batch(fragment: &ParallelFragment, rows: &[Row]) -> Batch {
    let columns = [
        Int64Array::from_iter(rows.iter().map(|row| row.0)),
        Int64Array::from_iter(rows.iter().map(|row| row.1)),
    ];
    let columns = columns.map(|column| Arc::new(column) as _).to_vec();
    Batch::all(Arc::new(
        RecordBatch::try_new(fragment.input().schema.clone(), columns).unwrap(),
    ))
}

fn build(fragment: &ParallelFragment, lane: usize, pages: &[Vec<Row>]) -> Result<(), Error> {
    let batches = pages.iter().map(|rows| Some(page_batch(fragment, rows)));
    for batch in batches.chain([None]) {
        let status = fragment.feed(lane, batch);
        let status = settle(fragment, lane, status, &mut || fragment.resume(lane))?;
        assert_eq!(status, 0);
    }
    Ok(())
}

/// The pages of one output lane.
pub(crate) fn pages(fragment: &ParallelFragment, lane: usize) -> Result<Vec<RecordBatch>, Error> {
    let mut pages = Vec::new();
    loop {
        let mut page = Page::empty();
        let status = fragment.read(lane, &mut page);
        let status = settle(fragment, lane, status, &mut || {
            fragment.read(lane, &mut page)
        })?;
        if status == EOF {
            return Ok(pages);
        }
        assert_eq!(status, 0);
        let owner = unsafe { Box::from_raw(page.handle.cast::<OutputPage>()) };
        assert!((1..=7).contains(&page.rows));
        assert_eq!(owner.batch.num_rows(), page.rows);
        pages.push(owner.batch.as_ref().clone());
    }
}

/// The groups of one output lane.
pub(crate) fn read(
    fragment: &ParallelFragment,
    lane: usize,
    totals: &mut Totals,
) -> Result<(), Error> {
    for page in pages(fragment, lane)? {
        let columns: Vec<&Int64Array> = (page.columns().iter())
            .map(|column| column.as_any().downcast_ref().unwrap())
            .collect();
        let cell = |column: usize, row| {
            let column = columns[column];
            arrow_array::Array::is_valid(column, row).then(|| column.value(row))
        };
        for row in 0..page.num_rows() {
            let count = |column| cell(column, row).unwrap();
            let total = (count(1), count(2), count(3), cell(4, row));
            assert_eq!(totals.insert(cell(0, row), total), None, "a group twice");
        }
    }
    Ok(())
}

fn expected(lanes: &[Vec<Vec<Row>>]) -> Totals {
    totals(lanes.iter().flatten().flatten().copied())
}

pub(crate) fn totals(rows: impl IntoIterator<Item = Row>) -> Totals {
    let mut values: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for (key, value) in rows {
        values.entry(key).or_default().push(value);
    }
    let total = |values: Vec<Option<i64>>| {
        let valid: Vec<_> = values.iter().copied().flatten().collect();
        let distinct = valid.iter().collect::<BTreeSet<_>>().len();
        let max = valid.iter().copied().max();
        (
            values.len() as i64,
            valid.len() as i64,
            distinct as i64,
            max,
        )
    };
    values
        .into_iter()
        .map(|(key, rows)| (key, total(rows)))
        .collect()
}

/// Pages for each lane: most keys come once or twice, some in every page.
fn input(lanes: usize, pages: usize, rows: usize) -> Vec<Vec<Vec<Row>>> {
    let row = |at: usize| {
        let at = at as i64;
        let key = match at % 5 {
            0 => at % 35,
            _ => at.wrapping_mul(7919) % 3001,
        };
        (
            (at % 97 != 0).then_some(key),
            (at % 11 != 0).then_some(at % 13),
        )
    };
    let page = |lane, page| {
        let first = (page * lanes + lane) * rows;
        (first..first + rows).map(row).collect()
    };
    (0..lanes)
        .map(|lane| (0..pages).map(|at| page(lane, at)).collect())
        .collect()
}

/// Run the lanes of the aggregate at the same time, and return its groups.
fn run(
    execution: u32,
    lanes: &[Vec<Vec<Row>>],
    spill: Option<NativeCountSpill>,
) -> Result<Totals, Error> {
    let threads = Threads::default();
    let spills = spill.is_some();
    let (mut fragment, outputs) = open(execution, &[0], lanes.len(), &threads, spill).unwrap();
    assert_eq!(outputs, lanes.len());
    thread::scope(|scope| {
        let builds: Vec<_> = lanes
            .iter()
            .enumerate()
            .map(|(lane, pages)| {
                let fragment = &fragment;
                scope.spawn(move || build(fragment, lane, pages))
            })
            .collect();
        builds
            .into_iter()
            .try_for_each(|build| build.join().unwrap())
    })?;
    let readers = fragment.publish()?;
    // Only groups in files need all lanes.
    assert!(readers == outputs || !spills && (1..outputs).contains(&readers));
    let mut totals = Totals::new();
    for lane in 0..readers {
        read(&fragment, lane, &mut totals)?;
    }
    Ok(totals)
}

/// Every file is gone, and so is the host's service.
fn assert_released(disk: &Arc<Disk>) {
    assert_eq!(disk.extents(), 0);
    assert_eq!(Arc::strong_count(disk), 1);
}

#[test]
fn lanes_return_the_groups_that_they_wrote() {
    for lanes in [1, 3] {
        let input = input(lanes, 6, 5600);
        let expected = expected(&input);
        // A lane asks about six times for a page.
        for every in [1, 2, 7, 20, usize::MAX] {
            let (disk, memory) = (Arc::new(Disk::default()), Memory::new(every));
            let totals = run(0, &input, Some(memory.spill(&disk))).unwrap();
            assert_eq!(totals, expected, "{lanes} lanes, every {every}");
            assert_eq!(disk.appends.load(SeqCst) > 0, every != usize::MAX);
            assert_eq!(disk.reads.load(SeqCst) > 0, every != usize::MAX);
            assert_released(&disk);
        }
        assert_eq!(run(0, &input, None).unwrap(), expected);
    }
}

/// Each of 50 runs has a share of the read-ahead that is hardly more than a page, and a
/// merge wants four of its pages. They are too large to wait for others, so the operator
/// takes them one by one, and still one read has them all.
#[test]
fn a_merge_reads_at_once_what_it_wants() {
    const BLOB: FieldType = FieldType {
        tp: 252,
        width: -1,
        ..BIGINT
    };
    const RUNS: usize = 50;
    // A merge has those of one partition of sixteen.
    const GROUPS: usize = 64;
    let key = |at: usize| (at * 7919 % GROUPS) as i64;
    let value = |at: usize| {
        let mut value: Vec<u8> = (0..9000).map(|n| (n * 31 + at * 7) as u8).collect();
        value[..8].copy_from_slice(&(at as u64 * 0x1E37_79B9).to_be_bytes());
        value
    };
    let (disk, memory) = (Arc::new(Disk::default()), Memory::new(4));
    let threads = Threads::default();
    let (mut fragment, _) = Opening {
        value: BLOB,
        calls: &[(6, BLOB)],
        barriers: Some(threads.barriers()),
        spill: Some(NativeCountSpill {
            files: disk.files(720 << 10),
            ..memory.spill(&disk)
        }),
        ..Opening::default()
    }
    .open(1)
    .unwrap();
    // The host asks for a run after every second page.
    let batches = (0..2 * RUNS).map(|page| {
        let rows = page * GROUPS / 2..(page + 1) * GROUPS / 2;
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values(rows.clone().map(key))),
            Arc::new(BinaryArray::from_iter_values(rows.map(value))),
        ];
        let schema = fragment.input().schema.clone();
        Batch::all(Arc::new(RecordBatch::try_new(schema, columns).unwrap()))
    });
    for batch in batches.map(Some).chain([None]) {
        let status = fragment.feed(0, batch);
        let status = settle(&fragment, 0, status, &mut || fragment.resume(0)).unwrap();
        assert_eq!(status, 0);
    }
    fragment.publish().unwrap();
    let mut largest = BTreeMap::new();
    for page in pages(&fragment, 0).unwrap() {
        let keys: &Int64Array = page.column(0).as_any().downcast_ref().unwrap();
        let values: &BinaryArray = page.column(1).as_any().downcast_ref().unwrap();
        let groups = keys.values().iter().zip(values.iter().flatten());
        for (&key, value) in groups {
            assert_eq!(largest.insert(key, value.to_vec()), None, "a group twice");
        }
    }
    drop(fragment);
    // The last run has the largest value of each.
    let last = GROUPS * (RUNS - 1)..GROUPS * RUNS;
    assert_eq!(largest, last.map(|at| (key(at), value(at))).collect());
    // One read for each partition of a run, and a few for what the share has of the next.
    let reads = disk.reads.load(SeqCst);
    assert!(reads < 20 * RUNS, "{reads} reads");
    let (read, stored) = (disk.read_bytes.load(SeqCst), disk.stored_bytes());
    assert!(read < stored + stored / 20, "{read} of {stored} bytes");
    assert_released(&disk);
}

/// TiFlash gives each lane of a fine-grained shuffle its own keys. The aggregate
/// of such a lane is a fragment of its own.
#[test]
fn a_lone_lane_of_a_transform_writes_its_groups() {
    let input = input(1, 5, 4000);
    for every in [3, usize::MAX] {
        let (disk, memory) = (Arc::new(Disk::default()), Memory::new(every));
        let totals = run(1, &input, Some(memory.spill(&disk))).unwrap();
        assert_eq!(totals, expected(&input));
        assert_eq!(disk.appends.load(SeqCst) > 0, every == 3);
        assert_released(&disk);
    }
}

#[test]
fn a_lane_without_input_asks_for_nothing() {
    let (disk, memory) = (Arc::new(Disk::default()), Memory::new(1));
    let mut input = input(3, 2, 300);
    input[1].clear();
    let totals = run(0, &input, Some(memory.spill(&disk))).unwrap();
    assert_eq!(totals, expected(&input));

    let (idle, asked) = (Arc::new(Disk::default()), Memory::new(1));
    let totals = run(0, &[vec![], vec![]], Some(asked.spill(&idle))).unwrap();
    assert!(totals.is_empty());
    assert_eq!(asked.asked.load(SeqCst), 0);
    for disk in [disk, idle] {
        assert_released(&disk);
    }
}

/// The host hears what the groups of a lane take, and that a write gives it back.
#[test]
fn a_lane_tells_what_it_holds() {
    let distinct = |first: i64| (first..first + 8000).map(|key| (Some(key), None)).collect();
    let pages: Vec<Vec<Row>> = (0..8).map(|page| distinct(page * 8000)).collect();
    let threads = Threads::default();
    let held = |every| {
        let (disk, memory) = (Arc::new(Disk::default()), Memory::new(every));
        let (fragment, _) = open(0, &[0], 1, &threads, Some(memory.spill(&disk))).unwrap();
        let mut held = Vec::new();
        for page in &pages {
            let status = fragment.feed(0, Some(page_batch(&fragment, page)));
            settle(&fragment, 0, status, &mut || fragment.resume(0)).unwrap();
            held.push(memory.last.load(SeqCst));
        }
        (held, memory.most.load(SeqCst))
    };
    let (grown, most) = held(usize::MAX);
    assert!(grown.is_sorted(), "{grown:?}");
    assert!(most >= 64_000 * size_of::<i64>(), "{most}");
    let (_, bounded) = held(8);
    assert!(bounded < most / 4, "{bounded} of {most}");
}

/// A table that doubles is in memory twice. A lane writes its groups if the new one
/// would be larger than its share, so that they never take more than the share and
/// one old table, which is half as large. A limit of the host holds for both tables,
/// and to be refused the new one is no failure.
#[test]
fn a_lane_writes_its_groups_before_they_grow_beyond_its_share() {
    const ROWS: i64 = 8000;
    let pages: Vec<Vec<Row>> = (0..32)
        .map(|page| (page * ROWS..(page + 1) * ROWS).map(|key| (Some(key), Some(key))))
        .map(Iterator::collect)
        .collect();
    let expected = totals(pages.iter().flatten().copied());
    let all = Opening::default();
    let run = |pages: &[Vec<Row>], lane_bytes, limit| {
        let (disk, memory) = (Arc::new(Disk::default()), Memory::within(lane_bytes));
        let threads = Threads::default();
        let granted = Granted {
            limit,
            ..Granted::default()
        };
        let (mut fragment, _) = Opening {
            host: FlashCountHost::counting(&granted),
            // No DISTINCT: its members grow on their own.
            calls: &[all.calls[0], all.calls[1], all.calls[1], all.calls[3]],
            barriers: Some(threads.barriers()),
            spill: Some(memory.spill(&disk)),
            ..Opening::default()
        }
        .open(1)
        .unwrap();
        build(&fragment, 0, pages).unwrap();
        let most = granted.most.load(SeqCst);
        fragment.publish().unwrap();
        let mut totals = Totals::new();
        read(&fragment, 0, &mut totals).unwrap();
        let written = disk.appends.load(SeqCst);
        drop(fragment);
        assert_released(&disk);
        (totals, most, written)
    };
    let values = |totals: Totals| -> Vec<_> {
        let value = |(key, (rows, valid, _, max))| (key, rows, valid, max);
        totals.into_iter().map(value).collect()
    };
    let expected = values(expected);
    let (totals, unbounded, written) = run(&pages, 0, 0);
    assert_eq!(values(totals), expected);
    assert_eq!(written, 0);
    // What the pages take beside the tables: as many rows of one group.
    let alike = vec![vec![(Some(1), Some(1)); ROWS as usize]; pages.len()];
    let (_, other, _) = run(&alike, 0, 0);
    assert!(other < unbounded / 20, "{other} of {unbounded}");
    for share in [unbounded / 3, unbounded / 5, unbounded / 9] {
        let (totals, most, written) = run(&pages, share, 0);
        assert_eq!(values(totals), expected);
        assert!(written > 0);
        assert!(most <= share + share / 2 + other, "{most} of {share}");
    }
    // Room for the largest table, but not for the one before it as well. No share
    // stands against that, or one that the table fits in.
    for share in [0, unbounded] {
        let (totals, _, written) = run(&pages, share, unbounded * 3 / 4);
        assert_eq!(values(totals), expected);
        assert!(written > 0);
    }
}

#[test]
fn a_failed_file_fails_the_aggregate() {
    let input = input(1, 4, 5600);
    for appends in [0, 1, 5] {
        let (disk, memory) = (Arc::new(Disk::failing_after(appends)), Memory::new(3));
        let error = run(0, &input, Some(memory.spill(&disk))).unwrap_err();
        assert!(
            error.to_string().contains("TiFlash failed to spill"),
            "{error}"
        );
        assert_released(&disk);
    }

    let (disk, memory) = (Arc::new(Disk::default()), Memory::new(3));
    let threads = Threads::default();
    let (mut fragment, _) = open(0, &[0], 1, &threads, Some(memory.spill(&disk))).unwrap();
    build(&fragment, 0, &input[0]).unwrap();
    fragment.publish().unwrap();
    disk.damage();
    let error = read(&fragment, 0, &mut Totals::new()).unwrap_err();
    assert!(error.to_string().contains("spilled run"), "{error}");
    drop(fragment);
    assert_released(&disk);
}

/// A lane that the host abandons gives back its files, also before the work of its
/// last status.
#[test]
fn an_abandoned_lane_gives_back_its_files() {
    let input = input(1, 1, 5600);
    let threads = Threads::default();
    for jobs in 0..4 {
        let (disk, memory) = (Arc::new(Disk::default()), Memory::new(1));
        let (fragment, _) = open(0, &[0], 1, &threads, Some(memory.spill(&disk))).unwrap();
        let batch = page_batch(&fragment, &input[0][0]);
        let mut status = fragment.feed(0, Some(batch)).unwrap();
        for _ in 0..jobs {
            assert_eq!(status, WRITES);
            fragment.run_io(0).unwrap();
            assert!(fragment.run_io(0).is_err());
            status = fragment.resume(0).unwrap();
        }
        drop(fragment);
        assert_released(&disk);
    }
}

#[test]
fn an_aggregate_that_never_spills_takes_no_files() {
    let threads = Threads::default();
    // Without a key there is one group. Auto (3) flushes a full table.
    for (execution, groups) in [(0, &[][..]), (1, &[]), (3, &[0])] {
        let (disk, memory) = (Arc::new(Disk::default()), Memory::new(1));
        let failed = open(execution, groups, 1, &threads, Some(memory.spill(&disk)));
        assert_eq!(failed.err(), Some(FAILED));
        assert_failed_as(
            FailureKind::Mismatch,
            "temporary files for an aggregate that never spills",
        );
        assert_released(&disk);
    }
    // The transform of a fine-grained shuffle has its own entry without files.
    assert!(open(1, &[0], 1, &threads, None).is_err());
    assert_failed("scheduled COUNT: COUNT requires a blocking sink");
}
