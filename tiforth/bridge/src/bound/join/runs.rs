//! Joins as TiFlash runs them: one fragment builds the join and another one
//! probes it, each with lanes of its own.
use super::super::plan::tests::{
    bigint, comparison, conditions, next_is_less, plus_one, unmatched,
};
use super::super::stream::{
    Built, Fragment, HostLane, Member, PipeCall, PlannedPipe, PushStatus, Run, Sink,
};
use super::tests::{equal, join as inner};
use super::*;
use crate::arrays;
use crate::count::testing::{Memory, Opening, Totals, read, totals};
use crate::host_rows::{Rows, testing};
use crate::memory::FlashMemory;
use crate::spill::files::mock::Disk;
use crate::stages::{HostBarriers, testing::Threads};
use std::ffi::c_void;
use std::sync::atomic::Ordering;
use tiforth_host_binding::ScalarSig;

pub(in crate::bound) type Row = Vec<Option<i64>>;

/// Two BIGINT columns that TiForth reads. The host keeps the number of each row,
/// counted from `first`.
pub(in crate::bound) struct Table {
    pub columns: [Vec<Option<i64>>; 2],
    pub first: i64,
    /// Whether the host's blocks have room for many more rows.
    pub loose: bool,
}

impl Table {
    /// `rows` rows with keys that repeat and some that are NULL.
    pub fn new(rows: usize, keys: i64, first: i64) -> Self {
        let key = |row: usize| (row % 7 != 3).then_some((row as i64 * 5 + first) % keys);
        let value = |row: usize| (row % 11 != 4).then_some((row as i64 * 3) % 8);
        Self {
            columns: [(0..rows).map(key).collect(), (0..rows).map(value).collect()],
            first,
            loose: false,
        }
    }

    pub fn rows(&self) -> impl Iterator<Item = Row> + '_ {
        (0..self.columns[0].len()).map(|row| {
            let id = Some(self.first + row as i64);
            vec![self.columns[0][row], self.columns[1][row], id]
        })
    }
}

/// The host's side of one lane.
#[derive(Default)]
pub(in crate::bound) struct Received {
    sources: usize,
    /// The computed columns of each row and then the host's numbers.
    pub rows: Vec<Row>,
    pub pages: Vec<usize>,
    /// The rows that each member handed on.
    pub handed_on: Vec<usize>,
    /// The code of each condition, and whether it is a warning.
    pub conditions: Vec<(u16, bool)>,
    /// The host wants no page after the first one.
    one_page: bool,
}

unsafe extern "C" fn write(
    state: *mut c_void,
    outputs: *const arrays::Output,
    width: usize,
    rows: usize,
    sources: *const Rows,
) -> i32 {
    let received = unsafe { &mut *state.cast::<Received>() };
    let number = |value: Option<arrow_buffer::i256>| value.map(|value| value.as_i128() as i64);
    let mut columns: Vec<Row> = (0..width)
        .map(|column| unsafe { arrays::native::values(&*outputs.add(column), rows) }.1)
        .map(|values| values.into_iter().map(number).collect())
        .collect();
    let kept = 0..received.sources;
    columns.extend(kept.map(|source| unsafe { testing::numbers(&*sources.add(source)) }));
    assert!(columns.iter().all(|column| column.len() == rows));
    received.pages.push(rows);
    let row = |row| columns.iter().map(|column| column[row]).collect();
    received.rows.extend((0..rows).map(row));
    if received.one_page { 2 } else { 0 }
}

unsafe extern "C" fn called(state: *mut c_void, call: PipeCall) {
    let received = unsafe { &mut *state.cast::<Received>() };
    let members = received.handed_on.len().max(call.member + 1);
    received.handed_on.resize(members, 0);
    received.handed_on[call.member] += call.rows;
}

unsafe extern "C" fn condition(
    state: *mut c_void,
    warning: bool,
    code: u16,
    _: *const u8,
    _: *const u8,
    _: usize,
) {
    let received = unsafe { &mut *state.cast::<Received>() };
    received.conditions.push((code, warning));
}

impl Received {
    pub fn lanes(count: usize, sources: usize) -> Vec<Self> {
        let lane = || Self {
            sources,
            ..Self::default()
        };
        (0..count).map(|_| lane()).collect()
    }

    fn host_lanes(lanes: &mut [Self]) -> Vec<HostLane> {
        let lane = |lane: &mut Self| HostLane {
            memory: FlashMemory::system(),
            sink: Sink::new(std::ptr::from_mut(lane).cast(), write, called, condition),
        };
        lanes.iter_mut().map(lane).collect()
    }
}

/// Offer the rows of `table` to the lanes of `run`, each on a thread, in blocks
/// of `block` rows. Returns the failure of any lane.
pub(in crate::bound) fn drive(
    run: &Run,
    lanes: usize,
    host: &testing::Host,
    table: &Table,
    block: usize,
) -> Option<Failure> {
    let rows = table.columns[0].len();
    let lane = |lane: usize| -> Result<(), Failure> {
        let finish = |mut status: PushStatus| -> Result<(), Failure> {
            loop {
                match status {
                    PushStatus::More | PushStatus::Waiting => {}
                    PushStatus::Reads | PushStatus::Writes => run.run_io(lane)?,
                    _ => return Ok(()),
                }
                status = run.resume(lane)?;
            }
        };
        for first in (0..rows).step_by(block).skip(lane).step_by(lanes) {
            let taken = first..rows.min(first + block);
            let columns = table.columns.each_ref();
            let columns = columns.map(|column| &column[taken.clone()]);
            let page = match table.loose {
                true => arrays::testing::loose_block(&columns),
                false => arrays::testing::block(&columns),
            };
            let numbers = |_: &_| {
                taken
                    .clone()
                    .map(|row| Some(table.first + row as i64))
                    .collect()
            };
            let kept: Vec<_> = run.sources().columns().iter().map(numbers).collect();
            let kept = if kept.is_empty() {
                Default::default()
            } else {
                host.page(run.sources(), kept)
            };
            if run.limit_satisfied() || run.settled() {
                break;
            }
            finish(run.offer(lane, Some((page, kept)))?)?;
        }
        finish(run.offer(lane, None)?)
    };
    std::thread::scope(|scope| {
        let threads: Vec<_> = (0..lanes).map(|at| scope.spawn(move || lane(at))).collect();
        let ends = threads
            .into_iter()
            .map(|thread| thread.join().unwrap().err());
        ends.fold(None, Option::or)
    })
}

/// A page of BIGINT columns, and whether each can be NULL.
struct Page<'a> {
    types: Vec<FieldType>,
    results: Vec<Below<'a>>,
    sources: Vec<host_rows::Columns>,
}

impl Page<'_> {
    fn new(columns: usize, sources: &Sources) -> Self {
        let sources = sources.columns().iter().cloned();
        Self {
            types: vec![bigint(0); columns],
            results: vec![Below::HOST; columns],
            sources: sources.map(Into::into).collect(),
        }
    }

    /// Calls `with` with the page as the host states it.
    fn stated<T>(&self, with: impl FnOnce(&NativePage<'_>) -> T) -> T {
        let sources: Vec<_> = self.sources.iter().map(std::ptr::from_ref).collect();
        with(&NativePage {
            types: self.types.as_ptr(),
            results: self.results.as_ptr(),
            width: self.types.len(),
            sources: sources.as_ptr(),
            source_count: sources.len(),
        })
    }
}

fn make(native: &NativeJoin, left: &Page<'_>, right: &Page<'_>, page_rows: usize) -> Arc<Join> {
    make_spilling(native, [left, right], page_rows, None)
}

fn make_spilling(
    native: &NativeJoin,
    [left, right]: [&Page<'_>; 2],
    page_rows: usize,
    spill: Option<NativeSpill>,
) -> Arc<Join> {
    let join = left.stated(|left| {
        right.stated(|right| unsafe { Join::new(native, [left, right], page_rows, spill) })
    });
    Arc::new(join.unwrap_or_else(|failure| panic!("{failure:?}")))
}

/// Keep up to `target_build_bytes` of a build input in memory.
/// The host allows `allowed` bytes at any time.
fn spill(disk: &Arc<Disk>, target_build_bytes: usize, allowed: usize) -> NativeSpill {
    unsafe extern "C" fn same(allowed: *mut c_void, _: usize) -> usize {
        allowed.addr()
    }
    NativeSpill {
        files: disk.files(0),
        target_build_bytes,
        pressure: Pressure {
            build: std::ptr::without_provenance_mut(allowed),
            allowed: same,
        },
        max_page_rows: 5,
        max_restore_rounds: 2,
    }
}

/// What a join of the columns 0 of both sides returns.
struct Case {
    mode: JoinMode,
    build_left: bool,
    /// The conditions `key < value` on each side alone.
    filters: [bool; 2],
    /// The condition `left value < right value`.
    pair: bool,
}

impl Case {
    fn returned(&self) -> [bool; 2] {
        use JoinMode::*;
        let [probe, build] = match self.mode {
            Inner | ProbeOuter | BuildOuter | FullOuter => [true, true],
            Semi | Anti | Mark | AntiMark => [true, false],
            _ => [false, true],
        };
        if self.build_left {
            [build, probe]
        } else {
            [probe, build]
        }
    }

    /// The rows that a nested loop finds: the values of the returned sides, the
    /// mark, and the row numbers of the probe and of the build side.
    fn expected(&self, left: &Table, right: &Table) -> Vec<Row> {
        use JoinMode::*;
        let less = |a: Option<i64>, b: Option<i64>| a.zip(b).is_some_and(|(a, b)| a < b);
        let sides = [left, right].map(|table| table.rows().collect::<Vec<_>>());
        let passes = |side: usize, row: &Row| !self.filters[side] || less(row[0], row[1]);
        let matches = |a: &Row, b: &Row| {
            a[0].is_some()
                && a[0] == b[0]
                && passes(0, a)
                && passes(1, b)
                && (!self.pair || less(a[1], b[1]))
        };
        let build = usize::from(!self.build_left);
        let absent = vec![None; 3];
        let returned = self.returned();
        let row = |a: &Row, b: &Row, mark: Option<bool>| {
            let of = [a, b];
            let mut row: Row = (0..2)
                .filter(|&side| returned[side])
                .map(|side| of[side][1])
                .collect();
            row.extend(mark.map(|mark| Some(i64::from(mark))));
            let order = [1 - build, build];
            row.extend(
                order
                    .into_iter()
                    .filter(|&side| returned[side])
                    .map(|side| of[side][2]),
            );
            row
        };
        let mut rows = Vec::new();
        if returned == [true, true] {
            let pairs = sides[0]
                .iter()
                .flat_map(|a| sides[1].iter().map(move |b| (a, b)));
            rows.extend(
                pairs
                    .filter(|(a, b)| matches(a, b))
                    .map(|(a, b)| row(a, b, None)),
            );
        }
        for side in 0..2 {
            let partner = |own: &Row| {
                (sides[1 - side].iter()).any(|other| match side {
                    0 => matches(own, other),
                    _ => matches(other, own),
                })
            };
            let alone = match self.mode {
                Inner => false,
                ProbeOuter => side != build,
                BuildOuter => side == build,
                FullOuter => true,
                _ => returned[side],
            };
            for own in sides[side].iter().filter(|_| alone) {
                let found = partner(own);
                let (kept, mark) = match self.mode {
                    Semi | BuildSemi => (found, None),
                    Mark => (true, Some(found)),
                    AntiMark => (true, Some(!found)),
                    _ => (!found, None),
                };
                if kept {
                    let of = [own, &absent];
                    rows.push(row(of[side], of[1 - side], mark));
                }
            }
        }
        rows
    }
}

pub(in crate::bound) fn sorted(mut rows: Vec<Row>) -> Vec<Row> {
    rows.sort();
    rows
}

/// TiForth evaluates `key < value` for every row of a side and keeps them all.
fn flagging(filter: &Plan) -> Member<'_> {
    Member::Expression(PlannedPipe {
        flags: true,
        ..PlannedPipe::new(filter, &[0, 1], &[])
    })
}

pub(in crate::bound) fn start(
    fragment: Fragment<'_>,
    threads: &Threads,
    lanes: &mut [Received],
) -> Run {
    let barriers = Some(threads.barriers());
    Run::start_fragment(fragment, barriers, Received::host_lanes(lanes)).unwrap()
}

/// Build `join` from the two columns of `table` on two lanes.
fn build(join: &Arc<Join>, sources: &Sources, host: &testing::Host, table: &Table) {
    let (threads, mut lanes) = (Threads::default(), Received::lanes(2, 0));
    let fragment = Fragment {
        sources: sources.clone(),
        kept: None,
        build: Some((Built::Join(join), &[0, 1])),
        ..Fragment::of(&[], 2, &[])
    };
    let run = start(fragment, &threads, &mut lanes);
    assert_eq!(
        drive(&run, 2, host, table, 8).map(|failure| failure.text),
        None
    );
}

/// Of the 45 or 60 rows of a build input, this leaves some in memory in every
/// mode. The table of a semi or anti join takes the least for a row.
const PART: usize = 3000;

/// The run that probes is there before the one that builds, as for a pipeline
/// with fine grained shuffle.
#[test]
fn every_mode_returns_the_rows_of_a_nested_loop() {
    std::thread::scope(|scope| {
        for (number, mode) in MODES.into_iter().enumerate() {
            scope.spawn(move || returns_the_rows_of_a_nested_loop(number as u32, mode));
        }
    });
}

fn returns_the_rows_of_a_nested_loop(number: u32, mode: JoinMode) {
    let less = conditions(&[ScalarSig::LT_INT]);
    let tables = |bits: usize| {
        let rows = |rows, empty: usize| if bits >> 4 == empty { 0 } else { rows };
        let left = Table::new(rows(60, 1), 13, 1000);
        [left, Table::new(rows(45, 2), 11, 2000)]
    };
    let keys = [equal(0, 0)];
    // Both inputs have rows, or the left or the right one has none. The
    // build input stays in memory, or none or a part of it does, as the target or
    // the host wants it.
    const MAX: usize = usize::MAX;
    let kept = [None, Some([1, MAX]), Some([PART, MAX]), Some([MAX, PART])];
    let mut whole = 0;
    let mut in_memory = None;
    for (bits, kept_bytes) in (0..48).flat_map(|bits| kept.map(|kept| (bits, kept))) {
        let tables = tables(bits);
        let set = |bit: usize| bits >> bit & 1 != 0;
        let case = Case {
            mode,
            build_left: set(0),
            filters: [set(1), set(2)],
            pair: set(3),
        };
        let lanes = [(1, 1), (3, 2)][usize::from(set(0) ^ set(3))];
        let context = format!("{mode:?} {bits:06b} {kept_bytes:?}");
        let host = testing::Host::default();
        let sources = [host.sources(&[true]), host.sources(&[true])];
        let width = |side: usize| 2 + usize::from(case.filters[side]);
        let returned = case.returned();
        let marks = matches!(mode, JoinMode::Mark | JoinMode::AntiMark);
        let output: Vec<_> = [
            returned[0].then_some(1),
            returned[1].then_some(width(0) + 1),
            marks.then_some(NO_COLUMN),
        ]
        .into_iter()
        .flatten()
        .collect();
        let places = [1, width(0) + 1];
        let flag = |side: usize| if case.filters[side] { 2 } else { NO_COLUMN };
        let native = NativeJoin {
            mode: number,
            build_left: case.build_left,
            keys: keys.as_ptr(),
            key_count: 1,
            left_filter: flag(0),
            right_filter: flag(1),
            conditions: if case.pair { &less } else { std::ptr::null() },
            condition_places: places.as_ptr(),
            condition_place_count: 2,
            in_equalities: 0,
            output: output.as_ptr(),
            output_count: output.len(),
        };
        let pages = [0, 1].map(|side| {
            let mut page = Page::new(width(side), &sources[side]);
            if case.filters[side] {
                page.results[2] = Below::PASSED;
            }
            page
        });
        let disk = Arc::new(Disk::default());
        let files = kept_bytes.map(|[target, allowed]| spill(&disk, target, allowed));
        let join = make_spilling(&native, pages.each_ref(), 7, files);
        drop(pages);

        let (build, probe) = (usize::from(!case.build_left), usize::from(case.build_left));
        let mut members: Vec<_> = case.filters[probe]
            .then(|| flagging(&less))
            .into_iter()
            .collect();
        members.push(Member::Join(&join));
        let exports: Vec<_> = (0..output.len()).collect();
        let kept = join.named().len();
        assert_eq!(kept, returned.iter().filter(|&&side| side).count());
        let mut probed = Received::lanes(lanes.0, kept);
        let probe_threads = Threads::default();
        let fragment = Fragment {
            sources: sources[probe].clone(),
            ..Fragment::of(&members, 2, &exports)
        };
        let probe_run = start(fragment, &probe_threads, &mut probed);

        let members: Vec<_> = case.filters[build]
            .then(|| flagging(&less))
            .into_iter()
            .collect();
        let slots: Vec<_> = (0..width(build)).collect();
        let mut built = Received::lanes(lanes.1, 0);
        let build_threads = Threads::default();
        let fragment = Fragment {
            sources: sources[build].clone(),
            kept: None,
            build: Some((Built::Join(&join), &slots)),
            ..Fragment::of(&members, 2, &[])
        };
        let build_run = start(fragment, &build_threads, &mut built);
        drop(sources);
        let failure = drive(&build_run, lanes.1, &host, &tables[build], 8);
        assert!(failure.is_none(), "{context}: {failure:?}");
        drop(build_run);
        let build_rows = tables[build].columns[0].len();
        let stored = disk.stored_bytes();
        match kept_bytes {
            None => assert_eq!(stored, 0, "{context}"),
            Some([1, _]) => {
                assert_eq!(stored > 0, build_rows > 0, "{context}");
                whole = stored;
            }
            Some(_) if build_rows == 0 => assert_eq!(stored, 0, "{context}"),
            Some(_) => assert!(0 < stored && stored < whole, "{context}: {stored} {whole}"),
        }
        // No probe row has a partner, and no other row is asked for.
        use JoinMode::*;
        let settled =
            build_rows == 0 && matches!(mode, Inner | BuildOuter | Semi | BuildSemi | BuildAnti);
        assert_eq!(probe_run.settled(), settled, "{context}");
        let failure = drive(&probe_run, lanes.0, &host, &tables[probe], 9);
        assert!(failure.is_none(), "{context}: {failure:?}");
        drop(probe_run);
        assert!(built.iter().all(|lane| lane.rows.is_empty()));
        assert!(
            probed
                .iter()
                .all(|lane| lane.pages.iter().all(|&rows| rows <= 7))
        );
        let rows = probed.into_iter().flat_map(|lane| lane.rows).collect();
        assert_eq!(
            sorted(rows),
            sorted(case.expected(&tables[0], &tables[1])),
            "{context}"
        );
        assert_eq!(disk.extents(), 0, "{context}");
        let stats = join.stats();
        assert_eq!(stats.spilled, stored > 0, "{context}");
        // A join that stops at the first partner of a row takes the partners in the
        // order in which the lanes brought them.
        let fixed = !case.pair || matches!(mode, Inner | ProbeOuter | BuildOuter | FullOuter);
        let counted = (stats.table_rows, fixed.then_some(stats.joined_rows));
        if kept_bytes.is_none() {
            in_memory = Some(counted);
        }
        assert_eq!(Some(counted), in_memory, "{context}");
        // At most the rows of the build input that have a key.
        let keys = tables[build].columns[0].iter().flatten().count() as u64;
        assert!(stats.table_rows <= keys, "{context}: {stats:?}");
        if !case.filters[0] && !case.filters[1] {
            assert_eq!(stats.table_rows, keys, "{context}");
        }
        assert_eq!(stats.table_bytes > 0, stats.table_rows > 0, "{context}");
        assert_eq!(stats.peak_build_bytes > 0, build_rows > 0, "{context}");
        // The join itself still knows the two sources.
        assert_eq!(host.held(), 2, "{context}");
        drop(join);
        assert_eq!(host.held(), 0, "{context}");
    }
}

/// The rows that the build side of a join has alone come last, after the probe has
/// ended on all lanes. An aggregate above reads them with the others, also when
/// both have files.
#[test]
fn an_aggregate_reads_all_that_a_join_returns() {
    let [left, right] =
        [(60, 13, 1000), (45, 11, 2000)].map(|(rows, keys, first)| Table::new(rows, keys, first));
    let case = |mode| Case {
        mode,
        build_left: false,
        filters: [false; 2],
        pair: false,
    };
    for (number, mode) in [(0, JoinMode::Inner), (3, JoinMode::FullOuter)] {
        // The values of both sides.
        let rows = case(mode).expected(&left, &right);
        let expected = totals(rows.iter().map(|row| (row[0], row[1])));
        for (lanes, spills) in [(1, false), (3, false), (3, true)] {
            let context = format!("{mode:?}, {lanes} lanes, {spills}");
            let (disk, memory) = (Arc::new(Disk::default()), Memory::new(2));
            let host = testing::Host::default();
            let sources = [host.sources(&[true]), host.sources(&[true])];
            let keys = [equal(0, 0)];
            let native = NativeJoin {
                mode: number,
                ..inner(&keys, &[1, 3])
            };
            let pages = [0, 1].map(|side| Page::new(2, &sources[side]));
            let files = spills.then(|| spill(&disk, 1, usize::MAX));
            let join = make_spilling(&native, pages.each_ref(), 7, files);
            build(&join, &sources[1], &host, &right);
            let opening = Opening {
                spill: spills.then(|| memory.spill(&disk)),
                ..Opening::default()
            };
            let (mut aggregate, outputs) = opening.open(lanes).unwrap();
            let members = [Member::Join(&join)];
            let fragment = Fragment {
                sources: sources[0].clone(),
                kept: None,
                build: Some((Built::Aggregate(&aggregate), &[0, 1])),
                ..Fragment::of(&members, 2, &[])
            };
            let (threads, mut received) = (Threads::default(), Received::lanes(lanes, 0));
            let run = start(fragment, &threads, &mut received);
            let failure = drive(&run, lanes, &host, &left, 9);
            assert!(failure.is_none(), "{context}: {failure:?}");
            drop((run, join));
            let lanes = aggregate.publish().unwrap();
            assert!(lanes <= outputs);
            let mut groups = Totals::new();
            for lane in 0..lanes {
                read(&aggregate, lane, &mut groups).unwrap();
            }
            assert_eq!(groups, expected, "{context}");
            assert_eq!(memory.ended.load(Ordering::SeqCst), usize::from(spills));
            assert_eq!(disk.appends.load(Ordering::SeqCst) > 0, spills, "{context}");
            assert_eq!(disk.extents(), 0, "{context}");
        }
    }
}

/// `p.key = a.key`, and `a.value + 1 = b.key` above it. The second join keeps
/// the rows that have no partner. A LIMIT takes any of the rows, and then no
/// lane goes on.
#[test]
fn a_fragment_probes_two_joins_below_a_limit() {
    let [p, a, b] = [(60, 13, 1000), (45, 11, 2000), (30, 13, 3000)]
        .map(|(rows, keys, first)| Table::new(rows, keys, first));
    let next = plus_one();
    let mut expected = Vec::new();
    let mut found = vec![false; b.columns[0].len()];
    for p in p.rows() {
        for a in a.rows().filter(|a| p[0].is_some() && a[0] == p[0]) {
            let key = a[1].map(|value| value + 1);
            let row = |b: &Row| vec![p[1], key, b[1], p[0], p[2], a[2], b[2]];
            let all = expected.len();
            for (b, found) in b.rows().zip(&mut found) {
                if key.is_some() && b[0] == key {
                    expected.push(row(&b));
                    *found = true;
                }
            }
            if expected.len() == all {
                expected.push(row(&vec![None; 3]));
            }
        }
    }
    let alone = b.rows().zip(&found).filter(|(_, found)| !**found);
    let mut full = expected.clone();
    full.extend(alone.map(|(b, _)| vec![None, None, b[1], None, None, None, b[2]]));
    assert!(full.len() > expected.len());
    let results = [(1, sorted(expected)), (3, sorted(full))];
    for (mode, expected, spills) in results
        .iter()
        .flat_map(|(mode, rows)| [false, true].map(|spills| (*mode, rows, spills)))
    {
        for limit in [None, Some(1), Some(20), Some(expected.len() as u64 + 1)] {
            let disk = Arc::new(Disk::default());
            let files = || spills.then(|| spill(&disk, 1, usize::MAX));
            let host = testing::Host::default();
            let [ps, r#as, bs] = [(); 3].map(|()| host.sources(&[true]));
            let first = make_spilling(
                &inner(&[equal(0, 0)], &[1, 3, 0]),
                [&Page::new(2, &ps), &Page::new(2, &r#as)],
                16,
                files(),
            );
            let left = Page {
                results: vec![Below::HOST, Below::HOST, Below::of(&next, 0)],
                ..Page::new(3, &first.named())
            };
            let keys = [equal(2, 0)];
            let native = NativeJoin {
                mode,
                ..inner(&keys, &[0, 2, 4, 1])
            };
            let second = make_spilling(&native, [&left, &Page::new(2, &bs)], 16, files());
            let next = PlannedPipe::new(&next, &[1], &[0, 2]);
            let mut members = vec![
                Member::Join(&first),
                Member::Expression(next),
                Member::Join(&second),
            ];
            members.extend(limit.map(Member::Limit));
            let (threads, mut lanes) = (Threads::default(), Received::lanes(3, 3));
            let fragment = Fragment {
                sources: ps,
                ..Fragment::of(&members, 2, &[0, 1, 2, 3])
            };
            let run = start(fragment, &threads, &mut lanes);
            build(&first, &r#as, &host, &a);
            build(&second, &bs, &host, &b);
            let failure = drive(&run, 3, &host, &p, 7);
            assert!(failure.is_none(), "{failure:?}");
            drop(run);
            let rows: Vec<_> = lanes.into_iter().flat_map(|lane| lane.rows).collect();
            let taken = limit.map_or(expected.len(), |limit| expected.len().min(limit as usize));
            assert_eq!(rows.len(), taken, "{mode} {limit:?} {spills}");
            drop((first, second));
            assert_eq!(disk.appends.load(Ordering::SeqCst) > 0, spills);
            assert_eq!(disk.extents(), 0, "{mode} {limit:?}");
            let mut left = expected.clone();
            for row in rows {
                let at = left.iter().position(|left| *left == row);
                left.swap_remove(at.unwrap_or_else(|| panic!("{mode} {limit:?}: {row:?}")));
            }
        }
    }
}

/// `(a.key < a.value) = b.value`, whose left side is a result of the fragment.
#[test]
fn a_comparison_is_the_key_of_a_join() {
    let [a, b] = [(30, 6, 0), (20, 6, 100)].map(|(rows, keys, id)| Table::new(rows, keys, id));
    let host = testing::Host::default();
    let [r#as, bs] = [(); 2].map(|()| host.sources(&[true]));
    let less = comparison();
    let left = Page {
        results: vec![Below::of(&less, 0)],
        ..Page::new(1, &r#as)
    };
    let keys = [equal(0, 1)];
    let native = NativeJoin {
        mode: 1,
        ..inner(&keys, &[0, 1])
    };
    let join = make(&native, &left, &Page::new(2, &bs), 16);
    build(&join, &bs, &host, &b);
    let members = [
        Member::Expression(PlannedPipe::new(&less, &[0, 1], &[])),
        Member::Join(&join),
    ];
    let (threads, mut lanes) = (Threads::default(), Received::lanes(2, 2));
    let fragment = Fragment {
        sources: r#as,
        ..Fragment::of(&members, 2, &[0, 1])
    };
    let run = start(fragment, &threads, &mut lanes);
    assert!(drive(&run, 2, &host, &a, 7).is_none());
    drop(run);
    let mut expected = Vec::new();
    for a in a.rows() {
        let truth = a[0].zip(a[1]).map(|(key, value)| i64::from(key < value));
        let matches = b.rows().filter(|b| truth.is_some() && b[1] == truth);
        let mut rows: Vec<_> = matches.map(|b| vec![truth, b[0], a[2], b[2]]).collect();
        if rows.is_empty() {
            rows.push(vec![truth, None, a[2], None]);
        }
        expected.extend(rows);
    }
    let rows = lanes.into_iter().flat_map(|lane| lane.rows).collect();
    assert_eq!(sorted(rows), sorted(expected));
}

/// A mark join returns a truth value, which the expressions above it read.
#[test]
fn a_filter_reads_the_mark_of_a_join() {
    let [a, b] = [(30, 9, 0), (20, 6, 100)].map(|(rows, keys, id)| Table::new(rows, keys, id));
    let host = testing::Host::default();
    let none = Sources::default();
    let r#as = host.sources(&[true]);
    let keys = [equal(0, 0)];
    let native = NativeJoin {
        mode: 6,
        ..inner(&keys, &[NO_COLUMN, 0])
    };
    let join = make(&native, &Page::new(2, &r#as), &Page::new(2, &none), 16);
    build(&join, &none, &host, &b);
    let unmatched = unmatched();
    let members = [
        Member::Join(&join),
        Member::Expression(PlannedPipe::new(&unmatched, &[0], &[])),
    ];
    let (threads, mut lanes) = (Threads::default(), Received::lanes(2, 1));
    let fragment = Fragment {
        sources: r#as,
        ..Fragment::of(&members, 2, &[1])
    };
    let run = start(fragment, &threads, &mut lanes);
    let failure = drive(&run, 2, &host, &a, 7);
    assert!(failure.is_none(), "{failure:?}");
    drop(run);
    let alone = |a: &Row| a[0].is_none() || b.rows().all(|b| b[0] != a[0]);
    let expected = a.rows().filter(alone).map(|a| vec![a[0], a[2]]).collect();
    let rows = lanes.into_iter().flat_map(|lane| lane.rows).collect();
    assert_eq!(sorted(rows), sorted(expected));
}

/// TiFlash makes the runtime filters of a scan from the keys that a join is
/// built of, until they are too many.
#[test]
fn the_host_reads_the_keys_that_enter_a_build() {
    let less = conditions(&[ScalarSig::LT_INT]);
    let table = Table::new(60, 13, 1000);
    let passes = |row: &Row| row[0].zip(row[1]).is_some_and(|(key, value)| key < value);
    let keys: Vec<Row> = (table.rows().filter(passes))
        .map(|row| vec![row[0]])
        .collect();
    for one_page in [false, true] {
        let host = testing::Host::default();
        let none = Sources::default();
        let sources = host.sources(&[true]);
        let page = Page::new(2, &sources);
        let join = make(
            &inner(&[equal(0, 0)], &[0]),
            &Page::new(2, &none),
            &page,
            16,
        );
        let count = if one_page { 1 } else { 2 };
        let (threads, mut lanes) = (Threads::default(), Received::lanes(count, 0));
        lanes[0].one_page = one_page;
        let members = [Member::Expression(PlannedPipe::new(&less, &[0, 1], &[]))];
        let fragment = Fragment {
            sources: sources.clone(),
            kept: None,
            build: Some((Built::Join(&join), &[0, 1])),
            ..Fragment::of(&members, 2, &[0])
        };
        let run = start(fragment, &threads, &mut lanes);
        assert!(drive(&run, count, &host, &table, 16).is_none());
        drop(run);
        let pages: usize = lanes.iter().map(|lane| lane.pages.len()).sum();
        let rows: Vec<_> = lanes.into_iter().flat_map(|lane| lane.rows).collect();
        if one_page {
            assert_eq!(pages, 1);
            assert_eq!(rows, keys[..rows.len()]);
        } else {
            assert!(pages > 1);
            assert_eq!(sorted(rows), sorted(keys.clone()));
        }
    }
}

/// The host finishes the runtime filters at the first end of a lane, so every
/// lane must have shown its keys then.
#[test]
fn a_lane_that_shows_keys_ends_after_all_input() {
    for (shown, first) in [(&[][..], PushStatus::Complete), (&[0], PushStatus::Waiting)] {
        let none = Sources::default();
        let page = Page::new(2, &none);
        let join = make(&inner(&[equal(0, 0)], &[0]), &page, &page, 16);
        let mut lanes = Received::lanes(2, 0);
        let run = Run::start_fragment(
            Fragment {
                build: Some((Built::Join(&join), &[0, 1])),
                ..Fragment::of(&[], 2, shown)
            },
            Some(HostBarriers::for_one_thread()),
            Received::host_lanes(&mut lanes),
        )
        .unwrap();
        assert_eq!(run.offer(0, None).unwrap(), first, "{shown:?}");
        assert_eq!(run.offer(1, None).unwrap(), PushStatus::Complete);
        if first == PushStatus::Waiting {
            assert_eq!(run.resume(0).unwrap(), PushStatus::Complete);
        }
    }
}

/// The host leaves a lane before its end, and then no other lane waits for it.
#[test]
fn a_lane_that_the_host_leaves_ends_the_others() {
    let host = testing::Host::default();
    let sources = [(); 2].map(|()| host.sources(&[true]));
    let keys = [equal(0, 0)];
    let native = NativeJoin {
        mode: 3,
        ..inner(&keys, &[1])
    };
    let [left, right] = sources.each_ref().map(|sources| Page::new(2, sources));
    let join = make(&native, &left, &right, 16);
    let mut lanes = Received::lanes(2, 2);
    let run = Run::start_fragment(
        Fragment {
            sources: sources[0].clone(),
            ..Fragment::of(&[Member::Join(&join)], 2, &[0])
        },
        Some(HostBarriers::for_one_thread()),
        Received::host_lanes(&mut lanes),
    )
    .unwrap();
    build(&join, &sources[1], &host, &Table::new(9, 5, 0));
    assert_eq!(run.offer(0, None).unwrap(), PushStatus::Waiting);
    assert_eq!(run.resume(0).unwrap(), PushStatus::Waiting);
    run.stop();
    assert!(run.limit_satisfied());
    assert_eq!(run.resume(0).unwrap(), PushStatus::Complete);
    assert_eq!(run.offer(1, None).unwrap(), PushStatus::Complete);
    drop(run);
    assert!(lanes.iter().all(|lane| lane.rows.is_empty()));
}

/// A lane that cannot write or read its files fails, and gives them back.
#[test]
fn a_disk_that_fails_ends_the_lane() {
    let keys = [equal(0, 0)];
    let native = NativeJoin {
        mode: 3,
        ..inner(&keys, &[1, 3])
    };
    let [left, right] =
        [(60, 13, 0), (45, 11, 0)].map(|(rows, keys, id)| Table::new(rows, keys, id));
    let run = |disk: &Arc<Disk>, damage: bool| -> [Option<Failure>; 2] {
        let host = testing::Host::default();
        let none = Sources::default();
        let pages = [(); 2].map(|()| Page::new(2, &none));
        let join = make_spilling(
            &native,
            pages.each_ref(),
            16,
            Some(spill(disk, usize::MAX, 0)),
        );
        let builds = Fragment {
            build: Some((Built::Join(&join), &[0, 1])),
            ..Fragment::of(&[], 2, &[])
        };
        let (threads, mut lanes) = (Threads::default(), Received::lanes(1, 0));
        let built = drive(&start(builds, &threads, &mut lanes), 1, &host, &right, 8);
        if built.is_some() {
            return [built, None];
        }
        if damage {
            disk.damage();
        }
        let (threads, mut lanes) = (Threads::default(), Received::lanes(1, 0));
        let members = [Member::Join(&join)];
        let probes = start(Fragment::of(&members, 2, &[0, 1]), &threads, &mut lanes);
        [built, drive(&probes, 1, &host, &left, 9)]
    };
    let disk = Arc::new(Disk::default());
    assert!(run(&disk, false).iter().all(Option::is_none));
    let all = disk.appends.load(Ordering::SeqCst);
    let mut failed = [0; 2];
    for appends in 0..all {
        let disk = Arc::new(Disk::failing_after(appends));
        let ends = run(&disk, false);
        let at = ends.iter().position(Option::is_some);
        let at = at.unwrap_or_else(|| panic!("{appends} of {all} appends"));
        failed[at] += 1;
        assert_eq!(disk.extents(), 0, "{appends}");
    }
    assert!(failed.iter().all(|&count| count > 0), "{failed:?}");
    let disk = Arc::new(Disk::default());
    let [built, probed] = run(&disk, true);
    assert!(built.is_none() && probed.is_some());
    assert_eq!(disk.extents(), 0);
}

#[test]
fn a_condition_on_a_pair_fails_the_lane_that_reads_it() {
    let host = testing::Host::default();
    let none = Sources::default();
    let less = next_is_less();
    let keys = [equal(0, 0)];
    let places = [1, 3];
    let native = NativeJoin {
        conditions: &less,
        condition_places: places.as_ptr(),
        condition_place_count: 2,
        ..inner(&keys, &[0])
    };
    let row = |key, value| Table {
        columns: [vec![Some(key)], vec![Some(value)]],
        first: 0,
        loose: false,
    };
    let join = make(&native, &Page::new(2, &none), &Page::new(2, &none), 16);
    build(&join, &none, &host, &row(1, 5));
    let (threads, mut lanes) = (Threads::default(), Received::lanes(1, 0));
    let members = [Member::Join(&join)];
    let run = start(Fragment::of(&members, 2, &[0]), &threads, &mut lanes);
    // Without a partner the condition is not read.
    for (key, value) in [(2, i64::MAX), (1, 3), (1, 4)] {
        let page = Some(arrays::testing::block(&[&[Some(key)], &[Some(value)]]));
        assert_eq!(run.push(0, page).unwrap(), PushStatus::Complete);
    }
    assert!(drive(&run, 1, &host, &row(1, i64::MAX), 1).is_some());
    drop(run);
    assert_eq!(lanes[0].rows, [[Some(1)]]);
    assert_eq!(lanes[0].conditions, [(1690, false)]);
}

/// A probe gives its lane back while it compares many pairs, before it has a
/// page, and then goes on with the same block.
#[test]
fn a_probe_goes_on_after_it_gave_its_lane_back() {
    let tables = [Table::new(20, 1, 1000), Table::new(2000, 1, 5000)];
    let keys = [equal(0, 0)];
    // No value is less than itself.
    let (never, places) = (conditions(&[ScalarSig::LT_INT]), [1, 1]);
    for mode in [1, 5] {
        let host = testing::Host::default();
        let sources = [host.sources(&[true]), host.sources(&[true])];
        let native = NativeJoin {
            mode,
            conditions: &never,
            condition_places: places.as_ptr(),
            condition_place_count: 2,
            ..inner(&keys, &[1])
        };
        let pages = [0, 1].map(|side| Page::new(2, &sources[side]));
        let join = make(&native, &pages[0], &pages[1], 7);
        build(&join, &sources[1], &host, &tables[1]);
        let members = [Member::Join(&join)];
        let (threads, mut lanes) = (Threads::default(), Received::lanes(1, join.named().len()));
        let fragment = Fragment {
            sources: sources[0].clone(),
            ..Fragment::of(&members, 2, &[0])
        };
        let run = start(fragment, &threads, &mut lanes);
        let failure = drive(&run, 1, &host, &tables[0], 9);
        assert!(failure.is_none(), "mode {mode}: {failure:?}");
        drop(run);
        let numbers = lanes[0].rows.iter().map(|row| row[1]);
        assert!(numbers.eq((1000..1020).map(Some)), "mode {mode}");
    }
}

#[test]
fn a_join_is_built_once_and_then_probed() {
    let none = Sources::default();
    let page = || Page::new(2, &none);
    let join = make(&inner(&[equal(0, 0)], &[0]), &page(), &page(), 16);
    let mut lanes = Received::lanes(2, 0);
    let members = [Member::Join(&join)];
    let threads = Threads::default();
    let run = start(Fragment::of(&members, 2, &[0]), &threads, &mut lanes);
    let failure = run.push(0, None).unwrap_err();
    assert_eq!(failure.origin, b"tiforth_protocol\0");
    assert_eq!(run.push(1, None).unwrap(), PushStatus::Cancelled);
    let builds = || Fragment {
        build: Some((Built::Join(&join), &[0, 1])),
        ..Fragment::of(&[], 2, &[])
    };
    let mut lanes = [(); 2].map(|()| Received::lanes(1, 0));
    let [first, second] = &mut lanes;
    let _run = start(builds(), &threads, first);
    let again = Run::start_fragment(builds(), None, Received::host_lanes(second));
    assert_eq!(again.err().unwrap().origin, b"tiforth_protocol\0");
}
