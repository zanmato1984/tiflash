//! An aggregate as the end of a fragment, above every kind of member.
use super::expand::{LevelColumn as Level, NativeLevels};
use super::join::runs::{Received, Table, drive, start};
use super::order::tests::{member as ordered, order};
use super::plan::tests::{bigint, conditions, node, plus_one};
use super::stream::{Built, Fragment, Member, PlannedPipe, PushStatus, Run};
use super::window::{
    PlannedWindow,
    tests::{window, windowed},
};
use super::*;
use crate::arrays::{
    native,
    testing::{bigints, block, decimals},
};
use crate::count::ParallelFragment;
use crate::count::testing::{Memory, Opening, Row, Totals, pages, read, totals};
use crate::host_rows::testing::Host;
use crate::native_host::FlashCountHost;
use crate::native_type::FieldType;
use crate::spill::files::mock::Disk;
use crate::stages::testing::Threads;
use arrow_array::{Array, Decimal128Array, Decimal256Array, Int64Array, RecordBatch};
use arrow_buffer::i256;
use arrow_schema::DataType;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use tiforth_host_binding::{ExprTypeId, ScalarSig};

/// The run on `lanes` lanes that builds `aggregate` from the columns `slots` above
/// `members`.
fn build(
    aggregate: &ParallelFragment,
    members: &[Member<'_>],
    slots: &[usize],
    host: &Host,
    threads: &Threads,
    lanes: &mut [Received],
) -> Run {
    let fragment = Fragment {
        sources: host.sources(&[true]),
        kept: None,
        build: Some((Built::Aggregate(aggregate), slots)),
        ..Fragment::of(members, 2, &[])
    };
    start(fragment, threads, lanes)
}

/// The groups of the rows of `table`, or what failed the run, and the conditions
/// that it reported.
fn groups(
    opening: Opening<'_>,
    members: &[Member<'_>],
    slots: &[usize],
    lanes: usize,
    table: &Table,
) -> (Result<Totals, Failure>, Vec<(u16, bool)>) {
    let (mut aggregate, outputs) = opening.open(lanes).unwrap();
    let (host, threads) = (Host::default(), Threads::default());
    let mut received = Received::lanes(lanes, 0);
    let run = build(&aggregate, members, slots, &host, &threads, &mut received);
    let failure = drive(&run, lanes, &host, table, 7);
    drop(run);
    assert_eq!(host.held(), 0);
    assert!(received.iter().all(|lane| lane.rows.is_empty()));
    let conditions = received.into_iter().flat_map(|lane| lane.conditions);
    let conditions = conditions.collect();
    if let Some(failure) = failure {
        return (Err(failure), conditions);
    }
    let lanes = aggregate.publish().unwrap();
    assert!(lanes <= outputs);
    let mut groups = Totals::new();
    for lane in 0..lanes {
        read(&aggregate, lane, &mut groups).unwrap();
    }
    (Ok(groups), conditions)
}

/// The key and the value of each row.
fn rows(table: &Table) -> Vec<Row> {
    table.rows().map(|row| (row[0], row[1])).collect()
}

/// What stands below the aggregate, the columns that it reads of that, and those of
/// each row.
type Case<'a> = (&'a str, Vec<Member<'a>>, &'a [usize], Vec<Row>);

/// Whatever stands below, the aggregate reads the rows it hands on, in memory or
/// through its files. It hears of the end of its input once, after them all.
#[test]
fn an_aggregate_reads_what_any_member_hands_on() {
    let (plus_one, less) = (plus_one(), conditions(&[ScalarSig::LT_INT]));
    let (all, top) = (
        order(&[false, false], None, false),
        order(&[true, false], Some(60), false),
    );
    let numbers = [(ExprTypeId::ROW_NUMBER, bigint(1), vec![])];
    let window = window(true, false, None, &numbers).unwrap();
    let levels = [
        [Level::null(0), Level::input(1), Level::number(1)],
        [Level::input(0), Level::null(1), Level::number(2)],
    ]
    .concat();
    let levels = NativeLevels::new(2, &levels).with_absent(&[0, 1]);
    let expand = Member::Expand(unsafe { levels.get() }.unwrap().unwrap());
    let next = |inputs, carried| Member::Expression(PlannedPipe::new(&plus_one, inputs, carried));
    let above = |key: Option<i64>| key.map(|key| key + 1);

    for table_rows in [0, 5, 400] {
        let table = Table::new(table_rows, 90, 1000);
        let rows = rows(&table);
        let passed = |&(key, value): &Row| key.zip(value).is_some_and(|(key, value)| key < value);
        let mut first = rows.clone();
        first.sort_by_key(|&(key, value)| (std::cmp::Reverse(key), value));
        first.truncate(60);
        // The rows of a value have the numbers from 1 on.
        let mut numbered = Vec::new();
        for value in rows
            .iter()
            .map(|row| row.1)
            .collect::<std::collections::BTreeSet<_>>()
        {
            let count = rows.iter().filter(|row| row.1 == value).count() as i64;
            numbered.extend((1..=count).map(|number| (value, Some(number))));
        }
        let cases: Vec<Case<'_>> = vec![
            ("nothing", vec![], &[0, 1], rows.clone()),
            (
                "nothing, in the other order",
                vec![],
                &[1, 0],
                rows.iter().map(|&(key, value)| (value, key)).collect(),
            ),
            (
                "Filter, one column twice",
                vec![Member::Expression(PlannedPipe::new(&less, &[0, 1], &[]))],
                &[0, 0],
                (rows.iter().copied().filter(passed))
                    .map(|(key, _)| (key, key))
                    .collect(),
            ),
            (
                "Projection",
                vec![next(&[0], &[1])],
                &[1, 0],
                rows.iter()
                    .map(|&(key, value)| (above(key), value))
                    .collect(),
            ),
            (
                "Filter",
                vec![Member::Expression(PlannedPipe::new(&less, &[0, 1], &[]))],
                &[0, 1],
                rows.iter().copied().filter(passed).collect(),
            ),
            ("LIMIT 0", vec![Member::Limit(0)], &[0, 1], vec![]),
            (
                "a LIMIT of all",
                vec![Member::Limit(400)],
                &[0, 1],
                rows.clone(),
            ),
            (
                "Sort",
                vec![ordered(&all, &[0, 1], &[0, 1])],
                &[0, 1],
                rows.clone(),
            ),
            (
                "TopN",
                vec![ordered(&top, &[0, 1], &[0, 1])],
                &[0, 1],
                first.clone(),
            ),
            (
                "Window",
                vec![ordered(&all, &[1, 0], &[0, 1]), windowed(&window)],
                &[1, 2],
                numbered,
            ),
            (
                "Expand",
                vec![expand],
                &[0, 1],
                rows.iter()
                    .flat_map(|&(key, value)| [(None, value), (key, None)])
                    .collect(),
            ),
            (
                "all of them",
                vec![ordered(&top, &[0, 1], &[0, 1]), next(&[0], &[1]), expand],
                &[1, 0],
                // The levels make the value and then the key NULL.
                first
                    .iter()
                    .flat_map(|&(key, value)| [(above(key), None), (None, value)])
                    .collect(),
            ),
        ];
        for (name, members, slots, expected) in cases {
            for lanes in [1, 3] {
                for every in [None, Some(1), Some(5)] {
                    let context = format!("{name}, {table_rows} rows, {lanes} lanes, {every:?}");
                    let disk = Arc::new(Disk::default());
                    let memory = Memory::new(every.unwrap_or(1));
                    let opening = Opening {
                        spill: every.map(|_| memory.spill(&disk)),
                        ..Opening::default()
                    };
                    let (found, conditions) = groups(opening, &members, slots, lanes, &table);
                    let found = found.unwrap_or_else(|failure| panic!("{context}: {failure:?}"));
                    assert_eq!(found, totals(expected.iter().copied()), "{context}");
                    assert!(conditions.is_empty(), "{context}");
                    let ended = memory.ended.load(SeqCst);
                    assert_eq!(ended, usize::from(every.is_some()), "{context}");
                    if every == Some(1) {
                        let wrote = disk.appends.load(SeqCst) > 0;
                        assert_eq!(wrote, !expected.is_empty(), "{context}");
                    }
                    assert_eq!(disk.extents(), 0, "{context}");
                }
            }
        }
    }
}

/// A LIMIT takes any of the rows, and then no lane goes on. The aggregate still
/// gets the end of its input on each of them.
#[test]
fn a_limit_ends_the_input_of_an_aggregate_early() {
    let table = Table::new(400, 13, 1000);
    let all = totals(rows(&table));
    for (lanes, limit) in [(1, 50), (3, 1), (3, 50)] {
        let members = [Member::Limit(limit)];
        let (found, _) = groups(Opening::default(), &members, &[0, 1], lanes, &table);
        let found = found.unwrap();
        assert_eq!(
            found.values().map(|total| total.0).sum::<i64>(),
            limit as i64
        );
        assert!(found.iter().all(|(key, total)| total.0 <= all[key].0));
    }
}

#[test]
fn a_cancelled_query_stops_a_run_that_builds() {
    static CANCELLED: AtomicBool = AtomicBool::new(false);
    unsafe extern "C" fn cancelled(_: *mut c_void) -> bool {
        CANCELLED.load(SeqCst)
    }
    for in_merge in [false, true] {
        CANCELLED.store(false, SeqCst);
        let opening = Opening {
            cancelled,
            ..Opening::default()
        };
        let (aggregate, _) = opening.open(1).unwrap();
        let (host, mut lanes) = (Host::default(), Received::lanes(1, 0));
        let threads = Threads::default();
        let run = build(&aggregate, &[], &[0, 1], &host, &threads, &mut lanes);
        let page = || {
            let page = block(&[&[Some(1), Some(2)], &[Some(3), None]]);
            Some((page, host.page(run.sources(), vec![vec![Some(1), Some(2)]])))
        };
        assert_eq!(run.offer(0, page()).unwrap(), PushStatus::Complete);
        CANCELLED.store(true, SeqCst);
        let last = if in_merge { None } else { page() };
        assert_eq!(
            run.offer(0, last).unwrap(),
            PushStatus::Cancelled,
            "{in_merge}"
        );
    }
}

/// A row that fails below the aggregate, or in it, fails the run with a text that
/// the client can read.
#[test]
fn a_failing_row_fails_the_build() {
    let mut table = Table::new(30, 13, 1000);
    table.columns[0][17] = Some(i64::MAX);
    let plus_one = plus_one();
    let members = [Member::Expression(PlannedPipe::new(&plus_one, &[0], &[1]))];
    // Only TiFlash wakes the lanes that wait for one that has failed.
    let (found, conditions) = groups(Opening::default(), &members, &[1, 0], 1, &table);
    assert!(found.is_err());
    assert_eq!(conditions, [(1690, false)]);

    // SUM of integers.
    let opening = || Opening {
        calls: &[(10, crate::count::testing::BIGINT)],
        ..Opening::default()
    };
    for column in &mut table.columns {
        column.fill(Some(i64::MAX));
    }
    let (found, _) = groups(opening(), &[], &[0, 1], 1, &table);
    let failure = found.unwrap_err();
    assert!(
        failure.text.contains("BIGINT value is out of range"),
        "{failure:?}"
    );
    assert!(!failure.text.contains("External"), "{failure:?}");
}

/// The host has the error of its own allocator, and needs to know that it is the
/// one.
#[test]
fn a_refused_allocation_of_the_aggregate_says_so() {
    let table = Table::new(400, 90, 1000);
    let failures = |grants: usize| {
        let left = AtomicUsize::new(usize::MAX);
        let opening = Opening {
            host: FlashCountHost::granting_up_to(&left),
            ..Opening::default()
        };
        let (aggregate, _) = opening.open(1).unwrap();
        let (host, mut lanes) = (Host::default(), Received::lanes(1, 0));
        let threads = Threads::default();
        let run = build(&aggregate, &[], &[0, 1], &host, &threads, &mut lanes);
        left.store(grants, SeqCst);
        drive(&run, 1, &host, &table, 7)
    };
    let mut refused = 0;
    while let Some(failure) = failures(refused) {
        assert_eq!(
            failure.origin, b"tiforth_memory\0",
            "{refused}: {failure:?}"
        );
        refused += 1;
    }
    assert!(refused > 0);
}

/// Each key of the first of `columns` with the SUM and the MAX of the value beside
/// it, both as Decimal256, as `aggregate` finds them above `members`.
fn decimal_groups(
    aggregate: Box<ParallelFragment>,
    members: &[Member<'_>],
    columns: &[crate::arrays::Column],
    rows: usize,
) -> std::collections::BTreeMap<Option<i64>, Option<(i256, i256)>> {
    let mut found = std::collections::BTreeMap::new();
    for page in result_pages(aggregate, members, columns, rows) {
        let keys: &Int64Array = page.column(0).as_any().downcast_ref().unwrap();
        let [sums, highest] = [1, 2].map(|at| {
            page.column(at)
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .unwrap()
        });
        for row in 0..page.num_rows() {
            let key = keys.is_valid(row).then(|| keys.value(row));
            assert_eq!(sums.is_null(row), highest.is_null(row));
            let totals = (sums.is_valid(row)).then(|| (sums.value(row), highest.value(row)));
            assert!(found.insert(key, totals).is_none());
        }
    }
    found
}

/// What `aggregate` returns above `members`.
fn result_pages(
    mut aggregate: Box<ParallelFragment>,
    members: &[Member<'_>],
    columns: &[crate::arrays::Column],
    rows: usize,
) -> Vec<RecordBatch> {
    let mut lanes = Received::lanes(1, 0);
    let threads = Threads::default();
    let fragment = Fragment {
        build: Some((Built::Aggregate(&aggregate), &[0, 1])),
        ..Fragment::of(members, 2, &[])
    };
    let run = start(fragment, &threads, &mut lanes);
    let mut status = run.push(0, Some(native::page(columns, rows))).unwrap();
    while status != PushStatus::Complete {
        status = run.resume(0).unwrap();
    }
    status = run.push(0, None).unwrap();
    while status != PushStatus::Complete {
        status = run.resume(0).unwrap();
    }
    drop(run);
    aggregate.publish().unwrap();
    pages(&aggregate, 0).unwrap()
}

/// SUM and MAX read the coefficients of a DECIMAL column, whether it comes from the
/// host or from a member that hands it on.
#[test]
fn a_decimal_reaches_the_aggregate_through_any_member() {
    let decimal = FieldType {
        tp: 0xf6,
        width: 41,
        decimal: 3,
        ..bigint(0)
    };
    let keys: Vec<i64> = (0..40).map(|row| row % 6).collect();
    let coefficient = |row: i128| i256::from_i128(row * 1001 - 9000);
    let words: Vec<_> = (0..40).map(|row| coefficient(row).to_le_bytes()).collect();
    let nulls: Vec<u8> = (0..40).map(|row| u8::from(row % 7 == 2)).collect();
    // Each key with its SUM and its MAX.
    let mut expected = std::collections::BTreeMap::new();
    for row in (0..40).filter(|row| nulls[*row] == 0) {
        let value = coefficient(row as i128);
        let total = expected
            .entry(Some(keys[row]))
            .or_insert((i256::ZERO, value));
        *total = (total.0 + value, total.1.max(value));
    }

    let by_key = order::bind(&[bigint(0)], &[Below::HOST], &[false], None, false, 5).unwrap();
    let top = order::bind(&[bigint(0)], &[Below::HOST], &[false], Some(40), false, 5).unwrap();
    let by_value = order::bind(&[decimal], &[Below::HOST], &[false], None, false, 5).unwrap();
    let numbers = [(ExprTypeId::ROW_NUMBER, bigint(1), vec![])];
    let window = window(false, false, None, &numbers).unwrap();
    let levels = [
        [Level::input(0), Level::input(1)],
        [Level::null(0), Level::null(1)],
    ]
    .concat();
    let levels = NativeLevels::new(2, &levels);
    let expand = Member::Expand(unsafe { levels.get() }.unwrap().unwrap());
    let sorted = |order, keys| ordered(order, keys, &[0, 1]);
    // It reads the key alone.
    let numbered = Member::Window(PlannedWindow {
        window: &window,
        inputs: &[0, 0],
        carried: &[0, 1],
    });
    for (name, members, absent) in [
        ("nothing", vec![], false),
        ("LIMIT", vec![Member::Limit(40)], false),
        ("Sort", vec![sorted(&by_key, &[0])], false),
        ("Sort by it", vec![sorted(&by_value, &[1])], false),
        ("TopN", vec![sorted(&top, &[0])], false),
        ("Window", vec![sorted(&by_key, &[0]), numbered], false),
        ("Expand", vec![expand], true),
    ] {
        let opening = Opening {
            value: decimal,
            calls: &[
                (
                    9,
                    FieldType {
                        width: 63,
                        ..decimal
                    },
                ),
                (6, decimal),
            ],
            ..Opening::default()
        };
        let (aggregate, _) = opening.open(1).unwrap();
        let columns = [bigints(&keys, None), decimals(&words, Some(&nulls))];
        let found = decimal_groups(aggregate, &members, &columns, keys.len());
        // A level without its key and value has their group.
        let found: std::collections::BTreeMap<_, _> = (found.into_iter())
            .filter_map(|(key, totals)| match totals {
                Some(totals) => Some((key, totals)),
                None => {
                    assert!(absent && key.is_none(), "{name}");
                    None
                }
            })
            .collect();
        assert_eq!(found, expected, "{name}");
    }
}

/// A stored DECIMAL may have more digits than its declaration: ROUND declares
/// none for its carry, and a SUM at most 65. It is a group, a sort key and a
/// result like any other value.
#[test]
fn an_aggregate_takes_decimals_longer_than_their_declaration() {
    let ten = i256::from_i128(10);
    let decimal = |width| FieldType {
        tp: 0xf6,
        width,
        decimal: 3,
        ..bigint(0)
    };
    for (width, past) in [
        (9, ten.wrapping_pow(9)),
        (18, ten.wrapping_pow(18)),
        (38, ten.wrapping_pow(38)),
        (64, ten.wrapping_pow(64)),
        (65, ten.wrapping_pow(65) * i256::from_i128(2)),
    ] {
        // Two rows of each value, and the rows of each key.
        let one = i256::ONE;
        let values = [past, -past, past + one, -past - one].map(|value| [value; 2]);
        let values = values.concat();
        let keys = [0, 0, 1, 1, 1, 0, 1, 1];
        let words: Vec<_> = values.iter().map(|value| value.to_le_bytes()).collect();
        let by_value =
            order::bind(&[decimal(width)], &[Below::HOST], &[false], None, false, 5).unwrap();
        let run = |groups: &[usize], calls: &[(u32, FieldType)], members: &[Member<'_>]| {
            let opening = Opening {
                value: decimal(width),
                groups,
                calls,
                ..Opening::default()
            };
            let (mut aggregate, _) = opening.open(1).unwrap();
            let mut lanes = Received::lanes(1, 0);
            let threads = Threads::default();
            let fragment = Fragment {
                build: Some((Built::Aggregate(&aggregate), &[0, 1])),
                ..Fragment::of(members, 2, &[])
            };
            let run = start(fragment, &threads, &mut lanes);
            let columns = [bigints(&keys, None), decimals(&words, None)];
            for page in [Some(native::page(&columns, keys.len())), None] {
                let mut status = run.push(0, page).unwrap();
                while status != PushStatus::Complete {
                    status = run.resume(0).unwrap();
                }
            }
            drop(run);
            aggregate.publish().unwrap();
            // Every cell as a number.
            let cell = |column: &dyn Array, row| {
                let column = column.as_any();
                if let Some(column) = column.downcast_ref::<Int64Array>() {
                    i256::from_i128(column.value(row).into())
                } else if let Some(column) = column.downcast_ref::<Decimal128Array>() {
                    i256::from_i128(column.value(row))
                } else {
                    let column: &Decimal256Array = column.downcast_ref().unwrap();
                    column.value(row)
                }
            };
            let mut rows = Vec::new();
            for page in pages(&aggregate, 0).unwrap() {
                for row in 0..page.num_rows() {
                    let cells = page.columns().iter().map(|column| cell(column, row));
                    rows.push(cells.collect::<Vec<_>>());
                }
            }
            rows.sort();
            rows
        };
        let two = i256::from_i128(2);
        let sum = (9, decimal(65));
        let (highest, first) = ((6, decimal(width)), (7, decimal(width)));
        let count = (0, bigint(1));
        assert_eq!(
            run(&[1], &[count, sum], &[]),
            [-past - one, -past, past, past + one].map(|value| vec![value, two, value * two]),
            "DECIMAL({width},3)"
        );
        // The first row of each key is its least value.
        let sorted = ordered(&by_value, &[1], &[0, 1]);
        let total = past * two + past + one;
        assert_eq!(
            run(&[0], &[highest, first, sum], &[sorted]),
            [
                [i256::ZERO, past + one, past, total],
                [one, past + one, -past - one, -total],
            ],
            "DECIMAL({width},3)"
        );
    }
}

/// The aggregate reads a computed DECIMAL as its expression leaves it: as
/// coefficients where all its digits are declared, and else as working words.
#[test]
fn an_aggregate_reads_the_layout_of_a_computed_decimal() {
    let decimal = |width, scale| FieldType {
        tp: 0xf6,
        width,
        decimal: scale,
        collate: -63,
        ..bigint(0)
    };
    let keys: Vec<i64> = (0..40).map(|row| row % 6).collect();
    let coefficient = |row: i128| i256::from_i128((row - 20) * 1_000_003);
    let words: Vec<_> = (0..40).map(|row| coefficient(row).to_le_bytes()).collect();
    // The key 5 has no value.
    let nulls: Vec<u8> = (0..40)
        .map(|row| u8::from(row % 7 == 2 || row % 6 == 5))
        .collect();
    let mut expected = std::collections::BTreeMap::new();
    for row in 0..40 {
        let totals = expected.entry(Some(keys[row])).or_insert(None);
        if nulls[row] == 0 {
            let square = coefficient(row as i128) * coefficient(row as i128);
            let (sum, most) = totals.unwrap_or((i256::ZERO, square));
            *totals = Some((sum + square, most.max(square)));
        }
    }
    let mut by_square = std::collections::BTreeMap::new();
    for (row, null) in nulls.iter().enumerate() {
        let square = coefficient(row as i128) * coefficient(row as i128);
        let square = (*null == 0).then_some(square);
        let sum = by_square.entry(square).or_insert(None);
        if let Some(square) = square {
            *sum = Some(sum.unwrap_or(i256::ZERO) + square);
        }
    }
    for (argument, result, working) in [
        (decimal(20, 3), decimal(40, 6), false),
        // 82 digits do not fit the declaration.
        (decimal(41, 3), decimal(65, 6), true),
    ] {
        let nodes = [
            node(argument, plan::COLUMN, 0, ScalarSig::UNSPECIFIED, &[]),
            node(result, plan::CALL, 0, ScalarSig::MULTIPLY_DECIMAL, &[0, 0]),
        ];
        let square = unsafe {
            plan::bind_over(
                &[argument],
                &[Below::HOST],
                &nodes,
                &[1],
                false,
                &Default::default(),
            )
        }
        .unwrap();
        let opening = Opening {
            value: result,
            calls: &[(9, decimal(65, 6)), (6, result)],
            below: &[Below::HOST, Below::of(&square, 0)],
            ..Opening::default()
        };
        let (aggregate, _) = opening.open(1).unwrap();
        let read = aggregate.host_fields().nth(1).unwrap().field;
        assert_eq!(
            matches!(read.data_type(), DataType::FixedSizeBinary(_)),
            working,
            "{read:?}"
        );
        let member = Member::Expression(PlannedPipe::new(&square, &[1], &[0]));
        let columns = [bigints(&keys, None), decimals(&words, Some(&nulls))];
        let found = decimal_groups(aggregate, &[member], &columns, keys.len());
        assert_eq!(found, expected, "working: {working}");

        // The product is the group key too.
        let opening = Opening {
            groups: &[1],
            value: result,
            calls: &[(9, decimal(65, 6))],
            below: &[Below::HOST, Below::of(&square, 0)],
            ..Opening::default()
        };
        let (aggregate, _) = opening.open(1).unwrap();
        let member = Member::Expression(PlannedPipe::new(&square, &[1], &[0]));
        let mut found = std::collections::BTreeMap::new();
        for page in result_pages(aggregate, &[member], &columns, keys.len()) {
            let [key, sum] = [0, 1].map(|at| {
                let column: &Decimal256Array = page.column(at).as_any().downcast_ref().unwrap();
                column.iter().collect::<Vec<_>>()
            });
            for (key, sum) in key.into_iter().zip(sum) {
                assert!(found.insert(key, sum).is_none());
            }
        }
        assert_eq!(found, by_square, "working: {working}");
    }
}
