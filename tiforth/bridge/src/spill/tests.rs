use std::future::Future;
use std::sync::atomic::Ordering::SeqCst;
use std::task::{Context, Waker};

use tiforth_test_host::TestHost;

mod service;

use super::files::mock::Disk;
use super::job::step;
use super::job::tests::drive;
use super::*;

const FRAME: usize = 1000 + FRAME_HEADER;

fn page(bytes: usize, seed: usize) -> Vec<u8> {
    (0..bytes).map(|at| (at * 7 + seed) as u8).collect()
}

fn pages(count: usize) -> Vec<Vec<u8>> {
    (0..count).map(|seed| page(1000, seed)).collect()
}

async fn append(writer: Writer, page: Vec<u8>) -> Result<Writer, ArrowError> {
    writer
        .append(3, page.len(), move |out| {
            out.put(&page).map_err(ArrowError::from)
        })
        .await
}

async fn write(mut writer: Writer, pages: &[Vec<u8>]) -> Result<Arc<Run>, ArrowError> {
    for page in pages {
        writer = append(writer, page.clone()).await?;
    }
    writer.seal().await
}

async fn next(reader: Reader) -> Result<Option<(Vec<u8>, Reader)>, ArrowError> {
    reader.next(|page| Ok(page.to_vec())).await
}

async fn read(mut reader: Reader) -> Result<Vec<Vec<u8>>, ArrowError> {
    let mut pages = Vec::new();
    while let Some((page, rest)) = next(reader).await? {
        pages.push(page);
        reader = rest;
    }
    Ok(pages)
}

/// The limit of all read-ahead of which the shares of the runs have so many bytes.
fn limit(shares: usize) -> u64 {
    (shares + (shares - 1) / 15) as u64
}

fn denied(error: ArrowError) -> bool {
    matches!(error, ArrowError::ExternalError(inner)
        if inner.downcast_ref() == Some(&MemoryError::Denied))
}

#[test]
fn runs_return_their_pages_and_give_everything_back() {
    let host = TestHost::new(usize::MAX);
    let disk = Arc::new(Disk::default());
    let spill = Spill::new(disk.files(0), host.memory());
    let sizes = [1, 1000, STAGE_BYTES + 5, 17, READ_AHEAD_BYTES, 256 << 10, 9];
    let pages: Vec<_> = sizes
        .into_iter()
        .zip(0..)
        .map(|(n, i)| page(n, i))
        .collect();

    let (plain, jobs) = drive(write(spill.open_run(), &pages));
    assert_eq!(jobs, pages.len(), "each page is stored by its append");
    let before = disk.appends.load(SeqCst);
    let (buffered, jobs) = drive(write(spill.open_buffered_run(), &pages));
    // The two pages before the large one, the large one, and the rest.
    assert_eq!((jobs, disk.appends.load(SeqCst) - before), (3, 3));

    let (plain, buffered) = (plain.unwrap(), buffered.unwrap());
    assert_ne!(plain.id(), buffered.id());
    for run in [plain, buffered] {
        let (restored, _) = drive(read(run.open_reader(host.memory(), 0).unwrap()));
        assert_eq!(restored.unwrap(), pages);
    }
    assert_eq!(spill.read_ahead_bytes.load(SeqCst), 0);
    assert_eq!(disk.extents(), 0);
    assert_eq!(host.stats().live_bytes, 0);
    drop(spill);
    assert_eq!(Arc::strong_count(&disk), 1);
}

#[test]
fn an_empty_run_has_no_storage_and_ends_at_once() {
    let host = TestHost::new(usize::MAX);
    let disk = Arc::new(Disk::default());
    let spill = Spill::new(disk.files(0), host.memory());
    let (run, jobs) = drive(write(spill.open_buffered_run(), &[]));
    assert_eq!((jobs, disk.extents()), (0, 0));
    let reader = run.unwrap().open_reader(host.memory(), 0).unwrap();
    let (end, jobs) = drive(next(reader));
    assert!(end.unwrap().is_none());
    assert_eq!(jobs, 0);
}

#[test]
fn a_reader_opens_at_every_position() {
    let host = TestHost::new(usize::MAX);
    let disk = Arc::new(Disk::default());
    let spill = Spill::new(disk.files(0), host.memory());
    let pages = pages(5);
    for writer in [spill.open_run(), spill.open_buffered_run()] {
        let run = drive(write(writer, &pages)).0.unwrap();
        let mut reader = run.clone().open_reader(host.memory(), 0).unwrap();
        for at in 0..pages.len() {
            assert_eq!(reader.position(), (at * FRAME) as u64);
            let again = run
                .clone()
                .open_reader(host.memory(), reader.position())
                .unwrap();
            assert_eq!(drive(read(again)).0.unwrap(), pages[at..]);
            reader = drive(next(reader)).0.unwrap().unwrap().1;
        }
        let end = reader.position();
        let again = run.clone().open_reader(host.memory(), end).unwrap();
        assert!(drive(next(again)).0.unwrap().is_none());
        assert!(run.open_reader(host.memory(), end + 1).is_err());
    }
}

#[test]
fn a_reader_without_read_ahead_holds_no_buffer() {
    let host = TestHost::new(usize::MAX);
    let restored = TestHost::new(usize::MAX);
    let disk = Arc::new(Disk::default());
    let spill = Spill::new(disk.files(limit(READ_AHEAD_BYTES)), host.memory());
    let pages = pages(100);
    let run = drive(write(spill.open_buffered_run(), &pages)).0.unwrap();
    let open = || run.clone().open_reader(restored.memory(), 0).unwrap();

    // The first reader takes all read-ahead.
    let (first, jobs) = drive(next(open()));
    let (first, ahead) = first.unwrap().unwrap();
    assert_eq!((&first, jobs), (&pages[0], 1));
    assert_eq!(restored.stats().live_bytes, READ_AHEAD_BYTES);

    let (reads, bytes) = (disk.reads.load(SeqCst), disk.read_bytes.load(SeqCst));
    let mut reader = open();
    for page in &pages {
        let (restored_page, jobs) = drive(next(reader));
        let (restored_page, rest) = restored_page.unwrap().unwrap();
        assert_eq!((&restored_page, jobs), (page, 1));
        assert_eq!(restored.stats().live_bytes, READ_AHEAD_BYTES);
        reader = rest;
    }
    // One header, then each frame with the header after it.
    assert_eq!(disk.reads.load(SeqCst) - reads, 1 + pages.len());
    assert_eq!(
        disk.read_bytes.load(SeqCst) - bytes,
        pages.len() * (FRAME + FRAME_HEADER)
    );

    let (rest, jobs) = drive(read(ahead));
    assert_eq!((rest.unwrap().as_slice(), jobs), (&pages[1..], 1));
    assert_eq!(restored.stats().live_bytes, 0);
    assert_eq!(spill.read_ahead_bytes.load(SeqCst), 0);
}

#[test]
fn runs_that_open_one_after_another_share_the_read_ahead() {
    // Room for three frames of each run, and the header after them.
    const SHARE: usize = 3 * FRAME + FRAME_HEADER;
    let host = TestHost::new(usize::MAX);
    let restored = TestHost::new(usize::MAX);
    let disk = Arc::new(Disk::default());
    let spill = Spill::new(disk.files(limit(4 * SHARE)), host.memory());
    let pages = pages(8);
    let mut readers: Vec<_> = (0..4)
        .map(|_| {
            let run = drive(write(spill.open_buffered_run(), &pages)).0.unwrap();
            (Some(run), None, 0)
        })
        .collect();
    let empty = drive(write(spill.open_buffered_run(), &[])).0.unwrap();
    assert_eq!(spill.unread_runs.load(SeqCst), 4);

    // One page of each run in turn, as a merge by buckets reads them.
    for page in &pages {
        for (run, reader, fetches) in &mut readers {
            let open = |run: Arc<Run>| run.open_reader(restored.memory(), 0).unwrap();
            let at = reader.take().or_else(|| run.take().map(open)).unwrap();
            let (read, jobs) = drive(next(at));
            let (read, rest) = read.unwrap().unwrap();
            assert_eq!(&read, page);
            (*reader, *fetches) = (Some(rest), *fetches + jobs);
            assert!(restored.stats().live_bytes <= 4 * SHARE);
            // No merge has said what it wants.
            assert_eq!(spill.at_once_bytes.load(SeqCst), 0);
        }
    }
    let fetches: Vec<_> = readers.iter().map(|(_, _, fetches)| *fetches).collect();
    assert_eq!(fetches, [3; 4], "eight pages, three at a time");

    // A run that was read to its end no longer counts, even if it stays.
    let mut readers = readers.into_iter().map(|(_, reader, _)| reader.unwrap());
    let last = readers.next().unwrap();
    let kept = last.run.clone();
    assert!(drive(next(last)).0.unwrap().is_none());
    assert_eq!(spill.unread_runs.load(SeqCst), 3);
    drop((readers, empty, kept));
    assert_eq!(spill.unread_runs.load(SeqCst), 0);
    assert_eq!(spill.read_ahead_bytes.load(SeqCst), 0);
    assert_eq!((restored.stats().live_bytes, disk.extents()), (0, 0));
}

#[test]
fn a_second_reader_of_a_run_fetches_what_the_limit_leaves() {
    let host = TestHost::new(usize::MAX);
    let restored = TestHost::new(usize::MAX);
    let disk = Arc::new(Disk::default());
    let (whole, left) = (8 * FRAME, 2 * FRAME + FRAME_HEADER);
    let spill = Spill::new(disk.files(limit(whole + left)), host.memory());
    let run = drive(write(spill.open_buffered_run(), &pages(8)));
    let run = run.0.unwrap();
    let mut readers = Vec::new();
    for bytes in [whole, whole + left] {
        let reader = run.clone().open_reader(restored.memory(), 0).unwrap();
        readers.push(drive(next(reader)).0.unwrap().unwrap().1);
        assert_eq!(restored.stats().live_bytes, bytes);
    }
}

/// A reader that does not know the sizes of its next frame reads what it may have
/// ahead, and then only what is missing of the frame.
#[test]
fn a_first_read_is_of_use() {
    const SHARE: usize = 3 * FRAME + FRAME_HEADER;
    for (count, share, memory, read_bytes) in [
        (8, SHARE, usize::MAX, &[SHARE][..]),
        // All of the frame, but not the header after it.
        (8, FRAME, usize::MAX, &[FRAME]),
        // The run is shorter than the share.
        (1, SHARE, usize::MAX, &[FRAME]),
        (2, SHARE, usize::MAX, &[2 * FRAME]),
        // The share is shorter than the frame, or than its header.
        (8, 100, usize::MAX, &[100, FRAME + FRAME_HEADER - 100]),
        (8, 20, usize::MAX, &[FRAME_HEADER, FRAME + FRAME_HEADER]),
        // There is no memory for the start of the frame beside all of it.
        (
            8,
            1010,
            FRAME + FRAME_HEADER + 1000,
            &[1010, FRAME + FRAME_HEADER],
        ),
    ] {
        let host = TestHost::new(usize::MAX);
        let restored = TestHost::new(memory);
        let disk = Arc::new(Disk::default());
        let spill = Spill::new(disk.files(limit(share)), host.memory());
        let pages = pages(count);
        let run = drive(write(spill.open_buffered_run(), &pages)).0.unwrap();
        let reader = run.open_reader(restored.memory(), 0).unwrap();
        let (first, reader) = drive(next(reader)).0.unwrap().unwrap();
        let reads = (disk.reads.load(SeqCst), disk.read_bytes.load(SeqCst));
        assert_eq!(
            reads,
            (read_bytes.len(), read_bytes.iter().sum()),
            "{share}"
        );
        assert_eq!(first, pages[0]);
        assert_eq!(drive(read(reader)).0.unwrap(), pages[1..]);
        assert_eq!(spill.read_ahead_bytes.load(SeqCst), 0);
        assert_eq!((restored.stats().live_bytes, disk.extents()), (0, 0));
    }
}

/// A merge of more pages than the share of the run holds.
#[test]
fn a_merge_reads_at_once_what_it_wants_and_leaves_a_share() {
    const WANTED: usize = 10 * FRAME + FRAME_HEADER;
    const NEXT: usize = FRAME + FRAME_HEADER;
    let pages = pages(40);
    for (share, memory) in [
        (9 * FRAME + FRAME_HEADER, usize::MAX),
        (6 * FRAME + FRAME_HEADER, usize::MAX),
        (3 * FRAME, usize::MAX),
        (FRAME / 2, usize::MAX),
        (6 * FRAME + FRAME_HEADER, WANTED + 1000),
    ] {
        // The merge has its rows after so many pages.
        for stop in [1, 4] {
            let host = TestHost::new(usize::MAX);
            let restored = TestHost::new(memory);
            let disk = Arc::new(Disk::default());
            let limit = 16 * WANTED;
            let spill = Spill::new(disk.files(limit as u64), host.memory());
            let run = drive(write(spill.open_buffered_run(), &pages)).0.unwrap();
            let runs = (limit - WANTED) / share;
            spill.unread_runs.store(runs as u64, SeqCst);
            let held = || {
                let all = [&spill.at_once_bytes, &spill.read_ahead_bytes];
                all.map(|bytes| bytes.load(SeqCst) as usize)
            };

            let mut reader = run.open_reader(restored.memory(), 0).unwrap();
            // Each page has three rows.
            reader.wanted = 10 * 3;
            let mut merged = Vec::new();
            for at in 0..stop {
                let (page, jobs) = drive(next(reader));
                let (page, rest) = page.unwrap().unwrap();
                assert_eq!(jobs, usize::from(at == 0));
                merged.push(page);
                reader = rest;
                assert_eq!(held(), [WANTED, 0]);
                assert_eq!(restored.stats().live_bytes, WANTED);
                // The last page had all rows that the merge still wanted.
                reader.took(if at + 1 == stop { 10 * 3 } else { 3 });
            }
            let left = WANTED - stop * FRAME;
            let kept = match (limit - WANTED) / runs {
                _ if memory != usize::MAX => 0,
                share if share >= left => left,
                share if share >= NEXT => NEXT,
                _ => 0,
            };
            assert_eq!(held(), [0, kept], "{share} {stop}");
            assert_eq!(restored.stats().live_bytes, kept);
            // What it does not want any more does not come with another read.
            assert_eq!(reader.wanted, 0);

            merged.extend(drive(read(reader)).0.unwrap());
            assert_eq!(merged, pages);
            assert_eq!(held(), [0, 0]);
            assert_eq!((restored.stats().live_bytes, disk.extents()), (0, 0));
            spill.unread_runs.store(0, SeqCst);
        }
    }
}

/// Many merges at the same time want more than there is. Then they have less at a
/// time, and no error.
#[test]
fn all_read_ahead_stays_within_the_limit() {
    // A share is 3.5 pages, and a third of the readers have one. Two merges at a time
    // have the four pages that they want.
    const LIMIT: usize = 150 * FRAME;
    let host = TestHost::new(usize::MAX);
    let restored = TestHost::new(usize::MAX);
    let disk = Arc::new(Disk::default());
    let spill = Spill::new(disk.files(LIMIT as u64), host.memory());
    let pages = pages(30);
    let runs: Vec<_> = (0..40)
        .map(|_| drive(write(spill.open_buffered_run(), &pages)).0.unwrap())
        .collect();
    let mut readers: Vec<_> = (0..3 * runs.len())
        .map(|at| {
            let run = runs[at % runs.len()].clone();
            Some(run.open_reader(restored.memory(), 0).unwrap())
        })
        .collect();
    // Read-ahead at once, in a share, and none.
    let (mut kinds, mut most) = ([0; 3], 0);
    for page in &pages {
        for place in &mut readers {
            let mut reader = place.take().unwrap();
            let fetches = reader.fetched.is_none();
            reader.wanted = if fetches { 4 * 3 } else { 0 };
            let (read, rest) = drive(next(reader)).0.unwrap().unwrap();
            assert_eq!(&read, page);
            if fetches {
                let kind = match rest.fetched.as_ref().and_then(|it| it.read_ahead.as_ref()) {
                    Some(read_ahead) => usize::from(!read_ahead.at_once),
                    None => 2,
                };
                kinds[kind] += 1;
            }
            *place = Some(rest);
            let held = [&spill.at_once_bytes, &spill.read_ahead_bytes];
            let held = held.map(|bytes| bytes.load(SeqCst) as usize);
            assert!(held[0] <= LIMIT / 16 && held[1] <= LIMIT - LIMIT / 16);
            assert_eq!(restored.stats().live_bytes, held[0] + held[1]);
            most = most.max(held[0] + held[1]);
        }
    }
    assert!(kinds.iter().all(|&count| count > 10), "{kinds:?}");
    assert!(most > LIMIT * 9 / 10, "{most}");
    for reader in readers {
        assert!(drive(next(reader.unwrap())).0.unwrap().is_none());
    }
    drop(runs);
    assert_eq!((restored.stats().live_bytes, disk.extents()), (0, 0));
}

#[test]
fn canceled_and_failed_runs_leave_their_read_ahead() {
    let host = TestHost::new(usize::MAX);
    let disk = Arc::new(Disk::default());
    let spill = Spill::new(disk.files(1 << 20), host.memory());
    let open = |pages: &[Vec<u8>]| {
        let run = drive(write(spill.open_buffered_run(), pages)).0.unwrap();
        run.open_reader(host.memory(), 0).unwrap()
    };
    let pages = pages(4);
    let at_rest = || {
        assert_eq!(spill.unread_runs.load(SeqCst), 0);
        assert_eq!(spill.read_ahead_bytes.load(SeqCst), 0);
        assert_eq!((host.stats().live_bytes, disk.extents()), (0, 0));
    };

    // Between two pages, with read-ahead.
    let (_, reader) = drive(next(open(&pages))).0.unwrap().unwrap();
    assert_eq!(spill.unread_runs.load(SeqCst), 1);
    assert_ne!(spill.read_ahead_bytes.load(SeqCst), 0);
    drop(reader);
    at_rest();

    // While it waits for the storage: the job never runs, or runs too late.
    let mut cx = Context::from_waker(Waker::noop());
    for runs in [false, true] {
        let mut waiting = Box::pin(next(open(&pages)));
        let (_, job) = step(|| waiting.as_mut().poll(&mut cx).is_pending());
        drop(waiting);
        assert_eq!(spill.unread_runs.load(SeqCst), 1);
        let job = job.unwrap();
        if runs {
            job.run()
        } else {
            drop(job)
        }
        at_rest();
    }

    let reader = open(&pages);
    disk.damage();
    assert!(drive(read(reader)).0.is_err());
    at_rest();
}

#[test]
fn refused_memory_stores_fewer_pages_at_a_time() {
    let pages = pages(10);
    // Staged pages take 1016 bytes each and double: 1, 2 and 4 of them fit.
    // Their frames need 1032 bytes each, which fit all together or one by one.
    for (limit, appends) in [(9000, 3), (7000, 9)] {
        let host = TestHost::new(limit);
        let restored = TestHost::new(usize::MAX);
        let disk = Arc::new(Disk::default());
        let spill = Spill::new(disk.files(0), host.memory());
        let (run, jobs) = drive(write(spill.open_buffered_run(), &pages));
        assert_eq!((jobs, disk.appends.load(SeqCst)), (3, appends), "{limit}");
        let reader = run.unwrap().open_reader(restored.memory(), 0).unwrap();
        assert_eq!(drive(read(reader)).0.unwrap(), pages);
        assert_eq!((host.stats().live_bytes, disk.extents()), (0, 0));
    }
}

#[test]
fn a_page_that_has_no_room_alone_is_refused() {
    let host = TestHost::new(7000);
    let disk = Arc::new(Disk::default());
    let spill = Spill::new(disk.files(0), host.memory());
    let writer = drive(append(spill.open_buffered_run(), page(1000, 1))).0;
    // The staged page is stored first, and then goes with its run.
    let (refused, jobs) = drive(append(writer.unwrap(), page(8000, 2)));
    assert!(denied(refused.err().unwrap()));
    assert_eq!((jobs, disk.appends.load(SeqCst)), (1, 1));
    assert_eq!((host.stats().live_bytes, disk.extents()), (0, 0));

    let run = drive(write(spill.open_run(), &[page(3000, 1)])).0.unwrap();
    let small = TestHost::new(3000);
    let reader = run.open_reader(small.memory(), 0).unwrap();
    assert!(denied(drive(next(reader)).0.err().unwrap()));
    assert_eq!((small.stats().live_bytes, disk.extents()), (0, 0));
}

#[test]
fn failures_give_the_storage_back() {
    let host = TestHost::new(usize::MAX);
    let disk = Arc::new(Disk::failing_after(2));
    let spill = Spill::new(disk.files(0), host.memory());
    let failed = drive(write(spill.open_run(), &pages(3))).0;
    assert!(matches!(failed.err().unwrap(), ArrowError::IoError(..)));
    assert_eq!((host.stats().live_bytes, disk.extents()), (0, 0));

    let disk = Arc::new(Disk::default());
    let spill = Spill::new(disk.files(0), host.memory());
    let run = drive(write(spill.open_buffered_run(), &pages(3)))
        .0
        .unwrap();
    disk.damage();
    assert!(
        drive(read(run.open_reader(host.memory(), 0).unwrap()))
            .0
            .is_err()
    );
    assert_eq!((host.stats().live_bytes, disk.extents()), (0, 0));

    for announced in [999, 1001] {
        let append = spill.open_buffered_run().append(1, announced, |out| {
            out.put(&page(1000, 1)).map_err(ArrowError::from)
        });
        assert!(drive(append).0.is_err());
    }
    assert_eq!(host.stats().live_bytes, 0);
}
