//! The core's spill traits over the runs of this fragment.
use std::io::Read;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, StringArray};
use arrow_schema::Schema;
use tiforth_operator::spill::{
    RunLayout, SpillPage, SpillPosition, SpillRead, SpillReader, SpillRun, SpillService,
    SpillWriter,
};
use tiforth_types::{HostChunks, HostColumns, HostError, HostPage, HostRows, RowMap};

use super::super::service::Service;
use super::*;

/// A host that keeps one byte for each row.
struct Bytes;

impl Bytes {
    fn chunk(bytes: Vec<u8>) -> HostChunks {
        let (rows, held) = (bytes.len() as u32, bytes.len());
        HostChunks::one(Arc::new(bytes), rows, held)
    }

    fn values(rows: &HostRows) -> Vec<u8> {
        let bytes = rows.chunks().data::<Vec<u8>>().unwrap();
        let RowMap::Runs(runs) = rows.map() else {
            panic!("expected runs");
        };
        runs.iter()
            .flat_map(|run| &bytes[run.first as usize..][..run.count as usize])
            .copied()
            .collect()
    }
}

impl HostColumns for Bytes {
    fn nullable(&self) -> bool {
        false
    }

    fn list(&self, _: &[HostChunks]) -> Result<HostChunks, HostError> {
        unreachable!("storage makes no list")
    }

    fn gather(&self, _: &HostRows) -> Result<HostChunks, HostError> {
        unreachable!("storage gathers no rows")
    }

    fn encoded_len(&self, rows: &HostRows) -> Result<usize, HostError> {
        Ok(rows.len())
    }

    fn encode(
        &self,
        rows: &HostRows,
        output: &mut dyn FnMut(&[u8]) -> io::Result<()>,
    ) -> Result<(), HostError> {
        Ok(output(&Self::values(rows))?)
    }

    fn decode(&self, rows: usize, input: &mut dyn Read) -> Result<HostChunks, HostError> {
        let mut bytes = vec![0; rows];
        input.read_exact(&mut bytes)?;
        Ok(Self::chunk(bytes))
    }
}

/// Rows `start..start + rows` of a table that the host keeps in part.
fn page(host: &Arc<Bytes>, start: i64, rows: usize) -> SpillPage {
    let numbers = start..start + rows as i64;
    let kept = numbers.clone().map(|n| n as u8).collect();
    let texts = numbers.clone().map(|n| (n % 3 != 0).then(|| n.to_string()));
    let columns: [(&str, ArrayRef); 2] = [
        ("number", Arc::new(Int64Array::from_iter(numbers.map(Some)))),
        ("text", Arc::new(StringArray::from_iter(texts))),
    ];
    SpillPage {
        batch: RecordBatch::try_from_iter_with_nullable(
            columns.map(|(name, column)| (name, column, true)),
        )
        .unwrap(),
        host: HostPage::new(vec![HostRows::whole(host.clone(), Bytes::chunk(kept))]),
    }
}

fn layout(host: &Arc<Bytes>) -> RunLayout {
    RunLayout {
        schema: page(host, 0, 0).batch.schema(),
        sources: [host.clone() as Arc<dyn HostColumns>].into(),
    }
}

async fn write(
    mut writer: Box<dyn SpillWriter>,
    pages: &[SpillPage],
) -> Result<Arc<dyn SpillRun>, ArrowError> {
    for page in pages {
        writer = writer.append(page.clone()).await?;
    }
    writer.seal().await
}

/// The next page, and the reader behind it.
async fn next(reader: Box<dyn SpillReader>) -> Option<(SpillPage, Box<dyn SpillReader>)> {
    match reader.read_next().await.unwrap() {
        SpillRead::Page { page, reader } => Some((page, reader)),
        SpillRead::Eof => None,
    }
}

fn assert_same(restored: &SpillPage, written: &SpillPage) {
    assert_eq!(restored.batch, written.batch);
    let bytes = |page: &SpillPage| Bytes::values(&page.host.sources()[0]);
    assert_eq!(bytes(restored), bytes(written));
}

#[test]
fn operators_store_and_resume_pages_with_the_hosts_rows() {
    let memory = TestHost::new(usize::MAX);
    let disk = Arc::new(Disk::default());
    let service = Service(Spill::new(disk.files(0), memory.memory()));
    let host = Arc::new(Bytes);
    let pages = [(0, 5), (5, 0), (5, 3000), (3005, 1)].map(|(at, rows)| page(&host, at, rows));
    for buffered in [false, true] {
        let (run, _) = drive(async {
            let open = if buffered {
                service.open_buffered_run(layout(&host))
            } else {
                service.open_run(layout(&host))
            };
            write(open.await?, &pages).await
        });
        let run = run.unwrap();
        let open = |section, position| {
            let reader = run
                .clone()
                .open_reader_at(memory.memory(), section, position);
            drive(reader).0
        };
        let mut reader = open(7, None).unwrap();
        for (at, written) in pages.iter().enumerate() {
            let position = reader.position().unwrap();
            assert_eq!(position.1, 7);
            // A reader at this position returns this page and all later ones.
            let mut again = open(7, Some(position)).unwrap();
            for written in &pages[at..] {
                let (page, rest) = drive(next(again)).0.unwrap();
                assert_same(&page, written);
                again = rest;
            }
            assert!(drive(next(again)).0.is_none());

            let (page, rest) = drive(next(reader)).0.unwrap();
            assert_same(&page, written);
            reader = rest;
        }
        let SpillPosition(id, _, end) = reader.position().unwrap();
        assert!(drive(next(reader)).0.is_none());

        let at_end = open(7, Some(SpillPosition(id, 7, end))).unwrap();
        assert!(drive(next(at_end)).0.is_none());
        for wrong in [
            SpillPosition(id, 8, 0),
            SpillPosition(id.checked_add(1).unwrap(), 7, 0),
            SpillPosition(id, 7, end + 1),
        ] {
            assert!(open(7, Some(wrong)).is_err());
        }
    }
    assert_eq!((memory.stats().live_bytes, disk.extents()), (0, 0));
}

#[test]
fn pages_of_one_batch_are_stored_as_if_each_came_alone() {
    let host = Arc::new(Bytes);
    let batch = page(&host, 0, 3000).batch;
    let ends = [1, 17, 18, 300, 2900, 3000];
    let parts = |start: &mut usize, end: usize| {
        let part = batch.slice(*start, end - *start);
        *start = end;
        Some(part)
    };
    let parts: Vec<_> = ends.into_iter().scan(0, parts).collect();
    // With the second limit some of the pages have to be stored for the next one.
    for limit in [usize::MAX, 40_000] {
        let restored = TestHost::new(usize::MAX);
        let [one, each] = [true, false].map(|together| {
            let memory = TestHost::new(limit);
            let disk = Arc::new(Disk::default());
            let service = Service(Spill::new(disk.files(0), memory.memory()));
            let (run, jobs) = drive(async {
                let open = service.open_buffered_run(batch.schema().into());
                let mut writer = open.await?;
                if together {
                    let ends = ends.to_vec();
                    writer = writer.append_pages(batch.clone().into(), ends).await?;
                } else {
                    for part in &parts {
                        writer = writer.append(part.clone().into()).await?;
                    }
                }
                writer.seal().await
            });
            let mut reader = drive(run.unwrap().open_reader(restored.memory()))
                .0
                .unwrap();
            let mut positions = vec![reader.position().unwrap().2];
            for part in &parts {
                let (page, rest) = drive(next(reader)).0.unwrap();
                assert_eq!(page.batch, *part);
                reader = rest;
                positions.push(reader.position().unwrap().2);
            }
            assert!(drive(next(reader)).0.is_none());
            assert_eq!((memory.stats().live_bytes, disk.extents()), (0, 0));
            (
                jobs,
                disk.appends.load(SeqCst),
                disk.stored_bytes(),
                positions,
            )
        });
        assert_eq!(one, each);
        assert_eq!(one.1 > 1, limit != usize::MAX, "{one:?}");
    }
}

#[test]
fn a_page_must_fit_the_layout_of_its_run() {
    let memory = TestHost::new(usize::MAX);
    let disk = Arc::new(Disk::default());
    let service = Service(Spill::new(disk.files(0), memory.memory()));
    let host = Arc::new(Bytes);
    let refused = |page: SpillPage| {
        let open = service.open_run(layout(&host));
        let (result, _) = drive(async { write(open.await?, &[page]).await });
        result.err().unwrap().to_string()
    };
    let whole = page(&host, 0, 2);
    let empty = RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(2)),
    );
    let other = SpillPage {
        batch: empty.unwrap(),
        host: whole.host.clone(),
    };
    assert!(refused(other).contains("schema of its run"));
    assert!(refused(whole.batch.into()).contains("host rows differ"));
    assert_eq!((memory.stats().live_bytes, disk.extents()), (0, 0));
}

#[test]
fn a_refused_restore_reaches_the_operator_as_a_refusal() {
    let memory = TestHost::new(usize::MAX);
    let disk = Arc::new(Disk::default());
    let service = Service(Spill::new(disk.files(0), memory.memory()));
    let host = Arc::new(Bytes);
    let open = service.open_run(layout(&host));
    let pages = [page(&host, 0, 100)];
    let run = drive(async { write(open.await?, &pages).await }).0.unwrap();
    // One byte less than a restore needs.
    let least = TestHost::new(usize::MAX);
    let reader = drive(run.clone().open_reader(least.memory())).0.unwrap();
    drop(drive(next(reader)).0.unwrap());
    let small = TestHost::new(least.stats().peak_bytes - 1);
    let reader = drive(run.open_reader(small.memory())).0.unwrap();
    assert!(denied(drive(reader.read_next()).0.err().unwrap()));
    assert_eq!((small.stats().live_bytes, disk.extents()), (0, 0));
}
