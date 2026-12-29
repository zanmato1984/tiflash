//! The core's spill service over the runs of this fragment.
use std::future::ready;
use std::io::Cursor;
use std::sync::Arc;

use arrow_schema::ArrowError;
use tiforth_memory::HostMemory;
use tiforth_operator::spill::page::{self, PageInput};
use tiforth_operator::spill::{
    RunLayout, SpillFuture, SpillPage, SpillPosition, SpillRead, SpillReader, SpillRun,
    SpillService, SpillWriter,
};

use super::{Reader, Run, Spill, Writer};

pub(crate) struct Service(pub(crate) Arc<Spill>);

impl SpillService for Service {
    fn open_run(&self, layout: RunLayout) -> SpillFuture<Box<dyn SpillWriter>> {
        open(self.0.open_run(), layout)
    }

    fn open_buffered_run(&self, layout: RunLayout) -> SpillFuture<Box<dyn SpillWriter>> {
        open(self.0.open_buffered_run(), layout)
    }
}

fn open(writer: Writer, layout: RunLayout) -> SpillFuture<Box<dyn SpillWriter>> {
    Box::pin(ready(page::validate(&layout.schema).map(|()| {
        Box::new(PageWriter { writer, layout }) as Box<dyn SpillWriter>
    })))
}

struct PageWriter {
    writer: Writer,
    layout: RunLayout,
}

impl SpillWriter for PageWriter {
    fn append(self: Box<Self>, page: SpillPage) -> SpillFuture<Box<dyn SpillWriter>> {
        Box::pin(async move {
            let Self { writer, layout } = *self;
            if *page.batch.schema_ref() != layout.schema {
                return Err(ArrowError::SchemaError(
                    "a spilled page differs from the schema of its run".into(),
                ));
            }
            let bytes = page::encoded_len(&layout, &page)?;
            let run = layout.clone();
            let writer = writer
                .append(page.batch.num_rows(), bytes, move |out| {
                    page::write(&mut |part| out.put(part), &run, &page)
                })
                .await?;
            Ok(Box::new(Self { writer, layout }) as Box<dyn SpillWriter>)
        })
    }

    fn seal(self: Box<Self>) -> SpillFuture<Arc<dyn SpillRun>> {
        Box::pin(async move {
            let Self { writer, layout } = *self;
            let run = writer.seal().await?;
            Ok(Arc::new(PageRun { run, layout }) as Arc<dyn SpillRun>)
        })
    }
}

struct PageRun {
    run: Arc<Run>,
    layout: RunLayout,
}

impl SpillRun for PageRun {
    fn open_reader(self: Arc<Self>, memory: HostMemory) -> SpillFuture<Box<dyn SpillReader>> {
        self.open_reader_at(memory, 0, None)
    }

    fn open_reader_at(
        self: Arc<Self>,
        memory: HostMemory,
        section: u64,
        position: Option<SpillPosition>,
    ) -> SpillFuture<Box<dyn SpillReader>> {
        let offset = match position {
            None => Ok(0),
            Some(SpillPosition(run, at, offset)) if (run, at) == (self.run.id(), section) => {
                Ok(offset)
            }
            Some(_) => Err(crate::invalid(
                "a spill position belongs to another run or section",
            )),
        };
        Box::pin(ready(offset.and_then(|offset| {
            Ok(Box::new(PageReader {
                reader: self.run.clone().open_reader(memory, offset)?,
                layout: self.layout.clone(),
                section,
            }) as Box<dyn SpillReader>)
        })))
    }
}

struct PageReader {
    reader: Reader,
    layout: RunLayout,
    section: u64,
}

impl SpillReader for PageReader {
    fn read_next(self: Box<Self>) -> SpillFuture<SpillRead> {
        Box::pin(async move {
            let Self {
                reader,
                layout,
                section,
            } = *self;
            let (run, memory) = (layout.clone(), reader.memory().clone());
            let restored = reader
                .next(move |bytes| {
                    let mut bytes = Cursor::new(bytes);
                    let page = page::read(&mut bytes, &run, &memory)?;
                    if bytes.remaining() != 0 {
                        return Err(crate::invalid("a spilled page has more bytes than rows"));
                    }
                    Ok(page)
                })
                .await?;
            Ok(match restored {
                None => SpillRead::Eof,
                Some((page, reader)) => SpillRead::Page {
                    page,
                    reader: Box::new(Self {
                        reader,
                        layout,
                        section,
                    }),
                },
            })
        })
    }

    fn position(&self) -> Option<SpillPosition> {
        let reader = &self.reader;
        Some(SpillPosition(
            reader.run_id(),
            self.section,
            reader.position(),
        ))
    }
}
