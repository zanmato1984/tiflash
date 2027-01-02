//! The columns of a result that stay with TiFlash.
//!
//! TiFlash keeps them as `HostChunks` (tiflash-bound/Gather.h) and the core
//! names their rows (`tiforth_types::HostRows`). `BoundBridge.h` describes
//! the types that cross here.
use crate::arrays;
use crate::bound::{Failure, HostField, Message};
use crate::native_error::{NativeError, slice};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{ArrowError, Schema};
use std::{
    ffi::c_void,
    io::{self, Read},
    marker::PhantomData,
    mem::MaybeUninit,
    ptr,
    sync::Arc,
};
use tiforth_memory::{HostMemory, MemoryError};
use tiforth_operator::{batch_rows::materialize, ordering::HostSlot};
use tiforth_types::{HostChunks, HostColumns, HostError, HostPage, HostRows, HostRun, RowMap};

/// `BoundFlashHostRun`: rows of one chunk, or of none.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Run {
    chunk: u32,
    first: u32,
    rows: u32,
}

impl Run {
    const NO_CHUNK: u32 = u32::MAX;
}

impl From<&HostRun> for Run {
    fn from(run: &HostRun) -> Self {
        Self {
            chunk: run.chunk.unwrap_or(Self::NO_CHUNK),
            first: run.first,
            rows: run.count,
        }
    }
}

/// `BoundFlashHostRows`: the rows of one source that a page has.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Rows {
    chunks: *const c_void,
    /// The rows in runs, when `row` is null.
    runs: *const Run,
    run_count: usize,
    /// Null when every row is in the first chunk.
    chunk: *const u32,
    row: *const u32,
    rows: usize,
    /// If not null, a bit for each row of the only run: the host takes those
    /// whose bit is set, which are `rows`.
    kept: *const u8,
}

#[cfg(test)]
impl Rows {
    /// The host takes them by their bits.
    pub(crate) fn is_flagged(&self) -> bool {
        !self.kept.is_null()
    }
}

/// The rows of a page's sources for one call of the host.
pub struct PageRows<'a> {
    rows: Vec<Rows>,
    /// `rows` points into these.
    _runs: Vec<Run>,
    _sources: PhantomData<&'a [HostRows]>,
}

impl<'a> PageRows<'a> {
    pub fn new(sources: &'a [HostRows]) -> Self {
        let runs: Vec<Run> = sources
            .iter()
            .flat_map(|source| match source.map() {
                RowMap::Runs(runs) => &runs[..],
                RowMap::Indexed { .. } => &[],
            })
            .map(Run::from)
            .collect();
        let mut rest = runs.as_slice();
        let rows = sources
            .iter()
            .map(|source| {
                let mut rows = Rows {
                    chunks: handle(source.chunks()).unwrap_or(ptr::null()),
                    runs: ptr::null(),
                    run_count: 0,
                    chunk: ptr::null(),
                    row: ptr::null(),
                    rows: source.len(),
                    kept: ptr::null(),
                };
                match source.map() {
                    RowMap::Runs(map) => {
                        let (own, others) = rest.split_at(map.len());
                        (rows.runs, rows.run_count) = (own.as_ptr(), own.len());
                        rest = others;
                    }
                    RowMap::Indexed { chunk, row } => {
                        rows.chunk = chunk.as_ref().map_or(ptr::null(), |chunk| chunk.as_ptr());
                        rows.row = row.as_ptr();
                    }
                }
                rows
            })
            .collect();
        Self {
            rows,
            _runs: runs,
            _sources: PhantomData,
        }
    }

    /// Of the page's rows the host takes only the `count` that `kept` says.
    /// They are still the consecutive rows of a block that it offered.
    pub fn keep(&mut self, kept: &'a BooleanBuffer, count: usize) -> Result<(), Failure> {
        for rows in &mut self.rows {
            if rows.run_count != 1 || rows.rows != kept.len() || !kept.offset().is_multiple_of(8) {
                return Err(Failure::protocol("a TiFlash Filter's page is no block"));
            }
            rows.kept = kept.values()[kept.offset() / 8..].as_ptr();
            rows.rows = count;
        }
        Ok(())
    }

    pub fn as_ptr(&self) -> *const Rows {
        self.rows.as_ptr()
    }
}

/// `BoundFlashChunks`: chunks that TiFlash made for TiForth to hold.
#[repr(C)]
pub struct Chunks {
    chunks: *const c_void,
    bytes: usize,
    release: Option<unsafe extern "C" fn(*const c_void)>,
}
// The chunks are immutable, and any thread may gather from or release them.
unsafe impl Send for Chunks {}
unsafe impl Sync for Chunks {}

impl Chunks {
    const NONE: Self = Self {
        chunks: ptr::null(),
        bytes: 0,
        release: None,
    };

    /// All of them as one chunk of `rows` rows.
    fn into_one(self, rows: u32) -> HostChunks {
        let bytes = self.bytes;
        HostChunks::one(Arc::new(self), rows, bytes)
    }
}

impl Drop for Chunks {
    fn drop(&mut self) {
        if let Some(release) = self.release {
            unsafe { release(self.chunks) }
        }
    }
}

/// TiFlash's own chunks, unless there are none.
fn handle(chunks: &HostChunks) -> Option<*const c_void> {
    chunks.data::<Chunks>().map(|chunks| chunks.chunks)
}

type List =
    unsafe extern "C" fn(*const c_void, *const *const c_void, usize, *mut Chunks, Message) -> i32;
type Gather = unsafe extern "C" fn(*const c_void, Rows, *mut Chunks, Message) -> i32;
type EncodedSize = unsafe extern "C" fn(*const c_void, Rows, *mut usize, Message) -> i32;
type Encode = unsafe extern "C" fn(*const c_void, Rows, Output, Message) -> i32;
type Decode = unsafe extern "C" fn(*const c_void, usize, Input, *mut Chunks, Message) -> i32;

/// `BoundFlashOutputBytes`: takes the bytes that TiFlash writes, in order. False
/// if they did not fit.
#[repr(C)]
pub struct Output {
    state: *mut c_void,
    write: unsafe extern "C" fn(*mut c_void, *const u8, usize) -> bool,
}

/// `BoundFlashInputBytes`: fills TiFlash's buffer with the next bytes. False if
/// there are not as many.
#[repr(C)]
pub struct Input {
    state: *mut c_void,
    read: unsafe extern "C" fn(*mut c_void, *mut u8, usize) -> bool,
}

/// A stream for one call of TiFlash, and why it ended early.
struct Stream<T> {
    inner: T,
    failure: Option<io::Error>,
}

impl<T> Stream<T> {
    fn new(inner: T) -> Self {
        Self {
            inner,
            failure: None,
        }
    }

    /// Whether `result` is no failure, which TiFlash then does not know.
    fn passed(&mut self, result: io::Result<()>) -> bool {
        self.failure = result.err();
        self.failure.is_none()
    }

    /// The outcome of the call: the stream's own failure ahead of TiFlash's.
    fn finish<R>(self, called: Result<R, HostError>) -> Result<R, HostError> {
        self.failure.map_or(called, |failure| Err(failure.into()))
    }
}

type Sink<'a> = Stream<&'a mut dyn FnMut(&[u8]) -> io::Result<()>>;
type Bytes<'a> = Stream<&'a mut dyn Read>;

impl Sink<'_> {
    fn output(&mut self) -> Output {
        unsafe extern "C" fn write(state: *mut c_void, bytes: *const u8, size: usize) -> bool {
            let sink = unsafe { &mut *state.cast::<Sink<'_>>() };
            let bytes = match size {
                0 => &[],
                _ => unsafe { std::slice::from_raw_parts(bytes, size) },
            };
            let result = (sink.inner)(bytes);
            sink.passed(result)
        }
        Output {
            state: ptr::from_mut(self).cast(),
            write,
        }
    }
}

impl Bytes<'_> {
    fn input(&mut self) -> Input {
        unsafe extern "C" fn read(state: *mut c_void, bytes: *mut u8, size: usize) -> bool {
            let source = unsafe { &mut *state.cast::<Bytes<'_>>() };
            let bytes = match size {
                0 => &mut [],
                _ => {
                    // TiFlash's buffer is new and may hold anything.
                    unsafe { bytes.write_bytes(0, size) };
                    unsafe { std::slice::from_raw_parts_mut(bytes, size) }
                }
            };
            let result = source.inner.read_exact(bytes);
            source.passed(result)
        }
        Input {
            state: ptr::from_mut(self).cast(),
            read,
        }
    }
}

/// `BoundFlashSource`: the host columns that always take the same rows, and
/// what TiFlash does with chunks of them.
#[repr(C)]
pub struct Source {
    columns: *mut c_void,
    nullable: bool,
    drop: unsafe extern "C" fn(*mut c_void),
    list: List,
    gather: Gather,
    encoded_size: EncodedSize,
    encode: Encode,
    decode: Decode,
}
// TiFlash lets every lane call a source at any time.
unsafe impl Send for Source {}
unsafe impl Sync for Source {}

impl Drop for Source {
    fn drop(&mut self) {
        unsafe { (self.drop)(self.columns) }
    }
}

impl Source {
    /// The chunks that a call of TiFlash gives.
    fn receive(&self, call: impl FnOnce(*mut Chunks, Message) -> i32) -> Result<Chunks, HostError> {
        let mut chunks = Chunks::NONE;
        outcome(|message| call(&mut chunks, message))?;
        Ok(chunks)
    }
}

/// The outcome of a call of TiFlash.
fn outcome(call: impl FnOnce(Message) -> i32) -> Result<(), HostError> {
    let mut failure = None;
    match call(Message::receiver(&mut failure)) {
        0 => Ok(()),
        2 => Err(HostError::Denied),
        _ => {
            let failure =
                failure.unwrap_or_else(|| Failure::protocol("TiFlash gave no rows and no reason"));
            Err(ArrowError::from(failure).into())
        }
    }
}

impl HostColumns for Source {
    fn nullable(&self) -> bool {
        self.nullable
    }

    fn list(&self, parts: &[HostChunks]) -> Result<HostChunks, HostError> {
        let handles: Vec<_> = parts.iter().filter_map(handle).collect();
        let list = self.receive(|out, message| unsafe {
            (self.list)(self.columns, handles.as_ptr(), handles.len(), out, message)
        })?;
        let rows = parts.iter().flat_map(HostChunks::rows).copied().collect();
        let bytes = list.bytes + parts.iter().map(HostChunks::bytes).sum::<usize>();
        Ok(HostChunks::many(Arc::new(list), rows, bytes))
    }

    fn gather(&self, rows: &HostRows) -> Result<HostChunks, HostError> {
        let count = chunk_rows(rows.len())?;
        let page = PageRows::new(std::slice::from_ref(rows));
        self.receive(|out, message| unsafe {
            (self.gather)(self.columns, page.rows[0], out, message)
        })
        .map(|chunks| chunks.into_one(count))
    }

    fn encoded_len(&self, rows: &HostRows) -> Result<usize, HostError> {
        let page = PageRows::new(std::slice::from_ref(rows));
        let mut bytes = 0;
        outcome(|message| unsafe {
            (self.encoded_size)(self.columns, page.rows[0], &mut bytes, message)
        })?;
        Ok(bytes)
    }

    fn encode(
        &self,
        rows: &HostRows,
        output: &mut dyn FnMut(&[u8]) -> io::Result<()>,
    ) -> Result<(), HostError> {
        let page = PageRows::new(std::slice::from_ref(rows));
        let mut sink = Sink::new(output);
        let called = outcome(|message| unsafe {
            (self.encode)(self.columns, page.rows[0], sink.output(), message)
        });
        sink.finish(called)
    }

    fn decode(&self, rows: usize, input: &mut dyn Read) -> Result<HostChunks, HostError> {
        let count = chunk_rows(rows)?;
        let mut source = Bytes::new(input);
        let called = self.receive(|out, message| unsafe {
            (self.decode)(self.columns, rows, source.input(), out, message)
        });
        Ok(source.finish(called)?.into_one(count))
    }
}

fn chunk_rows(rows: usize) -> Result<u32, ArrowError> {
    let count = u32::try_from(rows);
    count.map_err(|_| Failure::protocol("too many rows for one TiFlash chunk").into())
}

/// `BoundFlashColumns`: a source as TiFlash holds it, to give it to every
/// fragment and join that its rows pass through.
pub struct Columns(Arc<dyn HostColumns>);

impl From<Source> for Columns {
    fn from(source: Source) -> Self {
        Self(Arc::new(source))
    }
}

#[cfg(test)]
impl From<Arc<dyn HostColumns>> for Columns {
    fn from(columns: Arc<dyn HostColumns>) -> Self {
        Self(columns)
    }
}

/// The sources of a page, in the order of the page.
#[derive(Clone, Default)]
pub struct Sources(Box<[Arc<dyn HostColumns>]>);

impl FromIterator<Arc<dyn HostColumns>> for Sources {
    fn from_iter<I: IntoIterator<Item = Arc<dyn HostColumns>>>(sources: I) -> Self {
        Self(sources.into_iter().collect())
    }
}

impl Sources {
    /// The `count` sources at `sources`.
    pub unsafe fn new(sources: *const *const Columns, count: usize) -> Result<Self, Failure> {
        let sources = unsafe { slice(sources, count) }?;
        let source = |&source: &*const Columns| {
            let source = unsafe { source.as_ref() };
            source.map(|Columns(columns)| columns.clone())
        };
        (sources.iter().map(source).collect::<Option<_>>())
            .ok_or_else(|| Failure::protocol("a missing source of TiFlash columns"))
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn columns(&self) -> &[Arc<dyn HostColumns>] {
        &self.0
    }

    /// Takes the chunk of each source at `chunks`, which come with a block of
    /// `rows` rows.
    pub unsafe fn take_page(
        &self,
        chunks: *const Chunks,
        rows: usize,
    ) -> Result<HostPage, Failure> {
        let chunks: Vec<_> = (0..self.len())
            .map(|index| unsafe { ptr::read(chunks.add(index)) })
            .collect();
        let rows = u32::try_from(rows)
            .map_err(|_| Failure::protocol("a TiFlash block has too many rows"))?;
        Ok(HostPage::new(
            self.0
                .iter()
                .zip(chunks)
                .map(|(source, chunk)| HostRows::whole(source.clone(), chunk.into_one(rows)))
                .collect(),
        ))
    }
}

/// `BoundFlashKept`: where a source has a column of the host's pages too.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Kept {
    /// [`Self::NO_SOURCE`] if none has it.
    pub source: usize,
    pub column: usize,
}

impl Kept {
    pub const NO_SOURCE: usize = usize::MAX;
}

/// `BoundFlashFragmentColumns::view`.
pub type View = unsafe extern "C" fn(*const c_void, usize, *mut arrays::Page, Message) -> i32;

/// The columns of the host's pages that its sources have too.
#[derive(Clone, Copy)]
pub struct KeptColumns<'a> {
    /// One for each column.
    pub columns: &'a [Kept],
    pub view: View,
}

impl KeptColumns<'_> {
    /// The column `host` for an order that has it at `slot`, as `field` declares
    /// it. `None` if no source has it.
    pub fn slot(
        &self,
        host: usize,
        slot: usize,
        field: &HostField,
        sources: &Sources,
    ) -> Result<Option<HostSlot>, Failure> {
        let Kept { source, column } = self.columns[host];
        if source == Kept::NO_SOURCE {
            return Ok(None);
        }
        let source = sources.columns().get(source);
        let source = source.ok_or_else(|| Failure::protocol("a TiFlash column of no source"))?;
        let schema = Arc::new(Schema::new(vec![field.field.clone()]));
        let (view, sql_type) = (self.view, field.sql_type);
        let read = move |chunks: &HostChunks, memory: &HostMemory| {
            let page = Arc::new(describe(view, chunks, column)?);
            let page = arrays::import(page, &schema, memory, &[sql_type]);
            let page = page.map_err(|error| match error {
                NativeError::Memory(MemoryError::Denied) => HostError::Denied,
                error => ArrowError::from(Failure::from(error)).into(),
            })?;
            Ok(materialize(&page, memory)?.column(0).clone())
        };
        Ok(Some(HostSlot {
            slot,
            source: source.clone(),
            read: Arc::new(read),
        }))
    }
}

/// A `column` of `chunks`, which are one.
fn describe(view: View, chunks: &HostChunks, column: usize) -> Result<arrays::Page, HostError> {
    let chunks = handle(chunks)
        .ok_or_else(|| ArrowError::from(Failure::protocol("a TiFlash page without its chunk")))?;
    let mut page = MaybeUninit::uninit();
    outcome(|message| unsafe { view(chunks, column, page.as_mut_ptr(), message) })?;
    Ok(unsafe { page.assume_init() })
}

/// A host that keeps a column of numbers for each of its sources, behind the
/// functions TiFlash gives.
#[cfg(test)]
pub(crate) mod testing {
    use super::*;
    use std::mem::ManuallyDrop;

    pub(crate) type Numbers = Vec<Option<i64>>;

    /// `gather` refuses to copy these.
    pub(crate) const DENIED: i64 = -1;
    pub(crate) const BROKEN: i64 = -2;

    #[derive(Default)]
    pub(crate) struct Host(Arc<()>);

    struct Kept {
        chunks: Vec<Numbers>,
        _held: Arc<()>,
    }

    impl Host {
        /// A source for each entry, `nullable` or not.
        pub(crate) fn sources(&self, nullable: &[bool]) -> Sources {
            let source = |&nullable| Source {
                columns: Box::into_raw(Box::new(self.0.clone())).cast(),
                nullable,
                drop: drop_columns,
                list,
                gather,
                encoded_size,
                encode,
                decode,
            };
            let sources = nullable.iter().map(source);
            sources.map(|source| Arc::new(source) as _).collect()
        }

        /// The host's rows of a block with the column `values` of each source.
        pub(crate) fn page(&self, sources: &Sources, values: Vec<Numbers>) -> HostPage {
            assert_eq!(values.len(), sources.len());
            let rows = values[0].len();
            let chunk = |values| keep(self.0.clone(), vec![values], 8 * rows);
            let chunks = values.into_iter().map(chunk).map(ManuallyDrop::new);
            let chunks: Vec<_> = chunks.collect();
            unsafe { sources.take_page(chunks.as_ptr().cast(), rows) }.unwrap()
        }

        /// How many sources and chunks TiForth holds.
        pub(crate) fn held(&self) -> usize {
            Arc::strong_count(&self.0) - 1
        }
    }

    fn keep(held: Arc<()>, chunks: Vec<Numbers>, bytes: usize) -> Chunks {
        let kept = Kept {
            chunks,
            _held: held,
        };
        Chunks {
            chunks: Box::into_raw(Box::new(kept)).cast_const().cast(),
            bytes,
            release: Some(release),
        }
    }

    unsafe extern "C" fn release(chunks: *const c_void) {
        drop(unsafe { Box::from_raw(chunks.cast_mut().cast::<Kept>()) })
    }

    unsafe extern "C" fn drop_columns(columns: *mut c_void) {
        drop(unsafe { Box::from_raw(columns.cast::<Arc<()>>()) })
    }

    unsafe extern "C" fn list(
        columns: *const c_void,
        parts: *const *const c_void,
        count: usize,
        out: *mut Chunks,
        _: Message,
    ) -> i32 {
        let held = unsafe { &*columns.cast::<Arc<()>>() }.clone();
        let chunks = unsafe { std::slice::from_raw_parts(parts, count) }
            .iter()
            .flat_map(|part| unsafe { &*part.cast::<Kept>() }.chunks.clone())
            .collect();
        unsafe { *out = keep(held, chunks, 1) };
        0
    }

    unsafe extern "C" fn gather(
        columns: *const c_void,
        rows: Rows,
        out: *mut Chunks,
        message: Message,
    ) -> i32 {
        let held = unsafe { &*columns.cast::<Arc<()>>() }.clone();
        let values = unsafe { numbers(&rows) };
        if values.contains(&Some(DENIED)) {
            return 2;
        }
        if values.contains(&Some(BROKEN)) {
            message.run(|| Err::<(), _>(Failure::protocol("a broken block")));
            return 1;
        }
        let bytes = 8 * values.len();
        unsafe { *out = keep(held, vec![values], bytes) };
        0
    }

    /// The column of a source.
    pub(crate) unsafe extern "C" fn view(
        chunks: *const c_void,
        column: usize,
        out: *mut arrays::Page,
        _: Message,
    ) -> i32 {
        let kept = unsafe { &*chunks.cast::<Kept>() };
        assert_eq!((kept.chunks.len(), column), (1, 0));
        unsafe { out.write(arrays::testing::block(&[&kept.chunks[0]])) };
        0
    }

    /// A number and whether it is one.
    const NUMBER: usize = 9;

    unsafe extern "C" fn encoded_size(
        _: *const c_void,
        rows: Rows,
        out: *mut usize,
        _: Message,
    ) -> i32 {
        unsafe { *out = NUMBER * rows.rows };
        0
    }

    unsafe extern "C" fn encode(
        _: *const c_void,
        rows: Rows,
        out: Output,
        message: Message,
    ) -> i32 {
        for value in unsafe { numbers(&rows) } {
            let mut bytes = [0; NUMBER];
            bytes[0] = value.is_some().into();
            bytes[1..].copy_from_slice(&value.unwrap_or(0).to_le_bytes());
            if !unsafe { (out.write)(out.state, bytes.as_ptr(), bytes.len()) } {
                message.run(|| Err::<(), _>(Failure::protocol("no room")));
                return 1;
            }
        }
        0
    }

    unsafe extern "C" fn decode(
        columns: *const c_void,
        rows: usize,
        input: Input,
        out: *mut Chunks,
        message: Message,
    ) -> i32 {
        let held = unsafe { &*columns.cast::<Arc<()>>() }.clone();
        let mut values = Numbers::new();
        for _ in 0..rows {
            let mut bytes = [0; NUMBER];
            if !unsafe { (input.read)(input.state, bytes.as_mut_ptr(), bytes.len()) } {
                message.run(|| Err::<(), _>(Failure::protocol("too few bytes")));
                return 1;
            }
            let number = i64::from_le_bytes(*bytes.last_chunk().unwrap());
            values.push((bytes[0] != 0).then_some(number));
        }
        unsafe { *out = keep(held, vec![values], 8 * rows) };
        0
    }

    /// The numbers of the rows that TiForth names.
    pub(crate) unsafe fn numbers(rows: &Rows) -> Numbers {
        let kept = unsafe { rows.chunks.cast::<Kept>().as_ref() };
        let value = |chunk: u32, row: u32| kept.unwrap().chunks[chunk as usize][row as usize];
        let passed = |row: u32| {
            let bits = rows.kept;
            bits.is_null() || unsafe { *bits.add(row as usize / 8) } >> (row % 8) & 1 == 1
        };
        if rows.row.is_null() {
            return unsafe { std::slice::from_raw_parts(rows.runs, rows.run_count) }
                .iter()
                .flat_map(|run| (0..run.rows).map(move |row| (run, row)))
                .filter(|&(_, row)| passed(row))
                .map(|(run, row)| match run.chunk {
                    Run::NO_CHUNK => None,
                    chunk => value(chunk, run.first + row),
                })
                .collect();
        }
        (0..rows.rows)
            .map(|at| match unsafe { *rows.row.add(at) } {
                tiforth_types::NO_ROW => None,
                row if rows.chunk.is_null() => value(0, row),
                row => value(unsafe { *rows.chunk.add(at) }, row),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::{testing::*, *};

    fn run(chunk: Option<u32>, first: u32, count: u32) -> HostRun {
        HostRun {
            chunk,
            first,
            count,
        }
    }

    fn some(values: &[i64]) -> Numbers {
        values.iter().copied().map(Some).collect()
    }

    /// The numbers of each source as TiFlash reads them.
    fn read(sources: &[HostRows]) -> Vec<Numbers> {
        let page = PageRows::new(sources);
        (0..sources.len())
            .map(|source| unsafe { numbers(&*page.as_ptr().add(source)) })
            .collect()
    }

    #[test]
    fn every_form_of_rows_reaches_the_host() {
        let host = Host::default();
        let sources = host.sources(&[true]);
        let first = host.page(&sources, vec![some(&[10, 11, 12])]);
        let second = host.page(&sources, vec![some(&[20, 21])]);
        let columns = first.sources()[0].columns().clone();
        let parts = [&first, &second].map(|page| page.sources()[0].chunks().clone());
        let list = columns.list(&parts).unwrap();
        assert_eq!((list.rows(), list.bytes()), (&[3, 2][..], 41));

        let of_list = |map| HostRows::new(columns.clone(), list.clone(), map);
        let runs = vec![run(Some(1), 1, 1), run(None, 0, 2), run(Some(0), 0, 2)];
        let rows = [
            first.sources()[0].clone(),
            of_list(RowMap::Runs(runs.into())),
            HostRows::absent(columns.clone(), 2),
            of_list(RowMap::Indexed {
                chunk: Some(vec![1, 9, 0].into()),
                row: vec![0, tiforth_types::NO_ROW, 2].into(),
            }),
            first.sources()[0].slice(1, 1),
            HostRows::new(
                columns.clone(),
                parts[1].clone(),
                RowMap::Indexed {
                    chunk: None,
                    row: vec![1, 0, 1].into(),
                },
            ),
        ];
        let expected = [
            some(&[10, 11, 12]),
            vec![Some(21), None, None, Some(10), Some(11)],
            vec![None, None],
            vec![Some(20), None, Some(12)],
            some(&[11]),
            some(&[21, 20, 21]),
        ];
        assert_eq!(read(&rows), expected);
        for (rows, expected) in rows.iter().zip(expected) {
            let count = expected.len();
            let copied = columns.gather(rows).unwrap();
            assert_eq!(
                (copied.rows(), copied.bytes()),
                (&[count as u32][..], 8 * count)
            );
            assert_eq!(
                read(&[HostRows::whole(columns.clone(), copied)]),
                [expected]
            );
        }
        drop((rows, parts, list, columns, first, second, sources));
        assert_eq!(host.held(), 0);
    }

    #[test]
    fn rows_come_back_from_their_bytes() {
        let host = Host::default();
        let sources = host.sources(&[true]);
        let page = host.page(&sources, vec![vec![Some(5), None, Some(-7), Some(9)]]);
        let columns = page.sources()[0].columns().clone();
        let rows = page.sources()[0].slice(1, 2);
        let mut bytes = Vec::new();
        let mut put = |part: &[u8]| {
            bytes.extend_from_slice(part);
            Ok(())
        };
        columns.encode(&rows, &mut put).unwrap();
        assert_eq!(bytes.len(), columns.encoded_len(&rows).unwrap());
        let chunk = columns.decode(2, &mut bytes.as_slice()).unwrap();
        let restored = HostRows::whole(columns.clone(), chunk);
        assert_eq!(read(&[restored]), [vec![None, Some(-7)]]);

        // The reason is the stream's, not TiFlash's.
        let full = columns.encode(&rows, &mut |_| Err(io::Error::other("the disk is full")));
        assert!(full.unwrap_err().to_string().contains("the disk is full"));
        let short = columns.decode(3, &mut bytes.as_slice()).err().unwrap();
        let HostError::Failed(ArrowError::IoError(_, reason)) = short else {
            panic!("a short read is not a failure of the stream: {short}");
        };
        assert_eq!(reason.kind(), io::ErrorKind::UnexpectedEof);
        drop((rows, page, columns, sources));
        assert_eq!(host.held(), 0);
    }

    #[test]
    fn a_host_says_why_it_gives_no_rows() {
        let host = Host::default();
        let sources = host.sources(&[false]);
        let gather = |value| {
            let page = host.page(&sources, vec![some(&[7, value])]);
            let rows = &page.sources()[0];
            rows.columns().gather(rows).err().unwrap()
        };
        assert!(matches!(gather(DENIED), HostError::Denied));
        let HostError::Failed(ArrowError::ExternalError(error)) = gather(BROKEN) else {
            panic!("a broken block is not a refusal of memory");
        };
        assert_eq!(
            error.downcast::<Failure>().unwrap().to_string(),
            "a broken block"
        );
        drop(sources);
        assert_eq!(host.held(), 0);
    }
}
