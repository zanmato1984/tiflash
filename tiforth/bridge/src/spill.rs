//! Runs of spilled pages in TiFlash's temporary files.
//!
//! A page is opaque here: [`service`] encodes and decodes its bytes. Each page is
//! compressed into one frame. A run is a sequence of frames, in pieces that lie
//! anywhere in the shared files, so any number of runs may be written
//! at the same time without a file for each.
//!
//! CPU threads copy pages into and out of admitted buffers. Compression and the
//! disk are the work of a [`job`].
pub(crate) mod files;
pub(crate) mod job;
pub(crate) mod service;

use std::io;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use arrow_schema::ArrowError;
use tiforth_memory::{HostAllocation, HostMemory, HostVec, MemoryError, RetainedLayout, SiteId};
use tiforth_operator::spill::page::{Joined, Pages};

use files::{FRAME_HEADER, FlashSpillExtent, FlashSpillFiles};
use job::{Direction, on_io};

/// A buffered run is written in pieces of about this size.
const STAGE_BYTES: usize = 1 << 20;
/// What a reader may fetch ahead, if its pages are smaller.
const READ_AHEAD_BYTES: usize = 64 << 10;
/// One part of so many of all read-ahead is for what merges use at once.
const AT_ONCE: u64 = 16;

const STAGE: SiteId = SiteId::host(0x5189);
const FRAMES: SiteId = SiteId::host(0x518a);
const PIECES: SiteId = SiteId::host(0x518b);
const FETCHED: SiteId = SiteId::host(0x518c);
const PAGE: SiteId = SiteId::host(0x518d);

/// The spill storage that operators share.
pub(crate) struct Spill {
    files: FlashSpillFiles,
    /// Admits the buffers of writers. A reader brings its own.
    memory: HostMemory,
    runs: AtomicU64,
    /// Sealed runs with pages that no reader has read to the end.
    unread_runs: AtomicU64,
    /// The shares of the runs, as far as readers have them.
    read_ahead_bytes: AtomicU64,
    /// What merges use at once.
    at_once_bytes: AtomicU64,
}

impl Spill {
    pub(crate) fn new(files: FlashSpillFiles, memory: HostMemory) -> Arc<Self> {
        Arc::new(Self {
            files,
            memory,
            runs: AtomicU64::new(0),
            unread_runs: AtomicU64::new(0),
            read_ahead_bytes: AtomicU64::new(0),
            at_once_bytes: AtomicU64::new(0),
        })
    }

    /// Open a run that stores each page before its append ends. Between two
    /// appends it holds no buffer.
    pub(crate) fn open_run(self: &Arc<Self>) -> Writer {
        self.writer(0)
    }

    /// Open a run that stores small pages together. An append ends as soon as
    /// its page is copied, unless it fills the buffer.
    pub(crate) fn open_buffered_run(self: &Arc<Self>) -> Writer {
        self.writer(STAGE_BYTES)
    }

    fn writer(self: &Arc<Self>, stage_bytes: usize) -> Writer {
        Writer {
            stage: HostVec::new(self.memory.clone(), STAGE, 0),
            stage_bytes,
            pieces: Pieces {
                pieces: HostVec::new(self.memory.clone(), PIECES, 0),
                bytes: 0,
                rows: 0,
                spill: self.clone(),
            },
        }
    }

    /// Reserve more than `least` and up to `most` bytes of read-ahead, if all
    /// readers together stay within the limit.
    ///
    /// Each unread run has an equal share of the limit. The number of open
    /// readers would not do: a merge opens its runs one after another and keeps
    /// them open, so the first ones would take what the last ones need.
    ///
    /// A merge that uses `wanted` bytes at once can have more than that share. A
    /// small part of the limit is for this. It is soon free again, as a task reads
    /// for one run at a time. If it is used up, the reader has its share.
    fn read_ahead(self: &Arc<Self>, least: usize, most: usize, wanted: u64) -> Option<ReadAhead> {
        let limit = match self.files.max_read_ahead_bytes {
            0 => u64::MAX,
            limit => limit,
        };
        let at_once = limit / AT_ONCE;
        let shares = limit - at_once;
        let (least, most) = (least as u64, most as u64);
        let runs = self.unread_runs.load(Ordering::Relaxed).max(1);
        let share = most.min(shares / runs);
        self.reserve(true, share.max(least), wanted.min(most), at_once)
            .or_else(|| self.reserve(false, least, share, shares))
    }

    fn reserve(
        self: &Arc<Self>,
        at_once: bool,
        least: u64,
        most: u64,
        limit: u64,
    ) -> Option<ReadAhead> {
        let mut bytes = 0;
        self.reserved(at_once)
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |held| {
                bytes = most.min(limit.saturating_sub(held));
                (bytes > least).then_some(held + bytes)
            })
            .ok()?;
        Some(ReadAhead {
            spill: self.clone(),
            bytes,
            at_once,
        })
    }

    fn reserved(&self, at_once: bool) -> &AtomicU64 {
        match at_once {
            true => &self.at_once_bytes,
            false => &self.read_ahead_bytes,
        }
    }
}

/// A part of the storage's read-ahead.
struct ReadAhead {
    spill: Arc<Spill>,
    bytes: u64,
    /// It is not from the share of the run.
    at_once: bool,
}

impl Drop for ReadAhead {
    fn drop(&mut self) {
        self.spill
            .reserved(self.at_once)
            .fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

fn refused(error: MemoryError) -> ArrowError {
    ArrowError::ExternalError(Box::new(error))
}

fn corrupted() -> ArrowError {
    crate::invalid("a spilled run does not hold the frame at this position")
}

fn buffer(memory: &HostMemory, site: SiteId, bytes: usize) -> Result<HostAllocation, MemoryError> {
    memory.try_allocate(RetainedLayout::new(bytes, 1, 0)?, site)
}

/// The frames of one run, in order.
struct Pieces {
    pieces: HostVec<Piece>,
    bytes: u64,
    rows: u64,
    spill: Arc<Spill>,
}

struct Piece {
    /// The position in the run of the piece's first byte.
    start: u64,
    extent: FlashSpillExtent,
}

impl Drop for Pieces {
    fn drop(&mut self) {
        for piece in &*self.pieces {
            self.spill.files.release_extent(&piece.extent);
        }
    }
}

impl Pieces {
    /// Compress and append the staged pages. Without the memory for all their
    /// frames, this stores as many at a time as fit with the largest one.
    fn store(&mut self, stage: &[u8]) -> Result<(), ArrowError> {
        let (mut all, mut largest) = (0usize, 0);
        for (_, page) in staged_pages(stage) {
            let bound = self.spill.files.frame_bound(page.len())?;
            all = all.saturating_add(bound);
            largest = largest.max(bound);
        }
        let memory = &self.spill.memory;
        let mut frames = match buffer(memory, FRAMES, all) {
            Err(MemoryError::Denied) if largest < all => buffer(memory, FRAMES, largest),
            granted => granted,
        }
        .map_err(refused)?;
        let frames = frames.as_mut_slice();
        let (mut used, mut rows, mut page_bytes) = (0, 0, 0);
        for (page_rows, page) in staged_pages(stage) {
            if frames.len() - used < self.spill.files.frame_bound(page.len())? {
                self.append(&mut frames[..used], rows, page_bytes)?;
                (used, rows, page_bytes) = (0, 0, 0);
            }
            used += self.spill.files.compress(page, &mut frames[used..])?;
            rows += page_rows;
            page_bytes += page.len() as u64;
        }
        self.append(&mut frames[..used], rows, page_bytes)
    }

    fn append(&mut self, frames: &mut [u8], rows: u64, page_bytes: u64) -> Result<(), ArrowError> {
        // Room comes first: a stored extent must not be lost.
        self.pieces.try_reserve(1).map_err(refused)?;
        let extent = self.spill.files.append(frames, rows, page_bytes)?;
        self.pieces
            .try_push(Piece {
                start: self.bytes,
                extent,
            })
            .expect("the piece has room");
        self.bytes += extent.end - extent.begin;
        self.rows += rows;
        Ok(())
    }

    /// The piece that holds this position, the offset in its file, and the bytes
    /// from there to the piece's end.
    fn locate(&self, position: u64) -> Option<(&FlashSpillExtent, u64, usize)> {
        let after = self.pieces.partition_point(|piece| piece.start <= position);
        let piece = &self.pieces[after.checked_sub(1)?];
        let offset = piece.extent.begin + (position - piece.start);
        let left = piece.extent.end.checked_sub(offset)?;
        Some((&piece.extent, offset, usize::try_from(left).ok()?))
    }
}

/// Before each staged page: its rows and its bytes.
const STAGED_HEADER: usize = 16;

fn staged_pages(mut stage: &[u8]) -> impl Iterator<Item = (u64, &[u8])> {
    std::iter::from_fn(move || {
        let (rows, rest) = stage.split_first_chunk()?;
        let (bytes, rest) = rest.split_first_chunk().expect("a staged page has a size");
        let (page, rest) = rest.split_at(u64::from_le_bytes(*bytes) as usize);
        stage = rest;
        Some((u64::from_le_bytes(*rows), page))
    })
}

/// Takes the bytes of one page, in order.
pub(crate) struct PageBytes<'a> {
    stage: &'a mut HostVec<u8>,
    left: usize,
}

impl PageBytes<'_> {
    pub(crate) fn put(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.left = self
            .left
            .checked_sub(bytes.len())
            .ok_or_else(|| io::Error::other("a spilled page is longer than announced"))?;
        self.stage
            .try_extend_from_slice(bytes)
            .map_err(io::Error::other)
    }
}

/// The open end of a run. Dropping it gives its storage back.
pub(crate) struct Writer {
    /// Pages that are not stored yet.
    stage: HostVec<u8>,
    /// A stage of this size is stored.
    stage_bytes: usize,
    pieces: Pieces,
}

impl Writer {
    /// Append one page of exactly `bytes` bytes, which `encode` passes on. A
    /// refused buffer is an error only if no staged page can make room for it.
    pub(crate) async fn append(
        mut self,
        rows: usize,
        bytes: usize,
        encode: impl FnOnce(&mut PageBytes<'_>) -> Result<(), ArrowError>,
    ) -> Result<Self, ArrowError> {
        let staged = bytes
            .checked_add(STAGED_HEADER)
            .ok_or_else(|| refused(MemoryError::InvalidLayout))?;
        if !self.stage.is_empty() && !self.reserve(staged)? {
            self = self.flush().await?;
        }
        self.stage.try_reserve(staged).map_err(refused)?;
        for word in [rows, bytes] {
            self.stage
                .try_extend_from_slice(&(word as u64).to_le_bytes())
                .map_err(refused)?;
        }
        let mut page = PageBytes {
            stage: &mut self.stage,
            left: bytes,
        };
        encode(&mut page)?;
        if page.left != 0 {
            return Err(crate::invalid("a spilled page is shorter than announced"));
        }
        if self.stage.len() >= self.stage_bytes {
            self = self.flush().await?;
        }
        Ok(self)
    }

    /// Make room behind the staged pages. `false` means that they must be stored
    /// first.
    fn reserve(&mut self, bytes: usize) -> Result<bool, ArrowError> {
        if bytes > self.stage_bytes.saturating_sub(self.stage.len()) {
            return Ok(false);
        }
        match self.stage.try_reserve(bytes) {
            Ok(()) => Ok(true),
            Err(MemoryError::Denied) => Ok(false),
            Err(error) => Err(refused(error)),
        }
    }

    async fn flush(mut self) -> Result<Self, ArrowError> {
        on_io(Direction::Writes, move || {
            self.pieces.store(&self.stage)?;
            self.stage.truncate(0);
            if self.stage.capacity() > self.stage_bytes {
                self.stage = HostVec::new(self.pieces.spill.memory.clone(), STAGE, 0);
            }
            Ok(self)
        })
        .await
    }

    /// Store the staged pages and close the run, which may be empty.
    pub(crate) async fn seal(mut self) -> Result<Arc<Run>, ArrowError> {
        if !self.stage.is_empty() {
            self = self.flush().await?;
        }
        let run = self.pieces.spill.runs.fetch_add(1, Ordering::Relaxed);
        let unread = self.pieces.bytes != 0;
        if unread {
            let runs = &self.pieces.spill.unread_runs;
            runs.fetch_add(1, Ordering::Relaxed);
        }
        Ok(Arc::new(Run {
            id: NonZeroU64::new(run + 1).expect("run numbers do not wrap"),
            unread: AtomicBool::new(unread),
            pieces: self.pieces,
        }))
    }
}

/// A sealed run. Its storage is given back with its last reader.
pub(crate) struct Run {
    id: NonZeroU64,
    /// It counts as one of the storage's unread runs.
    unread: AtomicBool,
    pieces: Pieces,
}

impl Drop for Run {
    fn drop(&mut self) {
        self.set_read();
    }
}

impl Run {
    pub(crate) fn id(&self) -> NonZeroU64 {
        self.id
    }

    /// Leave the share of the read-ahead to the other runs.
    fn set_read(&self) {
        if self.unread.swap(false, Ordering::Relaxed) {
            let runs = &self.pieces.spill.unread_runs;
            runs.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Read from `position`, which is 0 or came from [`Reader::position`] of
    /// this run. The memory admits what the reader fetches and restores.
    pub(crate) fn open_reader(
        self: Arc<Self>,
        memory: HostMemory,
        position: u64,
    ) -> Result<Reader, ArrowError> {
        if position > self.pieces.bytes {
            return Err(corrupted());
        }
        Ok(Reader {
            run: self,
            memory,
            position,
            sizes: None,
            fetched: None,
            wanted: 0,
        })
    }
}

/// The sizes of one frame and of its page.
#[derive(Clone, Copy)]
struct Sizes {
    frame: usize,
    page: usize,
}

/// Bytes of the run that begin with the reader's next frame, at `at`.
struct Fetched {
    bytes: HostAllocation,
    at: usize,
    read_ahead: Option<ReadAhead>,
}

/// One position in a sealed run.
pub(crate) struct Reader {
    run: Arc<Run>,
    memory: HostMemory,
    position: u64,
    /// The next frame's sizes, if its header has been read.
    sizes: Option<Sizes>,
    /// Read-ahead. It holds the whole next frame.
    fetched: Option<Fetched>,
    /// The rows that the merge still wants from the next page on, as far as it told.
    wanted: usize,
}

impl Reader {
    /// The run that this reads.
    pub(crate) fn run_id(&self) -> NonZeroU64 {
        self.run.id
    }

    /// The memory that admits what this reader fetches and restores.
    pub(crate) fn memory(&self) -> &HostMemory {
        &self.memory
    }

    /// The position of the next page. Read-ahead does not move it.
    pub(crate) fn position(&self) -> u64 {
        self.position
    }

    /// Restore the next page with `decode`. The end of the run consumes the
    /// reader, and so does an error.
    pub(crate) async fn next<T: Send + 'static>(
        mut self,
        decode: impl FnOnce(&[u8]) -> Result<T, ArrowError> + Send + 'static,
    ) -> Result<Option<(T, Self)>, ArrowError> {
        if self.position == self.run.pieces.bytes {
            self.run.set_read();
            return Ok(None);
        }
        let has_page = self.fetched.is_some();
        let restore = move || {
            let page = self.restore(decode)?;
            Ok(Some((page, self)))
        };
        if has_page {
            restore()
        } else {
            on_io(Direction::Reads, restore).await
        }
    }

    /// Move the next page to `pages` if it is in memory.
    pub(crate) fn join_next(&mut self, pages: &mut Pages) -> Result<Joined, ArrowError> {
        let (Some(fetched), Some(sizes)) = (&self.fetched, self.sizes) else {
            self.wanted = pages.wanted();
            return Ok(Joined::No);
        };
        let files = &self.run.pieces.spill.files;
        let (frame, rest) = fetched.bytes.as_slice()[fetched.at..].split_at(sizes.frame);
        let joined = pages.push(sizes.page, |page| files.decompress(frame, page))?;
        self.wanted = pages.wanted();
        if joined != Joined::Yes {
            if joined == Joined::Part {
                self.keep_share();
            }
            return Ok(joined);
        }
        self.position += sizes.frame as u64;
        self.sizes = match rest.first_chunk() {
            Some(header) => Some(self.frame_sizes(header)?),
            None => None,
        };
        let whole = self.sizes.is_some_and(|next| next.frame <= rest.len());
        if whole {
            self.fetched.as_mut().expect("it had this page").at += sizes.frame;
        } else {
            self.fetched = None;
        }
        if self.wanted == 0 {
            self.keep_share();
        }
        Ok(joined)
    }

    /// The merge has the page that [`next`](Self::next) returned, of so many rows.
    pub(crate) fn took(&mut self, rows: usize) {
        self.wanted = self.wanted.saturating_sub(rows);
        if self.wanted == 0 {
            self.keep_share();
        }
    }

    /// The merge has all that it wanted of this run. What was read for it to use at
    /// once must not wait for the next merge: as much as the share of the run stays,
    /// or if that is not all, the next frame alone.
    fn keep_share(&mut self) {
        let (Some(fetched), Some(sizes)) = (&self.fetched, self.sizes) else {
            return;
        };
        if !fetched.read_ahead.as_ref().is_some_and(|it| it.at_once) {
            return;
        }
        let left = &fetched.bytes.as_slice()[fetched.at..];
        let next = left.len().min(sizes.frame.saturating_add(FRAME_HEADER));
        let keep = |bytes: usize| {
            let read_ahead = self.run.pieces.spill.read_ahead(bytes - 1, bytes, 0)?;
            let mut kept = buffer(&self.memory, FETCHED, bytes).ok()?;
            kept.as_mut_slice().copy_from_slice(&left[..bytes]);
            Some(Fetched {
                bytes: kept,
                at: 0,
                read_ahead: Some(read_ahead),
            })
        };
        self.fetched = keep(left.len()).or_else(|| keep(next));
    }

    /// What the rows that the merge wants take, if all rows of the run take the same,
    /// and the header after them.
    fn wanted_bytes(&self) -> u64 {
        let Pieces { bytes, rows, .. } = self.run.pieces;
        let wanted = self.wanted as u128 * u128::from(bytes) / u128::from(rows.max(1));
        u64::try_from(wanted)
            .unwrap_or(u64::MAX)
            .saturating_add(FRAME_HEADER as u64)
    }

    fn restore<T>(
        &mut self,
        decode: impl FnOnce(&[u8]) -> Result<T, ArrowError>,
    ) -> Result<T, ArrowError> {
        let files = &self.run.pieces.spill.files;
        let (mut fetched, sizes) = match (self.fetched.take(), self.sizes) {
            (Some(fetched), Some(sizes)) => (fetched, sizes),
            _ => self.fetch()?,
        };
        let (frame, rest) = fetched.bytes.as_slice()[fetched.at..].split_at(sizes.frame);
        let mut page = buffer(&self.memory, PAGE, sizes.page).map_err(refused)?;
        files.decompress(frame, page.as_mut_slice())?;

        self.position += sizes.frame as u64;
        self.sizes = match rest.first_chunk() {
            Some(header) => Some(self.frame_sizes(header)?),
            None => None,
        };
        if self.sizes.is_some_and(|next| next.frame <= rest.len()) {
            fetched.at += sizes.frame;
            self.fetched = Some(fetched);
        } else {
            drop(fetched);
        }
        decode(page.as_slice())
    }

    /// Read the next frame, the header of the frame after it, and as much
    /// read-ahead as the storage and the reader's memory allow.
    fn fetch(&self) -> Result<(Fetched, Sizes), ArrowError> {
        let files = &self.run.pieces.spill.files;
        let piece = (self.run.pieces.locate(self.position)).ok_or_else(corrupted)?;
        let (extent, offset, left) = piece;
        if left < FRAME_HEADER {
            return Err(corrupted());
        }
        // Without the sizes of the frame, the read-ahead that tells them has all of it
        // most often.
        let mut start = None;
        let sizes = match self.sizes {
            Some(sizes) => sizes,
            None => {
                start = self.fetch_ahead(piece, FRAME_HEADER)?;
                let mut header = [0; FRAME_HEADER];
                match &start {
                    Some(start) => {
                        header.copy_from_slice(&start.bytes.as_slice()[..FRAME_HEADER]);
                    }
                    None => files.read(extent, offset, &mut header)?,
                }
                self.frame_sizes(&header)?
            }
        };
        let least = left.min(sizes.frame.saturating_add(FRAME_HEADER));
        if self.sizes.is_some() {
            start = self.fetch_ahead(piece, least)?;
        }
        if let Some(fetched) = start.take_if(|it| it.bytes.as_slice().len() >= sizes.frame) {
            return Ok((fetched, sizes));
        }
        // Only the rest of the frame, if there is memory for both at once.
        let mut bytes = buffer(&self.memory, FETCHED, least);
        if start.is_some() && matches!(bytes, Err(MemoryError::Denied)) {
            start = None;
            bytes = buffer(&self.memory, FETCHED, least);
        }
        let mut bytes = bytes.map_err(refused)?;
        let start = start.as_ref().map_or(&[][..], |it| it.bytes.as_slice());
        let (first, rest) = bytes.as_mut_slice().split_at_mut(start.len());
        first.copy_from_slice(start);
        files.read(extent, offset + start.len() as u64, rest)?;
        let fetched = Fetched {
            bytes,
            at: 0,
            read_ahead: None,
        };
        Ok((fetched, sizes))
    }

    /// Read more than `least` bytes of this piece, if it has them and the storage and
    /// the reader's memory allow that.
    fn fetch_ahead(
        &self,
        (extent, offset, left): (&FlashSpillExtent, u64, usize),
        least: usize,
    ) -> Result<Option<Fetched>, ArrowError> {
        let spill = &self.run.pieces.spill;
        let most = left.min(READ_AHEAD_BYTES);
        let Some(read_ahead) = spill.read_ahead(least, most, self.wanted_bytes()) else {
            return Ok(None);
        };
        let mut bytes = match buffer(&self.memory, FETCHED, read_ahead.bytes as usize) {
            Ok(bytes) => bytes,
            Err(MemoryError::Denied) => return Ok(None),
            Err(error) => return Err(refused(error)),
        };
        spill.files.read(extent, offset, bytes.as_mut_slice())?;
        Ok(Some(Fetched {
            bytes,
            at: 0,
            read_ahead: Some(read_ahead),
        }))
    }

    /// The sizes of the frame at the reader's position. Frames never leave their
    /// piece.
    fn frame_sizes(&self, header: &[u8; FRAME_HEADER]) -> Result<Sizes, ArrowError> {
        let (frame, page) = self.run.pieces.spill.files.frame_sizes(header)?;
        self.run
            .pieces
            .locate(self.position)
            .filter(|&(_, _, left)| (FRAME_HEADER..=left).contains(&frame))
            .map(|_| Sizes { frame, page })
            .ok_or_else(corrupted)
    }
}

#[cfg(test)]
mod tests;
