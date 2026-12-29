//! Temporary files that spilling operators share. The C++ side is
//! `native/tiflash-spill/SpillBridge.h`.
use std::ffi::c_void;
use std::io;

use arrow_schema::ArrowError;

/// The first bytes of a frame, which tell its size and the size of its page.
pub(super) const FRAME_HEADER: usize = 25;

/// A piece of one file that holds whole frames.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct FlashSpillExtent {
    pub(super) file: *mut c_void,
    pub(super) begin: u64,
    pub(super) end: u64,
}

// SAFETY: `file` is a token that only the thread-safe callbacks below read.
unsafe impl Send for FlashSpillExtent {}
unsafe impl Sync for FlashSpillExtent {}

#[repr(C)]
pub struct FlashSpillFiles {
    files: *mut c_void,
    /// How much read-ahead all readers together may keep. 0 sets no limit.
    pub(super) max_read_ahead_bytes: u64,
    frame_bound: unsafe extern "C" fn(*mut c_void, usize, *mut usize) -> i32,
    compress: unsafe extern "C" fn(*mut c_void, *const u8, usize, *mut u8, *mut usize) -> i32,
    frame_sizes: unsafe extern "C" fn(*mut c_void, *const u8, *mut usize, *mut usize) -> i32,
    decompress: unsafe extern "C" fn(*mut c_void, *const u8, usize, *mut u8, usize) -> i32,
    append:
        unsafe extern "C" fn(*mut c_void, *mut u8, usize, u64, u64, *mut FlashSpillExtent) -> i32,
    read: unsafe extern "C" fn(*mut c_void, *mut c_void, u64, *mut u8, usize) -> i32,
    release_extent: unsafe extern "C" fn(*mut c_void, *mut c_void),
    release: unsafe extern "C" fn(*mut c_void),
}

// SAFETY: the C++ service guards its state with a mutex, and any thread may
// call it and release it.
unsafe impl Send for FlashSpillFiles {}
unsafe impl Sync for FlashSpillFiles {}

impl Drop for FlashSpillFiles {
    fn drop(&mut self) {
        // SAFETY: the last owner releases the C++ service once.
        unsafe { (self.release)(self.files) }
    }
}

// The C++ side keeps the exception, and the query reports that one.
fn done(status: i32) -> Result<(), ArrowError> {
    if status == 0 {
        return Ok(());
    }
    Err(ArrowError::IoError(
        "TiFlash failed to spill".into(),
        io::Error::other("the native exception has the reason"),
    ))
}

impl FlashSpillFiles {
    /// The largest frame that a page of this size can need.
    pub(super) fn frame_bound(&self, page_bytes: usize) -> Result<usize, ArrowError> {
        let mut bound = 0;
        // SAFETY: the service is alive, and `bound` is writable.
        done(unsafe { (self.frame_bound)(self.files, page_bytes, &mut bound) })?;
        Ok(bound)
    }

    /// Compress one nonempty page. `frame` must have room for its bound.
    /// Returns the frame's size.
    pub(super) fn compress(&self, page: &[u8], frame: &mut [u8]) -> Result<usize, ArrowError> {
        if self.frame_bound(page.len())? > frame.len() {
            return Err(crate::invalid("no room for the frame of a spilled page"));
        }
        let mut bytes = 0;
        // SAFETY: `page` is readable, and `frame` has room for the largest
        // frame of this page.
        done(unsafe {
            (self.compress)(
                self.files,
                page.as_ptr(),
                page.len(),
                frame.as_mut_ptr(),
                &mut bytes,
            )
        })?;
        Ok(bytes)
    }

    /// The bytes of a frame and of its page.
    pub(super) fn frame_sizes(
        &self,
        header: &[u8; FRAME_HEADER],
    ) -> Result<(usize, usize), ArrowError> {
        let (mut frame, mut page) = (0, 0);
        // SAFETY: the callback reads the header only.
        done(unsafe { (self.frame_sizes)(self.files, header.as_ptr(), &mut frame, &mut page) })?;
        Ok((frame, page))
    }

    /// Check one frame and restore its page. `page` has the size that
    /// [`frame_sizes`](Self::frame_sizes) gave.
    pub(super) fn decompress(&self, frame: &[u8], page: &mut [u8]) -> Result<(), ArrowError> {
        // SAFETY: both slices are valid for their lengths. The checksum covers
        // the frame, sizes included, before anything is written.
        done(unsafe {
            (self.decompress)(
                self.files,
                frame.as_ptr(),
                frame.len(),
                page.as_mut_ptr(),
                page.len(),
            )
        })
    }

    /// Store whole frames in one piece. Encryption overwrites the buffer.
    /// Waits for the disk.
    pub(super) fn append(
        &self,
        frames: &mut [u8],
        rows: u64,
        page_bytes: u64,
    ) -> Result<FlashSpillExtent, ArrowError> {
        let mut extent = FlashSpillExtent {
            file: std::ptr::null_mut(),
            begin: 0,
            end: 0,
        };
        // SAFETY: `frames` is exclusively borrowed, and `extent` is writable.
        done(unsafe {
            (self.append)(
                self.files,
                frames.as_mut_ptr(),
                frames.len(),
                rows,
                page_bytes,
                &mut extent,
            )
        })?;
        Ok(extent)
    }

    /// Read from the file of a stored extent. Waits for the disk.
    pub(super) fn read(
        &self,
        extent: &FlashSpillExtent,
        offset: u64,
        out: &mut [u8],
    ) -> Result<(), ArrowError> {
        // SAFETY: the caller holds the extent, so its file is alive.
        done(unsafe { (self.read)(self.files, extent.file, offset, out.as_mut_ptr(), out.len()) })
    }

    /// Give a stored extent back, once. The file goes with its last extent.
    /// Never waits for the disk.
    pub(super) fn release_extent(&self, extent: &FlashSpillExtent) {
        // SAFETY: the owner of the extent gives it back once.
        unsafe { (self.release_extent)(self.files, extent.file) }
    }
}

/// Files in memory. A frame is its page behind a header, without compression.
#[cfg(test)]
pub(crate) mod mock {
    use std::ptr;
    use std::slice;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use super::*;

    #[derive(Default)]
    struct File {
        bytes: Vec<u8>,
        extents: usize,
    }

    #[derive(Default)]
    pub(crate) struct Disk {
        /// Appends take turns, so the pieces of a run lie in both files.
        files: Mutex<[File; 2]>,
        pub(crate) appends: AtomicUsize,
        pub(crate) reads: AtomicUsize,
        pub(crate) read_bytes: AtomicUsize,
        /// Appends that succeed before all later ones fail.
        append_limit: Option<usize>,
    }

    impl Disk {
        pub(crate) fn failing_after(appends: usize) -> Self {
            Self {
                append_limit: Some(appends),
                ..Self::default()
            }
        }

        pub(crate) fn files(self: &Arc<Self>, max_read_ahead_bytes: u64) -> FlashSpillFiles {
            FlashSpillFiles {
                files: Arc::into_raw(self.clone()).cast_mut().cast(),
                max_read_ahead_bytes,
                frame_bound,
                compress,
                frame_sizes,
                decompress,
                append,
                read,
                release_extent,
                release,
            }
        }

        pub(crate) fn extents(&self) -> usize {
            self.files.lock().unwrap().iter().map(|f| f.extents).sum()
        }

        /// The bytes of every append, also of those given back.
        pub(crate) fn stored_bytes(&self) -> usize {
            let files = self.files.lock().unwrap();
            files.iter().map(|file| file.bytes.len()).sum()
        }

        /// Flip one bit of every stored byte.
        pub(crate) fn damage(&self) {
            for file in &mut *self.files.lock().unwrap() {
                file.bytes.iter_mut().for_each(|byte| *byte ^= 1);
            }
        }
    }

    const SLACK: usize = 7;

    fn checksum(bytes: &[u8]) -> [u8; 16] {
        bytes
            .iter()
            .fold(7u128, |sum, &b| sum.wrapping_mul(31).wrapping_add(b.into()))
            .to_le_bytes()
    }

    unsafe fn disk<'a>(files: *mut c_void) -> &'a Disk {
        unsafe { &*files.cast::<Disk>() }
    }

    fn index(file: *mut c_void) -> usize {
        file.addr() - 1
    }

    unsafe extern "C" fn frame_bound(_: *mut c_void, page: usize, out: *mut usize) -> i32 {
        unsafe { *out = page + FRAME_HEADER + SLACK };
        0
    }

    unsafe extern "C" fn compress(
        _: *mut c_void,
        page: *const u8,
        bytes: usize,
        frame: *mut u8,
        out: *mut usize,
    ) -> i32 {
        let page = unsafe { slice::from_raw_parts(page, bytes) };
        let frame = unsafe { slice::from_raw_parts_mut(frame, FRAME_HEADER + bytes) };
        frame[17..21].copy_from_slice(&((bytes + 9) as u32).to_le_bytes());
        frame[21..25].copy_from_slice(&(bytes as u32).to_le_bytes());
        frame[16] = 0x82;
        frame[25..].copy_from_slice(page);
        let sum = checksum(&frame[16..]);
        frame[..16].copy_from_slice(&sum);
        unsafe { *out = frame.len() };
        0
    }

    unsafe extern "C" fn frame_sizes(
        _: *mut c_void,
        header: *const u8,
        frame: *mut usize,
        page: *mut usize,
    ) -> i32 {
        let header = unsafe { slice::from_raw_parts(header, FRAME_HEADER) };
        let word = |at: usize| u32::from_le_bytes(header[at..at + 4].try_into().unwrap()) as usize;
        unsafe {
            *frame = 16 + word(17);
            *page = word(21);
        }
        0
    }

    unsafe extern "C" fn decompress(
        _: *mut c_void,
        frame: *const u8,
        frame_bytes: usize,
        page: *mut u8,
        page_bytes: usize,
    ) -> i32 {
        let frame = unsafe { slice::from_raw_parts(frame, frame_bytes) };
        if frame[..16] != checksum(&frame[16..]) {
            return 1;
        }
        let page = unsafe { slice::from_raw_parts_mut(page, page_bytes) };
        page.copy_from_slice(&frame[FRAME_HEADER..]);
        0
    }

    unsafe extern "C" fn append(
        files: *mut c_void,
        frames: *mut u8,
        bytes: usize,
        _: u64,
        _: u64,
        out: *mut FlashSpillExtent,
    ) -> i32 {
        let disk = unsafe { disk(files) };
        let append = disk.appends.fetch_add(1, Ordering::SeqCst);
        if disk.append_limit.is_some_and(|limit| append >= limit) {
            return 1;
        }
        let frames = unsafe { slice::from_raw_parts_mut(frames, bytes) };
        let mut files = disk.files.lock().unwrap();
        let file = &mut files[append % 2];
        let begin = file.bytes.len() as u64;
        file.bytes.extend_from_slice(frames);
        file.extents += 1;
        // Encryption leaves nothing readable in the caller's buffer.
        frames.fill(0xee);
        unsafe {
            *out = FlashSpillExtent {
                file: ptr::without_provenance_mut(append % 2 + 1),
                begin,
                end: file.bytes.len() as u64,
            };
        }
        0
    }

    unsafe extern "C" fn read(
        files: *mut c_void,
        file: *mut c_void,
        offset: u64,
        out: *mut u8,
        bytes: usize,
    ) -> i32 {
        let disk = unsafe { disk(files) };
        disk.reads.fetch_add(1, Ordering::SeqCst);
        disk.read_bytes.fetch_add(bytes, Ordering::SeqCst);
        let files = disk.files.lock().unwrap();
        let file = &files[index(file)];
        assert!(file.extents > 0, "read from a deleted file");
        let start = offset as usize;
        let Some(stored) = file.bytes.get(start..start + bytes) else {
            return 1;
        };
        unsafe { slice::from_raw_parts_mut(out, bytes) }.copy_from_slice(stored);
        0
    }

    unsafe extern "C" fn release_extent(files: *mut c_void, file: *mut c_void) {
        let disk = unsafe { disk(files) };
        let file = &mut disk.files.lock().unwrap()[index(file)];
        file.extents = file.extents.checked_sub(1).expect("released twice");
    }

    unsafe extern "C" fn release(files: *mut c_void) {
        drop(unsafe { Arc::from_raw(files.cast_const().cast::<Disk>()) });
    }
}
