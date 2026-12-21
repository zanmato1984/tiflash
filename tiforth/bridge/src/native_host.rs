//! Retain the native allocator's originating service until its last Arrow grant drops.

use std::ffi::c_void;
use std::ptr::{self, NonNull};
use std::sync::Arc;

use tiforth_memory::{HostAllocator, HostBlock, HostRelease, MemoryError, RetainedLayout, SiteId};

const OK: i32 = 0;
const DENIED: i32 = 1;

#[repr(C)]
pub struct FlashCountHost {
    pub(crate) origin: *mut c_void,
    allocate:
        unsafe extern "C" fn(*mut c_void, usize, usize, usize, u16, u16, *mut *mut c_void) -> i32,
    release: unsafe extern "C" fn(*mut c_void, *mut c_void, usize, usize, u16, u16),
    release_origin: unsafe extern "C" fn(*mut c_void),
}

// The originating allocator and its matching release service are thread-safe.
// A HostBlock holds its own Arc, including after the query has been destroyed.
unsafe impl Send for FlashCountHost {}
unsafe impl Sync for FlashCountHost {}

#[cfg(test)]
impl FlashCountHost {
    /// A host for entry points that fail before allocating: it refuses every
    /// grant and owns no origin.
    pub(crate) fn refusing() -> Self {
        unsafe extern "C" fn refuse(
            _: *mut c_void,
            _: usize,
            _: usize,
            _: usize,
            _: u16,
            _: u16,
            _: *mut *mut c_void,
        ) -> i32 {
            DENIED
        }
        unsafe extern "C" fn release(
            _: *mut c_void,
            _: *mut c_void,
            _: usize,
            _: usize,
            _: u16,
            _: u16,
        ) {
        }
        unsafe extern "C" fn release_origin(_: *mut c_void) {}
        Self {
            origin: ptr::null_mut(),
            allocate: refuse,
            release,
            release_origin,
        }
    }
}

impl Drop for FlashCountHost {
    fn drop(&mut self) {
        // SAFETY: the last owning Rust reference releases the C++ service.
        unsafe { (self.release_origin)(self.origin) }
    }
}

impl HostAllocator for FlashCountHost {
    fn allocate(
        self: Arc<Self>,
        layout: RetainedLayout,
        site: SiteId,
    ) -> Result<HostBlock, MemoryError> {
        let physical = layout.layout();
        let mut raw = ptr::null_mut();
        // SAFETY: origin lives for the call, and raw is a writable output slot.
        let status = unsafe {
            (self.allocate)(
                self.origin,
                physical.size(),
                physical.align(),
                layout.charge(),
                site.version(),
                site.site(),
                &mut raw,
            )
        };
        match status {
            DENIED => return Err(MemoryError::Denied),
            OK => {}
            _ => return Err(MemoryError::AllocationFailure),
        }
        let pointer = NonNull::new(raw.cast::<u8>()).ok_or(MemoryError::AllocationFailure)?;
        if !pointer.as_ptr().addr().is_multiple_of(physical.align()) {
            // SAFETY: hand the unusable grant back unchanged to the same service.
            unsafe { HostRelease::release(&*self, pointer, layout, site) };
            return Err(MemoryError::InvalidLayout);
        }
        // SAFETY: status OK transfers exclusive storage of the requested size.
        // The host's Arc and captured allocation details outlive every slice.
        Ok(unsafe { HostBlock::from_raw_parts(pointer, layout, site, self) })
    }
}

impl HostRelease for FlashCountHost {
    unsafe fn release(&self, pointer: NonNull<u8>, layout: RetainedLayout, site: SiteId) {
        // SAFETY: HostBlock returns its original pointer, layout and site exactly once.
        unsafe {
            (self.release)(
                self.origin,
                pointer.as_ptr().cast(),
                layout.layout().size(),
                layout.charge(),
                site.version(),
                site.site(),
            )
        }
    }
}
