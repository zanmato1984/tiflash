//! TiFlash owns admission, backing storage and the service used for final release.
use std::ffi::c_void;
use std::ptr::{self, NonNull};
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use tiforth_memory::{HostAllocator, HostBlock, HostRelease, MemoryError, RetainedLayout, SiteId};

#[repr(C)]
pub struct FlashMemory {
    account: *mut c_void,
    alloc: unsafe extern "C" fn(*mut c_void, usize, usize, usize, *mut *mut c_void) -> i32,
    free: unsafe extern "C" fn(*mut c_void, *mut c_void, usize, usize),
    drop: unsafe extern "C" fn(*mut c_void),
}

// SAFETY: this service retains its originating MemoryTracker. Its backing and
// native release callbacks support final release from any thread.
unsafe impl Send for FlashMemory {}
unsafe impl Sync for FlashMemory {}

#[cfg(test)]
impl FlashMemory {
    /// A service for entry points that fail before allocating: it refuses every
    /// grant and owns no account.
    pub(crate) fn refusing() -> Self {
        unsafe extern "C" fn refuse(
            _: *mut c_void,
            _: usize,
            _: usize,
            _: usize,
            _: *mut *mut c_void,
        ) -> i32 {
            1
        }
        unsafe extern "C" fn release(_: *mut c_void, _: *mut c_void, _: usize, _: usize) {}
        unsafe extern "C" fn close(_: *mut c_void) {}
        Self {
            account: ptr::null_mut(),
            alloc: refuse,
            free: release,
            drop: close,
        }
    }
}

#[cfg(test)]
impl FlashMemory {
    /// As [`Self::system`]. `live` counts the bytes that TiForth holds.
    pub(crate) fn metered(live: &Arc<AtomicUsize>) -> Self {
        unsafe extern "C" fn grant(
            account: *mut c_void,
            size: usize,
            align: usize,
            charge: usize,
            out: *mut *mut c_void,
        ) -> i32 {
            let live = unsafe { &*account.cast::<AtomicUsize>() };
            live.fetch_add(charge, Ordering::Relaxed);
            unsafe { (FlashMemory::system().alloc)(account, size, align, charge, out) }
        }
        unsafe extern "C" fn release(
            account: *mut c_void,
            ptr: *mut c_void,
            size: usize,
            charge: usize,
        ) {
            let live = unsafe { &*account.cast::<AtomicUsize>() };
            live.fetch_sub(charge, Ordering::Relaxed);
            unsafe { (FlashMemory::system().free)(account, ptr, size, charge) }
        }
        unsafe extern "C" fn close(account: *mut c_void) {
            drop(unsafe { Arc::from_raw(account.cast_const().cast::<AtomicUsize>()) })
        }
        Self {
            account: Arc::into_raw(live.clone()).cast_mut().cast(),
            alloc: grant,
            free: release,
            drop: close,
        }
    }

    /// A service that grants every request from the system allocator. The
    /// release callback receives no alignment, so every grant uses `ALIGN`.
    pub(crate) fn system() -> Self {
        const ALIGN: usize = 64;
        fn layout(size: usize) -> std::alloc::Layout {
            std::alloc::Layout::from_size_align(size.max(1), ALIGN).unwrap()
        }
        unsafe extern "C" fn grant(
            _: *mut c_void,
            size: usize,
            align: usize,
            _: usize,
            out: *mut *mut c_void,
        ) -> i32 {
            if align > ALIGN {
                return 2;
            }
            let ptr = unsafe { std::alloc::alloc(layout(size)) };
            unsafe { *out = ptr.cast() };
            i32::from(ptr.is_null()) * 2
        }
        unsafe extern "C" fn release(_: *mut c_void, ptr: *mut c_void, size: usize, _: usize) {
            unsafe { std::alloc::dealloc(ptr.cast(), layout(size)) }
        }
        unsafe extern "C" fn close(_: *mut c_void) {}
        Self {
            account: ptr::null_mut(),
            alloc: grant,
            free: release,
            drop: close,
        }
    }
}

impl Drop for FlashMemory {
    fn drop(&mut self) {
        unsafe { (self.drop)(self.account) }
    }
}

impl HostAllocator for FlashMemory {
    fn allocate(
        self: Arc<Self>,
        layout: RetainedLayout,
        site: SiteId,
    ) -> Result<HostBlock, MemoryError> {
        let physical = layout.layout();
        let mut ptr = ptr::null_mut();
        match unsafe {
            (self.alloc)(
                self.account,
                physical.size(),
                physical.align(),
                layout.charge(),
                &mut ptr,
            )
        } {
            0 => {}
            1 => return Err(MemoryError::Denied),
            _ => return Err(MemoryError::AllocationFailure),
        }
        let ptr = NonNull::new(ptr.cast::<u8>()).ok_or(MemoryError::AllocationFailure)?;
        if !ptr.as_ptr().addr().is_multiple_of(physical.align()) {
            unsafe { self.release(ptr, layout, site) };
            return Err(MemoryError::InvalidLayout);
        }
        // SAFETY: the matching native callback granted this exact layout. Arrow
        // retains this account until every reference to the allocation is gone.
        Ok(unsafe { HostBlock::from_raw_parts(ptr, layout, site, self) })
    }
}

impl HostRelease for FlashMemory {
    unsafe fn release(&self, ptr: NonNull<u8>, layout: RetainedLayout, _: SiteId) {
        unsafe {
            (self.free)(
                self.account,
                ptr.as_ptr().cast(),
                layout.layout().size(),
                layout.charge(),
            )
        }
    }
}
