//! TiFlash owns admission, backing storage and the service used for final release.
use std::ffi::c_void;
use std::ptr::{self, NonNull};
use std::sync::Arc;
use tiforth_memory::{HostAllocator, HostBlock, HostRelease, MemoryError, RetainedLayout, SiteId};

#[repr(C)]
pub struct FlashMemory {
    account: *mut c_void,
    alloc: unsafe extern "C" fn(*mut c_void, usize, usize, usize, *mut *mut c_void) -> i32,
    room: unsafe extern "C" fn(*mut c_void, usize) -> bool,
    free: unsafe extern "C" fn(*mut c_void, *mut c_void, usize, usize),
    drop: unsafe extern "C" fn(*mut c_void),
}

// SAFETY: this service retains its originating MemoryTracker. Its backing and
// native release callbacks support final release from any thread.
unsafe impl Send for FlashMemory {}
unsafe impl Sync for FlashMemory {}

#[cfg(test)]
impl FlashMemory {
    /// A service that grants every request from the system allocator. The
    /// release callback receives no alignment, so every grant uses `ALIGN`.
    pub(crate) fn system() -> Self {
        Self::system_with_room(true)
    }

    /// [`system`](Self::system) with this answer to each question for room.
    pub(crate) fn system_with_room(room: bool) -> Self {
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
        unsafe extern "C" fn answer<const ROOM: bool>(_: *mut c_void, _: usize) -> bool {
            ROOM
        }
        unsafe extern "C" fn release(_: *mut c_void, ptr: *mut c_void, size: usize, _: usize) {
            unsafe { std::alloc::dealloc(ptr.cast(), layout(size)) }
        }
        unsafe extern "C" fn close(_: *mut c_void) {}
        Self {
            account: ptr::null_mut(),
            alloc: grant,
            room: if room {
                answer::<true>
            } else {
                answer::<false>
            },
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

    /// TiFlash reads its books. By default the block would be allocated and given
    /// back, which other queries could miss in that moment, and the query's peak
    /// would keep it.
    fn has_room(self: Arc<Self>, layout: RetainedLayout, _: SiteId) -> bool {
        // SAFETY: the account lives as long as this service, and the call reads it.
        unsafe { (self.room)(self.account, layout.charge()) }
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
