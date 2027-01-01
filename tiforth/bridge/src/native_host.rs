//! Retain the native allocator's originating service until its last Arrow grant drops.

use std::ffi::c_void;
use std::ptr::{self, NonNull};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tiforth_memory::{HostAllocator, HostBlock, HostRelease, MemoryError, RetainedLayout, SiteId};
use tiforth_operator::hash_agg::OnFilled;

const OK: i32 = 0;
const DENIED: i32 = 1;

#[repr(C)]
pub struct FlashCountHost {
    pub(crate) origin: *mut c_void,
    allocate:
        unsafe extern "C" fn(*mut c_void, usize, usize, usize, u16, u16, *mut *mut c_void) -> i32,
    room: unsafe extern "C" fn(*mut c_void, usize) -> bool,
    release: unsafe extern "C" fn(*mut c_void, *mut c_void, usize, usize, u16, u16),
    pub(crate) filled: unsafe extern "C" fn(*mut c_void, usize, usize),
    release_origin: unsafe extern "C" fn(*mut c_void),
}

// The originating allocator and its matching release service are thread-safe.
// A HostBlock holds its own Arc, including after the query has been destroyed.
unsafe impl Send for FlashCountHost {}
unsafe impl Sync for FlashCountHost {}

#[cfg(test)]
unsafe extern "C" fn ignore(_: *mut c_void, _: usize, _: usize) {}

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
        unsafe extern "C" fn room(_: *mut c_void, _: usize) -> bool {
            false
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
            room,
            release,
            filled: ignore,
            release_origin,
        }
    }
}

#[cfg(test)]
impl FlashCountHost {
    /// A host that grants every request from the system allocator, for
    /// entry points that allocate while binding.
    pub(crate) fn granting() -> Self {
        Self::granting_up_to(ptr::null())
    }

    /// The same as long as `left`, which lives as long as the host, is not zero.
    /// Every grant takes one.
    pub(crate) fn granting_up_to(left: *const AtomicUsize) -> Self {
        // Release does not carry the alignment, so every grant uses one.
        fn layout(size: usize) -> std::alloc::Layout {
            std::alloc::Layout::from_size_align(size.max(1), 64).unwrap()
        }
        unsafe extern "C" fn grant(
            left: *mut c_void,
            size: usize,
            align: usize,
            _: usize,
            _: u16,
            _: u16,
            out: *mut *mut c_void,
        ) -> i32 {
            assert!(align <= 64);
            // SAFETY: the origin is `left` of the host.
            if let Some(left) = unsafe { left.cast::<AtomicUsize>().as_ref() }
                && (left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                }))
                .is_err()
            {
                return DENIED;
            }
            // SAFETY: the layout has a nonzero size.
            let raw = unsafe { std::alloc::alloc(layout(size)) };
            if raw.is_null() {
                return 2;
            }
            unsafe { out.write(raw.cast()) };
            OK
        }
        unsafe extern "C" fn room(left: *mut c_void, _: usize) -> bool {
            // SAFETY: as in `grant`.
            let left = unsafe { left.cast::<AtomicUsize>().as_ref() };
            left.is_none_or(|left| left.load(Ordering::SeqCst) > 0)
        }
        unsafe extern "C" fn release(
            _: *mut c_void,
            pointer: *mut c_void,
            size: usize,
            _: usize,
            _: u16,
            _: u16,
        ) {
            // SAFETY: `grant` allocated this pointer with the same layout.
            unsafe { std::alloc::dealloc(pointer.cast(), layout(size)) }
        }
        unsafe extern "C" fn release_origin(_: *mut c_void) {}
        Self {
            origin: left.cast_mut().cast(),
            allocate: grant,
            room,
            release,
            filled: ignore,
            release_origin,
        }
    }
}

/// What a host has granted: the bytes in use, and the most there were. It refuses
/// what would take more than `limit` bytes, if not 0.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Granted {
    pub limit: usize,
    pub live: AtomicUsize,
    pub most: AtomicUsize,
}

#[cfg(test)]
impl FlashCountHost {
    /// [`granting`](Self::granting), counted in `granted`, which lives as long as
    /// the host and its grants.
    pub(crate) fn counting(granted: &Granted) -> Self {
        unsafe extern "C" fn grant(
            granted: *mut c_void,
            size: usize,
            align: usize,
            _: usize,
            _: u16,
            _: u16,
            out: *mut *mut c_void,
        ) -> i32 {
            // SAFETY: the origin is `granted` of the host.
            let granted = unsafe { &*granted.cast::<Granted>() };
            let layout = std::alloc::Layout::from_size_align(size.max(1), 64).unwrap();
            assert!(align <= 64);
            let live = granted.live.fetch_add(size, Ordering::SeqCst) + size;
            if granted.limit != 0 && live > granted.limit {
                granted.live.fetch_sub(size, Ordering::SeqCst);
                return DENIED;
            }
            granted.most.fetch_max(live, Ordering::SeqCst);
            // SAFETY: the layout has a nonzero size, and `out` is an output slot.
            unsafe { out.write(std::alloc::alloc(layout).cast()) };
            OK
        }
        unsafe extern "C" fn room(granted: *mut c_void, charge: usize) -> bool {
            // SAFETY: as in `grant`.
            let granted = unsafe { &*granted.cast::<Granted>() };
            granted.limit == 0 || granted.live.load(Ordering::SeqCst) + charge <= granted.limit
        }
        unsafe extern "C" fn release(
            granted: *mut c_void,
            pointer: *mut c_void,
            size: usize,
            _: usize,
            _: u16,
            _: u16,
        ) {
            // SAFETY: as in `grant`, which allocated the pointer with this layout.
            unsafe {
                let layout = std::alloc::Layout::from_size_align(size.max(1), 64).unwrap();
                (*granted.cast::<Granted>())
                    .live
                    .fetch_sub(size, Ordering::SeqCst);
                std::alloc::dealloc(pointer.cast(), layout);
            }
        }
        unsafe extern "C" fn release_origin(_: *mut c_void) {}
        Self {
            origin: ptr::from_ref(granted).cast_mut().cast(),
            allocate: grant,
            room,
            release,
            filled: ignore,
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

impl FlashCountHost {
    /// Hand the size of every hash table of an aggregate to the host.
    pub(crate) fn on_filled(self: &Arc<Self>) -> OnFilled {
        let host = self.clone();
        // SAFETY: the origin lives as long as the host, which takes calls from any
        // thread.
        Arc::new(move |table| unsafe { (host.filled)(host.origin, table.groups, table.bytes) })
    }

    fn grant(&self, layout: RetainedLayout, site: SiteId) -> Result<NonNull<u8>, MemoryError> {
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
            unsafe { HostRelease::release(self, pointer, layout, site) };
            return Err(MemoryError::InvalidLayout);
        }
        Ok(pointer)
    }
}

impl HostAllocator for FlashCountHost {
    fn allocate(
        self: Arc<Self>,
        layout: RetainedLayout,
        site: SiteId,
    ) -> Result<HostBlock, MemoryError> {
        let pointer = self.grant(layout, site)?;
        // SAFETY: `grant` transfers exclusive storage of the requested size.
        // The host's Arc and captured allocation details outlive every slice.
        Ok(unsafe { HostBlock::from_raw_parts(pointer, layout, site, self) })
    }

    /// TiFlash reads its books. A request made for a moment would take the memory from
    /// others and stay in the query's peak.
    fn has_room(self: Arc<Self>, layout: RetainedLayout, _: SiteId) -> bool {
        // SAFETY: the origin lives as long as the host, and the call only reads it.
        unsafe { (self.room)(self.origin, layout.charge()) }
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

/// The memory of a host as one lane takes it, which counts what the lane holds.
pub(crate) struct LaneMemory {
    host: Arc<FlashCountHost>,
    held: AtomicUsize,
    /// What the old and the new tables may take together while the groups of
    /// the lane move. It writes them out before they take more.
    most: usize,
}

impl LaneMemory {
    pub(crate) fn new(host: Arc<FlashCountHost>, most: usize) -> Self {
        Self {
            host,
            held: AtomicUsize::new(0),
            most,
        }
    }

    pub(crate) fn held(&self) -> usize {
        self.held.load(Ordering::Relaxed)
    }
}

impl HostAllocator for LaneMemory {
    fn allocate(
        self: Arc<Self>,
        layout: RetainedLayout,
        site: SiteId,
    ) -> Result<HostBlock, MemoryError> {
        let pointer = self.host.grant(layout, site)?;
        self.held.fetch_add(layout.charge(), Ordering::Relaxed);
        // SAFETY: as for `FlashCountHost`, which `self` holds.
        Ok(unsafe { HostBlock::from_raw_parts(pointer, layout, site, self) })
    }

    /// A table that doubles is in memory twice, and the lane holds the old one
    /// already. It doubles if the new one fits in the lane's share: the old one,
    /// half as large, then exceeds the share for as long as the groups move. A
    /// rule that has both fit would write out groups that never pass the share.
    ///
    /// This is about the share only, a soft line. The query's limit holds for
    /// both tables, which are charged like all else: TiFlash refuses the new one
    /// if the query has no room for it, and the lane writes its groups as well.
    ///
    /// The rule is TiFlash's. Every host decides in its own `allocate_growth`.
    fn allocate_growth(
        self: Arc<Self>,
        layout: RetainedLayout,
        site: SiteId,
    ) -> Result<HostBlock, MemoryError> {
        if self.held().saturating_add(layout.charge()) > self.most {
            return Err(MemoryError::Denied);
        }
        self.allocate(layout, site)
    }

    /// This is about the query's limit, like a request that is not for growth.
    fn has_room(self: Arc<Self>, layout: RetainedLayout, site: SiteId) -> bool {
        self.host.clone().has_room(layout, site)
    }
}

impl HostRelease for LaneMemory {
    unsafe fn release(&self, pointer: NonNull<u8>, layout: RetainedLayout, site: SiteId) {
        self.held.fetch_sub(layout.charge(), Ordering::Relaxed);
        // SAFETY: the host granted this block, and gets it back once.
        unsafe { self.host.release(pointer, layout, site) }
    }
}

#[cfg(test)]
mod tests {
    use tiforth_memory::HostMemory;

    use super::*;

    /// The query's peak is the most that it was granted, so a question for room must
    /// not be granted anything. A lane's share, here 0, is no limit to the answer.
    #[test]
    fn a_question_for_room_takes_no_memory() {
        let granted = Granted {
            limit: 1 << 20,
            ..Granted::default()
        };
        let host = Arc::new(FlashCountHost::counting(&granted));
        let site = SiteId::host(0);
        let layout = |bytes| RetainedLayout::new(bytes, 8, 0).unwrap();
        let lane = Arc::new(LaneMemory::new(host.clone(), 0));
        for memory in [HostMemory::new(host), HostMemory::new(lane)] {
            let held = memory.try_allocate(layout(64), site).unwrap();
            let books = || [&granted.live, &granted.most].map(|n| n.load(Ordering::SeqCst));
            let before = books();
            assert!(memory.has_room(layout(1 << 19), site));
            assert!(!memory.has_room(layout(1 << 20), site));
            assert_eq!(books(), before);
            drop(held);
        }
    }
}
