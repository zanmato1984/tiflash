//! Boundary conversion receipts (plan #190 §10). With the host's route
//! receipt, TiFlash passes one [`Boundary`] per TiForth operator lane with
//! each native page (`BoundFlashPage::boundary`) and COUNT result request
//! (`CountPage::boundary`). The bridge reads the host's own clock: it stamps
//! when `arrays::import` returns and when an output terminal takes its batch,
//! and adds its own part of each. It counts the native bytes it borrows and
//! the bytes it converts, and keeps the lane's live conversion bytes. Its
//! DECIMAL conversion repeats the host's packing and is reported apart as
//! TiForth's loss. Without the receipt the pointer is null and none of this
//! runs: no clock is read.
use std::{
    ptr::NonNull,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicI64, AtomicU64, Ordering::Relaxed},
    },
};
use tiforth_memory::{
    HostAllocator, HostBlock, HostMemory, HostRelease, MemoryError, RetainedLayout, SiteId,
    UninitHostAllocation,
};

/// `BoundFlashBoundary` in BoundBridge.h. The host owns it for the lane's
/// lifetime and passes it only on that lane's calls.
#[repr(C)]
pub struct Boundary {
    /// The host's clock in nanoseconds: TiFlash's coarse monotonic clock.
    clock: unsafe extern "C" fn() -> u64,
    live: *const Live,
    /// When `arrays::import` returned.
    pub(crate) imported_at: u64,
    /// When an output terminal took its batch: the output boundary's start.
    pub(crate) output_at: u64,
    /// The bridge's own parts of the input and output boundaries.
    pub(crate) import_ns: u64,
    pub(crate) output_ns: u64,
    /// Native buffers imported in place.
    pub(crate) borrowed_bytes: u64,
    /// Bytes the bridge allocated converting: validity bitmaps, integer
    /// widths and DATETIME status.
    pub(crate) converted_bytes: u64,
    /// The DECIMAL conversion repeated in the bridge.
    pub(crate) repeat_ns: u64,
    pub(crate) repeat_bytes: u64,
    /// Gathering the rows a batch carries into a dense batch before it
    /// leaves (`batch_rows::materialize`). The native Filter does the same
    /// to the columns it hands on, so this is TiForth's execution, reported
    /// apart and never part of the output boundary (Joe #refine:#190
    /// msg=7b541e93).
    pub(crate) materialize_ns: u64,
}

impl Boundary {
    pub(crate) fn now(&self) -> u64 {
        unsafe { (self.clock)() }
    }

    /// An output terminal took its batch.
    ///
    /// # Safety
    /// `boundary` is null or the host's boundary of the calling lane.
    pub(crate) unsafe fn enter_output(boundary: *mut Self) {
        if let Some(boundary) = unsafe { boundary.as_mut() } {
            boundary.output_at = boundary.now();
        }
    }

    /// Run `materialize` and add its time to [`Self::materialize_ns`].
    ///
    /// # Safety
    /// As [`Self::enter_output`].
    pub(crate) unsafe fn materializing<T>(boundary: *mut Self, f: impl FnOnce() -> T) -> T {
        let Some(boundary) = (unsafe { boundary.as_mut() }) else {
            return f();
        };
        let start = boundary.now();
        let result = f();
        boundary.materialize_ns += boundary.now().saturating_sub(start);
        result
    }

    /// The batch is described to the host, which places it next.
    ///
    /// # Safety
    /// As [`Self::enter_output`].
    pub(crate) unsafe fn leave_output(boundary: *mut Self) {
        if let Some(boundary) = unsafe { boundary.as_mut() } {
            boundary.output_ns += boundary.now().saturating_sub(boundary.output_at);
        }
    }

    #[cfg(test)]
    pub(crate) fn new(clock: unsafe extern "C" fn() -> u64, live: &Arc<Live>) -> Self {
        Self {
            clock,
            live: Arc::as_ptr(live),
            imported_at: 0,
            output_at: 0,
            import_ns: 0,
            output_ns: 0,
            borrowed_bytes: 0,
            converted_bytes: 0,
            repeat_ns: 0,
            repeat_bytes: 0,
            materialize_ns: 0,
        }
    }
}

/// Import one page under `boundary`: `convert` allocates through metered
/// memory and adds the borrowed bytes and the `repeat` site's time itself.
pub(crate) fn import<T>(
    boundary: &mut Boundary,
    memory: &HostMemory,
    repeat: SiteId,
    convert: impl FnOnce(&HostMemory, &mut Boundary) -> T,
) -> T {
    let start = boundary.now();
    let live = unsafe { boundary.live.as_ref() }.map(|live| {
        // The host holds its own reference for the lane's lifetime.
        unsafe { Arc::increment_strong_count(live) };
        unsafe { Arc::from_raw(std::ptr::from_ref(live)) }
    });
    let metered = Arc::new(Metered {
        memory: memory.clone(),
        live,
        repeat,
        converted: AtomicU64::new(0),
        repeated: AtomicU64::new(0),
    });
    let result = convert(&HostMemory::new(metered.clone()), boundary);
    boundary.converted_bytes += metered.converted.load(Relaxed);
    boundary.repeat_bytes += metered.repeated.load(Relaxed);
    let end = boundary.now();
    boundary.import_ns += end.saturating_sub(start);
    boundary.imported_at = end;
    result
}

/// One lane's live conversion bytes and their peak (`BoundFlashLive`),
/// shared by the host and every conversion grant still alive.
#[derive(Default)]
pub struct Live {
    bytes: AtomicI64,
    peak: AtomicI64,
}

impl Live {
    fn add(&self, delta: i64) {
        let now = self.bytes.fetch_add(delta, Relaxed) + delta;
        self.peak.fetch_max(now, Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn current(&self) -> i64 {
        self.bytes.load(Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn peak(&self) -> i64 {
        self.peak.load(Relaxed)
    }
}

/// The memory of one metered import: each grant there is a conversion.
struct Metered {
    memory: HostMemory,
    live: Option<Arc<Live>>,
    repeat: SiteId,
    converted: AtomicU64,
    repeated: AtomicU64,
}

/// A conversion grant, released through its original owner.
struct Grant {
    allocation: Mutex<Option<UninitHostAllocation>>,
    live: Option<Arc<Live>>,
    bytes: i64,
}

impl HostAllocator for Metered {
    fn allocate(
        self: Arc<Self>,
        layout: RetainedLayout,
        site: SiteId,
    ) -> Result<HostBlock, MemoryError> {
        let mut allocation = self.memory.try_allocate_uninit(layout, site)?;
        let ptr = NonNull::new(allocation.as_mut_uninit().as_mut_ptr().cast::<u8>())
            .ok_or(MemoryError::AllocationFailure)?;
        let bytes = layout.layout().size() as u64;
        let repeated = site == self.repeat;
        let total = if repeated {
            &self.repeated
        } else {
            &self.converted
        };
        total.fetch_add(bytes, Relaxed);
        // A repeated conversion is TiForth's loss, not the boundary's overlap.
        let live = self.live.clone().filter(|_| !repeated);
        let bytes = i64::try_from(bytes).unwrap_or(i64::MAX);
        if let Some(live) = &live {
            live.add(bytes);
        }
        let grant = Grant {
            allocation: Mutex::new(Some(allocation)),
            live,
            bytes,
        };
        // SAFETY: the grant owns this storage and releases it once.
        Ok(unsafe { HostBlock::from_raw_parts(ptr, layout, site, Arc::new(grant)) })
    }
}

impl HostRelease for Grant {
    unsafe fn release(&self, _: NonNull<u8>, _: RetainedLayout, _: SiteId) {
        drop(
            self.allocation
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take(),
        );
        if let Some(live) = &self.live {
            live.add(-self.bytes);
        }
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn tiflash_boundary_live() -> *const Live {
    Arc::into_raw(Arc::new(Live::default()))
}

/// # Safety
/// `live` came from `tiflash_boundary_live` and the host releases it once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_boundary_release_live(live: *const Live) {
    if !live.is_null() {
        drop(unsafe { Arc::from_raw(live) });
    }
}

/// The host's own conversion bytes: staged on input, written on output.
///
/// # Safety
/// `live` is null or held by the host.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_boundary_add(live: *const Live, delta: i64) {
    if let Some(live) = unsafe { live.as_ref() } {
        live.add(delta);
    }
}

/// # Safety
/// As [`tiflash_boundary_add`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_boundary_peak(live: *const Live) -> u64 {
    unsafe { live.as_ref() }.map_or(0, |live| {
        u64::try_from(live.peak.load(Relaxed)).unwrap_or(0)
    })
}

#[cfg(test)]
pub(crate) mod testing {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

    static TICKS: AtomicU64 = AtomicU64::new(0);

    /// A clock that advances one microsecond on every read, so each span a
    /// lane measures is positive and later stamps are larger.
    pub(crate) unsafe extern "C" fn tick() -> u64 {
        TICKS.fetch_add(1000, Relaxed) + 1000
    }
}
