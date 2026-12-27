//! Temporary files for the groups that a keyed aggregate does not keep in memory.
use std::ffi::c_void;
use std::num::NonZeroUsize;
use std::sync::Arc;

use tiforth_memory::HostMemory;
use tiforth_operator::hash_agg::HashAggSpill;

use crate::native_host::{FlashCountHost, LaneMemory};
use crate::spill::{Spill, files::FlashSpillFiles, service::Service};

/// `CountSpill`. The host hands the files over.
#[repr(C)]
pub struct NativeCountSpill {
    files: FlashSpillFiles,
    pressure: Pressure,
}

/// Which lanes write out their groups now.
#[repr(C)]
struct Pressure {
    state: *mut c_void,
    requested: unsafe extern "C" fn(*mut c_void, lane: usize, held_bytes: usize) -> bool,
}

// SAFETY: `state` is a token that only `requested` reads, which every lane may
// call.
unsafe impl Send for Pressure {}
unsafe impl Sync for Pressure {}

impl Pressure {
    fn requested(&self, lane: usize, held_bytes: usize) -> bool {
        unsafe { (self.requested)(self.state, lane, held_bytes) }
    }
}

impl NativeCountSpill {
    /// The memory for the groups of each lane, and what makes a lane write them.
    /// The buffers of the files come from `memory`.
    pub(super) fn policy(
        self,
        host: &Arc<FlashCountHost>,
        lanes: NonZeroUsize,
        memory: HostMemory,
    ) -> (Box<[HostMemory]>, HashAggSpill) {
        let lanes: Box<[_]> = (0..lanes.get())
            .map(|_| Arc::new(LaneMemory::new(host.clone())))
            .collect();
        let memories = lanes.iter().cloned().map(|lane| HostMemory::new(lane));
        let memories = memories.collect();
        let pressure = self.pressure;
        let spill = HashAggSpill {
            service: Arc::new(Service(Spill::new(self.files, memory))),
            input_id: 0,
            requested: Arc::new(move |lane| pressure.requested(lane, lanes[lane].held())),
        };
        (memories, spill)
    }
}

#[cfg(test)]
mod tests;
