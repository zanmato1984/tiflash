//! Temporary files for the groups that a keyed aggregate does not keep in memory.
use std::ffi::c_void;
use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow_schema::ArrowError;
use broken_pipeline::{
    Continuation, OpOutput, SharedSinkOp, SharedSourceOp, SinkOperator, TaskContext, TaskGroup,
    TaskStatus,
};
use tiforth_memory::HostMemory;
use tiforth_operator::{aggregate::AggregateError, hash_agg::HashAggSpill};
use tiforth_pipeline::types::{Batch, TiForthTypes};

use crate::native_host::{FlashCountHost, LaneMemory};
use crate::spill::{Spill, files::FlashSpillFiles, service::Service};

/// `CountSpill`. The host hands the files over.
#[repr(C)]
pub struct NativeCountSpill {
    files: FlashSpillFiles,
    /// The share of a lane: its groups do not move into larger tables than
    /// this, if not 0.
    lane_bytes: usize,
    pressure: Pressure,
}

/// Which lanes write out their groups now, and what became of it.
#[repr(C)]
struct Pressure {
    state: *mut c_void,
    requested: unsafe extern "C" fn(*mut c_void, lane: usize, held_bytes: usize) -> bool,
    /// The lane has taken a page and is not writing any more.
    written: unsafe extern "C" fn(*mut c_void, lane: usize),
    /// The input of all lanes has ended, and no lane will ask again.
    ended: unsafe extern "C" fn(*mut c_void),
}

// SAFETY: `state` is a token that only these functions read, which every lane
// may call.
unsafe impl Send for Pressure {}
unsafe impl Sync for Pressure {}

impl Pressure {
    fn requested(&self, lane: usize, held_bytes: usize) -> bool {
        unsafe { (self.requested)(self.state, lane, held_bytes) }
    }
}

/// An aggregate with temporary files that tells the host how far it is.
struct Told {
    aggregate: SharedSinkOp<TiForthTypes>,
    pressure: Arc<Pressure>,
}

impl SinkOperator<TiForthTypes> for Told {
    fn name(&self) -> &str {
        self.aggregate.name()
    }

    fn sink(
        &self,
        ctx: &TaskContext<TiForthTypes>,
        lane: usize,
        batch: Option<Batch>,
    ) -> Result<OpOutput<Batch>, ArrowError> {
        let out = self.aggregate.sink(ctx, lane, batch)?;
        if matches!(out, OpOutput::PipeSinkNeedsMore) {
            unsafe { (self.pressure.written)(self.pressure.state, lane) };
        }
        Ok(out)
    }

    /// The tasks of the first group ask for every lane once more.
    fn frontend(&self) -> Vec<TaskGroup<TiForthTypes>> {
        let mut groups = self.aggregate.frontend();
        if let Some(first) = groups.first_mut() {
            let (pressure, then) = (self.pressure.clone(), first.continuation().cloned());
            let ended = Continuation::new("TiFlash aggregate input ended", move |ctx| {
                unsafe { (pressure.ended)(pressure.state) };
                match &then {
                    Some(then) => then.run(ctx),
                    None => Ok(TaskStatus::Finished),
                }
            });
            let (name, tasks) = (first.name().to_owned(), first.num_tasks());
            *first = TaskGroup::with_continuation(name, first.task().clone(), tasks, ended);
        }
        groups
    }

    fn backend(&self) -> Option<TaskGroup<TiForthTypes>> {
        self.aggregate.backend()
    }

    fn implicit_source(&self) -> Option<SharedSourceOp<TiForthTypes>> {
        self.aggregate.implicit_source()
    }
}

impl NativeCountSpill {
    /// The aggregate that `sink` makes of the memory for the groups of each lane
    /// and of what makes a lane write them. The buffers of the files come from
    /// `memory`.
    pub(super) fn open(
        self,
        host: &Arc<FlashCountHost>,
        lanes: NonZeroUsize,
        memory: HostMemory,
        sink: impl FnOnce(
            Box<[HostMemory]>,
            HashAggSpill,
        ) -> Result<SharedSinkOp<TiForthTypes>, AggregateError>,
    ) -> Result<SharedSinkOp<TiForthTypes>, AggregateError> {
        // The new tables are twice the old ones, which stay until all groups
        // have moved.
        let most = match self.lane_bytes {
            0 => usize::MAX,
            share => share.saturating_add(share / 2),
        };
        let lanes: Box<[_]> = (0..lanes.get())
            .map(|_| Arc::new(LaneMemory::new(host.clone(), most)))
            .collect();
        let memories = lanes.iter().cloned().map(|lane| HostMemory::new(lane));
        let memories = memories.collect();
        let pressure = Arc::new(self.pressure);
        let asked = pressure.clone();
        let spill = HashAggSpill {
            service: Arc::new(Service(Spill::new(self.files, memory))),
            input_id: 0,
            requested: Arc::new(move |lane| asked.requested(lane, lanes[lane].held())),
        };
        Ok(Arc::new(Told {
            aggregate: sink(memories, spill)?,
            pressure,
        }))
    }
}

#[cfg(test)]
pub(crate) mod tests;
