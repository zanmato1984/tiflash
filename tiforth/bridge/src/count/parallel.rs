//! Shared state for one blocking aggregate. A run of `bound` ends in its build and
//! merge, or its own lanes drive them with pages of the host. Once all of them are
//! through, the host publishes the sole implicit source, which the output lanes
//! drive.
//!
//! A lane that reads or writes a temporary file hands the work to TiFlash's I/O
//! pool: its call returns `READS` or `WRITES`, and once
//! `scheduled_count_parallel_run_io` has done the work, the lane goes on.

use std::ffi::c_void;
use std::num::NonZeroUsize;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use broken_pipeline::SharedSinkOp;
use tiforth_pipeline::types::{Batch, TiForthTypes};

use super::driver;
use super::{
    BoundCount, EOF, Error, Fragment, NativeCountSpill, NativeInput, Page, READS, ResultCode, Slot,
    Terminals, WAITS, WRITES, arrays, construct, export_page, ffi,
};
use crate::native_host::FlashCountHost;
use crate::spill::job::{self, Direction, Job};
use crate::stages::{HostBarriers, Stages, Turn};

pub struct ParallelFragment {
    input: NativeInput,
    terminals: Arc<Terminals>,
    build: Option<Build>,
    output: Option<Stages<TiForthTypes>>,
    /// What each lane of the build or of the output waits for.
    jobs: Box<[Mutex<Option<Job>>]>,
}

struct Build {
    aggregate: SharedSinkOp<TiForthTypes>,
    lanes: usize,
    outputs: usize,
    /// Of the lanes that the host feeds. Without them a run of `bound` does,
    /// which takes the sink once.
    fed: Option<Stages<TiForthTypes>>,
    taken: AtomicBool,
}

const _: fn() = || {
    fn shareable<T: Send + Sync>() {}
    shareable::<ParallelFragment>();
};

impl ParallelFragment {
    /// The host feeds the lanes if it gives `barriers`.
    fn new(
        input: NativeInput,
        aggregate: SharedSinkOp<TiForthTypes>,
        lanes: usize,
        outputs: usize,
        barriers: Option<HostBarriers>,
    ) -> Result<Self, Error> {
        let terminals = Arc::new(Terminals::new(lanes, outputs));
        let fed = barriers
            .map(|barriers| driver::build(&aggregate, terminals.clone(), lanes, barriers))
            .transpose()?;
        Ok(Self {
            input,
            terminals,
            build: Some(Build {
                aggregate,
                lanes,
                outputs,
                fed,
                taken: AtomicBool::new(false),
            }),
            output: None,
            jobs: (0..lanes.max(outputs)).map(|_| Mutex::default()).collect(),
        })
    }

    /// The build and the merge for the run of `bound` that ends in them.
    pub(super) fn fed_by_run(&self, lanes: usize) -> Result<SharedSinkOp<TiForthTypes>, Error> {
        let build = (self.build.as_ref())
            .filter(|build| build.fed.is_none() && !build.taken.swap(true, Ordering::Relaxed))
            .ok_or(Error::InvalidState("a TiFlash aggregate is built twice"))?;
        if build.lanes != lanes {
            return Err(Error::InvalidInput("wrong number of COUNT build lanes"));
        }
        Ok(build.aggregate.clone())
    }

    fn building(&self, lane: usize) -> Result<(&Stages<TiForthTypes>, &Mutex<Slot>), Error> {
        let stages = (self.build.as_ref())
            .and_then(|build| build.fed.as_ref())
            .ok_or(Error::InvalidState("no COUNT build for the host to feed"))?;
        let terminal = self
            .terminals
            .input
            .get(lane)
            .ok_or(Error::InvalidInput("invalid native COUNT build lane"))?;
        Ok((stages, terminal))
    }

    fn offer(&self, lane: usize, page: Option<NonNull<arrays::Page>>) -> ResultCode {
        let batch = page.map(|page| self.input.import(page)).transpose()?;
        self.feed(lane, batch)
    }

    pub(super) fn input(&self) -> &NativeInput {
        &self.input
    }

    pub(super) fn feed(&self, lane: usize, batch: Option<Batch>) -> ResultCode {
        let (_, terminal) = self.building(lane)?;
        Fragment::supply_input(terminal, batch)?;
        self.resume(lane)
    }

    /// Run the lane until it needs input or, from the end of its input, through
    /// the merge. It can stop earlier to wait for the others or for a file.
    pub(super) fn resume(&self, lane: usize) -> ResultCode {
        let (stages, terminal) = self.building(lane)?;
        let eof = terminal.lock().unwrap().eof;
        loop {
            match self.step(stages, lane)? {
                (Turn::Ran, None) => (),
                (Turn::Blocked, Some(io)) => return Ok(io),
                (Turn::Blocked, None) if !eof => {
                    let terminal = terminal.lock().unwrap();
                    if terminal.page.is_none() && terminal.wait.is_some() {
                        return Ok(0);
                    }
                    return Err(Error::InvalidState(
                        "COUNT build parked outside native input",
                    ));
                }
                (Turn::Waits, None) if eof => return Ok(WAITS),
                (Turn::Finished, None) if eof => return Ok(0),
                (Turn::Cancelled, _) => return Err(Error::Cancelled),
                (turn, _) => return Err(unexpected("build", &turn)),
            }
        }
    }

    /// One step of a lane, and the status of the storage job that it now waits
    /// for.
    fn step(
        &self,
        stages: &Stages<TiForthTypes>,
        lane: usize,
    ) -> Result<(Turn, Option<i32>), Error> {
        let (turn, job) = job::step(|| stages.step(lane));
        let turn = turn?;
        let status = job.as_ref().map(|job| match job.direction {
            Direction::Reads => READS,
            Direction::Writes => WRITES,
        });
        *self.jobs[lane].lock().unwrap() = job;
        Ok((turn, status))
    }

    /// Do the work of a lane after `READS` or `WRITES`, on a thread that may wait
    /// for the disk. What became of it, the lane finds when it goes on.
    pub(super) fn run_io(&self, lane: usize) -> ResultCode {
        let job = self
            .jobs
            .get(lane)
            .and_then(|job| job.lock().unwrap().take());
        job.ok_or(Error::InvalidState("a COUNT lane without a storage job"))?
            .run();
        Ok(0)
    }

    pub(crate) fn publish(&mut self) -> ResultCode {
        // The native event of the build grants unique access here. Only the BP
        // implicit source survives the handoff, and there is none before the
        // merge has ended.
        let early = Error::InvalidState("COUNT publish outside the merge's end");
        let fed = |build: &Build| build.fed.as_ref().is_none_or(Stages::is_finished);
        let build = self.build.take_if(|build| fed(build)).ok_or(early)?;
        self.output = Some(driver::read(
            &build.aggregate,
            self.terminals.clone(),
            build.outputs,
        )?);
        Ok(0)
    }

    pub(super) fn read(&self, lane: usize, page: &mut Page) -> ResultCode {
        let stages = self
            .output
            .as_ref()
            .ok_or(Error::InvalidState("COUNT output before publish"))?;
        let terminal = self
            .terminals
            .output
            .get(lane)
            .ok_or(Error::InvalidInput("invalid native COUNT output lane"))?;
        let wait = terminal.lock().unwrap().wait.take();
        if let Some(wait) = wait {
            wait.resume();
        }
        loop {
            match self.step(stages, lane)? {
                (Turn::Ran, None) => (),
                (Turn::Blocked, Some(io)) => return Ok(io),
                (Turn::Cancelled, _) => return Err(Error::Cancelled),
                (Turn::Finished, None) => return Ok(EOF),
                (Turn::Blocked, None) => {
                    let batch = (terminal.lock().unwrap().page.take())
                        .ok_or(Error::InvalidState("COUNT output parked without a page"))?;
                    export_page(page, batch, &self.input)?;
                    return Ok(0);
                }
                (turn, _) => return Err(unexpected("output", &turn)),
            }
        }
    }
}

fn unexpected(phase: &str, turn: &Turn) -> Error {
    Error::Protocol(format!("unexpected COUNT {phase} transition {turn:?}"))
}

/// Open a previously bound plan at the actual native lane count, for the run of
/// `bound` that builds it. With `barriers`, the host feeds the lanes itself, and
/// `stage_count` tells it how many stages the barriers see, before a lane runs. The
/// plan of a transform needs `spill`: its lane is then a fragment of its own.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_parallel_open(
    plan: &BoundCount,
    spill: *const NativeCountSpill,
    host: FlashCountHost,
    lanes: usize,
    cancelled: unsafe extern "C" fn(*mut c_void) -> bool,
    barriers: *const HostBarriers,
    out: &mut *mut ParallelFragment,
    stage_count: &mut usize,
    output_count: &mut usize,
) -> i32 {
    // The host hands the files over, also when opening fails.
    let spill = (!spill.is_null()).then(|| unsafe { spill.read() });
    construct(|| {
        let lanes = NonZeroUsize::new(lanes)
            .ok_or(Error::InvalidInput("COUNT requires a native build lane"))?;
        let (input, aggregate, outputs) = plan.open(host, cancelled, lanes, lanes, spill)?;
        let barriers = unsafe { barriers.as_ref() }.copied();
        let fragment =
            ParallelFragment::new(input, aggregate, lanes.get(), outputs.get(), barriers)?;
        let fed = fragment.build.as_ref().and_then(|build| build.fed.as_ref());
        *stage_count = fed.map_or(0, Stages::len);
        *out = Box::into_raw(Box::new(fragment));
        *output_count = outputs.get();
        Ok(0)
    })
}

/// A null page denotes EOF on this lane, which goes on to the merge. The host
/// keeps at most one call per lane in flight, and transfers the owner of each
/// non-null page.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_parallel_offer(
    fragment: &ParallelFragment,
    lane: usize,
    page: *const arrays::Page,
) -> i32 {
    ffi(|| fragment.offer(lane, NonNull::new(page.cast_mut())))
}

/// Run a lane on after `WAITS`, once its barrier has opened, or after the work of
/// `READS` or `WRITES`.
#[unsafe(no_mangle)]
pub extern "C" fn scheduled_count_parallel_resume(fragment: &ParallelFragment, lane: usize) -> i32 {
    ffi(|| fragment.resume(lane))
}

#[unsafe(no_mangle)]
pub extern "C" fn scheduled_count_parallel_run_io(fragment: &ParallelFragment, lane: usize) -> i32 {
    ffi(|| fragment.run_io(lane))
}

/// Called once after all build lanes have finished, by the native completion
/// event or the transform of a lone lane, before the result lanes can borrow the
/// fragment.
#[unsafe(no_mangle)]
pub extern "C" fn scheduled_count_parallel_publish(fragment: &mut ParallelFragment) -> i32 {
    ffi(|| fragment.publish())
}

#[unsafe(no_mangle)]
pub extern "C" fn scheduled_count_parallel_read(
    fragment: &ParallelFragment,
    lane: usize,
    page: &mut Page,
) -> i32 {
    ffi(|| fragment.read(lane, page))
}

/// The host joins all workers before destroying the fragment.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_parallel_drop(fragment: *mut ParallelFragment) {
    unsafe { drop(Box::from_raw(fragment)) };
}

/// End the input of all lanes, one after another, and run the merge.
#[cfg(test)]
pub(super) fn end_build(fragment: &ParallelFragment, lanes: usize) {
    for lane in 0..lanes {
        let status = unsafe { scheduled_count_parallel_offer(fragment, lane, std::ptr::null()) };
        assert!(matches!(status, 0 | WAITS), "{:?}", crate::failure::take());
    }
    for lane in 0..lanes {
        assert_eq!(scheduled_count_parallel_resume(fragment, lane), 0);
    }
}

#[cfg(test)]
mod tests {
    use std::thread;

    use crate::count::{CountCall, NativeCountPlan};
    use crate::native_type;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use tiforth_functions::{
        aggregate::{AggregateCall, CountArgument, CountMode},
        cast::CivilTimeZone,
    };
    use tiforth_memory::{HostMemory, SystemAllocator};
    use tiforth_operator::{
        hash_agg::{HashAgg, HashAggColumn, HashAggOutput, HashAggPlan, HashAggShape},
        scalar_agg::{ScalarAgg, ScalarAggEmptyInput, ScalarAggPlan},
    };
    use tiforth_types::{LogicalField, LogicalSchema, SqlKind, SqlType};

    use super::*;
    use crate::count::OutputPage;
    use crate::failure::tests::assert_failed;
    use crate::stages::testing::Threads;

    fn evaluate(keyed: bool, lanes: &[&[i64]]) -> Vec<RecordBatch> {
        let memory = HostMemory::new(Arc::new(SystemAllocator));
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, false)]));
        let input = NativeInput {
            schema: schema.clone(),
            declared_output: Arc::new(crate::arrays::DeclaredOutput::new(if keyed {
                vec![false, false]
            } else {
                vec![false]
            })),
            fsp: Box::new([0]),
            memory: memory.clone(),
            fit_decimal_results: false,
        };
        let fields = [LogicalField {
            id: 0,
            name: "key",
            sql_type: SqlType::new(SqlKind::Signed {
                original_bits: 64,
                display_width: None,
            })
            .unwrap(),
            nullable: false,
        }];
        let logical = LogicalSchema::new(&fields).unwrap();
        let calls = vec![AggregateCall::Count {
            mode: CountMode::Complete,
            argument: CountArgument::Rows,
        }];
        let count = HashAggOutput {
            column: HashAggColumn::Aggregate(0),
            name: "count".into(),
        };
        let inputs = NonZeroUsize::new(lanes.len()).unwrap();
        let (sink, outputs) = if keyed {
            let bound = HashAgg::bind_plan(
                schema.clone(),
                logical,
                HashAggPlan {
                    groups: vec![0],
                    calls,
                    outputs: vec![
                        HashAggOutput {
                            column: HashAggColumn::Group(0),
                            name: "key".into(),
                        },
                        count,
                    ],
                },
                CivilTimeZone::UTC,
                NonZeroUsize::MIN,
            )
            .and_then(|bound| {
                bound.with_shape(HashAggShape {
                    merge_tasks: inputs,
                    ..HashAggShape::resident(inputs)
                })
            })
            .unwrap();
            (bound.sink(memory).unwrap(), inputs.get())
        } else {
            let bound = ScalarAgg::bind_plan(
                schema.clone(),
                logical,
                ScalarAggPlan {
                    calls,
                    outputs: vec![count],
                },
                ScalarAggEmptyInput::EmitDefault,
            )
            .map(|bound| bound.with_input_tasks(inputs))
            .unwrap();
            (bound.sink(memory).unwrap(), 1)
        };
        let threads = Threads::default();
        let mut fragment =
            ParallelFragment::new(input, sink, inputs.get(), outputs, Some(threads.barriers()))
                .unwrap();
        let build_sink = Arc::downgrade(&fragment.build.as_ref().unwrap().aggregate);
        assert!(fragment.publish().is_err());
        assert!(fragment.run_io(0).is_err());
        thread::scope(|scope| {
            for (lane, keys) in lanes.iter().enumerate() {
                let fragment = &fragment;
                let schema = schema.clone();
                scope.spawn(move || {
                    if !keys.is_empty() {
                        let input = RecordBatch::try_new(
                            schema,
                            vec![Arc::new(Int64Array::from(keys.to_vec()))],
                        )
                        .unwrap();
                        assert_eq!(
                            fragment
                                .feed(lane, Some(Batch::all(Arc::new(input))))
                                .unwrap(),
                            0
                        );
                    }
                    let mut status = fragment.feed(lane, None).unwrap();
                    while status == WAITS {
                        status = fragment.resume(lane).unwrap();
                    }
                    assert_eq!(status, 0);
                });
            }
        });
        assert_eq!(fragment.publish().unwrap(), 0);
        assert!(
            build_sink.upgrade().is_none(),
            "build sink survived handoff"
        );
        assert!(fragment.publish().is_err());
        let mut batches = vec![];
        for lane in 0..outputs {
            loop {
                let mut page = Page::empty();
                let status = fragment.read(lane, &mut page).unwrap();
                if status == EOF {
                    break;
                }
                assert_eq!(status, 0);
                let owner = unsafe { Box::from_raw(page.handle.cast::<OutputPage>()) };
                batches.push(owner.batch.as_ref().clone());
            }
        }
        batches
    }

    #[test]
    fn a_rejected_parallel_count_leaves_its_reason() {
        unsafe extern "C" fn running(_: *mut c_void) -> bool {
            false
        }
        let calls = [CountCall {
            kind: 0,
            arguments: std::ptr::null(),
            width: 0,
            output_type: native_type::FieldType {
                tp: 8,
                flags: 1,
                width: 20,
                decimal: 0,
                collate: 63,
                array: 0,
            },
            concat: std::ptr::null(),
        }];
        let opened = unsafe {
            NativeCountPlan {
                result_page_rows: 1,
                input: std::ptr::null(),
                input_width: 0,
                groups: std::ptr::null(),
                group_count: 0,
                output_groups: std::ptr::null(),
                output_group_count: 0,
                calls: calls.as_ptr(),
                call_count: calls.len(),
                execution: 0,
                final_agg: true,
            }
            .test_open_parallel(
                FlashCountHost::refusing(),
                0,
                running,
                HostBarriers::for_one_thread(),
                None,
            )
        };
        assert_eq!(opened.err(), Some(crate::count::FAILED));
        assert_failed("scheduled COUNT: COUNT requires a native build lane");
    }

    /// A query can be cancelled while a lane runs. The operator then sees it
    /// before the pipeline does, and the lane reports no failure.
    #[test]
    fn a_cancelled_query_stops_its_lanes_without_a_failure() {
        use std::sync::atomic::{AtomicBool, Ordering};
        static CANCELLED: AtomicBool = AtomicBool::new(false);
        unsafe extern "C" fn cancelled(_: *mut c_void) -> bool {
            CANCELLED.load(Ordering::Relaxed)
        }
        let bigint = native_type::FieldType {
            tp: 8,
            flags: 1,
            width: 20,
            decimal: 0,
            collate: 63,
            array: 0,
        };
        let count = [CountCall {
            kind: 0,
            arguments: std::ptr::null(),
            width: 0,
            output_type: bigint,
            concat: std::ptr::null(),
        }];
        let open = || unsafe {
            NativeCountPlan {
                result_page_rows: 1,
                input: &bigint,
                input_width: 1,
                groups: &0,
                group_count: 1,
                output_groups: &0,
                output_group_count: 1,
                calls: count.as_ptr(),
                call_count: count.len(),
                execution: 0,
                final_agg: true,
            }
            .test_open_parallel(
                FlashCountHost::granting(),
                1,
                cancelled,
                HostBarriers::for_one_thread(),
                None,
            )
        };
        CANCELLED.store(true, Ordering::Relaxed);
        crate::failure::take();
        assert_eq!(open().err(), Some(crate::count::CANCELLED));
        assert_eq!(crate::failure::tests::take_through_abi(), None);
        for in_build in [true, false] {
            CANCELLED.store(false, Ordering::Relaxed);
            let (mut fragment, outputs) = open().unwrap();
            assert_eq!(outputs, 1);
            let keys = RecordBatch::try_new(
                fragment.input().schema.clone(),
                vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
            )
            .unwrap();
            let keys = Some(Batch::all(Arc::new(keys)));
            crate::failure::take();
            let stopped = if in_build {
                CANCELLED.store(true, Ordering::Relaxed);
                crate::count::ffi(|| fragment.feed(0, keys))
            } else {
                assert_eq!(fragment.feed(0, keys).unwrap(), 0);
                assert_eq!(fragment.feed(0, None).unwrap(), 0);
                assert_eq!(fragment.publish().unwrap(), 0);
                CANCELLED.store(true, Ordering::Relaxed);
                scheduled_count_parallel_read(&fragment, 0, &mut Page::empty())
            };
            assert_eq!(stopped, crate::count::CANCELLED, "in the build: {in_build}");
            assert_eq!(crate::failure::tests::take_through_abi(), None);
        }
    }

    #[test]
    fn combines_shared_keys_across_build_lanes() {
        let batches = evaluate(true, &[&[2, 8, 2], &[], &[8, -1], &[2]]);
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                let keys = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let counts = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                keys.values()
                    .iter()
                    .copied()
                    .zip(counts.values().iter().copied())
            })
            .collect();
        rows.sort_unstable();
        assert_eq!(rows, [(-1, 1), (2, 3), (8, 2)]);
    }

    #[test]
    fn all_empty_lanes_follow_scalar_and_keyed_semantics() {
        let lanes = &[&[][..], &[], &[], &[]];
        assert!(evaluate(true, lanes).is_empty());
        let batches = evaluate(false, lanes);
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(count.value(0), 0);
    }
}
