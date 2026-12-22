//! Shared state for one blocking aggregate. Each TiFlash input, merge, and
//! output lane drives the corresponding BP task, and the native Event joins
//! all merge workers before publishing the sole implicit source.

use std::ffi::c_void;
use std::num::NonZeroUsize;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use broken_pipeline::{PipelineExec, SharedSinkOp, TaskStatus};
use tiforth_pipeline::types::Batch;

use super::driver::{self, DataTasks};
use super::{
    CountBinding, CountCall, CountOperator, CountZone, EOF, Error, Fragment, NativeInput, Page,
    ResultCode, Terminals, Types, arrays, bind_count, construct, export_page, ffi, native_type,
    slice,
};
use crate::native_host::FlashCountHost;

pub struct ParallelFragment {
    input: NativeInput,
    terminals: Arc<Terminals>,
    build: DataTasks,
    compiled: PipelineExec<Types>,
    aggregate: SharedSinkOp<Types>,
    // One driver per lane. The host scheduler never re-enters a lane.
    sealed: Box<[AtomicBool]>,
    merged: Box<[AtomicBool]>,
    output: OnceLock<DataTasks>,
    eof: Box<[Mutex<bool>]>,
}

const _: fn() = || {
    fn shareable<T: Send + Sync>() {}
    shareable::<ParallelFragment>();
};

impl ParallelFragment {
    fn new(
        input: NativeInput,
        aggregate: SharedSinkOp<Types>,
        lanes: usize,
        outputs: usize,
    ) -> Result<Self, Error> {
        let terminals = Arc::new(Terminals::new(lanes, outputs));
        let (build, compiled) = driver::compile_build(&aggregate, terminals.clone(), lanes)?;
        if driver::frontend(&compiled)?.num_tasks() != outputs {
            return Err(Error::InvalidState(
                "COUNT frontend and result lane counts differ",
            ));
        }
        let pending = |count| (0..count).map(|_| AtomicBool::new(false)).collect();
        Ok(Self {
            input,
            terminals,
            build,
            compiled,
            aggregate,
            sealed: pending(lanes),
            merged: pending(outputs),
            output: OnceLock::new(),
            eof: (0..outputs).map(|_| Mutex::new(false)).collect(),
        })
    }

    fn offer(&self, lane: usize, page: Option<NonNull<arrays::Page>>) -> ResultCode {
        let batch = page.map(|page| self.input.import(page)).transpose()?;
        self.feed(lane, batch)
    }

    fn feed(&self, lane: usize, batch: Option<Batch>) -> ResultCode {
        let terminal = self
            .terminals
            .input
            .get(lane)
            .ok_or(Error::InvalidInput("invalid native COUNT build lane"))?;
        let eof = batch.is_none();
        Fragment::supply_input(terminal, batch)?;
        loop {
            match self.build.step(lane)? {
                TaskStatus::Continue | TaskStatus::Yield => (),
                TaskStatus::Blocked(_) if !eof => {
                    let terminal = terminal.lock().unwrap();
                    if terminal.page.is_none() && terminal.wait.is_some() {
                        return Ok(0);
                    }
                    return Err(Error::InvalidState(
                        "COUNT build parked outside native input",
                    ));
                }
                TaskStatus::Finished if eof => {
                    self.sealed[lane].store(true, Ordering::Release);
                    return Ok(0);
                }
                TaskStatus::Cancelled => return Err(Error::Cancelled),
                _ => return Err(Error::InvalidState("unexpected COUNT build boundary")),
            }
        }
    }

    fn merge(&self, partition: usize) -> ResultCode {
        if self.sealed.iter().any(|lane| !lane.load(Ordering::Acquire)) {
            return Err(Error::InvalidState(
                "COUNT frontend before all build lanes ended",
            ));
        }
        let merged = self
            .merged
            .get(partition)
            .ok_or(Error::InvalidInput("invalid native COUNT merge partition"))?;
        driver::merge_partition(driver::frontend(&self.compiled)?, partition)?;
        merged.store(true, Ordering::Release);
        Ok(0)
    }

    fn publish(&self) -> ResultCode {
        if self
            .merged
            .iter()
            .any(|partition| !partition.load(Ordering::Acquire))
        {
            return Err(Error::InvalidState(
                "COUNT publish before all merge partitions ended",
            ));
        }
        if self.output.get().is_some() {
            return Err(Error::InvalidState("COUNT results already published"));
        }
        driver::publish(driver::frontend(&self.compiled)?)?;
        let output = driver::compile_read(&self.aggregate, self.terminals.clone(), self.eof.len())?;
        self.output
            .set(output)
            .map_err(|_| Error::InvalidState("COUNT results already published"))?;
        Ok(0)
    }

    fn read(&self, lane: usize, page: &mut Page) -> ResultCode {
        let data = self
            .output
            .get()
            .ok_or(Error::InvalidState("COUNT output before publish"))?;
        let mut done = self
            .eof
            .get(lane)
            .ok_or(Error::InvalidInput("invalid native COUNT output lane"))?
            .lock()
            .unwrap();
        if *done {
            return Ok(EOF);
        }
        let terminal = &self.terminals.output[lane];
        let wait = terminal.lock().unwrap().wait.take();
        if let Some(wait) = wait {
            wait.resume();
        }
        loop {
            match data.step(lane)? {
                TaskStatus::Continue | TaskStatus::Yield => (),
                TaskStatus::Cancelled => return Err(Error::Cancelled),
                TaskStatus::Finished => {
                    *done = true;
                    return Ok(EOF);
                }
                TaskStatus::Blocked(_) => {
                    let (batch, eof_after) = {
                        let mut terminal = terminal.lock().unwrap();
                        let batch = terminal
                            .page
                            .take()
                            .ok_or(Error::InvalidState("COUNT output parked without a page"))?;
                        (batch, terminal.eof)
                    };
                    export_page(page, batch, eof_after, &self.input)?;
                    return Ok(0);
                }
            }
        }
    }
}

/// All descriptor memory is borrowed during this call. The fragment owns the
/// native allocator until the last dependent Arrow page has been released.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_parallel_new(
    host: FlashCountHost,
    page_rows: usize,
    fields: *const native_type::FieldType,
    field_count: usize,
    groups: *const usize,
    group_count: usize,
    output_groups: *const usize,
    output_group_count: usize,
    calls: *const CountCall,
    call_count: usize,
    zone: *const CountZone,
    final_agg: bool,
    lanes: usize,
    partitions: usize,
    cancelled: unsafe extern "C" fn(*mut c_void) -> bool,
    out: &mut *mut ParallelFragment,
    output_count: &mut usize,
) -> i32 {
    construct(|| {
        let lanes = NonZeroUsize::new(lanes)
            .ok_or(Error::InvalidInput("COUNT requires a native build lane"))?;
        let partitions = NonZeroUsize::new(partitions.min(lanes.get()))
            .ok_or(Error::InvalidInput("COUNT requires a merge partition"))?;
        let binding = CountBinding {
            input: unsafe { slice(fields, field_count)? },
            groups: unsafe { slice(groups, group_count)? },
            output_groups: unsafe { slice(output_groups, output_group_count)? },
            calls: unsafe { slice(calls, call_count)? },
            page_rows: NonZeroUsize::new(page_rows)
                .ok_or(Error::InvalidInput("invalid native result page size"))?,
            zone: unsafe { zone.as_ref() },
            final_agg,
        };
        let bound = unsafe { bind_count(binding, 0)? };
        let (input, aggregate, outputs) = bound.open(host, cancelled, lanes, partitions)?;
        let CountOperator::Breaker(aggregate) = aggregate else {
            return Err(Error::InvalidState("COUNT requires a blocking sink"));
        };
        let fragment = ParallelFragment::new(input, aggregate, lanes.get(), outputs.get())?;
        *out = Box::into_raw(Box::new(fragment));
        *output_count = outputs.get();
        Ok(0)
    })
}

/// A null page denotes EOF on this lane. The host keeps at most one call per
/// lane in flight, and transfers the owner of each non-null page.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scheduled_count_parallel_offer(
    fragment: &ParallelFragment,
    lane: usize,
    page: *const arrays::Page,
) -> i32 {
    ffi(|| fragment.offer(lane, NonNull::new(page.cast_mut())))
}

#[unsafe(no_mangle)]
pub extern "C" fn scheduled_count_parallel_merge(
    fragment: &ParallelFragment,
    partition: usize,
) -> i32 {
    ffi(|| fragment.merge(partition))
}

/// Called once by the native completion event after it joins all merge tasks.
#[unsafe(no_mangle)]
pub extern "C" fn scheduled_count_parallel_publish(fragment: &ParallelFragment) -> i32 {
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

#[cfg(test)]
mod tests {
    use std::thread;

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
        let fragment = ParallelFragment::new(input, sink, inputs.get(), outputs).unwrap();
        assert!(fragment.merge(0).is_err());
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
                    assert_eq!(fragment.feed(lane, None).unwrap(), 0);
                });
            }
        });
        assert!(fragment.publish().is_err());
        thread::scope(|scope| {
            for partition in 0..outputs {
                let fragment = &fragment;
                scope.spawn(move || assert_eq!(fragment.merge(partition).unwrap(), 0));
            }
        });
        assert_eq!(fragment.publish().unwrap(), 0);
        let mut batches = vec![];
        for lane in 0..outputs {
            loop {
                let mut page = Page {
                    columns: std::ptr::null(),
                    width: 0,
                    rows: 0,
                    handle: std::ptr::null_mut(),
                    eof_after: false,
                    boundary: std::ptr::null_mut(),
                };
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
        let mut fragment = std::ptr::null_mut();
        let mut outputs = 0;
        let status = unsafe {
            scheduled_count_parallel_new(
                FlashCountHost::refusing(),
                1,
                std::ptr::null(),
                0,
                std::ptr::null(),
                0,
                std::ptr::null(),
                0,
                std::ptr::null(),
                0,
                std::ptr::null(),
                false,
                0,
                1,
                running,
                &mut fragment,
                &mut outputs,
            )
        };
        assert_eq!(status, crate::count::FAILED);
        assert!(fragment.is_null());
        assert_failed("scheduled COUNT: COUNT requires a native build lane");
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
