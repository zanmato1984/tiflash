//! Run a compiled pipeline on the lanes of a TiFlash pipeline, from its input
//! to the task groups after it.
//!
//! BP splits a pipeline at its implicit sources, and a source or a sink can add
//! task groups of its own. Each of these stages starts when all tasks of the one
//! before have finished. TiFlash has one task for each lane and all stages: a
//! lane runs its own data task of a stage, or takes tasks of a group until none
//! is left. Then it waits for the next stage without holding a thread, or
//! finishes and leaves what is left to the last lane that comes.
use std::any::Any;
use std::ffi::c_void;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use broken_pipeline::{
    Awaiter, BpResult, Continuation, PipelineExec, PipelineTypes, Resumer, SharedAwaiter,
    SharedResumer, TaskContext, TaskGroup, TaskHintType, TaskStatus,
};
use tiforth_pipeline::{SinkCompletion, SourceStage};

/// Where the host's lanes wait for each other. Stages open in order, each once,
/// and from then on nobody waits for it.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct HostBarriers {
    state: *mut c_void,
    /// The calling lane waits for a stage, which may have opened by now.
    wait: unsafe extern "C" fn(*mut c_void, usize),
    /// Again for a stage that is open does nothing.
    open: unsafe extern "C" fn(*mut c_void, usize),
}
// SAFETY: the host's barriers take calls from all lanes at once, and outlive
// the stages.
unsafe impl Send for HostBarriers {}
unsafe impl Sync for HostBarriers {}

impl HostBarriers {
    /// Let every lane go on that waits for one of `stages` stages.
    pub(crate) fn open_all(&self, stages: usize) {
        for stage in 1..stages {
            unsafe { (self.open)(self.state, stage) };
        }
    }
}

/// What became of a lane's step.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Turn {
    /// The lane has more to do. The host may first look after other work.
    Ran,
    /// An operator waits for its host, which resumes it.
    Blocked,
    /// The host's barrier has the lane, until the next stage opens.
    Waits,
    Finished,
    Cancelled,
}

pub(crate) struct Stages<T: PipelineTypes> {
    stages: Box<[Stage<T>]>,
    /// The last stage that all lanes may enter.
    open: AtomicUsize,
    lanes: Box<[Mutex<Lane>]>,
    barriers: Option<HostBarriers>,
    context: TaskContext<T>,
}

struct Stage<T: PipelineTypes> {
    group: TaskGroup<T>,
    /// The next task for any lane to take. Without it, each lane has the task
    /// of its number.
    next: Option<AtomicUsize>,
    unfinished: AtomicUsize,
}

/// The host does not step a lane from two threads at once.
#[derive(Default)]
struct Lane {
    stage: usize,
    task: Option<usize>,
    wait: Option<SharedAwaiter>,
}

impl<T: PipelineTypes<Context = ()> + 'static> Stages<T> {
    /// `barriers` may be missing if there is one lane or one stage.
    pub(crate) fn new(
        compiled: &PipelineExec<T>,
        barriers: Option<HostBarriers>,
    ) -> Result<Self, &'static str> {
        let mut stages = Vec::new();
        for stage in compiled.pipelinexes() {
            let source = SourceStage::try_all_sources(stage)
                .map_err(|_| "a source with a task group beside the lanes")?;
            stages.extend(source.preparations().iter().map(Stage::shared));
            stages.push(Stage::new(stage.pipe_exec().task_group()));
        }
        let sink = SinkCompletion::try_new(compiled.sink())
            .map_err(|_| "a sink with a task group beside the lanes")?;
        stages.extend(sink.groups().iter().map(Stage::shared));
        if stages.iter().any(|stage| stage.group.num_tasks() == 0) {
            return Err("a task group without a task");
        }
        let cpu = |stage: &Stage<T>| {
            let continuation = stage.group.continuation().map(Continuation::hint);
            [Some(stage.group.task().hint()), continuation]
                .iter()
                .flatten()
                .all(|hint| hint.kind == TaskHintType::Cpu)
        };
        if !stages.iter().all(cpu) {
            return Err("a task group for another pool than the lanes'");
        }
        if compiled.dop() > 1 && stages.len() > 1 && barriers.is_none() {
            return Err("lanes with several stages and no barrier");
        }
        Ok(Self {
            stages: stages.into(),
            open: AtomicUsize::new(0),
            lanes: (0..compiled.dop()).map(|_| Mutex::default()).collect(),
            barriers,
            context: TaskContext::with_functions((), signal::<T>, wait::<T>),
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.stages.len()
    }

    /// Whether every task of every stage has finished.
    pub(crate) fn is_finished(&self) -> bool {
        self.open.load(Ordering::Acquire) == self.stages.len()
    }

    /// Run one step of a task of `lane`. After an error no stage opens, and the
    /// host ends the lanes that wait.
    pub(crate) fn step(&self, lane: usize) -> BpResult<Turn, T> {
        self.step_or_leave(lane, false)
    }

    /// As [`Self::step`]. If it `leaves`, the lane finishes where it would wait
    /// for groups of tasks that other lanes can run without it.
    pub(crate) fn step_or_leave(&self, lane: usize, leaves: bool) -> BpResult<Turn, T> {
        let mut lane_state = self.lanes[lane].lock().unwrap();
        let Lane { stage, task, wait } = &mut *lane_state;
        if wait.as_ref().is_some_and(|wait| !is_resumed(wait)) {
            return Ok(Turn::Blocked);
        }
        *wait = None;
        while let Some(at) = self.stages.get(*stage) {
            if self.open.load(Ordering::Acquire) < *stage {
                let mut rest = self.stages[*stage..].iter();
                if leaves && rest.all(|stage| stage.next.is_some()) {
                    *stage = self.stages.len();
                    return Ok(Turn::Finished);
                }
                let barriers = self.barriers.expect("a lone lane never waits");
                unsafe { (barriers.wait)(barriers.state, *stage) };
                return Ok(Turn::Waits);
            }
            let running = match (*task, &at.next) {
                (Some(task), _) => task,
                (None, None) => lane,
                (None, Some(next)) => match next.fetch_add(1, Ordering::Relaxed) {
                    taken if taken < at.group.num_tasks() => taken,
                    _ => {
                        *stage += 1;
                        continue;
                    }
                },
            };
            *task = Some(running);
            match at.group.task().run(&self.context, running)? {
                TaskStatus::Continue | TaskStatus::Yield => return Ok(Turn::Ran),
                // An operator that only gives up its turn.
                TaskStatus::Blocked(awaiter) if is_resumed(&awaiter) => return Ok(Turn::Ran),
                TaskStatus::Blocked(awaiter) => {
                    *wait = Some(awaiter);
                    return Ok(Turn::Blocked);
                }
                TaskStatus::Cancelled => return Ok(Turn::Cancelled),
                TaskStatus::Finished => {
                    *task = None;
                    let finished = *stage;
                    *stage += usize::from(at.next.is_none());
                    if !self.finish_task(finished)? {
                        return Ok(Turn::Cancelled);
                    }
                    if *stage < self.stages.len() {
                        return Ok(Turn::Ran);
                    }
                }
            }
        }
        Ok(Turn::Finished)
    }

    /// Count a task of `stage`, and open the next stage after the last one.
    /// Returns false if the query was cancelled.
    fn finish_task(&self, stage: usize) -> BpResult<bool, T> {
        let Stage {
            group, unfinished, ..
        } = &self.stages[stage];
        if unfinished.fetch_sub(1, Ordering::AcqRel) > 1 {
            return Ok(true);
        }
        if let Some(continuation) = group.continuation() {
            loop {
                match continuation.run(&self.context)? {
                    TaskStatus::Continue | TaskStatus::Yield => {}
                    TaskStatus::Finished => break,
                    TaskStatus::Cancelled => return Ok(false),
                    TaskStatus::Blocked(_) => panic!("the end of a task group waits"),
                }
            }
        }
        self.open.store(stage + 1, Ordering::Release);
        if stage + 1 < self.stages.len()
            && let Some(barriers) = self.barriers
        {
            unsafe { (barriers.open)(barriers.state, stage + 1) };
        }
        Ok(true)
    }
}

impl<T: PipelineTypes> Stage<T> {
    /// One task for each lane.
    fn new(group: TaskGroup<T>) -> Self {
        Self {
            next: None,
            unfinished: AtomicUsize::new(group.num_tasks()),
            group,
        }
    }

    /// Tasks for any lane.
    fn shared(group: &TaskGroup<T>) -> Self {
        Self {
            next: Some(AtomicUsize::new(0)),
            ..Self::new(group.clone())
        }
    }
}

/// An operator's request to be stepped again. The host steps the lane that waits
/// when it has what the operator asked it for, so nothing is woken.
#[derive(Default)]
struct Signal(AtomicBool);

impl Resumer for Signal {
    fn resume(&self) {
        self.0.store(true, Ordering::Release);
    }

    fn is_resumed(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct Wait(Vec<SharedResumer>);

impl Awaiter for Wait {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

fn signal<T: PipelineTypes>() -> BpResult<SharedResumer, T> {
    Ok(Arc::new(Signal::default()))
}

fn wait<T: PipelineTypes>(resumers: Vec<SharedResumer>) -> BpResult<SharedAwaiter, T> {
    Ok(Arc::new(Wait(resumers)))
}

fn is_resumed(awaiter: &SharedAwaiter) -> bool {
    let wait = awaiter.as_any().downcast_ref::<Wait>();
    let Wait(resumers) = wait.expect("an awaiter of these stages");
    resumers.iter().any(|resumer| resumer.is_resumed())
}

#[cfg(test)]
pub(crate) mod testing {
    use std::sync::{Condvar, Mutex};

    use super::*;

    impl HostBarriers {
        /// For a test that steps the lanes one after another.
        pub(crate) fn for_one_thread() -> Self {
            unsafe extern "C" fn nothing(_: *mut c_void, _: usize) {}
            Self {
                state: std::ptr::null_mut(),
                wait: nothing,
                open: nothing,
            }
        }
    }

    /// Barriers for lanes with a thread each, which `wait` holds.
    #[derive(Default)]
    pub(crate) struct Threads {
        open: Mutex<usize>,
        opened: Condvar,
    }

    impl Threads {
        pub(crate) fn barriers(&self) -> HostBarriers {
            unsafe extern "C" fn wait(state: *mut c_void, stage: usize) {
                let threads = unsafe { &*state.cast::<Threads>() };
                let open = threads.open.lock().unwrap();
                drop(threads.opened.wait_while(open, |open| *open < stage));
            }
            unsafe extern "C" fn open(state: *mut c_void, stage: usize) {
                let threads = unsafe { &*state.cast::<Threads>() };
                *threads.open.lock().unwrap() = stage;
                threads.opened.notify_all();
            }
            HostBarriers {
                state: std::ptr::from_ref(self).cast_mut().cast(),
                wait,
                open,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use broken_pipeline::{
        OpOutput, PipeOperator, Pipeline, PipelineChannel, SharedSourceOp, SinkOperator,
        SourceOperator, Task, compile,
    };

    use super::testing::Threads;
    use super::*;

    struct Numbers;
    impl PipelineTypes for Numbers {
        type Batch = usize;
        type Error = &'static str;
        type Context = ();

        fn protocol_error(_: &str) -> Option<&'static str> {
            Some("operator protocol violation")
        }
    }
    type Ctx = TaskContext<Numbers>;
    type Step = Result<OpOutput<usize>, &'static str>;

    /// What has run, for a source, a pipe that hands its input on only when it
    /// has all of it, and a breaker with two groups.
    #[derive(Default)]
    struct Counts {
        lanes: usize,
        kept: AtomicUsize,
        prepared: AtomicUsize,
        ready: AtomicBool,
        sunk: AtomicUsize,
        sorted: AtomicUsize,
        merged: AtomicUsize,
        failing_lane: Option<usize>,
    }

    impl Counts {
        fn is(count: &AtomicUsize, expected: usize) {
            assert_eq!(count.load(Ordering::Relaxed), expected);
        }

        fn group(
            self: &Arc<Self>,
            tasks: usize,
            run: impl Fn(&Self) + Send + Sync + 'static,
        ) -> TaskGroup<Numbers> {
            let counts = self.clone();
            let task = Task::new("group", move |_: &Ctx, _| {
                run(&counts);
                Ok(TaskStatus::Finished)
            });
            TaskGroup::new("group", task, tasks)
        }
    }

    struct Input(Arc<Counts>);
    struct Keep(Arc<Counts>);
    struct Kept(Arc<Counts>);
    struct Merge(Arc<Counts>);

    impl SourceOperator<Numbers> for Input {
        fn name(&self) -> &str {
            "input"
        }
        fn source(&self, _: &Ctx, lane: usize) -> Step {
            if self.0.failing_lane == Some(lane) {
                return Err("a lane failed");
            }
            Ok(OpOutput::Finished(Some(1)))
        }
    }
    impl PipeOperator<Numbers> for Keep {
        fn name(&self) -> &str {
            "keep"
        }
        fn pipe(&self, _: &Ctx, _: usize, input: Option<usize>) -> Step {
            let kept = input.expect("one page of one call");
            self.0.kept.fetch_add(kept, Ordering::Relaxed);
            Ok(OpOutput::PipeSinkNeedsMore)
        }
        fn implicit_source(&self) -> Option<SharedSourceOp<Numbers>> {
            Some(Arc::new(Kept(self.0.clone())))
        }
    }
    impl SourceOperator<Numbers> for Kept {
        fn name(&self) -> &str {
            "kept"
        }
        fn frontend(&self) -> Vec<TaskGroup<Numbers>> {
            let prepare = self.0.group(3, |counts| {
                Counts::is(&counts.kept, counts.lanes);
                counts.prepared.fetch_add(1, Ordering::Relaxed);
            });
            let counts = self.0.clone();
            let publish = Continuation::new("publish", move |_: &Ctx| {
                Counts::is(&counts.prepared, 3);
                assert!(!counts.ready.swap(true, Ordering::Relaxed));
                Ok(TaskStatus::Finished)
            });
            let task = prepare.task().clone();
            vec![TaskGroup::with_continuation("prepare", task, 3, publish)]
        }
        fn source(&self, _: &Ctx, _: usize) -> Step {
            assert!(self.0.ready.load(Ordering::Relaxed));
            Ok(OpOutput::Finished(Some(1)))
        }
    }
    impl SinkOperator<Numbers> for Merge {
        fn name(&self) -> &str {
            "merge"
        }
        fn sink(&self, _: &Ctx, _: usize, input: Option<usize>) -> Step {
            let sunk = input.expect("one page of one call");
            self.0.sunk.fetch_add(sunk, Ordering::Relaxed);
            Ok(OpOutput::PipeSinkNeedsMore)
        }
        fn frontend(&self) -> Vec<TaskGroup<Numbers>> {
            vec![
                self.0.group(5, |counts| {
                    Counts::is(&counts.sunk, counts.lanes);
                    counts.sorted.fetch_add(1, Ordering::Relaxed);
                }),
                self.0.group(1, |counts| {
                    Counts::is(&counts.sorted, 5);
                    counts.merged.fetch_add(1, Ordering::Relaxed);
                }),
            ]
        }
    }

    fn stages(counts: &Arc<Counts>, barriers: Option<HostBarriers>) -> Stages<Numbers> {
        let keep = Arc::new(Keep(counts.clone()));
        let input = PipelineChannel::new(Arc::new(Input(counts.clone())), vec![keep]);
        let pipeline = Pipeline::new("test", vec![input], Arc::new(Merge(counts.clone())));
        let compiled = compile(&pipeline, counts.lanes).unwrap();
        Stages::new(&compiled, barriers).unwrap()
    }

    #[test]
    fn each_stage_starts_when_the_one_before_has_ended_on_all_lanes() {
        for lanes in [1, 2, 7] {
            let counts = Arc::new(Counts {
                lanes,
                ..Counts::default()
            });
            let threads = Threads::default();
            let stages = stages(&counts, (lanes > 1).then(|| threads.barriers()));
            assert_eq!(stages.len(), 5);
            std::thread::scope(|scope| {
                for lane in 0..lanes {
                    let stages = &stages;
                    scope.spawn(move || while stages.step(lane).unwrap() != Turn::Finished {});
                }
            });
            assert!(stages.is_finished());
            Counts::is(&counts.sunk, lanes);
            Counts::is(&counts.merged, 1);
        }
    }

    #[test]
    fn a_lane_leaves_groups_of_tasks_to_the_others_but_no_lane_task() {
        let counts = Arc::new(Counts {
            lanes: 3,
            ..Counts::default()
        });
        let stages = stages(&counts, Some(HostBarriers::for_one_thread()));
        let run = |lane| loop {
            match stages.step_or_leave(lane, true).unwrap() {
                Turn::Ran => {}
                turn => break turn,
            }
        };
        // The second source needs every lane.
        assert_eq!([run(0), run(1)], [Turn::Waits, Turn::Waits]);
        assert_eq!([run(2), run(0)], [Turn::Finished, Turn::Finished]);
        assert!(!stages.is_finished());
        Counts::is(&counts.sorted, 0);
        assert_eq!(run(1), Turn::Finished);
        assert!(stages.is_finished());
        Counts::is(&counts.merged, 1);
        assert_eq!(run(0), Turn::Finished);
    }

    #[test]
    fn no_stage_opens_after_a_lane_failed() {
        let counts = Arc::new(Counts {
            lanes: 2,
            failing_lane: Some(1),
            ..Counts::default()
        });
        let stages = stages(&counts, Some(HostBarriers::for_one_thread()));
        while stages.step(0).unwrap() == Turn::Ran {}
        assert_eq!(stages.step(0), Ok(Turn::Waits));
        assert_eq!(stages.step(1), Err("a lane failed"));
        assert_eq!(stages.step(0), Ok(Turn::Waits));
        assert!(!stages.is_finished());
        Counts::is(&counts.prepared, 0);
    }

    #[test]
    fn a_blocked_lane_is_stepped_again_when_its_operator_resumes_it() {
        #[derive(Default)]
        struct Parked(Mutex<Vec<SharedResumer>>);
        impl SourceOperator<Numbers> for Parked {
            fn name(&self) -> &str {
                "parked"
            }
            fn source(&self, ctx: &Ctx, _: usize) -> Step {
                let mut asked = self.0.lock().unwrap();
                if !asked.is_empty() {
                    return Ok(OpOutput::Finished(Some(1)));
                }
                asked.push(ctx.make_resumer()?);
                Ok(OpOutput::Blocked(asked[0].clone()))
            }
        }
        struct End;
        impl SinkOperator<Numbers> for End {
            fn name(&self) -> &str {
                "end"
            }
            fn sink(&self, _: &Ctx, _: usize, _: Option<usize>) -> Step {
                Ok(OpOutput::PipeSinkNeedsMore)
            }
        }
        let parked = Arc::new(Parked::default());
        let input = PipelineChannel::new(parked.clone(), vec![]);
        let pipeline = Pipeline::new("test", vec![input], Arc::new(End));
        let stages = Stages::new(&compile(&pipeline, 1).unwrap(), None).unwrap();
        assert_eq!(stages.step(0), Ok(Turn::Blocked));
        assert_eq!(stages.step(0), Ok(Turn::Blocked));
        parked.0.lock().unwrap()[0].resume();
        while stages.step(0).unwrap() != Turn::Finished {}
        assert!(stages.is_finished());
    }
}
