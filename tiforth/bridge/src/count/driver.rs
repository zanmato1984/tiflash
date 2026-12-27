//! Drive compiled BP tasks on the native TiFlash scheduler.
use std::any::Any;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use broken_pipeline::{
    Awaiter, OpOutput, Pipeline, PipelineChannel, PipelineExec, Resumer, SharedAwaiter,
    SharedPipeOp, SharedResumer, SharedSinkOp, SharedSourceOp, SourceOperator, TaskContext,
    TaskGroup, TaskHintType, TaskStatus, compile,
};
use tiforth_pipeline::{SinkCompletion, SourceStage, types::Batch};

use super::{Error, Terminals, Types};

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

struct Wait(SharedResumer);

impl Awaiter for Wait {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

// No query, task or cancellation state lives in these immutable factories.
static CPU_CONTEXT: LazyLock<TaskContext<Types>> = LazyLock::new(|| {
    TaskContext::new(
        (),
        Arc::new(|| Ok(Arc::new(Signal::default()))),
        Arc::new(|resumers| {
            let [resumer]: [_; 1] = resumers
                .try_into()
                .map_err(|_| Error::InvalidState("expected one native COUNT endpoint"))?;
            Ok(Arc::new(Wait(resumer)))
        }),
    )
});

// Every scheduled data callback, including terminal EOF, uses the real BP
// data TaskGroup. Each lane owns its wait independently of the other lanes.
pub(super) struct DataTasks {
    group: TaskGroup<Types>,
    waits: Box<[Mutex<Option<SharedAwaiter>>]>,
}

impl DataTasks {
    pub(super) fn new(compiled: &PipelineExec<Types>, lanes: usize) -> Result<Self, Error> {
        let [stage] = compiled.pipelinexes() else {
            return Err(Error::InvalidState("expected one native COUNT data stage"));
        };
        let source = SourceStage::try_new(stage)?;
        if !source.preparations().is_empty() {
            return Err(Error::InvalidState("unexpected native source preparation"));
        }
        let group = stage.pipe_exec().task_group();
        if lanes == 0
            || group.num_tasks() != lanes
            || group.task().hint().kind != TaskHintType::Cpu
            || group.continuation().is_some()
        {
            return Err(Error::InvalidState("unexpected COUNT data task group"));
        }
        let waits = (0..lanes).map(|_| Mutex::new(None)).collect();
        Ok(Self { group, waits })
    }

    pub(super) fn step(&self, lane: usize) -> Result<TaskStatus, Error> {
        let mut pending = self
            .waits
            .get(lane)
            .ok_or(Error::InvalidInput("invalid native COUNT lane"))?
            .lock()
            .unwrap();
        if let Some(awaiter) = pending.as_ref() {
            let wait = awaiter
                .as_any()
                .downcast_ref::<Wait>()
                .ok_or(Error::InvalidState("unknown native COUNT awaiter"))?;
            if !wait.0.is_resumed() {
                return Err(Error::InvalidState("native endpoint was not resumed"));
            }
        }
        *pending = None;
        let status = self.group.task().run(&CPU_CONTEXT, lane)?;
        if let TaskStatus::Blocked(awaiter) = &status {
            *pending = Some(awaiter.clone());
        }
        Ok(status)
    }
}

fn completion(compiled: &PipelineExec<Types>) -> Result<SinkCompletion<'_, Types>, Error> {
    SinkCompletion::try_new(compiled.sink())
        .map_err(|_| Error::InvalidState("unexpected native COUNT backend"))
}

// The implicit source's terminal page still passes through the real BP
// sink. Carry its EOF decision across the parked sink to the native caller.
struct ResultSource {
    inner: SharedSourceOp<Types>,
    terminals: Arc<Terminals>,
}

impl SourceOperator<Types> for ResultSource {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn source(&self, ctx: &TaskContext<Types>, task: usize) -> Result<OpOutput<Batch>, Error> {
        let out = self.inner.source(ctx, task)?;
        let mut slot = self.terminals.output[task].lock().unwrap();
        slot.calls += 1;
        if matches!(out, OpOutput::Finished(_)) {
            slot.eof = true;
        }
        Ok(out)
    }
}

pub(super) fn compile_build(
    aggregate: &SharedSinkOp<Types>,
    terminals: Arc<Terminals>,
    inputs: usize,
    pipes: Vec<SharedPipeOp<Types>>,
) -> Result<(DataTasks, PipelineExec<Types>), Error> {
    let pipeline = Pipeline::new(
        "hashagg-input",
        vec![PipelineChannel::new(terminals, pipes)],
        aggregate.clone(),
    );
    let compiled = compile(&pipeline, inputs).map_err(Error::Compile)?;
    frontend(&compiled)?;
    let data = DataTasks::new(&compiled, inputs)?;
    Ok((data, compiled))
}

pub(super) fn frontend(compiled: &PipelineExec<Types>) -> Result<&TaskGroup<Types>, Error> {
    let [group] = completion(compiled)?.groups() else {
        return Err(Error::InvalidState("expected one COUNT frontend group"));
    };
    if group.task().hint().kind != TaskHintType::Cpu
        || group
            .continuation()
            .is_some_and(|continuation| continuation.hint().kind != TaskHintType::Cpu)
    {
        return Err(Error::InvalidState("expected a CPU COUNT frontend"));
    }
    Ok(group)
}

fn finish_cpu(mut step: impl FnMut() -> Result<TaskStatus, Error>) -> Result<(), Error> {
    loop {
        match step()? {
            TaskStatus::Continue | TaskStatus::Yield => continue,
            TaskStatus::Finished => return Ok(()),
            TaskStatus::Blocked(_) => return Err(Error::InvalidState("COUNT frontend parked")),
            TaskStatus::Cancelled => return Err(Error::Cancelled),
        }
    }
}

pub(super) fn merge_partition(group: &TaskGroup<Types>, partition: usize) -> Result<(), Error> {
    finish_cpu(|| group.task().run(&CPU_CONTEXT, partition))
}

pub(super) fn publish(group: &TaskGroup<Types>) -> Result<(), Error> {
    if let Some(continuation) = group.continuation() {
        finish_cpu(|| continuation.run(&CPU_CONTEXT))?;
    }
    Ok(())
}

pub(super) fn compile_read(
    aggregate: &SharedSinkOp<Types>,
    terminals: Arc<Terminals>,
    outputs: usize,
) -> Result<DataTasks, Error> {
    let source = aggregate
        .implicit_source()
        .ok_or(Error::InvalidState("missing COUNT result source"))?;
    let source = Arc::new(ResultSource {
        inner: source,
        terminals: terminals.clone(),
    });
    let output = Pipeline::new(
        "hashagg-output",
        vec![PipelineChannel::new(source, vec![])],
        terminals,
    );
    let compiled = compile(&output, outputs).map_err(Error::Compile)?;
    if !completion(&compiled)?.groups().is_empty() {
        return Err(Error::InvalidState("unexpected native result frontend"));
    }
    DataTasks::new(&compiled, outputs)
}

pub(super) enum Stage {
    Building {
        data: Box<DataTasks>,
        compiled: PipelineExec<Types>,
        aggregate: SharedSinkOp<Types>,
    },
    Sealed(PipelineExec<Types>, SharedSinkOp<Types>),
    Reading(DataTasks),
    Piping(Arc<DataTasks>),
    Done,
}

impl Stage {
    pub(super) fn new(
        aggregate: SharedSinkOp<Types>,
        terminals: Arc<Terminals>,
    ) -> Result<Self, Error> {
        let (data, compiled) = compile_build(&aggregate, terminals, 1, Vec::new())?;
        Ok(Self::Building {
            data: Box::new(data),
            compiled,
            aggregate,
        })
    }

    pub(super) fn new_pipe(
        pipe: SharedPipeOp<Types>,
        terminals: Arc<Terminals>,
    ) -> Result<Self, Error> {
        Ok(Self::Piping(Self::compile_pipe(pipe, terminals)?))
    }

    pub(super) fn compile_pipe(
        pipe: SharedPipeOp<Types>,
        terminals: Arc<Terminals>,
    ) -> Result<Arc<DataTasks>, Error> {
        let lanes = terminals.input.len();
        let input = Pipeline::new(
            "hashagg-transform",
            vec![PipelineChannel::new(terminals.clone(), vec![pipe])],
            terminals,
        );
        let compiled = compile(&input, lanes).map_err(Error::Compile)?;
        if !completion(&compiled)?.groups().is_empty() {
            return Err(Error::InvalidState("unexpected native transform frontend"));
        }
        Ok(Arc::new(DataTasks::new(&compiled, lanes)?))
    }

    pub(super) fn seal(&mut self) -> Result<(), Error> {
        let Self::Building {
            compiled,
            aggregate,
            ..
        } = std::mem::replace(self, Self::Done)
        else {
            return Err(Error::InvalidState("COUNT build already sealed"));
        };
        *self = Self::Sealed(compiled, aggregate);
        Ok(())
    }

    pub(super) fn merge(&mut self, terminals: Arc<Terminals>) -> Result<(), Error> {
        let Self::Sealed(compiled, aggregate) = std::mem::replace(self, Self::Done) else {
            return Err(Error::InvalidState("COUNT frontend before build EOF"));
        };
        let frontend = frontend(&compiled)?;
        if frontend.num_tasks() != 1 {
            return Err(Error::InvalidState("expected one CPU frontend task"));
        }
        merge_partition(frontend, 0)?;
        publish(frontend)?;
        *self = Self::Reading(compile_read(&aggregate, terminals, 1)?);
        Ok(())
    }
}
