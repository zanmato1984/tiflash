//! Run the compiled DOP-one CPU groups on the TiFlash task that owns the
//! corresponding build, frontend or convergent step. Only the two native
//! endpoints can park. Each is resumed by the next native offer or read.
use std::any::Any;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};

use broken_pipeline::traits::arrow::Batch;
use broken_pipeline::{
    Awaiter, OpOutput, Pipeline, PipelineChannel, PipelineExec, Resumer, SharedAwaiter,
    SharedPipeOp, SharedResumer, SharedSinkOp, SharedSourceOp, SourceOperator, TaskContext,
    TaskGroup, TaskHintType, TaskStatus, compile,
};
use tiforth_pipeline::{SinkCompletion, SourceStage};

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
// data TaskGroup. Each instance owns its executor and resumer for one query.
pub(super) struct DataTask {
    group: TaskGroup<Types>,
    wait: Option<SharedAwaiter>,
}

impl DataTask {
    fn new(compiled: &PipelineExec<Types>) -> Result<Self, Error> {
        let [stage] = compiled.pipelinexes() else {
            return Err(Error::InvalidState("expected one native COUNT data stage"));
        };
        let source = SourceStage::try_new(stage)?;
        if !source.preparations().is_empty() {
            return Err(Error::InvalidState("unexpected native source preparation"));
        }
        let group = stage.pipe_exec().task_group();
        if group.num_tasks() != 1
            || group.task().hint().kind != TaskHintType::Cpu
            || group.continuation().is_some()
        {
            return Err(Error::InvalidState("expected a single COUNT data task"));
        }
        Ok(Self { group, wait: None })
    }

    pub(super) fn step(&mut self) -> Result<TaskStatus, Error> {
        if let Some(awaiter) = self.wait.take() {
            let wait = awaiter
                .as_any()
                .downcast_ref::<Wait>()
                .ok_or(Error::InvalidState("unknown native COUNT awaiter"))?;
            if !wait.0.is_resumed() {
                return Err(Error::InvalidState("native endpoint was not resumed"));
            }
        }
        let status = self.group.task().run(&CPU_CONTEXT, 0)?;
        if let TaskStatus::Blocked(awaiter) = &status {
            self.wait = Some(awaiter.clone());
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
        let mut slot = self.terminals.output.lock().unwrap();
        slot.calls += 1;
        if matches!(out, OpOutput::Finished(_)) {
            slot.eof = true;
        }
        Ok(out)
    }
}

pub(super) enum Stage {
    Building {
        data: DataTask,
        compiled: PipelineExec<Types>,
        aggregate: SharedSinkOp<Types>,
    },
    Sealed(PipelineExec<Types>, SharedSinkOp<Types>),
    Reading(DataTask),
    Piping(DataTask),
    Done,
}

impl Stage {
    pub(super) fn new(
        aggregate: SharedSinkOp<Types>,
        terminals: Arc<Terminals>,
    ) -> Result<Self, Error> {
        let input = Pipeline::new(
            "hashagg-input",
            vec![PipelineChannel::new(terminals, vec![])],
            aggregate.clone(),
        );
        let compiled = compile(&input, 1).map_err(Error::Compile)?;
        if completion(&compiled)?.groups().len() != 1 {
            return Err(Error::InvalidState("missing COUNT frontend"));
        }
        let data = DataTask::new(&compiled)?;
        Ok(Self::Building {
            data,
            compiled,
            aggregate,
        })
    }

    pub(super) fn new_pipe(
        pipe: SharedPipeOp<Types>,
        terminals: Arc<Terminals>,
    ) -> Result<Self, Error> {
        let input = Pipeline::new(
            "hashagg-transform",
            vec![PipelineChannel::new(terminals.clone(), vec![pipe])],
            terminals,
        );
        let compiled = compile(&input, 1).map_err(Error::Compile)?;
        if !completion(&compiled)?.groups().is_empty() {
            return Err(Error::InvalidState("unexpected native transform frontend"));
        }
        Ok(Self::Piping(DataTask::new(&compiled)?))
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
        // This is the original aggregate's compiled frontend. Its data tasks
        // and any continuation must finish before requesting its implicit source.
        for group in completion(&compiled)?.groups() {
            if group.num_tasks() != 1
                || group.task().hint().kind != TaskHintType::Cpu
                || group
                    .continuation()
                    .is_some_and(|c| c.hint().kind != TaskHintType::Cpu)
            {
                return Err(Error::InvalidState("expected one CPU frontend task"));
            }
            let finish = |step: &mut dyn FnMut() -> Result<TaskStatus, Error>| loop {
                match step()? {
                    TaskStatus::Continue | TaskStatus::Yield => continue,
                    TaskStatus::Finished => return Ok(()),
                    TaskStatus::Blocked(_) => {
                        return Err(Error::InvalidState("COUNT frontend parked"));
                    }
                    TaskStatus::Cancelled => return Err(Error::Cancelled),
                }
            };
            finish(&mut || group.task().run(&CPU_CONTEXT, 0))?;
            if let Some(cont) = group.continuation() {
                finish(&mut || cont.run(&CPU_CONTEXT))?;
            }
        }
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
        let compiled = compile(&output, 1).map_err(Error::Compile)?;
        if !completion(&compiled)?.groups().is_empty() {
            return Err(Error::InvalidState("unexpected native result frontend"));
        }
        let data = DataTask::new(&compiled)?;
        *self = Self::Reading(data);
        Ok(())
    }
}
