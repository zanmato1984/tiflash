//! The BP pipelines of an aggregate, for the lanes of the native scheduler.
use std::sync::Arc;

use broken_pipeline::{
    OpOutput, Pipeline, PipelineChannel, PipelineExec, SharedPipeOp, SharedSinkOp, SharedSourceOp,
    SourceOperator, TaskContext, compile,
};
use tiforth_pipeline::types::Batch;

use super::{Error, Terminals, Types};
use crate::stages::{HostBarriers, Stages};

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

/// The input of the aggregate and its merge, for each of `inputs` lanes.
/// Several lanes wait for each other at `barriers`.
pub(super) fn build(
    aggregate: &SharedSinkOp<Types>,
    terminals: Arc<Terminals>,
    inputs: usize,
    pipes: Vec<SharedPipeOp<Types>>,
    barriers: Option<HostBarriers>,
) -> Result<Stages<Types>, Error> {
    let input = PipelineChannel::new(terminals, pipes);
    let pipeline = Pipeline::new("hashagg-input", vec![input], aggregate.clone());
    stages(&pipeline, inputs, barriers)
}

/// The result of the aggregate, once its merge has finished.
pub(super) fn read(
    aggregate: &SharedSinkOp<Types>,
    terminals: Arc<Terminals>,
    outputs: usize,
) -> Result<Stages<Types>, Error> {
    let source = aggregate
        .implicit_source()
        .ok_or(Error::InvalidState("missing COUNT result source"))?;
    let source = Arc::new(ResultSource {
        inner: source,
        terminals: terminals.clone(),
    });
    let output = PipelineChannel::new(source, vec![]);
    let pipeline = Pipeline::new("hashagg-output", vec![output], terminals);
    stages(&pipeline, outputs, None)
}

/// An aggregate that hands results on while it reads its input.
pub(super) fn transform(
    pipe: SharedPipeOp<Types>,
    terminals: Arc<Terminals>,
) -> Result<Stages<Types>, Error> {
    let lanes = terminals.input.len();
    let input = PipelineChannel::new(terminals.clone(), vec![pipe]);
    let pipeline = Pipeline::new("hashagg-transform", vec![input], terminals);
    stages(&pipeline, lanes, None)
}

fn stages(
    pipeline: &Pipeline<Types>,
    lanes: usize,
    barriers: Option<HostBarriers>,
) -> Result<Stages<Types>, Error> {
    let compiled: PipelineExec<Types> = compile(pipeline, lanes).map_err(Error::Compile)?;
    Stages::new(&compiled, barriers).map_err(Error::InvalidState)
}

pub(super) enum Stage {
    Building(Box<Build>),
    /// The merge has finished.
    Merged(SharedSinkOp<Types>),
    Reading(Stages<Types>),
    Piping(Arc<Stages<Types>>),
    Done,
}

pub(super) struct Build {
    pub(super) stages: Stages<Types>,
    aggregate: SharedSinkOp<Types>,
}

impl Stage {
    pub(super) fn new(
        aggregate: SharedSinkOp<Types>,
        terminals: Arc<Terminals>,
    ) -> Result<Self, Error> {
        let stages = build(&aggregate, terminals, 1, Vec::new(), None)?;
        Ok(Self::Building(Box::new(Build { stages, aggregate })))
    }

    pub(super) fn new_pipe(
        pipe: SharedPipeOp<Types>,
        terminals: Arc<Terminals>,
    ) -> Result<Self, Error> {
        Ok(Self::Piping(Arc::new(transform(pipe, terminals)?)))
    }

    pub(super) fn seal(&mut self) -> Result<(), Error> {
        let Self::Building(build) = std::mem::replace(self, Self::Done) else {
            return Err(Error::InvalidState("COUNT build already sealed"));
        };
        *self = Self::Merged(build.aggregate);
        Ok(())
    }

    pub(super) fn publish(&mut self, terminals: Arc<Terminals>) -> Result<(), Error> {
        let Self::Merged(aggregate) = std::mem::replace(self, Self::Done) else {
            return Err(Error::InvalidState("COUNT result before build EOF"));
        };
        *self = Self::Reading(read(&aggregate, terminals, 1)?);
        Ok(())
    }
}
