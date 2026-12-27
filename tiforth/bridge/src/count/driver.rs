//! The BP pipelines of an aggregate, for the lanes of the native scheduler.
use std::sync::Arc;

use broken_pipeline::{
    Pipeline, PipelineChannel, PipelineExec, SharedPipeOp, SharedSinkOp, compile,
};

use super::{Error, Terminals, TiForthTypes};
use crate::stages::{HostBarriers, Stages};

/// The input of an aggregate that the host feeds, and its merge, for each of
/// `inputs` lanes. Several lanes wait for each other at `barriers`.
pub(super) fn build(
    aggregate: &SharedSinkOp<TiForthTypes>,
    terminals: Arc<Terminals>,
    inputs: usize,
    barriers: HostBarriers,
) -> Result<Stages<TiForthTypes>, Error> {
    let input = PipelineChannel::new(terminals, vec![]);
    let pipeline = Pipeline::new("hashagg-input", vec![input], aggregate.clone());
    stages(&pipeline, inputs, Some(barriers))
}

/// The result of the aggregate, once its merge has finished.
pub(super) fn read(
    aggregate: &SharedSinkOp<TiForthTypes>,
    terminals: Arc<Terminals>,
    outputs: usize,
) -> Result<Stages<TiForthTypes>, Error> {
    let source = aggregate
        .implicit_source()
        .ok_or(Error::InvalidState("missing COUNT result source"))?;
    let output = PipelineChannel::new(source, vec![]);
    let pipeline = Pipeline::new("hashagg-output", vec![output], terminals);
    stages(&pipeline, outputs, None)
}

/// An aggregate that hands results on while it reads its input.
pub(super) fn transform(
    pipe: SharedPipeOp<TiForthTypes>,
    terminals: Arc<Terminals>,
) -> Result<Stages<TiForthTypes>, Error> {
    let lanes = terminals.input.len();
    let input = PipelineChannel::new(terminals.clone(), vec![pipe]);
    let pipeline = Pipeline::new("hashagg-transform", vec![input], terminals);
    stages(&pipeline, lanes, None)
}

fn stages(
    pipeline: &Pipeline<TiForthTypes>,
    lanes: usize,
    barriers: Option<HostBarriers>,
) -> Result<Stages<TiForthTypes>, Error> {
    let compiled: PipelineExec<TiForthTypes> = compile(pipeline, lanes).map_err(Error::Compile)?;
    Stages::new(&compiled, barriers).map_err(Error::InvalidState)
}
