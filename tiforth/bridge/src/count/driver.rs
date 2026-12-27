//! The BP pipelines of an aggregate, for the lanes of the native scheduler.
use std::sync::Arc;

use broken_pipeline::{
    Pipeline, PipelineChannel, PipelineExec, SharedPipeOp, SharedSinkOp, compile,
};

use super::{Error, Terminals, Types};
use crate::stages::{HostBarriers, Stages};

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
