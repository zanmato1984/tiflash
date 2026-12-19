//! One BP task per TiFlash Pipeline worker. The source owns one offered Arrow
//! block. Filter continuations emit new slices of the same input without a read.
use super::{Failure, arrays, memory::FlashMemory, plan::Plan};
use arrow_schema::{ArrowError, Field, Schema, SchemaRef};
use broken_pipeline::{
    OpOutput, PipeOperator, Pipeline, PipelineChannel, SharedPipeOp, SinkOperator, SourceOperator,
    Task, TaskContext, TaskStatus, compile,
    traits::arrow::{ArrowTypes, Batch},
};
use std::{
    ffi::c_void,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};
use tiforth_collation::charset::CharsetCondition;
use tiforth_expression::ReadOnlyWarningBudget;
use tiforth_functions::{
    cast::{CivilTimeZone, IntegerCondition},
    scalar::{ConditionLevel, KernelError},
    statement::{StatementContext, StatementSettings},
};
use tiforth_memory::HostMemory;
use tiforth_operator::{
    expression_program::ExpressionConfig, projection::Projection, selection::SelectionPipe,
};
use tiforth_types::{LogicalSchema, SqlKind, statement::ReportedCondition};

#[repr(C)]
#[derive(Clone, Copy)]
pub struct Sink {
    state: *mut c_void,
    write: unsafe extern "C" fn(*mut c_void, *const arrays::Output, usize, usize) -> i32,
    pipe: unsafe extern "C" fn(*mut c_void),
    condition: unsafe extern "C" fn(*mut c_void, bool, u16, *const u8, *const u8, usize),
}
unsafe impl Send for Sink {}
unsafe impl Sync for Sink {}
fn display(condition: ReportedCondition<'_>) -> Result<Vec<u8>, KernelError> {
    if let Some(integer) = IntegerCondition::from_report(condition) {
        return Ok(match integer {
            IntegerCondition::Truncated(value) => [
                b"Truncated incorrect INTEGER value: '".as_slice(),
                value,
                b"'",
            ]
            .concat(),
            IntegerCondition::OutOfRange { unsigned, prefix } => {
                let ty = if unsigned {
                    b"BIGINT UNSIGNED".as_slice()
                } else {
                    b"BIGINT".as_slice()
                };
                [ty, b" value is out of range in '", prefix, b"'"].concat()
            }
            IntegerCondition::SignedComplement => {
                b"Cast to signed converted positive out-of-range integer to its negative complement"
                    .to_vec()
            }
        });
    }
    if let Some(numeric) = tiforth_functions::cast::NumericCondition::from_report(condition) {
        return Ok(numeric.message());
    }
    match CharsetCondition::from_report(condition) {
        Some(CharsetCondition::CannotConvert { value, from, to }) => Ok([
            b"Cannot convert string '".as_slice(),
            value,
            b"' from ",
            from,
            b" to ",
            to,
        ]
        .concat()),
        Some(CharsetCondition::InvalidCharacter { charset, hex }) => {
            Ok([b"Incorrect ".as_slice(), charset, b" value: '", hex, b"'"].concat())
        }
        _ => Err(KernelError::DiagnosticSink),
    }
}
impl Sink {
    fn report(
        self,
        level: ConditionLevel,
        condition: ReportedCondition<'_>,
    ) -> Result<(), KernelError> {
        let message = display(condition)?;
        unsafe {
            (self.condition)(
                self.state,
                level == ConditionLevel::Warning,
                condition.template.mysql_code,
                condition.template.sqlstate.as_ptr(),
                message.as_ptr(),
                message.len(),
            )
        };
        Ok(())
    }
}
type Ctx = TaskContext<ArrowTypes>;
type Step = Result<OpOutput<Batch>, ArrowError>;
fn invalid(e: impl std::fmt::Display) -> ArrowError {
    ArrowError::ComputeError(e.to_string())
}
struct End {
    offered: Mutex<Option<Option<Batch>>>,
    output: Sink,
    declared: Declared,
}
/// The schema the host declared for the blocks it receives. Every emitted
/// block passes `tiforth_types::slice_as_declared` before the host copies it,
/// so a NULL in a declared NOT NULL column is `NullabilityViolation` rather
/// than a native default. See
/// docs/requirements.md#declared-not-null-at-host-receipt.
enum Declared {
    /// Selection survivors carry the host's input declaration.
    Input(SchemaRef),
    /// Projection results carry the host's NOT NULL flag of each root.
    Outputs {
        nullable: Vec<bool>,
        schema: OnceLock<SchemaRef>,
    },
}
impl Declared {
    fn schema(&self, physical: &Schema) -> Result<&SchemaRef, ArrowError> {
        match self {
            Self::Input(schema) => Ok(schema),
            Self::Outputs { nullable, schema } => {
                if nullable.len() != physical.fields().len() {
                    return Err(invalid("bound output width changed"));
                }
                Ok(schema.get_or_init(|| {
                    Arc::new(Schema::new_with_metadata(
                        physical
                            .fields()
                            .iter()
                            .zip(nullable)
                            .map(|(field, nullable)| {
                                field.as_ref().clone().with_nullable(*nullable)
                            })
                            .collect::<Vec<_>>(),
                        physical.metadata().clone(),
                    ))
                }))
            }
        }
    }
}
impl SourceOperator<ArrowTypes> for End {
    fn name(&self) -> &str {
        "TiFlash native block"
    }
    fn source(&self, _: &Ctx, _: usize) -> Step {
        match self.offered.lock().unwrap().take() {
            Some(Some(b)) => Ok(OpOutput::SourcePipeHasMore(b)),
            Some(None) => Ok(OpOutput::Finished(None)),
            None => Err(invalid("BP read beyond its single native offer")),
        }
    }
}
impl SinkOperator<ArrowTypes> for End {
    fn name(&self) -> &str {
        "TiFlash result block"
    }
    fn sink(&self, _: &Ctx, _: usize, b: Option<Batch>) -> Step {
        let b = b.ok_or_else(|| invalid("unexpected sink resumption"))?;
        let declared = self.declared.schema(b.schema_ref())?;
        let b = tiforth_types::slice_as_declared(declared, &b, 0..b.num_rows())
            .map_err(|code| invalid(format!("TiForth result block: {code:?}")))?;
        let cols = b
            .columns()
            .iter()
            .map(arrays::output)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| invalid(Failure::from(error)))?;
        if unsafe {
            (self.output.write)(self.output.state, cols.as_ptr(), cols.len(), b.num_rows())
        } != 0
        {
            return Err(invalid("native output failed"));
        }
        Ok(OpOutput::PipeSinkNeedsMore)
    }
}
struct Pipe {
    sink: Sink,
    inner: SharedPipeOp<ArrowTypes>,
    done: AtomicBool,
}

impl PipeOperator<ArrowTypes> for Pipe {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn pipe(&self, ctx: &Ctx, tid: usize, input: Option<Batch>) -> Step {
        unsafe { (self.sink.pipe)(self.sink.state) };
        let out = self.inner.pipe(ctx, tid, input)?;
        if matches!(out, OpOutput::PipeEven(_) | OpOutput::PipeSinkNeedsMore) {
            self.done.store(true, Ordering::Relaxed);
        }
        Ok(out)
    }
}
pub struct Run {
    task: Task<ArrowTypes>,
    context: Ctx,
    input: Arc<End>,
    pipe: Arc<Pipe>,
    schema: SchemaRef,
    memory: HostMemory,
    fsp: Vec<u8>,
}
impl Run {
    pub(super) fn start(
        plan: &Plan,
        account: FlashMemory,
        sink: Sink,
        warning_budget: Option<ReadOnlyWarningBudget>,
    ) -> Result<Self, Failure> {
        let memory = HostMemory::new(Arc::new(account));
        let fields = plan.fields();
        let logical = LogicalSchema::new(&fields).map_err(Failure::transport)?;
        let schema = Arc::new(Schema::new(
            fields
                .iter()
                .map(|f| {
                    Ok(Field::new(
                        f.name,
                        f.sql_type.arrow_data_type().map_err(Failure::transport)?,
                        f.nullable,
                    ))
                })
                .collect::<Result<Vec<_>, Failure>>()?,
        ));
        let fsp = fields
            .iter()
            .map(|f| match f.sql_type.kind {
                SqlKind::DateTime { fsp } => fsp,
                _ => 0,
            })
            .collect();
        // The statement snapshot carries the plan's source flags. The bridge
        // receives no statement zone or clock: TiForth evaluates in UTC, and
        // TiFlash routes no clock-dependent call (CURRENT_DATE is unmapped).
        let statement = StatementContext::try_from(StatementSettings {
            flags: plan.flags,
            time_zone: CivilTimeZone::UTC,
            now: None,
            // Go `vardef.DefDivPrecisionIncrement`.
            div_precision_increment: 4,
            default_week_format: None,
            max_allowed_packet: None,
            block_encryption_mode: None,
        })
        .map_err(Failure::transport)?;
        let mut config = ExpressionConfig::default()
            .context(Arc::new(statement))
            .diagnostics(move |_, level, condition| sink.report(level, condition));
        if let Some(budget) = warning_budget {
            config = config.warning_budget(budget);
        }
        let inner: SharedPipeOp<ArrowTypes> = if let Some(selection) = &plan.selection {
            // Native TiFlash filters a whole block per call. Evaluate each
            // predicate over the block's surviving rows, as TiDB does, and
            // hand off the block's survivors together, gathered into one page
            // as native FilterTransformOp copies them.
            Arc::new(
                SelectionPipe::from_bound(selection.clone(), memory.clone(), 1)
                    .with_predicate_major_batch()
                    .with_compacted_survivors()
                    .with_config(config)
                    .map_err(Failure::transport)?,
            )
        } else {
            Arc::new(
                Projection::build_bound(&plan.outputs, logical, memory.clone(), 0)
                    .map_err(Failure::transport)?
                    .with_config(config)
                    .map_err(Failure::transport)?,
            )
        };
        let declared = if plan.selection.is_some() {
            Declared::Input(schema.clone())
        } else {
            Declared::Outputs {
                nullable: plan.output_nullable.clone(),
                schema: OnceLock::new(),
            }
        };
        let input = Arc::new(End {
            offered: Mutex::default(),
            output: sink,
            declared,
        });
        let pipe = Arc::new(Pipe {
            sink,
            inner,
            done: AtomicBool::new(false),
        });
        let compiled = compile(
            &Pipeline::new(
                "TiFlash host expression fragment",
                vec![PipelineChannel::new(input.clone(), vec![pipe.clone()])],
                input.clone(),
            ),
            1,
        )
        .map_err(Failure::transport)?;
        let [stage] = compiled.pipelinexes() else {
            return Err(Failure::transport("expected streaming expression stage"));
        };
        let context = Ctx::new(
            (),
            Arc::new(|| Err(invalid("unexpected block"))),
            Arc::new(|_| Err(invalid("unexpected wait"))),
        );
        Ok(Self {
            task: stage.pipe_exec().task_group().task().clone(),
            context,
            input,
            pipe,
            schema,
            memory,
            fsp,
        })
    }
    pub(super) fn push(&mut self, input: Option<arrays::Page>) -> Result<(), Failure> {
        let eof = input.is_none();
        let batch = input
            .map(|p| {
                arrays::import(Arc::new(p), &self.schema, &self.memory, &self.fsp).map(Arc::new)
            })
            .transpose()?;
        *self.input.offered.lock().unwrap() = Some(batch);
        self.pipe.done.store(false, Ordering::Relaxed);
        loop {
            match self
                .task
                .run(&self.context, 0)
                .map_err(Failure::transport)?
            {
                TaskStatus::Finished if eof => return Ok(()),
                TaskStatus::Continue if !eof && self.pipe.done.load(Ordering::Relaxed) => {
                    return Ok(());
                }
                TaskStatus::Continue if !eof => {}
                _ => return Err(Failure::transport("unexpected BP expression transition")),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::DataType;
    use tiforth_types::ErrorCode;

    fn block(values: Vec<Option<i64>>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("0", DataType::Int64, true)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values))]).unwrap()
    }

    #[test]
    fn projection_result_honours_the_declared_not_null_flag() {
        let declared = Declared::Outputs {
            nullable: vec![false],
            schema: OnceLock::new(),
        };
        let valid = block(vec![Some(1), Some(2)]);
        let schema = declared.schema(valid.schema_ref()).unwrap();
        let received = tiforth_types::slice_as_declared(schema, &valid, 0..2).unwrap();
        assert!(!received.schema_ref().field(0).is_nullable());
        let null = block(vec![Some(1), None]);
        let schema = declared.schema(null.schema_ref()).unwrap();
        assert_eq!(
            tiforth_types::slice_as_declared(schema, &null, 0..2).err(),
            Some(ErrorCode::NullabilityViolation)
        );
        let nullable = Declared::Outputs {
            nullable: vec![true],
            schema: OnceLock::new(),
        };
        let schema = nullable.schema(null.schema_ref()).unwrap();
        assert!(tiforth_types::slice_as_declared(schema, &null, 0..2).is_ok());
    }
}
