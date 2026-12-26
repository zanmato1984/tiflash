//! The columns of a fragment's page.
//!
//! TiForth takes only the host columns an expression of the fragment reads.
//! Every other column stays with the host, and a page only names its rows
//! (`host_rows`). Each member's program sees the slots it was bound to; the
//! page between the members holds the host's columns first and then the
//! results computed so far that a later member or the host still needs.
use super::{Failure, plan::Plan, stream::Member};
use arrow_array::RecordBatch;
use arrow_schema::{ArrowError, Field, FieldRef, Schema, SchemaRef};
use broken_pipeline::{BpResult, OpOutput, PipeOperator, PipelineTypes, SharedPipeOp, TaskContext};
use std::sync::{Arc, Mutex, OnceLock};
use tiforth_memory::HostMemory;
use tiforth_operator::{
    Batch,
    batch_rows::{host_rows, input_rows, materialize, take_rows},
    expression_program::ProgramError,
    slot_projection::SlotProjection,
};
use tiforth_types::{BatchPage, ErrorCode, HostPage, Origin, PageColumn, SqlKind, SqlType};

/// How the first member that reads a host column declares it.
#[derive(Clone)]
pub(crate) struct HostField {
    pub field: FieldRef,
    pub fsp: u8,
}

impl HostField {
    pub(super) fn new(name: &str, ty: SqlType, nullable: bool) -> Result<Self, Failure> {
        let arrow = ty.arrow_data_type().map_err(Failure::transport)?;
        Ok(Self {
            field: Arc::new(Field::new(name, arrow, nullable)),
            fsp: match ty.kind {
                SqlKind::DateTime { fsp } => fsp,
                _ => 0,
            },
        })
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ColumnSource<'a> {
    /// A column of the host's page, by its position there.
    Host(usize),
    /// A result of a Projection.
    Result(&'a Plan, usize),
}

/// The pages between the members, and the host columns the fragment takes.
pub(crate) struct Composition<'a> {
    /// The declaration of each host column; `None` when no member reads it.
    pub hosts: Vec<Option<HostField>>,
    /// The page the last member hands on.
    pub page: Vec<ColumnSource<'a>>,
    /// The page each order of the fragment takes, from the source upward.
    pub ordered: Vec<Vec<ColumnSource<'a>>>,
}

fn slot<T: Copy>(page: &[T], slot: usize) -> Result<T, Failure> {
    page.get(slot)
        .copied()
        .ok_or_else(|| Failure::protocol("a TiFlash fragment slot is outside its page"))
}

impl<'a> Composition<'a> {
    pub(super) fn new(width: usize, members: &[Member<'a>]) -> Result<Self, Failure> {
        let mut hosts = vec![None; width];
        let mut page: Vec<_> = (0..width).map(ColumnSource::Host).collect();
        let mut ordered = Vec::new();
        for member in members {
            let (fields, inputs) = match member {
                Member::Expression(planned) => (planned.plan.prepared.host_fields(), planned.inputs),
                Member::Order(planned) => (planned.order.host_fields(), planned.keys),
                Member::Limit(_) => continue,
            };
            if fields.len() != inputs.len() {
                return Err(Failure::protocol("wrong TiFlash fragment input width"));
            }
            for (field, &input) in fields.iter().zip(inputs) {
                if let ColumnSource::Host(host) = slot(&page, input)? {
                    hosts[host].get_or_insert_with(|| field.clone());
                }
            }
            let kept = |carried: &[usize]| {
                carried
                    .iter()
                    .map(|&kept| slot(&page, kept))
                    .collect::<Result<Vec<_>, _>>()
            };
            match member {
                Member::Expression(planned) if !planned.plan.prepared.filters() => {
                    let plan = planned.plan;
                    let mut next = kept(planned.carried)?;
                    next.extend((0..plan.outputs.len()).map(|at| ColumnSource::Result(plan, at)));
                    page = next;
                }
                Member::Order(planned) => {
                    let next = kept(planned.carried)?;
                    ordered.push(std::mem::replace(&mut page, next));
                }
                _ => {}
            }
        }
        Ok(Self {
            hosts,
            page,
            ordered,
        })
    }

    /// The schema of the page that the `nth` order of the fragment takes.
    pub(super) fn ordered(&self, nth: usize) -> Result<SchemaRef, Failure> {
        let fields = self.ordered[nth].iter().map(|source| match *source {
            ColumnSource::Host(host) => self.host(host).map(|host| host.field.clone()),
            ColumnSource::Result(plan, index) => Ok(plan.result_schema()?.fields()[index].clone()),
        });
        Ok(Arc::new(Schema::new(
            fields.collect::<Result<Vec<_>, _>>()?,
        )))
    }

    /// The host's NOT NULL declaration of the page column at `exported`.
    pub(super) fn nullable(&self, exported: usize) -> Result<bool, Failure> {
        match slot(&self.page, exported)? {
            ColumnSource::Host(host) => self.host(host).map(|host| host.field.is_nullable()),
            ColumnSource::Result(plan, index) => Ok(plan.output_nullable[index]),
        }
    }

    fn host(&self, host: usize) -> Result<&HostField, Failure> {
        self.hosts[host]
            .as_ref()
            .ok_or_else(|| Failure::protocol("no member of a TiFlash fragment reads an imported column"))
    }

    /// The import declaration of the host's page.
    pub(crate) fn import(&self) -> Result<(SchemaRef, Vec<u8>), Failure> {
        let hosts = (0..self.hosts.len())
            .map(|host| self.host(host))
            .collect::<Result<Vec<_>, _>>()?;
        Ok((
            Arc::new(Schema::new(
                hosts
                    .iter()
                    .map(|host| host.field.clone())
                    .collect::<Vec<_>>(),
            )),
            hosts.iter().map(|host| host.fsp).collect(),
        ))
    }
}

/// What a member hands on for the rows its program kept.
enum Handed {
    /// A Selection: its input page.
    Page,
    /// A Projection: these columns of its input page, then its results.
    Results(Box<[usize]>),
}

/// An expression of a fragment over the fragment's page.
struct Expression<T: PipelineTypes> {
    program: SharedPipeOp<T>,
    /// The columns the program reads, unless it reads the page as it is.
    reads: Option<SlotProjection<T>>,
    handed: Handed,
    /// The schema of the pages handed on, for the schemas they usually have.
    schema: OnceLock<[SchemaRef; 3]>,
    memory: HostMemory,
    /// The page of each lane whose program has more to hand on.
    held: Box<[Mutex<Option<Batch>>]>,
}

/// The pipe that runs `program`, the program of `planned`, over a page of
/// `width` columns.
pub(super) fn over_page<T>(
    planned: PlannedPipe<'_>,
    width: usize,
    memory: HostMemory,
    lanes: usize,
    program: impl FnOnce() -> Result<SharedPipeOp<T>, Failure>,
) -> Result<SharedPipeOp<T>, Failure>
where
    T: PipelineTypes<Batch = Batch> + 'static,
    T::Error: From<ArrowError> + From<ProgramError>,
{
    let PlannedPipe {
        plan,
        inputs,
        carried,
        ..
    } = planned;
    let handed = if plan.prepared.filters() {
        Handed::Page
    } else if plan.outputs.is_empty() {
        return Ok(Arc::new(SlotProjection::<T>::select(carried.into())));
    } else {
        Handed::Results(carried.into())
    };
    let whole = inputs.len() == width && inputs.iter().copied().eq(0..width);
    Ok(Arc::new(Expression {
        program: program()?,
        reads: (!whole).then(|| SlotProjection::select(inputs.into())),
        handed,
        schema: OnceLock::new(),
        memory,
        held: (0..lanes).map(|_| Mutex::default()).collect(),
    }))
}

impl<T> Expression<T>
where
    T: PipelineTypes<Batch = Batch>,
    T::Error: From<ArrowError> + From<ProgramError>,
{
    /// The rows of `page` as the program reads them. The program tracks its
    /// rows from this page. The host's rows wait with the page, for
    /// [`Self::hand_on`].
    fn offered(&self, ctx: &TaskContext<T>, lane: usize, page: &Batch) -> Result<Batch, T::Error> {
        let offered = match &self.reads {
            None => page.clone(),
            Some(reads) => match reads.pipe(ctx, lane, Some(page.clone()))? {
                OpOutput::PipeEven(selected) => selected,
                _ => return Err(unexpected("an input column selection").into()),
            },
        };
        Ok(offered
            .with_origin(Origin::Input)
            .and_then(|offered| offered.with_host(HostPage::default()))
            .map_err(ProgramError::Layout)?)
    }

    fn hand_on(&self, page: &Batch, out: &Batch) -> Result<Batch, ProgramError> {
        let rows = input_rows(out, &self.memory)?
            .ok_or_else(|| unexpected("an expression without its input rows"))?;
        let kept = page.with_rows(rows).map_err(ProgramError::Layout)?;
        let next = match &self.handed {
            Handed::Page => kept,
            Handed::Results(carried) => {
                let host = host_rows(&kept, &self.memory)?;
                let results = materialize(out, &self.memory)?;
                let next = if carried.is_empty() {
                    results.into()
                } else {
                    self.append(carried, &kept, &results)?
                };
                Batch::all(next)
                    .with_host(host)
                    .map_err(ProgramError::Layout)?
            }
        };
        Ok(next.with_deferred_error(out.deferred_error().cloned()))
    }

    fn append(
        &self,
        carried: &[usize],
        kept: &Batch,
        results: &RecordBatch,
    ) -> Result<BatchPage, ArrowError> {
        let page = kept.page();
        let columns = carried
            .iter()
            .map(|&column| match page.column(column) {
                PageColumn::Dense(column) => {
                    take_rows(column, kept.rows(), &self.memory).map(PageColumn::Dense)
                }
                constant => Ok(constant.cloned()),
            })
            .chain(
                results
                    .columns()
                    .iter()
                    .cloned()
                    .map(PageColumn::Dense)
                    .map(Ok),
            )
            .collect::<Result<Vec<_>, _>>()?;
        let (from, computed) = (page.schema_ref(), results.schema_ref());
        let joined = || {
            Arc::new(Schema::new(
                carried
                    .iter()
                    .map(|&column| from.fields()[column].clone())
                    .chain(computed.fields().iter().cloned())
                    .collect::<Vec<_>>(),
            ))
        };
        let [source, result, schema] = self
            .schema
            .get_or_init(|| [from.clone(), computed.clone(), joined()]);
        let schema = if Arc::ptr_eq(source, from) && Arc::ptr_eq(result, computed) {
            schema.clone()
        } else {
            // A physical NULL widened a declaration of this page.
            joined()
        };
        BatchPage::try_new(schema, columns, results.num_rows())
    }
}

fn unexpected(what: &str) -> ArrowError {
    ArrowError::ComputeError(format!("unexpected TiFlash fragment transition: {what}"))
}

impl<T> PipeOperator<T> for Expression<T>
where
    T: PipelineTypes<Batch = Batch>,
    T::Error: From<ArrowError> + From<ProgramError>,
{
    fn name(&self) -> &str {
        self.program.name()
    }

    fn pipe(
        &self,
        ctx: &TaskContext<T>,
        lane: usize,
        input: Option<Batch>,
    ) -> BpResult<OpOutput<Batch>, T> {
        let held = self
            .held
            .get(lane)
            .ok_or(ProgramError::Layout(ErrorCode::IndexOutOfBounds))?;
        let (page, offered) = match input {
            Some(page) => {
                let offered = self.offered(ctx, lane, &page)?;
                (page, Some(offered))
            }
            None => {
                let page = held.lock().unwrap().take();
                (
                    page.ok_or_else(|| unexpected("resumed without a page"))?,
                    None,
                )
            }
        };
        Ok(match self.program.pipe(ctx, lane, offered)? {
            OpOutput::PipeEven(out) => OpOutput::PipeEven(self.hand_on(&page, &out)?),
            OpOutput::SourcePipeHasMore(out) => {
                let next = self.hand_on(&page, &out)?;
                *held.lock().unwrap() = Some(page);
                OpOutput::SourcePipeHasMore(next)
            }
            done => done,
        })
    }
}
