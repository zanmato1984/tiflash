//! The columns of a fragment's page.
//!
//! TiForth takes only the host columns an expression of the fragment reads.
//! Every other column stays with the host, and a page only names its rows
//! (`host_rows`). Each member's program sees the slots it was bound to; the
//! page between the members holds the host's columns first and then the
//! results computed so far that a later member or the host still needs.
use super::{
    Failure,
    join::Join,
    plan::{Below, Plan, columns_over},
    stream::{Member, PlannedPipe},
};
use crate::native_type::FieldType;
use arrow_array::RecordBatch;
use arrow_schema::{ArrowError, FieldRef, Schema, SchemaRef};
use broken_pipeline::{BpResult, OpOutput, PipeOperator, PipelineTypes, SharedPipeOp, TaskContext};
use std::sync::{Arc, Mutex, OnceLock};
use tiforth_functions::scalar::ResultType;
use tiforth_memory::HostMemory;
use tiforth_operator::{
    Batch,
    batch_rows::{host_rows, input_rows, materialize, take_rows},
    expression_program::ProgramError,
    slot_projection::SlotProjection,
};
use tiforth_types::{
    BatchPage, ErrorCode, HostPage, LogicalField, Origin, PageColumn, RecordBatchLayout, SqlType,
};

/// Pages of columns that TiFlash declares.
pub(super) struct DeclaredPage {
    pub schema: SchemaRef,
    /// Their SQL types and layouts.
    pub declared: RecordBatchLayout,
}

impl DeclaredPage {
    /// The columns are those of [`columns_over`].
    pub(super) fn over(types: &[FieldType], below: &[Below<'_>]) -> Result<Self, Failure> {
        let columns = columns_over(types, below)?;
        let field = |(id, (ty, _)): (usize, &(ResultType, _))| LogicalField {
            id: id as u64,
            name: "",
            sql_type: ty.sql_type,
            nullable: ty.nullable,
        };
        let fields = columns.iter().enumerate().map(field).collect();
        let layouts = columns.iter().map(|(_, layout)| *layout).collect();
        let declared =
            RecordBatchLayout::from_parts(fields, layouts).map_err(Failure::transport)?;
        let logical = declared.schema().map_err(Failure::transport)?;
        let fields = (0..columns.len()).map(|column| logical.arrow_field(column));
        let fields = fields.collect::<tiforth_types::Result<Vec<_>>>();
        let schema = Arc::new(Schema::new(fields.map_err(Failure::transport)?));
        Ok(Self { schema, declared })
    }
}

/// How the program that reads a host column declares it.
#[derive(Clone)]
pub(crate) struct HostField {
    pub field: FieldRef,
    pub sql_type: SqlType,
}

#[derive(Clone, Copy)]
pub(super) enum ColumnSource<'a> {
    /// A column of the host's page, by its position there.
    Host(usize),
    /// A result of a Projection.
    Result(&'a Plan, usize),
    /// Another column that a member adds: the number of an Expand's level,
    /// whether a row passed a Filter, or a column that a join brings in.
    Added { nullable: bool },
}

/// A column of a page.
#[derive(Clone, Copy)]
pub(super) struct Placed<'a> {
    pub source: ColumnSource<'a>,
    /// An Expand or an outer join makes the column NULL in some rows.
    pub nulled: bool,
}

impl<'a> From<ColumnSource<'a>> for Placed<'a> {
    fn from(source: ColumnSource<'a>) -> Self {
        Self {
            source,
            nulled: false,
        }
    }
}

/// The page the last member hands on, and the host columns the fragment takes.
pub(super) struct Composition<'a> {
    /// The declaration of each host column; `None` when no expression reads it.
    pub hosts: Vec<Option<HostField>>,
    pub page: Vec<Placed<'a>>,
    /// For each order the columns of its page that are the host's, with the same
    /// value in every row: their slots, and which host column.
    pub ordered: Vec<Vec<(usize, usize)>>,
}

pub(super) fn slot<T: Clone>(page: &[T], slot: usize) -> Result<T, Failure> {
    page.get(slot)
        .cloned()
        .ok_or_else(|| Failure::protocol("a TiFlash fragment slot is outside its page"))
}

impl<'a> Composition<'a> {
    pub(super) fn new(width: usize, members: &[Member<'a>]) -> Result<Self, Failure> {
        let page = (0..width).map(|host| ColumnSource::Host(host).into());
        let mut fragment = Self {
            hosts: vec![None; width],
            page: page.collect(),
            ordered: Vec::new(),
        };
        for member in members {
            fragment.page = match *member {
                Member::Limit(_) => continue,
                Member::Expand(levels) => levels.place(&fragment.page)?,
                Member::Join(join) => {
                    fragment.feed(join, false, 0..fragment.page.len())?;
                    join.place(&fragment.page)?
                }
                Member::Expression(planned) => {
                    let declared = planned.plan.prepared.host_fields();
                    fragment.declare(declared, planned.inputs.iter().copied())?;
                    planned.place(&fragment.page)?
                }
                Member::Order(planned) => {
                    fragment.declare(planned.host_fields(), planned.keys.iter().copied())?;
                    fragment.ordered.push(fragment.of_host());
                    let kept = planned.carried.iter();
                    let kept = kept.map(|&kept| slot(&fragment.page, kept));
                    kept.collect::<Result<_, _>>()?
                }
                Member::Window(planned) => {
                    fragment.declare(planned.host_fields(), planned.inputs.iter().copied())?;
                    planned.place(&fragment.page)?
                }
            };
        }
        Ok(fragment)
    }

    fn of_host(&self) -> Vec<(usize, usize)> {
        let host = |(slot, placed): (usize, &Placed<'_>)| match *placed {
            Placed {
                source: ColumnSource::Host(host),
                nulled: false,
            } => Some((slot, host)),
            _ => None,
        };
        self.page.iter().enumerate().filter_map(host).collect()
    }

    /// The columns at `slots` go into `join`, as its build or its probe input.
    pub(super) fn feed(
        &mut self,
        join: &Join,
        build: bool,
        slots: impl ExactSizeIterator<Item = usize>,
    ) -> Result<(), Failure> {
        self.declare(join.input(build).host_fields(), slots)
    }

    /// The columns at `slots` are read as `fields` declares them. The first
    /// reader of a host column says how the fragment takes it.
    pub(super) fn declare(
        &mut self,
        fields: impl ExactSizeIterator<Item = HostField>,
        slots: impl ExactSizeIterator<Item = usize>,
    ) -> Result<(), Failure> {
        if fields.len() != slots.len() {
            return Err(Failure::protocol("wrong TiFlash expression input width"));
        }
        for (field, input) in fields.zip(slots) {
            if let ColumnSource::Host(host) = slot(&self.page, input)?.source {
                self.hosts[host].get_or_insert(field);
            }
        }
        Ok(())
    }

    /// The host's NOT NULL declaration of the page column at `exported`.
    pub(super) fn nullable(&self, exported: usize) -> Result<bool, Failure> {
        let Placed { source, nulled } = slot(&self.page, exported)?;
        let nullable = match source {
            ColumnSource::Host(host) => self.host(host)?.field.is_nullable(),
            ColumnSource::Result(plan, index) => plan.output_nullable[index],
            ColumnSource::Added { nullable } => nullable,
        };
        Ok(nullable || nulled)
    }

    pub(super) fn host(&self, host: usize) -> Result<&HostField, Failure> {
        self.hosts[host]
            .as_ref()
            .ok_or_else(|| Failure::protocol("no TiFlash expression reads an imported column"))
    }

    /// The import declaration of the host's page.
    pub(super) fn import(&self) -> Result<(SchemaRef, Vec<SqlType>), Failure> {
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
            hosts.iter().map(|host| host.sql_type).collect(),
        ))
    }
}

/// What a member hands on for the rows its program kept.
enum Handed {
    /// A Selection: its input page.
    Page,
    /// These columns of its input page, then its results. Those are all
    /// columns of the program's page, or the one at `flag`.
    Results {
        carried: Box<[usize]>,
        flag: Option<usize>,
    },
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
        flags,
        ..
    } = planned;
    let handed = if flags {
        Handed::Results {
            carried: (0..width).collect(),
            flag: Some(inputs.len()),
        }
    } else if plan.prepared.filters() {
        Handed::Page
    } else if plan.outputs.is_empty() {
        return Ok(Arc::new(SlotProjection::<T>::select(carried.into())));
    } else {
        Handed::Results {
            carried: carried.into(),
            flag: None,
        }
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
        // Of fewer rows an operator keeps copies.
        let spare = if kept.is_dense() { page.spare() } else { 0 };
        let next = match &self.handed {
            Handed::Page => kept,
            Handed::Results { carried, flag } => {
                let host = host_rows(&kept, &self.memory)?;
                let results = match flag {
                    None => materialize(out, &self.memory)?,
                    Some(flag) => {
                        let flags = out.page().project(&[*flag])?;
                        let flags = out.with_page(flags).map_err(ProgramError::Layout)?;
                        materialize(&flags, &self.memory)?
                    }
                };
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
        Ok(next
            .with_spare(spare)
            .with_deferred_error(out.deferred_error().cloned()))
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
