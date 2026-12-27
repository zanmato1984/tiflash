//! A TiFlash join as TiForth's HashJoin runs it.
//!
//! A place counts the columns of the left page and then those of the right one.
//! A key and a filter count within the page of their own input.
use super::{
    Failure,
    columns::{ColumnSource, HostField, Placed, slot},
    plan::{Below, Plan, columns_over},
    slice, stream,
};
use crate::host_rows::{self, Sources};
use crate::native_type::{FieldType, collation};
use crate::spill::{Spill, files::FlashSpillFiles, service::Service};
use arrow_array::RecordBatchOptions;
use arrow_schema::{ArrowError, Schema, SchemaRef};
use broken_pipeline::{
    OpOutput, PipeOperator, SharedPipeOp, SharedSinkOp, SharedSourceOp, SinkOperator, Task,
    TaskContext, TaskGroup, TaskStatus,
};
use std::collections::HashMap;
use std::ffi::c_void;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, OnceLock};
use tiforth_functions::scalar::ResultType;
use tiforth_functions::statement::StatementContext;
use tiforth_memory::HostMemory;
use tiforth_operator::hash_join::{
    BuildSide, HashJoin, HashJoinCounters, HashJoinError, HashJoinExecution, HashJoinPlan,
    HashJoinProbe, HashJoinSpill, HashJoinTemplate, InputColumn, JoinConditions, JoinKey, JoinMode,
    JoinPredicate, KeyEquality, OutputColumn, PairCondition,
};
use tiforth_operator::{Batch, TiForthTypes};
use tiforth_types::{
    BatchPage, ByteSemantics, LogicalField, PageColumn, RecordBatchLayout, SqlKind, SqlType,
};

/// `BoundFlashJoinKey`
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Key {
    left: usize,
    right: usize,
    equality: u32,
    /// Of the comparison of two strings. The columns may be declared with
    /// others.
    collate: i32,
}

/// `BoundFlashJoin`
#[repr(C)]
pub struct NativeJoin {
    mode: u32,
    build_left: bool,
    keys: *const Key,
    key_count: usize,
    /// The Boolean column of an input with what the conditions on that input
    /// alone gave, or `NO_COLUMN`.
    left_filter: usize,
    right_filter: usize,
    /// The conditions on a pair as a Filter, null without one, and the place
    /// of each column it reads.
    conditions: *const Plan,
    condition_places: *const usize,
    condition_place_count: usize,
    /// How many of the conditions, from the first one, are the `=` of an IN.
    in_equalities: usize,
    /// The places of the columns the join returns, `NO_COLUMN` for the mark.
    output: *const usize,
    output_count: usize,
}

const NO_COLUMN: usize = usize::MAX;

/// `BoundFlashJoinMode`
const MODES: [JoinMode; 10] = [
    JoinMode::Inner,
    JoinMode::ProbeOuter,
    JoinMode::BuildOuter,
    JoinMode::FullOuter,
    JoinMode::Semi,
    JoinMode::Anti,
    JoinMode::Mark,
    JoinMode::AntiMark,
    JoinMode::BuildSemi,
    JoinMode::BuildAnti,
];

/// `BoundFlashKeyEquality`
const EQUALITIES: [KeyEquality; 3] = [KeyEquality::Equal, KeyEquality::NullSafe, KeyEquality::In];

fn numbered<T: Copy>(values: &[T], number: u32) -> Result<T, Failure> {
    (values.get(number as usize).copied())
        .ok_or_else(|| Failure::protocol("unknown kind of a TiFlash join"))
}

/// The pages of one input.
pub(super) struct JoinInput {
    pub schema: SchemaRef,
    /// Their SQL types and layouts.
    pub declared: RecordBatchLayout,
}

impl JoinInput {
    /// The type under which `column` is compared: strings compare under the
    /// collation of the comparison, not under their own.
    fn compared(&self, column: usize, collation: ByteSemantics) -> Result<SqlType, Failure> {
        let declared = self.declared.schema().map_err(Failure::transport)?;
        let field = (declared.fields().get(column))
            .ok_or_else(|| Failure::protocol("a TiFlash join key is outside its page"))?;
        Ok(match field.sql_type.kind {
            SqlKind::Binary(_) => SqlType {
                kind: SqlKind::Binary(collation),
            },
            _ => field.sql_type,
        })
    }
}

impl Key {
    fn bind(&self, [left, right]: [&JoinInput; 2]) -> Result<JoinKey, Failure> {
        let semantics = collation(self.collate)?;
        let types = [
            left.compared(self.left, semantics)?,
            right.compared(self.right, semantics)?,
        ];
        Ok(JoinKey {
            left: self.left,
            right: self.right,
            equality: numbered(&EQUALITIES, self.equality)?,
            collation: matches!(types[0].kind, SqlKind::Binary(_)).then_some(semantics),
            types: Some(types),
        })
    }
}

impl NativeJoin {
    /// The core's plan of this join over pages of the left and right input.
    pub(super) unsafe fn plan(&self, inputs: [JoinInput; 2]) -> Result<HashJoinPlan, Failure> {
        let left_width = inputs[0].schema.fields().len();
        let column = |place: usize| match place.checked_sub(left_width) {
            None => InputColumn::left(place),
            Some(slot) => InputColumn::right(slot),
        };
        let keys = unsafe { slice(self.keys, self.key_count) }?;
        let keys = (keys.iter())
            .map(|key| key.bind(inputs.each_ref()))
            .collect::<Result<_, _>>()?;
        let mut pairs = Vec::new();
        if let Some(plan) = unsafe { self.conditions.as_ref() } {
            let places = unsafe { slice(self.condition_places, self.condition_place_count) }?;
            let columns: Box<[_]> = places.iter().map(|&place| column(place)).collect();
            let input = plan.prepared.input().schema().map_err(Failure::transport)?;
            for (at, (_, root)) in plan.outputs.iter().enumerate() {
                let predicate = JoinPredicate::from_bound(columns.clone(), input, root.clone())
                    .map_err(Failure::transport)?;
                pairs.push(if at < self.in_equalities {
                    PairCondition::in_equality(predicate)
                } else {
                    PairCondition::filter(predicate)
                });
            }
        }
        let output = unsafe { slice(self.output, self.output_count) }?;
        let output = output.iter().enumerate().map(|(at, &place)| {
            let column = match place {
                NO_COLUMN => OutputColumn::Match,
                place => OutputColumn::Input(column(place)),
            };
            (column, at.to_string())
        });
        let filter = |column| (column != NO_COLUMN).then_some(column);
        let build_side = if self.build_left {
            BuildSide::Left
        } else {
            BuildSide::Right
        };
        let [left, right] = inputs;
        let conditions = JoinConditions {
            left_filter: filter(self.left_filter),
            right_filter: filter(self.right_filter),
            pairs,
            declared_inputs: [left.declared, right.declared],
        };
        HashJoinPlan::try_new(
            numbered(&MODES, self.mode)?,
            build_side,
            [left.schema, right.schema],
            keys,
            conditions,
            output,
            HashMap::new(),
        )
        .map_err(|error| match error {
            HashJoinError::Key(error) => Failure::decline(format!(
                "TiForth does not compare the keys of a join: {error}"
            )),
            error => Failure::transport(error),
        })
    }
}

/// `BoundFlashJoinPage`: the pages of one input.
#[repr(C)]
pub struct NativePage<'a> {
    /// The columns as `tiflash_bind_plan` takes them.
    types: *const FieldType,
    results: *const Below<'a>,
    width: usize,
    /// Of the columns that stay with the host.
    sources: *const *const host_rows::Columns,
    source_count: usize,
}

impl JoinInput {
    unsafe fn new(page: &NativePage<'_>) -> Result<Self, Failure> {
        let types = unsafe { slice(page.types, page.width) }?;
        let columns = columns_over(types, unsafe { slice(page.results, page.width) }?)?;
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

/// The pages that a fragment hands to one input of a join.
pub(super) struct JoinPage {
    schema: SchemaRef,
    fsp: Vec<u8>,
}

impl JoinPage {
    fn new(input: &JoinInput) -> Result<Self, Failure> {
        let declared = input.declared.schema().map_err(Failure::transport)?;
        Ok(Self {
            schema: input.schema.clone(),
            fsp: stream::fsp(declared.fields()),
        })
    }

    pub(super) fn host_fields(&self) -> impl ExactSizeIterator<Item = HostField> + '_ {
        stream::host_fields(&self.schema, &self.fsp)
    }

    /// `batch` with the schema that the join was bound with. The pages of a
    /// fragment name their columns otherwise, and one that another member can
    /// make NULL may say that it has no NULL.
    fn declare(&self, batch: &Batch, page: &BatchPage) -> Result<Batch, ArrowError> {
        let columns = page.columns().map(PageColumn::cloned).collect();
        let options = RecordBatchOptions::new()
            .with_match_field_names(false)
            .with_row_count(Some(page.num_rows()));
        let page = BatchPage::try_new_with_options(self.schema.clone(), columns, options)?;
        batch
            .with_page(page)
            .map_err(|code| ArrowError::ComputeError(format!("a TiFlash join input: {code:?}")))
    }
}

/// `build` and `allowed_build_bytes` of `BoundFlashJoinSpill`: how much of the
/// build input the host leaves in memory.
#[repr(C)]
struct Pressure {
    build: *mut c_void,
    allowed: unsafe extern "C" fn(*mut c_void, usize) -> usize,
}

// SAFETY: `build` is a token that only `allowed` reads, which every lane may
// call.
unsafe impl Send for Pressure {}
unsafe impl Sync for Pressure {}

impl Pressure {
    fn allowed(&self, held: usize) -> usize {
        unsafe { (self.allowed)(self.build, held) }
    }
}

/// `BoundFlashJoinSpill`: where a join puts the partitions that it does not keep
/// in memory. The host hands the files over.
#[repr(C)]
pub struct NativeSpill {
    files: FlashSpillFiles,
    /// How much of the build input stays in memory.
    target_build_bytes: usize,
    pressure: Pressure,
    /// Of a page in the files.
    max_page_rows: usize,
    /// How often a partition is divided again that is still too large.
    max_restore_rounds: u8,
}

impl NativeSpill {
    /// The files' buffers are the lanes' `memory`.
    fn policy(self, memory: HostMemory) -> Result<HashJoinSpill, Failure> {
        let positive = |value| {
            NonZeroUsize::new(value)
                .ok_or_else(|| Failure::protocol("a TiFlash join spills with a limit of zero"))
        };
        let pressure = self.pressure;
        Ok(HashJoinSpill {
            target_build_bytes: positive(self.target_build_bytes)?,
            max_page_rows: positive(self.max_page_rows)?,
            max_restore_rounds: self.max_restore_rounds,
            service: Arc::new(Service(Spill::new(self.files, memory))),
            allowed_build_bytes: Arc::new(move |held| pressure.allowed(held)),
            // The host does not step a cancelled lane again.
            check_cancel: Arc::new(|| Ok(())),
        })
    }
}

/// `BoundFlashJoinStats`: what a join has done so far.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stats {
    /// The rows in the hash tables: those with a key that can match.
    table_rows: u64,
    /// The memory of the hash tables, without the rows.
    table_bytes: u64,
    /// The most memory that the rows of the build input took at a time.
    peak_build_bytes: u64,
    /// The pairs with equal keys, before the conditions on a pair.
    joined_rows: u64,
    spilled: bool,
}

/// `BoundFlashJoinRun`: a join of a query. The run of one fragment builds it,
/// and the run of another one probes it.
pub struct Join {
    mode: JoinMode,
    build_side: BuildSide,
    /// Of the left and the right input.
    pages: [JoinPage; 2],
    sources: [Sources; 2],
    output: Box<[OutputColumn]>,
    output_schema: SchemaRef,
    page_rows: NonZeroUsize,
    /// Of the conditions on a pair.
    statement: Option<Arc<StatementContext>>,
    /// Until the run that builds the join starts.
    plan: Mutex<Option<(HashJoinPlan, Option<NativeSpill>)>>,
    /// Between the starts of the two runs.
    built: Mutex<Option<Arc<HashJoin>>>,
    /// Whether the build input alone decided that the join has no row.
    settled: OnceLock<bool>,
    /// Once the run that builds the join has started.
    counters: OnceLock<HashJoinCounters>,
}

type Ctx = TaskContext<TiForthTypes>;
type Step = Result<OpOutput<Batch>, ArrowError>;

impl Join {
    /// The join hands on pages of up to `page_rows` rows. Without `spill` it
    /// keeps its whole build input in memory.
    pub(super) unsafe fn new(
        native: &NativeJoin,
        [left, right]: [&NativePage<'_>; 2],
        page_rows: usize,
        spill: Option<NativeSpill>,
    ) -> Result<Self, Failure> {
        let inputs = unsafe { [JoinInput::new(left)?, JoinInput::new(right)?] };
        let sources =
            |page: &NativePage<'_>| unsafe { Sources::new(page.sources, page.source_count) };
        let conditions = unsafe { native.conditions.as_ref() };
        let pages = [JoinPage::new(&inputs[0])?, JoinPage::new(&inputs[1])?];
        let plan = unsafe { native.plan(inputs) }?;
        Ok(Self {
            mode: plan.mode,
            build_side: plan.build_side,
            pages,
            sources: [sources(left)?, sources(right)?],
            output: plan.output.clone(),
            output_schema: plan.output_schema.clone(),
            page_rows: NonZeroUsize::new(page_rows)
                .ok_or_else(|| Failure::protocol("a TiFlash join with pages of no row"))?,
            statement: conditions.map(|plan| plan.prepared.statement().clone()),
            plan: Mutex::new(Some((plan, spill))),
            built: Mutex::default(),
            settled: OnceLock::new(),
            counters: OnceLock::new(),
        })
    }

    /// The position of an input among the left and the right one.
    fn side(&self, build: bool) -> usize {
        usize::from((self.build_side == BuildSide::Right) == build)
    }

    pub(super) fn input(&self, build: bool) -> &JoinPage {
        &self.pages[self.side(build)]
    }

    /// The columns of a result page, for a probe page of the columns `page`.
    pub(super) fn place<'a>(&self, page: &[Placed<'a>]) -> Result<Vec<Placed<'a>>, Failure> {
        let probe = self.side(false);
        let columns = self.output.iter().zip(self.output_schema.fields());
        let place = |(column, field): (&OutputColumn, &arrow_schema::FieldRef)| {
            let nullable = field.is_nullable();
            match *column {
                OutputColumn::Input(InputColumn { side, slot: at })
                    if usize::from(side == BuildSide::Right) == probe =>
                {
                    let mut placed = slot(page, at)?;
                    placed.nulled |= nullable;
                    Ok(placed)
                }
                _ => Ok(ColumnSource::Added { nullable }.into()),
            }
        };
        columns.map(place).collect()
    }

    pub(super) fn output_schema(&self) -> &SchemaRef {
        &self.output_schema
    }

    /// The sources of a result page: those of the probe page, then those of the
    /// build input, each if the join returns rows of that side.
    pub(super) fn named(&self) -> Sources {
        use JoinMode::*;
        let (probe, build) = match self.mode {
            Inner | ProbeOuter | BuildOuter | FullOuter => (true, true),
            Semi | Anti | Mark | AntiMark => (true, false),
            BuildSemi | BuildAnti | BuildMark | BuildAntiMark => (false, true),
        };
        let of = |build, returned: bool| {
            let sources = self.sources[self.side(build)].columns();
            sources.iter().filter(move |_| returned)
        };
        of(false, probe).chain(of(true, build)).cloned().collect()
    }

    /// Whether the join has no row whatever the probe input is. The build run
    /// has ended.
    pub(super) fn is_settled(&self) -> bool {
        self.settled.get() == Some(&true)
    }

    pub(super) fn stats(&self) -> Stats {
        let counted = self.counters.get().map(HashJoinCounters::read);
        let counted = counted.unwrap_or_default();
        Stats {
            table_rows: counted.table_rows,
            table_bytes: counted.table_bytes,
            peak_build_bytes: counted.peak_build_bytes,
            joined_rows: counted.joined_rows,
            spilled: counted.spilled,
        }
    }

    /// The sink of the run that builds the join on `lanes` lanes, from the
    /// columns `slots` of its pages.
    pub(super) fn open(
        self: &Arc<Self>,
        lanes: usize,
        slots: Box<[usize]>,
    ) -> Result<SharedSinkOp<TiForthTypes>, Failure> {
        let plan = self.plan.lock().unwrap().take();
        let (plan, spill) =
            plan.ok_or_else(|| Failure::protocol("a TiFlash join is built twice"))?;
        let execution = HashJoinExecution {
            build_tasks: tasks(lanes)?,
            // The probe says how many there are.
            probe_tasks: NonZeroUsize::MIN,
            probe_channels: [0].into(),
            output_rows: self.page_rows,
        };
        let sources = self.sources.each_ref().map(|side| side.columns().to_vec());
        let lane_memory = Arc::new(stream::LaneMemory::default());
        let memory = HostMemory::new(lane_memory.clone());
        let config = self.statement.as_ref().map(stream::lane_config);
        let config = config.unwrap_or_default();
        let spill = spill
            .map(|spill| spill.policy(memory.clone()))
            .transpose()?;
        let table = HashJoinTemplate::bind(plan, execution, spill.is_some())
            .and_then(|join| join.keeping(sources)?.instance(memory, config, spill));
        lane_memory.check_protocol()?;
        let table = Arc::new(table.map_err(|error| Failure::run(error.into()))?);
        self.counters.get_or_init(|| table.counters());
        *self.built.lock().unwrap() = Some(table.clone());
        Ok(Arc::new(Build {
            join: self.clone(),
            table,
            slots,
        }))
    }

    /// The pipe of the run that probes the join on `lanes` lanes.
    pub(super) fn probe(
        self: &Arc<Self>,
        lanes: usize,
    ) -> Result<SharedPipeOp<TiForthTypes>, Failure> {
        let table = self.built.lock().unwrap().take();
        let table = table.ok_or_else(|| Failure::protocol("a TiFlash join without its build"))?;
        let probe = table.probe_by(tasks(lanes)?);
        Ok(Arc::new(Probe {
            join: self.clone(),
            probe: probe.map_err(|error| Failure::run(error.into()))?,
        }))
    }
}

fn tasks(lanes: usize) -> Result<NonZeroUsize, Failure> {
    NonZeroUsize::new(lanes).ok_or_else(|| Failure::protocol("a TiFlash join without a lane"))
}

struct Build {
    join: Arc<Join>,
    table: Arc<HashJoin>,
    slots: Box<[usize]>,
}

impl SinkOperator<TiForthTypes> for Build {
    fn name(&self) -> &str {
        "hash-join-build"
    }

    fn sink(&self, ctx: &Ctx, lane: usize, batch: Option<Batch>) -> Step {
        let declare = |batch: Batch| {
            let page = batch.page().project(&self.slots)?;
            self.join.input(true).declare(&batch, &page)
        };
        let batch = batch.map(declare).transpose()?;
        self.table.sink(ctx, lane, batch)
    }

    /// TiFlash can start a lane of the probe run once the same lane of this run
    /// has ended. So every lane stays until the whole table is there.
    fn frontend(&self) -> Vec<TaskGroup<TiForthTypes>> {
        let mut groups = SinkOperator::<TiForthTypes>::frontend(&*self.table);
        let (join, table) = (self.join.clone(), self.table.clone());
        let settle = Task::new("hash-join-settle", move |_: &Ctx, _| {
            let settled = table.is_settled()?;
            join.settled.get_or_init(|| settled);
            Ok(TaskStatus::Finished)
        });
        groups.push(TaskGroup::new("hash-join-settle", settle, 1));
        groups
    }
}

struct Probe {
    join: Arc<Join>,
    probe: HashJoinProbe,
}

impl PipeOperator<TiForthTypes> for Probe {
    fn name(&self) -> &str {
        PipeOperator::<TiForthTypes>::name(&self.probe)
    }

    fn pipe(&self, ctx: &Ctx, lane: usize, batch: Option<Batch>) -> Step {
        let page = self.join.input(false);
        let batch = batch.map(|batch| page.declare(&batch, batch.page()));
        self.probe.pipe(ctx, lane, batch.transpose()?)
    }

    fn implicit_source(&self) -> Option<SharedSourceOp<TiForthTypes>> {
        self.probe.implicit_source()
    }

    fn has_drain(&self) -> bool {
        PipeOperator::<TiForthTypes>::has_drain(&self.probe)
    }

    fn drain(&self, ctx: &Ctx, lane: usize) -> Step {
        self.probe.drain(ctx, lane)
    }
}

#[cfg(test)]
mod runs;
#[cfg(test)]
mod tests {
    use super::super::plan::tests::{bigint, conditions};
    use super::*;
    use crate::native_type::FieldType;
    use arrow_schema::{Field, Schema};
    use std::mem::{offset_of, size_of};
    use std::sync::Arc;
    use tiforth_host_binding::ScalarSig;
    use tiforth_operator::hash_join::NullCondition;
    use tiforth_types::{LogicalField, LogicalSchema};

    const NOT_NULL: i32 = 1;
    const UNSIGNED: i32 = 32;
    const BINARY: i32 = 63;
    const UTF8MB4_GENERAL_CI: i32 = -45;
    const UTF8MB4_BIN: i32 = -46;

    fn text(collate: i32) -> FieldType {
        FieldType {
            tp: 15,
            collate,
            ..bigint(0)
        }
    }

    /// A page of `columns` and, with `filter`, the outcome of a condition.
    fn input(columns: &[FieldType], filter: bool) -> JoinInput {
        let columns = columns.iter().map(|ty| ty.logical().unwrap());
        let columns = columns.map(|ty| (ty.sql_type, ty.nullable));
        let boolean = SqlType::new(SqlKind::Boolean).unwrap();
        let fields: Vec<_> = (columns.chain(filter.then_some((boolean, true))))
            .enumerate()
            .map(|(id, (sql_type, nullable))| LogicalField {
                id: id as u64,
                name: "",
                sql_type,
                nullable,
            })
            .collect();
        let arrow = |field: &LogicalField<'_>| -> Field {
            field.sql_type.arrow_field("", field.nullable).unwrap()
        };
        JoinInput {
            schema: Arc::new(Schema::new(fields.iter().map(arrow).collect::<Vec<_>>())),
            declared: RecordBatchLayout::new(LogicalSchema::new(&fields).unwrap()),
        }
    }

    pub(super) fn equal(left: usize, right: usize) -> Key {
        Key {
            left,
            right,
            equality: 0,
            collate: BINARY,
        }
    }

    /// An inner join that builds its right input and has no conditions.
    pub(super) fn join(keys: &[Key], output: &[usize]) -> NativeJoin {
        NativeJoin {
            mode: 0,
            build_left: false,
            keys: keys.as_ptr(),
            key_count: keys.len(),
            left_filter: NO_COLUMN,
            right_filter: NO_COLUMN,
            conditions: std::ptr::null(),
            condition_places: std::ptr::null(),
            condition_place_count: 0,
            in_equalities: 0,
            output: output.as_ptr(),
            output_count: output.len(),
        }
    }

    // BoundBridge.h checks the same sizes when compiling the C++ adapter.
    #[test]
    fn bound_flash_join_layout() {
        assert_eq!(size_of::<Key>(), 24);
        assert_eq!(offset_of!(Key, equality), 16);
        assert_eq!(size_of::<NativeJoin>(), 88);
        assert_eq!(offset_of!(NativeJoin, keys), 8);
        assert_eq!(offset_of!(NativeJoin, output), 72);
        assert_eq!(offset_of!(Stats, spilled), 32);
        assert_eq!(size_of::<Stats>(), 40);
        assert_eq!(size_of::<FlashSpillFiles>(), 80);
        assert_eq!(size_of::<NativeSpill>(), 120);
        assert_eq!(offset_of!(NativeSpill, pressure), 88);
        assert_eq!(offset_of!(NativeSpill, max_restore_rounds), 112);
    }

    #[test]
    fn every_mode_builds_either_input_and_returns_its_columns() {
        use JoinMode::*;
        let columns = [bigint(NOT_NULL), bigint(NOT_NULL)];
        let inputs = || [input(&columns, false), input(&columns[..1], false)];
        let keys = [equal(1, 0)];
        // The number of BoundFlashJoinMode, and whether the columns of the
        // probed and of the built input can be NULL, if it returns them.
        let modes = [
            (Inner, Some(false), Some(false)),
            (ProbeOuter, Some(false), Some(true)),
            (BuildOuter, Some(true), Some(false)),
            (FullOuter, Some(true), Some(true)),
            (Semi, Some(false), None),
            (Anti, Some(false), None),
            (Mark, Some(false), None),
            (AntiMark, Some(false), None),
            (BuildSemi, None, Some(false)),
            (BuildAnti, None, Some(false)),
        ];
        for (number, (mode, probed, built)) in modes.into_iter().enumerate() {
            for build_left in [false, true] {
                let [left, right] = if build_left {
                    [built, probed]
                } else {
                    [probed, built]
                };
                let left = left.map(|null| (0, OutputColumn::Input(InputColumn::left(0)), null));
                let right = right.map(|null| (2, OutputColumn::Input(InputColumn::right(0)), null));
                let mark = matches!(mode, Mark | AntiMark).then_some((
                    NO_COLUMN,
                    OutputColumn::Match,
                    false,
                ));
                let returned: Vec<_> = [right, left, mark].into_iter().flatten().collect();
                let places: Vec<_> = returned.iter().map(|column| column.0).collect();
                let native = NativeJoin {
                    mode: number as u32,
                    build_left,
                    ..join(&keys, &places)
                };
                let plan = unsafe { native.plan(inputs()) }.unwrap();
                assert_eq!(plan.mode, mode);
                assert_eq!(plan.build_side == BuildSide::Left, build_left);
                assert_eq!((plan.keys[0].left, plan.keys[0].right), (1, 0));
                assert!(
                    plan.output
                        .iter()
                        .eq(returned.iter().map(|column| &column.1))
                );
                let nullable = plan
                    .output_schema
                    .fields()
                    .iter()
                    .map(|field| field.is_nullable());
                assert!(
                    nullable.eq(returned.iter().map(|column| column.2)),
                    "{mode:?}, builds left: {build_left}"
                );
            }
        }
        let unknown = NativeJoin {
            mode: modes.len() as u32,
            ..join(&keys, &[0])
        };
        let failure = unsafe { unknown.plan(inputs()) }.err().unwrap();
        assert_eq!(failure.origin, b"tiforth_protocol\0");
    }

    /// Strings compare under the collation of the key, whatever their columns
    /// declare. Every other column compares as what it is.
    #[test]
    fn a_key_states_the_types_it_compares() {
        let inputs = || {
            let left = input(&[text(UTF8MB4_BIN), bigint(0)], false);
            [left, input(&[bigint(UNSIGNED), text(BINARY)], false)]
        };
        let ignoring_case = Key {
            collate: UTF8MB4_GENERAL_CI,
            ..equal(0, 1)
        };
        let null_safe = Key {
            equality: 1,
            ..equal(1, 0)
        };
        let keys = [ignoring_case, null_safe];
        let plan = unsafe { join(&keys, &[0]).plan(inputs()) }.unwrap();
        let semantics = collation(UTF8MB4_GENERAL_CI).unwrap();
        assert_eq!(plan.keys[0].collation, Some(semantics));
        assert_eq!(plan.keys[0].equality, KeyEquality::Equal);
        let compared = plan.keys[0].types.unwrap().map(|ty| ty.kind);
        assert_eq!(compared, [SqlKind::Binary(semantics); 2]);

        assert_eq!(plan.keys[1].collation, None);
        assert_eq!(plan.keys[1].equality, KeyEquality::NullSafe);
        let declared = [bigint(0), bigint(UNSIGNED)].map(|ty| ty.logical().unwrap().sql_type);
        assert_eq!(plan.keys[1].types, Some(declared));

        let of_an_in = [Key {
            equality: 2,
            ..equal(1, 0)
        }];
        let native = NativeJoin {
            mode: 5,
            ..join(&of_an_in, &[0])
        };
        let plan = unsafe { native.plan(inputs()) }.unwrap();
        assert_eq!(plan.keys[0].equality, KeyEquality::In);

        for wrong in [
            equal(2, 0),
            Key {
                equality: 3,
                ..equal(1, 0)
            },
        ] {
            let failure = unsafe { join(&[wrong], &[0]).plan(inputs()) }
                .err()
                .unwrap();
            assert_eq!(failure.origin, b"tiforth_protocol\0");
        }
    }

    #[test]
    fn the_equalities_of_an_in_come_before_the_other_conditions() {
        let columns = [bigint(0), bigint(0)];
        // Its columns 0 and 1 are the last of the left and the first of the
        // right page, which lie around the filter column of the left one.
        let program = conditions(&[ScalarSig::EQ_INT, ScalarSig::LT_INT]);
        let places = [1, 3];
        let keys = [equal(0, 1)];
        let native = NativeJoin {
            mode: 7,
            left_filter: 2,
            conditions: &program,
            condition_places: places.as_ptr(),
            condition_place_count: places.len(),
            in_equalities: 1,
            ..join(&keys, &[0, NO_COLUMN])
        };
        let inputs = || [input(&columns, true), input(&columns, false)];
        let plan = unsafe { native.plan(inputs()) }.unwrap();
        assert_eq!(plan.mode, JoinMode::AntiMark);
        assert_eq!(plan.conditions.left_filter, Some(2));
        assert_eq!(plan.conditions.right_filter, None);
        let null: Vec<_> = plan.conditions.pairs.iter().map(|pair| pair.null).collect();
        assert_eq!(null, [NullCondition::Unknown, NullCondition::NoMatch]);

        let short = NativeJoin {
            condition_place_count: 1,
            ..native
        };
        assert!(unsafe { short.plan(inputs()) }.is_err());
    }
}
