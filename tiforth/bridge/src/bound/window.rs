//! A Window of a fragment, as TiFlash describes it.
//!
//! Its input has the rows of each partition on one lane, in the order of the
//! window's keys: a Sort below it sees to that. The keys are columns of the page
//! below. An argument or a bound that is none becomes a column ahead of the
//! functions, and reports what it has to report when a frame uses its row
//! ([`ComputedColumns`]), as Go evaluates it then.
use super::{
    Failure,
    columns::{self, DeclaredPage, HostField, Placed},
    plan::{self, Below, Expr, Field, Plan, Program, host_binding},
    stream,
};
use crate::dag::DagSettings;
use crate::native_error::slice;
use crate::native_type::{FieldType, compared};
use arrow_array::Array;
use arrow_schema::{ArrowError, Field as ArrowField, FieldRef, Schema, SchemaRef};
use broken_pipeline::{OpOutput, PipeOperator, SharedPipeOp, TaskContext};
use std::num::NonZeroUsize;
use std::sync::Arc;
use tiforth_expression::BoundExpression;
use tiforth_functions::{scalar::ScalarSig, window::frame::FrameMode};
use tiforth_host_binding::{
    Constant, Decline, ExprTypeId, RejectedValueText, WindowArgument, WindowCall, WindowContext,
    WireBoundKind, WireField, WireFrame, WireFrameBound, WireFrameKind, frame_geometry,
    window_call,
};
use tiforth_memory::{HostMemory, SystemAllocator};
use tiforth_operator::{
    Batch, TiForthTypes,
    partition_keys::PartitionKey,
    slot_projection::SlotProjection,
    window::{
        self, ComputedColumn, ComputedColumns, FramedAggregate, RangeBoundColumns, RangeBounds,
        WindowPipes,
    },
};
use tiforth_types::{
    DecimalIntermediateLayout, LogicalField, LogicalSchema, PhysicalLayout, RecordBatchLayout,
    SqlKind, SqlType,
};

/// `BoundFlashWindowFunction`.
#[repr(C)]
pub struct NativeFunction {
    /// The tipb `ExprType`.
    tp: i32,
    result: Field,
    /// The roots of its arguments.
    arguments: *const usize,
    argument_count: usize,
}

/// `BoundFlashWindowBound`: one edge of a frame.
#[repr(C)]
pub struct NativeBound {
    /// The tipb `WindowBoundType`.
    kind: i32,
    unbounded: bool,
    /// Of an edge that counts rows.
    offset: u64,
    /// The root of what a RANGE frame compares its key with: the key plus or
    /// minus an offset. Null for any other edge.
    range: *const usize,
}

/// `BoundFlashWindowFrame`.
#[repr(C)]
pub struct NativeFrame {
    /// The tipb `WindowFrameType`.
    kind: i32,
    start: NativeBound,
    end: NativeBound,
}

/// `BoundFlashWindowPlan`. A key is a column that the window reads.
#[repr(C)]
pub struct NativeWindow {
    partition_keys: *const usize,
    partition_count: usize,
    order_keys: *const usize,
    order_count: usize,
    /// Whether the first order key descends.
    descending: bool,
    /// Null for a window without one.
    frame: *const NativeFrame,
    functions: *const NativeFunction,
    function_count: usize,
}

/// The functions that TiDB hands TiFlash.
const PUSHED: [ExprTypeId; 12] = [
    ExprTypeId::ROW_NUMBER,
    ExprTypeId::RANK,
    ExprTypeId::DENSE_RANK,
    ExprTypeId::LEAD,
    ExprTypeId::LAG,
    ExprTypeId::FIRST_VALUE,
    ExprTypeId::LAST_VALUE,
    ExprTypeId::COUNT,
    ExprTypeId::SUM,
    ExprTypeId::AVG,
    ExprTypeId::MIN,
    ExprTypeId::MAX,
];

/// `BoundFlashWindow`: the operator that hands on its input's rows with the
/// results of its functions.
pub struct Window {
    /// How a page of the host has each column that the window reads.
    fields: Box<[HostField]>,
    /// The types of these columns.
    input: Arc<RecordBatchLayout>,
    /// The columns to compute from them, which come right after them.
    computed: Box<[ComputedColumn]>,
    window: window::Window,
    /// The results, as the columns of a plan that only names them.
    results: Plan,
    page_rows: NonZeroUsize,
}

impl Window {
    pub(super) fn results(&self) -> &Plan {
        &self.results
    }
}

/// Bind a window over the columns `types`, which are those of
/// `plan::columns_over`. TiForth declines what it has no operator for.
pub(super) unsafe fn bind(
    native: &NativeWindow,
    types: &[FieldType],
    below: &[Below<'_>],
    exprs: &[Expr],
    page_rows: usize,
    dag: &DagSettings,
) -> Result<Window, Failure> {
    let page = DeclaredPage::over(types, below)?;
    let input = page.declared.schema().map_err(Failure::transport)?;
    let mut reads = Reads {
        program: unsafe { Program::new(exprs, input, dag) }?,
        types,
        input,
        computed: Vec::new(),
    };
    let partition_keys =
        reads.keys(unsafe { slice(native.partition_keys, native.partition_count) }?)?;
    let order_keys = reads.keys(unsafe { slice(native.order_keys, native.order_count) }?)?;

    let context = WindowContext {
        division_increment: reads.program.settings.div_precision_increment,
        high_precision: true,
        // No function of `PUSHED` hashes or refuses a value.
        hash: |_| 0,
        rejected: RejectedValueText {
            enum_or_set: no_text,
            vector: no_text,
        },
    };
    let functions = unsafe { slice(native.functions, native.function_count) }?;
    let mut calls = Vec::with_capacity(functions.len());
    let mut results = Vec::with_capacity(functions.len());
    for (index, function) in functions.iter().enumerate() {
        let tp = ExprTypeId::from_raw(function.tp);
        if tp.is_known() && !PUSHED.contains(&tp) {
            return Err(plan::declined(Decline::Unsupported("window function")));
        }
        let declared = unsafe { function.result.declaration() }?;
        let roots = unsafe { slice(function.arguments, function.argument_count) }?;
        let arguments = reads.arguments(tp, roots, declared)?;
        let call = window_call(tp, &arguments, &declared, &context).map_err(plan::declined)?;
        let ty = match (&call, &arguments[..]) {
            // Its result is one of the argument's values.
            (
                WindowCall::Pick { .. } | WindowCall::Framed(FramedAggregate::MinMax { .. }),
                [WindowArgument::Column { sql_type, .. }, ..],
            ) => *sql_type,
            _ => declared.sql_type().map_err(plan::declined)?,
        };
        results.push(Declared { declared, ty });
        calls.push((call, index.to_string()));
    }

    let frame = unsafe { native.frame.as_ref() };
    let range_bounds = match frame {
        Some(frame) if frame.kind == RANGES && !order_keys.is_empty() => RangeBounds::Columns([
            reads.bound(&frame.start, &order_keys)?,
            reads.bound(&frame.end, &order_keys)?,
        ]),
        _ => RangeBounds::default(),
    };
    let frame = frame.map(NativeFrame::wire).transpose()?;
    let descending = (!order_keys.is_empty()).then_some(native.descending);
    let window = window::Window {
        partition_keys,
        order_keys,
        frame: frame_geometry(frame.as_ref(), descending),
        mode: FrameMode::Pipelined,
        range_bounds,
        functions: calls,
    };
    let (computed, settings) = (reads.computed, reads.program.settings);
    let fields = stream::host_fields(&page.schema, &stream::fsp(input.fields())).collect();
    let page_rows = NonZeroUsize::new(page_rows)
        .ok_or_else(|| Failure::protocol("a TiFlash window with pages of no row"))?;
    let operator = Operator {
        input: page.schema,
        declared: RecordBatchLayout::shared(input),
        computed: computed.into(),
        window,
        page_rows,
        config: Default::default(),
    };
    // What TiForth cannot run, it declines here.
    let memory = HostMemory::new(Arc::new(SystemAllocator));
    let (_, schema) = operator
        .functions(&memory, NonZeroUsize::MIN)
        .map_err(|error| Failure::decline(format!("TiForth has no such window: {error}")))?;
    let first = schema.fields().len() - results.len();
    let results = named_results(&schema.fields()[first..], &results, settings)?;
    Ok(Window {
        fields,
        input: operator.declared,
        computed: operator.computed,
        window: operator.window,
        results,
        page_rows,
    })
}

/// How a plan declares a result, and the type it has here.
struct Declared<'a> {
    declared: WireField<'a>,
    ty: SqlType,
}

/// The results of a window as columns that members above it read.
fn named_results(
    fields: &[FieldRef],
    results: &[Declared<'_>],
    settings: tiforth_functions::statement::StatementSettings,
) -> Result<Plan, Failure> {
    let mut columns = Vec::with_capacity(results.len());
    let mut layouts = Vec::with_capacity(results.len());
    for (id, (field, result)) in fields.iter().zip(results).enumerate() {
        let layout = DecimalIntermediateLayout::from_arrow_field(field)
            .map_err(Failure::transport)?
            .map_or(PhysicalLayout::Default, |(layout, _)| {
                PhysicalLayout::DecimalIntermediate(layout)
            });
        if layout.arrow_data_type(result.ty).ok().as_ref() != Some(field.data_type()) {
            return Err(plan::declined(Decline::Result));
        }
        host_binding()
            .check_output(&result.declared, layout)
            .map_err(plan::declined)?;
        columns.push(LogicalField {
            id: id as u64,
            name: field.name(),
            sql_type: result.ty,
            nullable: field.is_nullable(),
        });
        layouts.push(layout);
    }
    let schema = LogicalSchema::new(&columns)
        .and_then(|schema| schema.with_layouts(&layouts))
        .map_err(Failure::transport)?;
    let outputs = (0..columns.len()).map(|column| {
        let bound = BoundExpression::column(column, schema).map_err(Failure::transport)?;
        Ok((column.to_string(), bound))
    });
    Ok(Plan {
        outputs: outputs.collect::<Result<_, Failure>>()?,
        output_nullable: (results.iter())
            .map(|result| result.declared.declared_nullable())
            .collect(),
        prepared: stream::prepare(schema, None, settings)?,
    })
}

fn no_text(_: &dyn Array, _: usize) -> Result<String, ArrowError> {
    Err(ArrowError::NotYetImplemented(
        "a TiFlash window renders no value".into(),
    ))
}

/// tipb `WindowFrameType`.
const ROWS: i32 = 0;
const RANGES: i32 = 1;

impl NativeFrame {
    fn wire(&self) -> Result<WireFrame, Failure> {
        Ok(WireFrame {
            kind: match self.kind {
                ROWS => WireFrameKind::Rows,
                RANGES => WireFrameKind::Range,
                _ => return Err(plan::declined(Decline::Unsupported("window frame"))),
            },
            start: Some(self.start.wire()?),
            end: Some(self.end.wire()?),
        })
    }
}

impl NativeBound {
    fn wire(&self) -> Result<WireFrameBound, Failure> {
        Ok(WireFrameBound {
            kind: match self.kind {
                0 => WireBoundKind::Following,
                1 => WireBoundKind::Preceding,
                2 => WireBoundKind::CurrentRow,
                _ => return Err(Failure::protocol("unknown TiFlash window bound")),
            },
            unbounded: self.unbounded,
            offset: self.offset,
        })
    }
}

/// The columns that a window reads.
struct Reads<'a> {
    program: Program<'a>,
    /// Of its input, as the host and as TiForth declare them.
    types: &'a [FieldType],
    input: LogicalSchema<'a>,
    computed: Vec<ComputedColumn>,
}

impl<'a> Reads<'a> {
    fn keys(&self, slots: &[usize]) -> Result<Vec<PartitionKey>, Failure> {
        slots.iter().map(|&slot| self.key(slot)).collect()
    }

    fn key(&self, slot: usize) -> Result<PartitionKey, Failure> {
        let (field, ty) = (self.input.fields().get(slot))
            .zip(self.types.get(slot))
            .ok_or_else(|| Failure::protocol("a TiFlash window key outside its input"))?;
        // TiForth compares the bits of a VECTOR, Go its values.
        if matches!(field.sql_type.kind, SqlKind::VectorFloat32 { .. }) {
            return Err(Failure::decline("a window key of type VECTOR".into()));
        }
        Ok(PartitionKey {
            slot,
            sql_type: compared(field.sql_type, ty.collate)?,
        })
    }

    /// The column of the values of `root`: one of the input, or one computed.
    fn column(&mut self, root: usize) -> Result<WindowArgument<'a>, Failure> {
        let declared = self.program.declaration(root)?;
        let expression = self.program.bind(root)?;
        let sql_type = compared(expression.result_type().sql_type, declared.collate)?;
        let slot = match self.program.column(root)? {
            Some(slot) => slot,
            None => {
                self.computed.push(ComputedColumn {
                    name: String::new(),
                    expression,
                });
                self.input.fields().len() + self.computed.len() - 1
            }
        };
        Ok(WindowArgument::Column {
            slot,
            declared,
            sql_type,
        })
    }

    fn arguments(
        &mut self,
        tp: ExprTypeId,
        roots: &[usize],
        result: WireField<'a>,
    ) -> Result<Vec<WindowArgument<'a>>, Failure> {
        let offset = matches!(tp, ExprTypeId::LEAD | ExprTypeId::LAG);
        let mut roots = roots.to_vec();
        if let (true, &[value, _, default]) = (offset, &roots[..])
            && !matches!(self.program.constant(default)?, Some(Constant::Null))
        {
            [roots[0], roots[2]] = self.alike([value, default], result)?;
        }
        let argument = |(index, root)| {
            let constant = match (self.program.constant(root)?, index) {
                (Some(Constant::Null), 2) if offset => None,
                // Go reads a distance that is no number as 0.
                (Some(Constant::Int64(rows)), 1) if offset => {
                    Some(u64::try_from(rows).unwrap_or(0))
                }
                (Some(Constant::Uint64(rows)), 1) if offset => Some(rows),
                (Some(Constant::Null), 1) if offset => Some(0),
                (Some(constant), _)
                    if tp == ExprTypeId::COUNT && !matches!(constant, Constant::Null) =>
                {
                    Some(1)
                }
                _ => return self.column(root),
            };
            Ok(WindowArgument::Constant(constant))
        };
        roots.into_iter().enumerate().map(argument).collect()
    }

    /// The value and the default of a LEAD or LAG, the cells of which make up
    /// one column: both of one type and layout.
    fn alike(&mut self, arms: [usize; 2], result: WireField<'a>) -> Result<[usize; 2], Failure> {
        let [value, default] = [self.program.bind(arms[0])?, self.program.bind(arms[1])?];
        let shape = |arm: &BoundExpression| (arm.result_type().sql_type, arm.physical_layout());
        let scale = |ty: SqlType| match ty.kind {
            SqlKind::Decimal { scale, .. } => Some(scale),
            _ => None,
        };
        let own = shape(&value);
        let declared = result.sql_type().map_err(plan::declined)?;
        if own == shape(&default) && scale(own.0) == scale(declared) {
            return Ok(arms);
        }
        // An IF has the type and the layout for both its branches. This one takes
        // its last branch.
        let never = self.program.add_zero();
        let mut branch = |own, other| {
            let arguments = vec![never, other, own];
            self.program.add_call(ScalarSig::IF_INT, arguments, result)
        };
        Ok([branch(arms[0], arms[1]), branch(arms[1], arms[0])])
    }

    /// The columns that an edge of a RANGE frame compares, if it has an offset.
    fn bound(
        &mut self,
        edge: &NativeBound,
        order_keys: &[PartitionKey],
    ) -> Result<Option<RangeBoundColumns>, Failure> {
        if edge.unbounded || edge.wire()?.kind == WireBoundKind::CurrentRow {
            return Ok(None);
        }
        let (Some(&root), [key]) = (unsafe { edge.range.as_ref() }, order_keys) else {
            return Err(plan::declined(Decline::Unsupported("RANGE frame bound")));
        };
        let bound = self.compared_column(root)?;
        // Go compares both in the type of the bound.
        let key = if family(key.sql_type) == family(bound.sql_type) {
            *key
        } else {
            let declared = self.program.declaration(root)?;
            let column = self.program.add_column(key.slot, self.types[key.slot]);
            let cast = (self.program).add_call(ScalarSig::COALESCE_INT, vec![column], declared);
            self.compared_column(cast)?
        };
        Ok(Some(RangeBoundColumns { key, bound }))
    }

    fn compared_column(&mut self, root: usize) -> Result<PartitionKey, Failure> {
        match self.column(root)? {
            WindowArgument::Column { slot, sql_type, .. } => Ok(PartitionKey { slot, sql_type }),
            WindowArgument::Constant(_) => Err(Failure::protocol("a constant window column")),
        }
    }
}

/// The types that a RANGE frame compares with each other by value.
#[derive(PartialEq)]
enum Family {
    Integer,
    Real,
    Decimal,
    Calendar,
    Duration,
    Other(SqlType),
}

fn family(ty: SqlType) -> Family {
    match ty.kind {
        SqlKind::Boolean
        | SqlKind::Signed { .. }
        | SqlKind::Unsigned { .. }
        | SqlKind::Year { .. } => Family::Integer,
        SqlKind::Float32 | SqlKind::Float64 => Family::Real,
        SqlKind::Decimal { .. } => Family::Decimal,
        SqlKind::Date | SqlKind::DateTime { .. } | SqlKind::Timestamp { .. } => Family::Calendar,
        SqlKind::Duration { .. } => Family::Duration,
        _ => Family::Other(ty),
    }
}

/// A [`Window`] in a fragment.
#[derive(Clone, Copy)]
pub(super) struct PlannedWindow<'a> {
    pub window: &'a Window,
    /// The page columns that it reads, in the order of its input.
    pub inputs: &'a [usize],
    /// The page columns that it hands on, ahead of its results.
    pub carried: &'a [usize],
}

impl<'a> PlannedWindow<'a> {
    pub(super) fn host_fields(&self) -> impl ExactSizeIterator<Item = HostField> + '_ {
        self.window.fields.iter().cloned()
    }

    /// Where the columns of the page handed on come from.
    pub(super) fn place(&self, page: &[Placed<'a>]) -> Result<Vec<Placed<'a>>, Failure> {
        let results = &self.window.results;
        let carried = self.carried.iter().map(|&kept| columns::slot(page, kept));
        let results = (0..results.outputs.len())
            .map(|index| Ok(columns::ColumnSource::Result(results, index).into()));
        carried.chain(results).collect()
    }

    /// The operator over pages of the fields `page`, and the fields of the pages
    /// it hands on.
    pub(super) fn operator(&self, page: &[FieldRef]) -> Result<(Selected, Vec<FieldRef>), Failure> {
        let Window {
            computed,
            window,
            results,
            page_rows,
            ..
        } = self.window;
        let schema = results.result_schema()?;
        let carried = self.carried.iter().map(|&kept| columns::slot(page, kept));
        let handed: Result<Vec<_>, _> = carried
            .chain(schema.fields().iter().cloned().map(Ok))
            .collect();
        // The pages between the functions have one schema, whatever columns of
        // a page hold a NULL that their declaration rules out.
        let columns: Vec<_> = self.inputs.iter().chain(self.carried).copied().collect();
        let nullable = |&column| {
            let field: FieldRef = columns::slot(page, column)?;
            Ok(Arc::new(ArrowField::clone(&field).with_nullable(true)))
        };
        let input = columns.iter().map(nullable);
        let input = Schema::new(input.collect::<Result<Vec<FieldRef>, Failure>>()?);
        let operator = Operator {
            input: Arc::new(input),
            declared: self.window.input.clone(),
            computed: computed.clone(),
            window: window.clone(),
            page_rows: *page_rows,
            config: stream::lane_config(results.prepared.statement()),
        };
        Ok((Selected { operator, columns }, handed?))
    }
}

/// The pipes of a window and the pages that they read.
struct Operator {
    /// The window's columns, and then others that it hands on.
    input: SchemaRef,
    /// Of the window's columns.
    declared: Arc<RecordBatchLayout>,
    computed: Box<[ComputedColumn]>,
    window: window::Window,
    page_rows: NonZeroUsize,
    config: tiforth_operator::expression_program::ExpressionConfig,
}

type Pipes = Vec<SharedPipeOp<TiForthTypes>>;

impl Operator {
    /// The pipes, which charge `memory` for each of `lanes` lanes, and the schema
    /// of the last one's pages: the input, with the computed columns after those
    /// the window declares, and the results.
    fn functions(
        &self,
        memory: &HostMemory,
        lanes: NonZeroUsize,
    ) -> Result<(Pipes, SchemaRef), ArrowError> {
        let mut pipes: Pipes = Vec::new();
        let mut schema = self.input.clone();
        let mut computed = None;
        if !self.computed.is_empty() {
            let columns = ComputedColumns::bind(
                &schema,
                self.declared.schema().map_err(invalid)?,
                &self.computed,
                self.config.clone(),
                lanes,
                &[0],
                memory.clone(),
            )
            .map_err(invalid)?;
            schema = columns.output_schema().clone();
            pipes.push(Arc::new(columns.clone()));
            computed = Some(columns);
        }
        // Without partitions, all rows are on one lane.
        let whole = self.window.partition_keys.is_empty();
        let functions = self.window.pipes::<TiForthTypes>(
            schema.clone(),
            WindowPipes {
                output_page_rows: self.page_rows,
                dop: if whole { NonZeroUsize::MIN } else { lanes },
                input_ids: &[0],
                memory: memory.clone(),
                logical: None,
                computed: computed.as_ref(),
            },
        )?;
        for function in functions {
            schema = function.output_schema().clone();
            pipes.push(if whole {
                Arc::new(FirstLane(Arc::new(function)))
            } else {
                Arc::new(function)
            });
        }
        Ok((pipes, schema))
    }
}

fn invalid(error: impl std::fmt::Debug) -> ArrowError {
    ArrowError::SchemaError(format!("{error:?}"))
}

/// An [`Operator`] of a run, over columns of its fragment's page.
pub(super) struct Selected {
    operator: Operator,
    columns: Vec<usize>,
}

impl Selected {
    /// The pipes of the one execution. Each lane has whole partitions.
    pub(super) fn pipes(self, memory: &HostMemory, lanes: usize) -> Result<Pipes, Failure> {
        let lanes = NonZeroUsize::new(lanes)
            .ok_or_else(|| Failure::protocol("a TiFlash window without a lane"))?;
        let Self { operator, columns } = self;
        let functions = operator.functions(memory, lanes);
        let (functions, schema) = functions.map_err(Failure::run)?;
        let (width, reads) = (columns.len(), operator.declared.schema());
        let reads = reads.map_err(Failure::transport)?.fields().len();
        let carried = reads + operator.computed.len()..width + operator.computed.len();
        let results = carried.end..schema.fields().len();
        let mut pipes: Pipes = Vec::with_capacity(functions.len() + 2);
        let input = SlotProjection::select(columns.into()).with_schema(operator.input.clone());
        pipes.push(Arc::new(input));
        pipes.extend(functions);
        pipes.push(Arc::new(SlotProjection::select(
            carried.chain(results).collect::<Vec<_>>().into(),
        )));
        Ok(pipes)
    }
}

/// A function of a window without partitions, whose rows are all on the first
/// lane. It has no state for another one.
struct FirstLane(SharedPipeOp<TiForthTypes>);

type Ctx = TaskContext<TiForthTypes>;
type Step = Result<OpOutput<Batch>, ArrowError>;

impl PipeOperator<TiForthTypes> for FirstLane {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn pipe(&self, ctx: &Ctx, lane: usize, input: Option<Batch>) -> Step {
        self.0.pipe(ctx, lane, input)
    }

    fn has_drain(&self) -> bool {
        self.0.has_drain()
    }

    fn drain(&self, ctx: &Ctx, lane: usize) -> Step {
        match lane {
            0 => self.0.drain(ctx, lane),
            _ => Ok(OpOutput::Finished(None)),
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::join::runs::{Received, Row, Table, drive, start};
    use super::super::order::{self, Order, PlannedOrder};
    use super::super::plan::{
        CALL, COLUMN, INT64, NULL,
        tests::{bigint, node, plus_one},
    };
    use super::super::stream::{Fragment, Member, PlannedPipe};
    use super::*;
    use crate::host_rows::testing::Host;
    use crate::stages::testing::Threads;
    use tiforth_host_binding::ScalarSig as S;

    const KEY: usize = 0;
    const VALUE: usize = 1;

    fn decimal(width: i32, scale: i32) -> FieldType {
        FieldType {
            tp: 0xf6,
            width,
            decimal: scale,
            ..bigint(0)
        }
    }

    // The expressions of a window over a table. The first ones are its columns.
    const ONE: usize = 2;
    const TWO: usize = 3;
    const KEY_PLUS_ONE: usize = 4;
    const KEY_MINUS_TWO: usize = 5;
    const KEY_PLUS_TWO: usize = 6;
    const KEY_AS_DECIMAL: usize = 7;
    const KEY_TO_TENTHS: usize = 8;
    const KEY_TO_THOUSANDTHS: usize = 9;
    const NOTHING: usize = 10;

    fn expressions() -> [Expr; 11] {
        let leaf = |tag, number| node(bigint(0), tag, number, S::UNSPECIFIED, &[]);
        let call = |ty, signature, operands| node(ty, CALL, 0, signature, operands);
        [
            leaf(COLUMN, KEY as u64),
            leaf(COLUMN, VALUE as u64),
            leaf(INT64, 1),
            leaf(INT64, 2),
            call(bigint(0), S::PLUS_INT, &[KEY, ONE]),
            call(bigint(0), S::MINUS_INT, &[KEY, TWO]),
            call(bigint(0), S::PLUS_INT, &[KEY, TWO]),
            call(decimal(20, 0), S::CAST_INT_AS_DECIMAL, &[KEY]),
            call(decimal(10, 1), S::CAST_INT_AS_DECIMAL, &[KEY]),
            call(decimal(12, 3), S::CAST_INT_AS_DECIMAL, &[KEY]),
            leaf(NULL, 0),
        ]
    }

    pub(in super::super) type Function = (ExprTypeId, FieldType, Vec<usize>);

    fn edge(kind: i32, offset: u64, range: Option<&usize>) -> NativeBound {
        NativeBound {
            kind,
            unbounded: false,
            offset,
            range: range.map_or(std::ptr::null(), std::ptr::from_ref),
        }
    }

    const FOLLOWING: i32 = 0;
    const PRECEDING: i32 = 1;

    /// A window over the columns of a table, on pages of 5 rows. It is ordered by
    /// the key.
    pub(in super::super) fn window(
        partitioned: bool,
        descending: bool,
        frame: Option<NativeFrame>,
        functions: &[Function],
    ) -> Result<Window, Failure> {
        let functions = functions
            .iter()
            .map(|(tp, result, arguments)| NativeFunction {
                tp: tp.raw(),
                result: Field::plain(*result),
                arguments: arguments.as_ptr(),
                argument_count: arguments.len(),
            });
        let functions: Vec<_> = functions.collect();
        let native = NativeWindow {
            partition_keys: &VALUE,
            partition_count: partitioned.into(),
            order_keys: &KEY,
            order_count: 1,
            descending,
            frame: frame.as_ref().map_or(std::ptr::null(), std::ptr::from_ref),
            functions: functions.as_ptr(),
            function_count: functions.len(),
        };
        let (types, below) = ([bigint(0); 2], [Below::HOST; 2]);
        let dag = DagSettings::default();
        unsafe { bind(&native, &types, &below, &expressions(), 5, &dag) }
    }

    fn ordered(keys: usize, descending: &[bool], per_lane: bool) -> Order {
        let types = vec![bigint(0); keys];
        order::bind(
            &types,
            &vec![Below::HOST; keys],
            descending,
            None,
            per_lane,
            5,
        )
        .unwrap()
    }

    fn sorted<'a>(order: &'a Order, keys: &'a [usize]) -> Member<'a> {
        Member::Order(PlannedOrder {
            order,
            keys,
            carried: &[0, 1],
            spill: None,
        })
    }

    pub(in super::super) fn windowed(window: &Window) -> Member<'_> {
        Member::Window(PlannedWindow {
            window,
            inputs: &[0, 1],
            carried: &[0, 1],
        })
    }

    /// What each lane receives, and the failure of the run.
    fn run(
        members: &[Member<'_>],
        width: usize,
        lanes: usize,
        table: &Table,
    ) -> (Vec<Received>, Option<Failure>) {
        let (host, threads) = (Host::default(), Threads::default());
        let mut received = Received::lanes(lanes, 1);
        let exports: Vec<_> = (0..width).collect();
        let fragment = Fragment {
            sources: host.sources(&[false]),
            ..Fragment::of(members, 2, &exports)
        };
        let run = start(fragment, &threads, &mut received);
        let failure = drive(&run, lanes, &host, table, 7);
        drop(run);
        assert_eq!(host.held(), 0);
        (received, failure)
    }

    /// The rows of the table on each of `lanes` lanes, ordered by the value if
    /// the window has partitions, and the key.
    fn input(
        table: &Table,
        lanes: usize,
        per_lane: bool,
        partitioned: bool,
        descending: bool,
    ) -> Vec<Vec<Row>> {
        let rows: Vec<_> = table.rows().collect();
        let mut on = vec![Vec::new(); lanes];
        for (block, rows) in rows.chunks(7).enumerate() {
            on[if per_lane { block % lanes } else { 0 }].extend_from_slice(rows);
        }
        for rows in &mut on {
            rows.sort_by(|a, b| {
                let key = a[KEY].cmp(&b[KEY]);
                let value = if partitioned {
                    a[VALUE].cmp(&b[VALUE])
                } else {
                    std::cmp::Ordering::Equal
                };
                value.then(if descending { key.reverse() } else { key })
            });
        }
        on
    }

    /// Rows that no key tells apart come in any order, but the results of the
    /// functions here do not depend on it.
    fn assert_rows(
        received: &Received,
        expected: &[Row],
        model: impl Fn(&[Option<i64>], usize) -> Row,
        partitioned: bool,
        table: &Table,
        context: &str,
    ) {
        let mut rows = Vec::new();
        let mut from = 0;
        while from < expected.len() {
            let same = |row: &&Row| !partitioned || row[VALUE] == expected[from][VALUE];
            let partition: Vec<_> = expected[from..].iter().take_while(same).collect();
            let keys: Vec<_> = partition.iter().map(|row| row[KEY]).collect();
            for (at, row) in partition.iter().enumerate() {
                let mut row = row[..2].to_vec();
                row.extend(model(&keys, at));
                rows.push(row);
            }
            from += partition.len();
        }
        let all: Vec<_> = table.rows().collect();
        let mut numbers = Vec::new();
        let handed = received.rows.iter().map(|row| {
            let (number, row) = row.split_last().unwrap();
            // A row still has the host's columns of its own.
            assert!(all.contains(&vec![row[0], row[1], *number]), "{context}");
            numbers.push(*number);
            row.to_vec()
        });
        let mut handed: Vec<_> = handed.collect();
        if !partitioned {
            // Nothing orders the values of one key.
            for row in handed.iter_mut().chain(&mut rows) {
                row.remove(VALUE);
            }
        }
        assert_eq!(handed, rows, "{context}");
        numbers.sort();
        numbers.dedup();
        assert_eq!(numbers.len(), rows.len(), "{context}");
        assert!(received.pages.iter().all(|&rows| rows <= 5), "{context}");
    }

    #[test]
    fn functions_run_over_the_partitions_of_each_lane() {
        use ExprTypeId as Tp;
        let functions = [
            (Tp::ROW_NUMBER, bigint(1), vec![]),
            (Tp::RANK, bigint(1), vec![]),
            (Tp::DENSE_RANK, bigint(1), vec![]),
            (Tp::LAG, bigint(0), vec![KEY, TWO, KEY_PLUS_ONE]),
            (Tp::LEAD, bigint(0), vec![KEY_PLUS_ONE, ONE, NOTHING]),
            (Tp::FIRST_VALUE, bigint(0), vec![KEY]),
            (Tp::MAX, bigint(0), vec![KEY]),
            (Tp::COUNT, bigint(1), vec![TWO]),
            (Tp::SUM, decimal(41, 0), vec![KEY_AS_DECIMAL]),
        ];
        let frame = NativeFrame {
            kind: ROWS,
            start: edge(PRECEDING, 1, None),
            end: edge(FOLLOWING, 2, None),
        };
        let bound = window(true, false, Some(frame), &functions).unwrap();
        let model = |keys: &[Option<i64>], at: usize| {
            let ties = keys.iter().take_while(|key| **key != keys[at]).count();
            let mut below = keys[..ties].to_vec();
            below.dedup();
            let frame = &keys[at.saturating_sub(1)..keys.len().min(at + 3)];
            let known: Vec<_> = frame.iter().flatten().copied().collect();
            vec![
                Some(at as i64 + 1),
                Some(ties as i64 + 1),
                Some(below.len() as i64 + 1),
                if at < 2 {
                    keys[at].map(|key| key + 1)
                } else {
                    keys[at - 2]
                },
                keys.get(at + 1).copied().flatten().map(|key| key + 1),
                frame[0],
                known.iter().copied().max(),
                Some(frame.len() as i64),
                (!known.is_empty()).then(|| known.iter().sum()),
            ]
        };
        for (lanes, per_lane) in [(1, false), (3, false), (3, true)] {
            for rows in [0, 5, 200] {
                let context = format!("{lanes} lanes, {rows} rows, {per_lane}");
                let table = Table::new(rows, 13, 1000);
                let order = ordered(2, &[false, false], per_lane);
                let members = [sorted(&order, &[VALUE, KEY]), windowed(&bound)];
                let (received, failure) = run(&members, 2 + functions.len(), lanes, &table);
                assert!(failure.is_none(), "{context}: {failure:?}");
                let expected = input(&table, lanes, per_lane, true, false);
                for (received, expected) in received.iter().zip(&expected) {
                    assert_rows(received, expected, model, true, &table, &context);
                    // Only the last function's rows are the window's.
                    assert_eq!(received.handed_on[1], expected.len(), "{context}");
                }
            }
        }
    }

    /// The key plus or minus an offset bounds the frame.
    #[test]
    fn a_range_frame_has_the_bounds_of_the_host() {
        use ExprTypeId as Tp;
        let functions = [
            (Tp::COUNT, bigint(1), vec![ONE]),
            (Tp::COUNT, bigint(1), vec![KEY]),
            (Tp::MIN, bigint(0), vec![KEY]),
        ];
        let table = Table::new(200, 13, 1000);
        for descending in [false, true] {
            let [start, end] = match descending {
                false => [KEY_MINUS_TWO, KEY_PLUS_TWO],
                true => [KEY_PLUS_TWO, KEY_MINUS_TWO],
            };
            let frame = NativeFrame {
                kind: RANGES,
                start: edge(PRECEDING, 2, Some(&start)),
                end: edge(FOLLOWING, 2, Some(&end)),
            };
            let bound = window(true, descending, Some(frame), &functions).unwrap();
            let order = ordered(2, &[false, descending], false);
            let members = [sorted(&order, &[VALUE, KEY]), windowed(&bound)];
            let (received, failure) = run(&members, 5, 2, &table);
            assert!(failure.is_none(), "{failure:?}");
            let model = |keys: &[Option<i64>], at: usize| {
                let near = |key: &&Option<i64>| match (**key, keys[at]) {
                    (Some(key), Some(own)) => (key - own).abs() <= 2,
                    (key, own) => key == own,
                };
                let frame: Vec<_> = keys.iter().filter(near).copied().collect();
                let known = frame.iter().flatten();
                vec![
                    Some(frame.len() as i64),
                    Some(known.clone().count() as i64),
                    known.min().copied(),
                ]
            };
            let expected = input(&table, 2, false, true, descending);
            let context = format!("descending {descending}");
            assert_rows(&received[0], &expected[0], model, true, &table, &context);
        }
    }

    /// The other members read its results, and a LIMIT ends it.
    #[test]
    fn a_window_without_partitions_runs_on_one_lane() {
        let functions = [(ExprTypeId::ROW_NUMBER, bigint(1), vec![])];
        let bound = window(false, false, None, &functions).unwrap();
        let order = ordered(1, &[false], false);
        let plus_one = plus_one();
        let table = Table::new(100, 13, 1000);
        for lanes in [1, 3] {
            for limit in [8, 1000] {
                let members = [
                    sorted(&order, &[KEY]),
                    windowed(&bound),
                    Member::Expression(PlannedPipe::new(&plus_one, &[2], &[0, 1])),
                    Member::Limit(limit),
                ];
                let (received, failure) = run(&members, 3, lanes, &table);
                assert!(failure.is_none(), "{failure:?}");
                let mut expected = input(&table, lanes, false, false, false).swap_remove(0);
                expected.truncate(limit as usize);
                let model = |_: &[Option<i64>], at: usize| vec![Some(at as i64 + 2)];
                let context = format!("{lanes} lanes, limit {limit}");
                assert_rows(&received[0], &expected, model, false, &table, &context);
                assert!(received[1..].iter().all(|lane| lane.rows.is_empty()));
            }
        }
    }

    /// The values of a LAG and its default become one column of the declared
    /// scale.
    #[test]
    fn a_default_can_have_another_scale() {
        let functions = [
            (
                ExprTypeId::LAG,
                decimal(12, 3),
                vec![KEY_TO_TENTHS, ONE, KEY_TO_THOUSANDTHS],
            ),
            (
                ExprTypeId::LAG,
                decimal(12, 3),
                vec![KEY_TO_TENTHS, ONE, KEY_TO_TENTHS],
            ),
        ];
        let bound = window(true, false, None, &functions).unwrap();
        let order = ordered(2, &[false, false], false);
        let table = Table::new(60, 13, 1000);
        let members = [sorted(&order, &[VALUE, KEY]), windowed(&bound)];
        let (received, failure) = run(&members, 4, 1, &table);
        assert!(failure.is_none(), "{failure:?}");
        let model = |keys: &[Option<i64>], at: usize| {
            let lag = keys[at.saturating_sub(1)].map(|key| key * 1000);
            vec![lag, lag]
        };
        let expected = input(&table, 1, false, true, false);
        assert_rows(&received[0], &expected[0], model, true, &table, "");
    }

    /// A row that no frame uses raises no error.
    #[test]
    fn an_argument_fails_where_a_frame_uses_it() {
        let mut table = Table::new(60, 13, 1000);
        // The last row of its partition.
        table.columns[KEY][17] = Some(i64::MAX);
        let order = ordered(2, &[false, false], false);
        for (tp, fails) in [(ExprTypeId::LAG, false), (ExprTypeId::LEAD, true)] {
            let functions = [(tp, bigint(0), vec![KEY_PLUS_ONE])];
            let bound = window(true, false, None, &functions).unwrap();
            let members = [sorted(&order, &[VALUE, KEY]), windowed(&bound)];
            let (received, failure) = run(&members, 3, 1, &table);
            assert_eq!(failure.is_some(), fails);
            let conditions: &[_] = if fails { &[(1690, false)] } else { &[] };
            assert_eq!(received[0].conditions, conditions);
        }
    }

    #[test]
    fn what_tiforth_has_no_operator_for_is_declined() {
        let count = [(ExprTypeId::COUNT, bigint(1), vec![ONE])];
        let ntile = [(ExprTypeId::NTILE, bigint(0), vec![TWO])];
        let unknown = [(ExprTypeId::from_raw(4999), bigint(0), vec![])];
        let frame = |kind| {
            Some(NativeFrame {
                kind,
                start: edge(PRECEDING, 1, None),
                end: edge(FOLLOWING, 1, None),
            })
        };
        for (functions, frame) in [
            (&ntile, None),
            (&unknown, None),
            // GROUPS, and RANGE without its bounds.
            (&count, frame(2)),
            (&count, frame(RANGES)),
        ] {
            let failure = window(true, false, frame, functions).err().unwrap();
            assert_eq!(failure.origin, b"tiforth_catalog_decline\0", "{failure}");
        }
    }
}
