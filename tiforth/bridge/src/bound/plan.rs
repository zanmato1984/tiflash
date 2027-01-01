//! Describe the host's postorder expression array to TiForth's shared binding
//! (`tiforth-host-binding`). The shared tree walk derives every call's
//! options, its consuming signature, Go's overflow diagnostic text and the
//! Selection truth rule; this bridge only reads what the plan states and
//! lowers its columns and constants.
use super::{
    Failure, UnsupportedOperator,
    native_type::FieldType,
    slice,
    stream::{self, Prepared},
};
use crate::dag::DagSettings;
use arrow_buffer::i256;
use arrow_schema::Schema;
use std::borrow::Cow;
use std::ffi::{CStr, c_char};
use std::sync::OnceLock;
use tiforth_expression::BoundExpression;
use tiforth_functions::{
    scalar::{BOOLEAN, ResultType, SessionCapabilities},
    statement::StatementSettings,
};
use tiforth_host_binding::{
    CallMetadata, CarrierSupport, Constant, ConstantError, ConstantKind, ConstantValue,
    DecimalCarrier, Decline, HostBinding, HostTree, NodeBinding, NodeKind, ScalarSig, TreeError,
    WireField,
};
use tiforth_operator::{TiForthTypes, projection::Projection, selection::SelectionPlan};
use tiforth_types::{
    DecimalIntermediate, DecimalIntermediateLayout, LogicalField, LogicalSchema, PhysicalLayout,
    SqlKind, SqlType,
};

/// `BoundFlashField`: a node's tipb `FieldType` on the bound path. It adds
/// the declared charset to `BoundFlashType`, whose layout COUNT shares.
#[repr(C)]
pub struct Field {
    ty: FieldType,
    /// The declared charset, borrowed and NUL-terminated; null or `""` when
    /// the plan omits it.
    charset: *const c_char,
}

impl Field {
    #[cfg(test)]
    pub(super) const fn plain(ty: FieldType) -> Self {
        let charset = std::ptr::null();
        Self { ty, charset }
    }

    pub(super) unsafe fn declaration<'a>(&self) -> Result<WireField<'a>, Failure> {
        Ok(wire_field(self.ty, unsafe { text(self.charset) }?))
    }
}

/// `BoundFlashExpr`, one node of the postorder array.
#[repr(C)]
pub struct Expr {
    field: Field,
    tag: u32,
    signature: i32,
    number: u64,
    /// A constant's bytes, or a call's raw tipb `Expr.val`.
    bytes: *const u8,
    size: usize,
    children: *const usize,
    arity: usize,
}

const MARK: SqlType = SqlType {
    kind: SqlKind::Signed {
        original_bits: 8,
        display_width: None,
    },
};

/// `BoundFlashResult`: an input column that a member below computes in the same
/// fragment.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Below<'a> {
    /// Null for a column of the host, and for one that no expression computes.
    plan: Option<&'a Plan>,
    index: usize,
    /// The result can be NULL though its expression is not.
    nulled: bool,
    /// Without a plan: whether the row passed a Filter. TiForth has a truth value
    /// there, whatever the plan declares.
    truth: bool,
    /// Without a plan: whether the row has a partner in a join, which TiForth
    /// returns as a TINYINT.
    mark: bool,
}

impl<'a> Below<'a> {
    fn result(self) -> Result<Option<(ResultType, PhysicalLayout)>, Failure> {
        let own = match (self.truth, self.mark) {
            (true, _) => Some(BOOLEAN),
            (_, true) => Some(MARK),
            _ => None,
        };
        if let Some(sql_type) = own {
            let ty = ResultType {
                sql_type,
                nullable: self.nulled,
            };
            return Ok(Some((ty, PhysicalLayout::Default)));
        }
        self.plan
            .map(|plan| {
                let (_, bound) = plan.outputs.get(self.index).ok_or_else(|| {
                    Failure::protocol("no such result below a TiFlash expression")
                })?;
                let mut ty = bound.result_type();
                ty.nullable |= self.nulled;
                Ok((ty, bound.physical_layout()))
            })
            .transpose()
    }
}

/// The types and layouts of columns that TiFlash declares as `source`. Each has
/// an entry in `below`. A result of the fragment has the type and layout it has
/// there, as it does as an operand in one expression: a comparison declared
/// BIGINT is a Boolean, and a DECIMAL keeps Go's working words.
pub(super) fn columns_over(
    source: &[FieldType],
    below: &[Below<'_>],
) -> Result<Vec<(ResultType, PhysicalLayout)>, Failure> {
    let host = |ty: &FieldType| host_binding().column(&wire_field(*ty, ""));
    (source.iter().zip(below))
        .map(|(ty, below)| match below.result()? {
            Some(result) => Ok(result),
            None => Ok((host(ty).map_err(declined)?, PhysicalLayout::Default)),
        })
        .collect()
}

/// `BoundFlashExpr::tag`.
pub(super) const COLUMN: u32 = 0;
pub(super) const INT64: u32 = 1;
const UINT64: u32 = 2;
const FLOAT64: u32 = 3;
const BYTES: u32 = 4;
const TIME: u32 = 5;
pub(super) const NULL: u32 = 6;
pub(super) const CALL: u32 = 7;
/// A BIT value's big-endian bytes.
const BIT: u32 = 8;
/// A TIME constant's nanoseconds.
const DURATION: u32 = 9;
/// A DECIMAL constant as Go encodes it: see [`decode_decimal`].
const DECIMAL: u32 = 10;
/// A VECTOR constant as Go stores it: the number of elements, then the elements.
const VECTOR: u32 = 11;
/// The double Go widened a FLOAT value to.
const FLOAT32: u32 = 12;

const ENUM: i32 = 0xf7;
/// Go `mysql.EnumSetAsIntFlag`.
const ENUM_AS_INT_FLAG: u32 = 1 << 21;

/// The declarations the page importer reads (`arrays::import`) and
/// `arrays::output` writes back to TiFlash, by MySQL type code. Go never
/// pushes a SET, BIT or GEOMETRY into an expression.
const CARRIED_CODES: &[i32] = &[
    1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 0xe1, 15, 0xf5, 0xf6, ENUM, 0xf9, 0xfa, 0xfb, 0xfc,
    0xfd, 0xfe,
];
/// A Projection's working DECIMAL result is narrowed to the fitted carrier
/// when it leaves TiForth (`arrays::narrow_output_decimals`).
const TIFLASH_CARRIERS: CarrierSupport =
    CarrierSupport::new(CARRIED_CODES, true, DecimalCarrier::Fitted)
        .with_decimal_outputs(&[DecimalCarrier::Fitted, DecimalCarrier::Working]);

/// TiFlash's process-wide binding: the standard catalog and the declarations
/// this bridge carries. TiFlash's columns hold the digits of a DECIMAL's
/// declared scale only, so TiForth computes with no others.
pub(super) fn host_binding() -> &'static HostBinding {
    static BINDING: OnceLock<HostBinding> = OnceLock::new();
    BINDING.get_or_init(|| HostBinding::new(TIFLASH_CARRIERS).with_declared_decimal_digits())
}

pub struct Plan {
    pub outputs: Vec<(String, BoundExpression)>,
    /// The host's NOT NULL declaration of each Projection output. The
    /// host-receipt check applies it to every emitted block, see
    /// docs/requirements.md#declared-not-null-at-host-receipt.
    pub output_nullable: Vec<bool>,
    /// Everything an execution needs that can fail, checked during planning.
    pub prepared: Prepared,
}

impl Plan {
    /// The fields of a Projection's results inside a fragment.
    pub(crate) fn result_schema(&self) -> Result<Schema, Failure> {
        Projection::<TiForthTypes>::bound_output_schema(&self.outputs).map_err(Failure::transport)
    }
}

fn fields(source: &[(String, ResultType)]) -> Vec<LogicalField<'_>> {
    source
        .iter()
        .enumerate()
        .map(|(i, (name, t))| LogicalField {
            id: i as u64,
            name,
            sql_type: t.sql_type,
            nullable: t.nullable,
        })
        .collect()
}

unsafe fn text<'a>(p: *const c_char) -> Result<&'a str, Failure> {
    if p.is_null() {
        return Ok("");
    }
    unsafe { CStr::from_ptr(p) }
        .to_str()
        .map_err(Failure::transport)
}

pub(super) fn wire_field(ty: FieldType, charset: &str) -> WireField<'_> {
    let mut wire = ty.wire();
    // Go pushes an ENUM only as the operand of a CAST from its number, and
    // its number is all that TiFlash stores.
    if wire.code == ENUM {
        wire.flags |= ENUM_AS_INT_FLAG;
        // `FieldType` has no member count, so any number that fits is one.
        wire.elems = usize::from(u16::MAX);
    }
    WireField {
        ty: wire,
        collate: ty.collate,
        charset,
    }
}

pub(super) fn declined(decline: Decline) -> Failure {
    Failure::declined(&decline)
}

fn tree_failure(error: TreeError<Failure>) -> Failure {
    match error {
        TreeError::Declined(decline) => declined(decline),
        TreeError::Host(failure) => failure,
        TreeError::Expression(error) => Failure::transport(error),
    }
}

/// Go's `codec.EncodeDecimal`: the precision and the scale of the value itself,
/// then its digits in groups of nine from the point outwards. The first byte's
/// top bit is flipped, and every byte of a negative value.
fn decode_decimal(encoded: &[u8]) -> Option<DecimalIntermediate> {
    const BYTES_OF: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
    let (&[precision, scale], digits) = encoded.split_first_chunk()?;
    let integer = precision.checked_sub(scale)?;
    let negative = digits.first()? & 0x80 == 0;
    let mask = if negative { 0xff } else { 0 };
    let mut digits = digits
        .iter()
        .enumerate()
        .map(|(i, byte)| byte ^ mask ^ if i == 0 { 0x80 } else { 0 });
    let groups = std::iter::once(integer % 9)
        .chain(std::iter::repeat_n(9, usize::from(integer / 9 + scale / 9)))
        .chain(std::iter::once(scale % 9));
    let mut coefficient = i256::ZERO;
    for group in groups {
        let mut value = 0;
        for _ in 0..BYTES_OF[usize::from(group)] {
            value = value << 8 | u32::from(digits.next()?);
        }
        let radix = 10_u32.pow(group.into());
        if value >= radix {
            return None;
        }
        coefficient = coefficient
            .checked_mul(i256::from_i128(radix.into()))?
            .checked_add(i256::from_i128(value.into()))?;
    }
    if digits.next().is_some() {
        return None;
    }
    if negative {
        coefficient = coefficient.wrapping_neg();
    }
    DecimalIntermediate::from_coefficient(coefficient, scale, DecimalIntermediateLayout::Words).ok()
}

/// One node of the host's array, read once.
struct Node<'a> {
    declared: WireField<'a>,
    tag: u32,
    number: u64,
    bytes: &'a [u8],
    signature: ScalarSig,
    children: Cow<'a, [usize]>,
}

impl Node<'_> {
    fn constant(&self) -> Result<Constant<'_>, Failure> {
        Ok(match self.tag {
            NULL => Constant::Null,
            INT64 => Constant::Int64(self.number.cast_signed()),
            // `wire_field` reads an ENUM as its number, so its name is not sent.
            UINT64 if self.declared.ty.code == ENUM => Constant::Enum {
                number: self.number,
                name: &[],
            },
            UINT64 => Constant::Uint64(self.number),
            FLOAT32 => Constant::Float32(f64::from_bits(self.number)),
            FLOAT64 => Constant::Float64(f64::from_bits(self.number)),
            BYTES => Constant::Bytes(self.bytes),
            BIT => Constant::Bit(self.bytes),
            TIME => Constant::Time(self.number),
            DURATION => Constant::Duration(self.number.cast_signed()),
            DECIMAL => Constant::Decimal(
                decode_decimal(self.bytes)
                    .ok_or_else(|| Failure::transport("malformed DECIMAL constant"))?,
            ),
            VECTOR => Constant::Vector(self.bytes),
            _ => return Err(Failure::transport("not a constant")),
        })
    }
}

/// The host's postorder array as the shared walk reads it.
struct Tree<'a> {
    nodes: Vec<Node<'a>>,
    schema: LogicalSchema<'a>,
}

impl<'a> Tree<'a> {
    unsafe fn new(exprs: &'a [Expr], schema: LogicalSchema<'a>) -> Result<Self, Failure> {
        let width = schema.fields().len();
        let mut nodes = Vec::with_capacity(exprs.len());
        for (index, item) in exprs.iter().enumerate() {
            let children = unsafe { slice(item.children, item.arity)? };
            // An operand precedes its call.
            if children.iter().any(|child| *child >= index) {
                return Err(Failure::transport("forward expression reference"));
            }
            let signature = match item.tag {
                CALL => ScalarSig::from_raw(item.signature),
                COLUMN | INT64 | UINT64 | FLOAT32 | FLOAT64 | BYTES | BIT | TIME | DURATION
                | DECIMAL | VECTOR | NULL
                    if children.is_empty() =>
                {
                    ScalarSig::UNSPECIFIED
                }
                _ => return Err(Failure::transport("unknown bound expression encoding")),
            };
            if item.tag == COLUMN && item.number >= width as u64 {
                return Err(Failure::transport(
                    "bound column index is outside the TiFlash child schema",
                ));
            }
            let bytes: &[u8] = match item.tag {
                BYTES | BIT | DECIMAL | VECTOR | CALL => unsafe { slice(item.bytes, item.size)? },
                _ => &[],
            };
            nodes.push(Node {
                declared: unsafe { item.field.declaration() }?,
                tag: item.tag,
                number: item.number,
                bytes,
                signature,
                children: children.into(),
            });
        }
        Ok(Self { nodes, schema })
    }

    fn root(&self, root: usize) -> Result<&Node<'a>, Failure> {
        (self.nodes.get(root)).ok_or_else(|| Failure::transport("missing output"))
    }
}

impl HostTree for Tree<'_> {
    type Node = usize;
    type Error = Failure;

    fn kind(&self, node: usize) -> NodeKind {
        let node = &self.nodes[node];
        match node.tag {
            COLUMN => NodeKind::Column,
            CALL => NodeKind::Call(node.signature),
            BIT => NodeKind::Constant(ConstantKind::BinaryLiteral),
            _ => NodeKind::Constant(ConstantKind::Other),
        }
    }

    fn child_count(&self, node: usize) -> usize {
        self.nodes[node].children.len()
    }

    fn child(&self, node: usize, index: usize) -> usize {
        self.nodes[node].children[index]
    }

    fn declared(&self, node: usize) -> WireField<'_> {
        self.nodes[node].declared
    }

    fn metadata(&self, node: usize) -> CallMetadata<'_> {
        CallMetadata::Raw(self.nodes[node].bytes)
    }

    fn leaf(&mut self, node: usize) -> Result<BoundExpression, Failure> {
        let node = &self.nodes[node];
        if node.tag == COLUMN {
            return BoundExpression::column(node.number as usize, self.schema)
                .map_err(Failure::transport);
        }
        node.constant()?
            .bind(&node.declared)
            .map_err(|error| match error {
                ConstantError::Declaration(decline) => declined(decline),
                ConstantError::Value { .. } => Failure::transport_text(error.to_string()),
            })
    }

    fn constant_value(&self, node: usize) -> Option<ConstantValue> {
        self.nodes[node].constant().ok()?.diagnostic_value()
    }

    fn on_bound(&mut self, _: usize, bound: &NodeBinding) -> Result<(), Failure> {
        if bound.call.requirements().may_suspend() {
            return Err(Failure::operator(UnsupportedOperator::new(
                "TiFlash expression",
                "session services in a synchronous block callback",
            )));
        }
        Ok(())
    }
}

/// The host's expressions over one page, for the request that has them.
pub(super) struct Program<'a> {
    tree: Tree<'a>,
    pub settings: StatementSettings,
}

impl<'a> Program<'a> {
    pub(super) unsafe fn new(
        exprs: &'a [Expr],
        schema: LogicalSchema<'a>,
        dag: &DagSettings,
    ) -> Result<Self, Failure> {
        let tree = unsafe { Tree::new(exprs, schema)? };
        // A nested time operand can need the zone even under an integer root.
        let needs_zone = tree.nodes.iter().any(|node| {
            matches!(node.declared.ty.code, 7 | 10 | 12 | 14 | 17 | 18)
                || node.signature == ScalarSig::CAST_TIME_AS_INT
        });
        let settings = unsafe { dag.settings(needs_zone) }.map_err(Failure::settings)?;
        Ok(Self { tree, settings })
    }

    pub(super) fn declaration(&self, root: usize) -> Result<WireField<'a>, Failure> {
        self.tree.root(root).map(|node| node.declared)
    }

    pub(super) fn bind(&mut self, root: usize) -> Result<BoundExpression, Failure> {
        self.tree.root(root)?;
        let increment = self.settings.div_precision_increment;
        host_binding()
            .bind_tree(
                &mut self.tree,
                root,
                SessionCapabilities::default(),
                increment,
            )
            .map_err(tree_failure)
    }

    fn bind_predicate(&mut self, root: usize) -> Result<BoundExpression, Failure> {
        self.tree.root(root)?;
        let increment = self.settings.div_precision_increment;
        host_binding()
            .bind_predicate(
                &mut self.tree,
                root,
                SessionCapabilities::default(),
                increment,
            )
            .map_err(tree_failure)
    }

    /// The column that `root` is.
    pub(super) fn column(&self, root: usize) -> Result<Option<usize>, Failure> {
        let node = self.tree.root(root)?;
        Ok((node.tag == COLUMN).then_some(node.number as usize))
    }

    /// The constant that `root` is.
    pub(super) fn constant(&self, root: usize) -> Result<Option<Constant<'_>>, Failure> {
        let node = self.tree.root(root)?;
        match node.tag {
            COLUMN | CALL => Ok(None),
            _ => node.constant().map(Some),
        }
    }

    /// Add a reference to the column `slot`, which the host declares as `ty`.
    pub(super) fn add_column(&mut self, slot: usize, ty: FieldType) -> usize {
        self.add(COLUMN, slot as u64, wire_field(ty, ""), Vec::new())
    }

    pub(super) fn add_zero(&mut self) -> usize {
        self.add(INT64, 0, wire_field(FieldType::BIGINT, ""), Vec::new())
    }

    /// Add a call that the host does not state, and return its root.
    pub(super) fn add_call(
        &mut self,
        signature: ScalarSig,
        arguments: Vec<usize>,
        result: WireField<'a>,
    ) -> usize {
        let call = self.add(CALL, 0, result, arguments);
        self.tree.nodes[call].signature = signature;
        call
    }

    fn add(
        &mut self,
        tag: u32,
        number: u64,
        declared: WireField<'a>,
        children: Vec<usize>,
    ) -> usize {
        self.tree.nodes.push(Node {
            declared,
            tag,
            number,
            bytes: &[],
            signature: ScalarSig::UNSPECIFIED,
            children: children.into(),
        });
        self.tree.nodes.len() - 1
    }
}

/// Bind and prepare the plan. A catalog decline can leave the operator
/// native. Invalid bridge input and failures preparing a bound plan fail
/// the statement.
///
/// The columns are those of [`columns_over`].
pub unsafe fn bind_over(
    source: &[FieldType],
    below: &[Below<'_>],
    exprs: &[Expr],
    roots: &[usize],
    filter: bool,
    dag: &DagSettings,
) -> Result<Plan, Failure> {
    let (input, layouts): (Vec<_>, Vec<_>) = (columns_over(source, below)?.into_iter())
        .enumerate()
        .map(|(i, (ty, layout))| ((i.to_string(), ty), layout))
        .unzip();
    let declared = fields(&input);
    let schema = LogicalSchema::new(&declared)
        .and_then(|schema| schema.with_layouts(&layouts))
        .map_err(Failure::transport)?;
    let mut program = unsafe { Program::new(exprs, schema, dag) }?;
    let mut outputs = Vec::with_capacity(roots.len());
    let mut output_nullable = Vec::with_capacity(roots.len());
    for (i, &root) in roots.iter().enumerate() {
        let root_field = program.declaration(root)?;
        let bound = if filter {
            program.bind_predicate(root)?
        } else {
            let bound = program.bind(root)?;
            host_binding()
                .check_output(&root_field, bound.physical_layout())
                .map_err(declined)?;
            bound
        };
        output_nullable.push(root_field.declared_nullable());
        outputs.push((i.to_string(), bound));
    }
    let selection = if filter {
        let predicates: Vec<_> = outputs
            .iter()
            .map(|(_, predicate)| predicate.clone())
            .collect();
        Some(SelectionPlan::compile_local(&predicates, schema).map_err(Failure::transport)?)
    } else {
        None
    };
    let settings = program.settings;
    let prepared = stream::prepare(schema, selection, settings)?;
    Ok(Plan {
        outputs,
        output_nullable,
        prepared,
    })
}

/// [`bind_over`] columns of the host.
#[cfg(test)]
unsafe fn bind(
    source: &[FieldType],
    exprs: &[Expr],
    roots: &[usize],
    filter: bool,
    dag: &DagSettings,
) -> Result<Plan, Failure> {
    unsafe {
        bind_over(
            source,
            &vec![Below::HOST; source.len()],
            exprs,
            roots,
            filter,
            dag,
        )
    }
}

#[cfg(test)]
impl<'a> Below<'a> {
    pub(super) const HOST: Below<'static> = Below {
        plan: None,
        index: 0,
        nulled: false,
        truth: false,
        mark: false,
    };
    pub(super) const PASSED: Below<'static> = Below {
        truth: true,
        ..Self::HOST
    };
    pub(super) const MARK: Below<'static> = Below {
        nulled: true,
        mark: true,
        ..Self::HOST
    };

    pub(super) fn of(plan: &'a Plan, index: usize) -> Self {
        Self {
            plan: Some(plan),
            index,
            ..Self::HOST
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::columns::Composition;
    use super::super::expand::{LevelColumn as Level, NativeLevels};
    use super::*;
    use arrow_schema::DataType;
    use tiforth_functions::scalar::Scalar;
    use tiforth_functions::statement::StatementContext;
    use tiforth_host_binding::ScalarSig as S;
    use tiforth_test_expression::Program;
    use tiforth_types::DateTimeValue;

    const UNSIGNED: i32 = 32;

    pub(in super::super) fn bigint(flags: i32) -> FieldType {
        FieldType {
            tp: 8,
            flags,
            width: 20,
            decimal: 0,
            collate: 63,
            array: 0,
        }
    }

    fn dag() -> DagSettings {
        DagSettings::default()
    }

    /// The statement a program evaluates under for a request.
    fn statement(dag: DagSettings) -> StatementContext {
        StatementContext::try_from(unsafe { dag.settings(false) }.unwrap()).unwrap()
    }

    // BoundBridge.h checks the same offsets when compiling the C++ adapter.
    #[test]
    fn bound_flash_expr_layout() {
        use std::mem::{align_of, offset_of, size_of};
        assert_eq!(size_of::<Expr>(), 80);
        assert_eq!(align_of::<Expr>(), 8);
        assert_eq!(offset_of!(Expr, field), 0);
        assert_eq!(offset_of!(Expr, tag), 32);
        assert_eq!(offset_of!(Expr, signature), 36);
        assert_eq!(offset_of!(Expr, number), 40);
        assert_eq!(offset_of!(Expr, bytes), 48);
        assert_eq!(offset_of!(Expr, size), 56);
        assert_eq!(offset_of!(Expr, children), 64);
        assert_eq!(offset_of!(Expr, arity), 72);
        assert_eq!(size_of::<Below<'_>>(), 24);
        assert_eq!(offset_of!(Below<'_>, mark), 18);
    }

    #[test]
    fn protocol_numbers_keep_absent_unsupported_and_unknown_distinct() {
        let refuse = |sig| {
            let nodes = [node(bigint(0), CALL, 0, sig, &[])];
            unsafe { bind(&[], &nodes, &[0], false, &dag()) }
                .err()
                .expect("should decline")
        };
        let absent = refuse(S::UNSPECIFIED);
        assert_eq!(absent.origin, b"tiforth_catalog_decline\0");
        assert_eq!(absent.text, Decline::Unspecified.to_string());
        let local = refuse(S::from_raw(5250));
        assert_eq!(local.origin, b"tiforth_catalog_decline\0");
        assert_eq!(
            local.text,
            "TiForth does not support the resolved call localmatchagainstboolean"
        );
        for raw in [i32::MIN, -7, i32::MAX] {
            let failure = refuse(S::from_raw(raw));
            assert_eq!(failure.origin, b"unknown_scalar\0");
            assert_eq!(failure.text, raw.to_string());
        }
    }

    #[test]
    fn ffi_distinguishes_invalid_plan_from_unsupported_carrier() {
        unsafe extern "C" fn report(
            state: *mut std::ffi::c_void,
            code: u16,
            sqlstate: *const c_char,
            origin: *const c_char,
            text: *const c_char,
            len: usize,
        ) {
            let captured = unsafe { &mut *state.cast::<Option<(u16, String, String, String)>>() };
            let sqlstate = unsafe { std::slice::from_raw_parts(sqlstate.cast::<u8>(), 5) };
            let origin = unsafe { CStr::from_ptr(origin) }.to_string_lossy();
            let text = unsafe { std::slice::from_raw_parts(text.cast::<u8>(), len) };
            *captured = Some((
                code,
                String::from_utf8_lossy(sqlstate).into_owned(),
                origin.into_owned(),
                String::from_utf8_lossy(text).into_owned(),
            ));
        }

        let mut field = bigint(0);
        for (code, expected_origin, expected_text) in [
            (8, "host_adapter", "missing output"),
            (248, "tiforth_catalog_decline", "field type code 248"),
        ] {
            field.tp = code;
            let mut failure: Option<(u16, String, String, String)> = None;
            let msg = super::super::Message {
                state: std::ptr::from_mut(&mut failure).cast(),
                write: report,
            };
            let plan = unsafe {
                super::super::tiflash_bind_plan(
                    &field,
                    &Below::HOST,
                    1,
                    std::ptr::null(),
                    0,
                    &0,
                    1,
                    false,
                    dag(),
                    msg,
                )
            };
            assert!(plan.is_null());
            let (code, sqlstate, origin, text) = failure.expect("bind diagnostic");
            assert_eq!(code, 0);
            assert_eq!(sqlstate, "HY000");
            assert_eq!(origin, expected_origin);
            assert!(text.contains(expected_text), "{text}");
        }
    }

    pub(in super::super) fn node(
        ty: FieldType,
        tag: u32,
        number: u64,
        signature: ScalarSig,
        children: &'static [usize],
    ) -> Expr {
        Expr {
            field: Field::plain(ty),
            tag,
            number,
            bytes: std::ptr::null(),
            size: 0,
            signature: signature.raw(),
            children: children.as_ptr(),
            arity: children.len(),
        }
    }

    /// The encodings of Go's `codec.EncodeDecimal`.
    #[test]
    fn a_decimal_constant_keeps_every_digit_go_sent() {
        let int = i256::from_i128;
        let long = [&[33, 32, 0x80][..], &[0; 12], &[0, 0, 5]].concat();
        for (encoded, coefficient, scale) in [
            (&[2, 1, 0x81, 5][..], 15, 1),
            (&[2, 2, 0x7a], -5, 2),
            (
                &[14, 4, 0x81, 0x0d, 0xfb, 0x38, 0xd2, 4, 0xd2],
                12_345_678_901_234,
                4,
            ),
            (
                &[14, 4, 0x7e, 0xf2, 4, 0xc7, 0x2d, 0xfb, 0x2d],
                -12_345_678_901_234,
                4,
            ),
            (&[1, 0, 0x80], 0, 0),
            // More fraction digits than a DECIMAL can declare.
            (&long, 5, 32),
        ] {
            let value = decode_decimal(encoded).unwrap();
            assert_eq!(value.fraction_digits(), scale);
            assert_eq!(value.coefficient().unwrap(), int(coefficient));
        }
        // No digits, a byte too few, one too many, and ten in one digit.
        for malformed in [
            &[2, 1][..],
            &[2, 1, 0x81],
            &[2, 1, 0x81, 5, 0],
            &[2, 1, 0x81, 10],
        ] {
            assert!(decode_decimal(malformed).is_none());
        }
    }

    /// The bridge hands each constant's value to the shared rule.
    #[test]
    fn every_constant_binds_under_its_declaration() {
        let ty = |tp, width, decimal| FieldType {
            tp,
            flags: 0,
            width,
            decimal,
            collate: 63,
            array: 0,
        };
        let day = ((1994 * 13 + 1) << 46) | (1 << 41);
        let vector = [&1_u32.to_le_bytes()[..], &1.5_f32.to_le_bytes()].concat();
        let number = |tag, number| (tag, number, &[][..]);
        for (ty, (tag, number, bytes)) in [
            (ty(8, 20, 0), number(INT64, 1)),
            (ty(8, 20, 0), number(UINT64, 1)),
            (ty(4, 12, -1), number(FLOAT32, f64::from(1.1_f32).to_bits())),
            // CAST(1.1 AS FLOAT), folded.
            (ty(4, 12, -1), number(FLOAT64, 1.1_f64.to_bits())),
            (ty(5, 22, -1), number(FLOAT64, 1.1_f64.to_bits())),
            (ty(15, 1, 0), (BYTES, 0, &b"a"[..])),
            (ty(16, 8, 0), (BIT, 0, &[5][..])),
            (ty(10, 10, 0), number(TIME, day)),
            (ty(12, 19, 0), number(TIME, day)),
            (ty(7, 19, 0), number(TIME, day)),
            (ty(11, 10, 0), number(DURATION, 3_600_000_000_000)),
            (ty(0xf6, 2, 1), (DECIMAL, 0, &[2, 1, 0x81, 5][..])),
            (ty(0xe1, 1, 0), (VECTOR, 0, &vector[..])),
            (ty(0xf6, 0, 0), number(NULL, 0)),
        ] {
            let node = Node {
                declared: wire_field(ty, ""),
                tag,
                number,
                bytes,
                signature: S::UNSPECIFIED,
                children: Cow::Borrowed(&[]),
            };
            let bound = node.constant().unwrap().bind(&node.declared);
            assert_eq!(
                bound.unwrap().result_type().nullable,
                tag == NULL,
                "tag {tag}"
            );
        }
    }

    #[test]
    fn expression_fragment_passes_projection_values_to_the_next_pipe() {
        let field = bigint(0);
        let nodes = [
            node(field, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(field, INT64, 1, S::UNSPECIFIED, &[]),
            node(field, CALL, 0, S::PLUS_INT, &[0, 1]),
        ];
        let first = unsafe { bind(&[field], &nodes, &[2], false, &dag()) }.unwrap();
        let next = unsafe { bind(&[field], &nodes, &[2], false, &dag()) }.unwrap();
        let values = [1_i64, -6, 5];
        let columns = [crate::arrays::native::column(
            values.as_ptr().cast(),
            0,
            None,
            4,
        )];
        let output = stream::execute_fragment(
            &[
                stream::PlannedPipe::over_whole_page(&first),
                stream::PlannedPipe::over_whole_page(&next),
            ],
            &columns,
            values.len(),
        )
        .unwrap();
        assert_eq!(output, [(0, written(&[Some(3), Some(-4), Some(7)]))]);
    }

    /// Row 4 overflows in the lower Projection and row 3 in the upper one.
    /// With a LIMIT above, the rows ahead of the first failing row leave.
    #[test]
    fn a_limit_decides_which_rows_ahead_of_an_error_pass() {
        let field = bigint(0);
        let nodes = [
            node(field, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(field, INT64, 1, S::UNSPECIFIED, &[]),
            node(field, CALL, 0, S::PLUS_INT, &[0, 1]),
        ];
        let plan = unsafe { bind(&[field], &nodes, &[2], false, &dag()) }.unwrap();
        let expression = stream::Member::Expression(stream::PlannedPipe::over_whole_page(&plan));
        let values = [1_i64, 2, i64::MAX - 1, i64::MAX, 5];
        let columns = [crate::arrays::testing::bigints(&values, None)];
        let run = |members: &[stream::Member<'_>]| {
            let (output, conditions, failure) =
                stream::execute_fragment_written(members, &columns, values.len());
            assert_eq!(conditions.len(), usize::from(failure.is_some()));
            (output, conditions.first().map(|&(_, code, ..)| code))
        };
        for (limit, passed, failure) in [
            (0, &[][..], None),
            (1, &[Some(3)][..], None),
            (2, &[Some(3), Some(4)], None),
            (3, &[Some(3), Some(4)], Some(1690)),
        ] {
            let expected: Vec<_> = (!passed.is_empty())
                .then(|| (0, written(passed)))
                .into_iter()
                .collect();
            let above = [expression, expression, stream::Member::Limit(limit)];
            assert_eq!(run(&above), (expected.clone(), failure), "above, {limit}");
            // The third row passes this LIMIT and fails above it.
            let between = [expression, stream::Member::Limit(limit), expression];
            assert_eq!(run(&between), (expected, failure), "between, {limit}");
        }
        // Without a LIMIT the lower Projection fails the whole block first.
        assert_eq!(run(&[expression, expression]), (Vec::new(), Some(1690)));
        // Below every expression, the LIMIT keeps the failing rows out.
        let below = [stream::Member::Limit(2), expression, expression];
        assert_eq!(run(&below), (vec![(0, written(&[Some(3), Some(4)]))], None));
    }

    #[test]
    fn selection_can_remove_a_physical_null_after_an_internal_projection() {
        const NOT_NULL: i32 = 1;
        let field = bigint(NOT_NULL);
        let nodes = [node(field, COLUMN, 0, S::UNSPECIFIED, &[])];
        let first = unsafe { bind(&[field], &nodes, &[0], false, &dag()) }.unwrap();
        let next = unsafe { bind(&[field], &nodes, &[0], true, &dag()) }.unwrap();
        let values = [7_i64, 99];
        let nulls = [0, 1];
        let columns = [crate::arrays::testing::bigints(&values, Some(&nulls))];
        let output = stream::execute_fragment(
            &[
                stream::PlannedPipe::over_whole_page(&first),
                stream::PlannedPipe::over_whole_page(&next),
            ],
            &columns,
            2,
        )
        .unwrap();
        assert_eq!(output, [(0, written(&[Some(7)]))]);
    }

    #[test]
    fn fragment_prunes_column_slots_and_keeps_survivor_rows() {
        let field = bigint(0);
        let predicate = [node(field, COLUMN, 0, S::UNSPECIFIED, &[])];
        let first = unsafe { bind(&[field], &predicate, &[0], true, &dag()) }.unwrap();
        let reference = unsafe { bind(&[field], &predicate, &[0], false, &dag()) }.unwrap();
        let literal = [node(field, INT64, 7, S::UNSPECIFIED, &[])];
        let constant = unsafe { bind(&[], &literal, &[0], false, &dag()) }.unwrap();
        let flags = [1_i64, 0, 1];
        let values = [9_i64, 88, 23];
        let columns = [
            crate::arrays::testing::bigints(&flags, None),
            crate::arrays::testing::bigints(&values, None),
        ];
        // The host offers only the columns the fragment reads.
        for (plan, kept, offered, expected) in [
            (&reference, &[1][..], &columns[..], [Some(9), Some(23)]),
            (&constant, &[][..], &columns[..1], [Some(7), Some(7)]),
        ] {
            let output = stream::execute_fragment(
                &[
                    stream::PlannedPipe::over_whole_page(&first),
                    stream::PlannedPipe::new(plan, kept, &[]),
                ],
                offered,
                flags.len(),
            )
            .unwrap();
            assert_eq!(output, [(0, written(&expected))]);
        }
    }

    /// `x + 1` over one BIGINT column.
    pub(in super::super) fn plus_one() -> Plan {
        let field = bigint(0);
        let nodes = [
            node(field, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(field, INT64, 1, S::UNSPECIFIED, &[]),
            node(field, CALL, 0, S::PLUS_INT, &[0, 1]),
        ];
        unsafe { bind(&[field], &nodes, &[2], false, &dag()) }.unwrap()
    }

    /// A Projection keeps an earlier result for the rows it hands on itself:
    /// after a Selection those are gathered, and ahead of an error a prefix.
    #[test]
    fn a_projection_keeps_earlier_results_for_its_own_rows() {
        let field = bigint(0);
        let predicate = [node(field, COLUMN, 0, S::UNSPECIFIED, &[])];
        let filter = unsafe { bind(&[field], &predicate, &[0], true, &dag()) }.unwrap();
        let plan = plus_one();
        let member = |plan, inputs, carried| {
            stream::Member::Expression(stream::PlannedPipe::new(plan, inputs, carried))
        };
        let flags = [1_i64, 0, 1, 1, 1];
        let first = [10_i64, 20, 30, 40, 50];
        let second = [1_i64, i64::MAX, 3, i64::MAX, 5];
        let columns = [
            crate::arrays::testing::bigints(&flags, None),
            crate::arrays::testing::bigints(&first, None),
            crate::arrays::testing::bigints(&second, None),
        ];
        for (limit, rows, code) in [(2, 2, None), (3, 2, Some(1690))] {
            let (output, conditions, failure) = stream::execute_fragment_written(
                &[
                    member(&filter, &[0], &[]),
                    // Keeps `second`, which only the next member reads.
                    member(&plan, &[1], &[2]),
                    member(&plan, &[0], &[1]),
                    stream::Member::Limit(limit),
                ],
                &columns,
                flags.len(),
            );
            assert_eq!(failure.is_some(), code.is_some());
            assert_eq!(conditions.first().map(|&(_, code, ..)| code), code);
            assert_eq!(
                output,
                [
                    (0, written(&[Some(11), Some(31)][..rows])),
                    (0, written(&[Some(2), Some(4)][..rows])),
                ]
            );
        }
    }

    /// `x`, which a Selection takes as its condition.
    fn is_true(flags: i32) -> Plan {
        let field = bigint(flags);
        let nodes = [node(field, COLUMN, 0, S::UNSPECIFIED, &[])];
        unsafe { bind(&[field], &nodes, &[0], true, &dag()) }.unwrap()
    }

    /// A Filter with each of `comparisons` over the same two BIGINT columns.
    pub(in super::super) fn conditions(comparisons: &[S]) -> Plan {
        let field = bigint(0);
        let column = |slot| node(field, COLUMN, slot, S::UNSPECIFIED, &[]);
        let comparison = |&signature| node(field, CALL, 0, signature, &[0, 1]);
        let nodes: Vec<_> = [column(0), column(1)]
            .into_iter()
            .chain(comparisons.iter().map(comparison))
            .collect();
        let roots: Vec<_> = (2..nodes.len()).collect();
        unsafe { bind(&[field, field], &nodes, &roots, true, &dag()) }.unwrap()
    }

    /// A Filter of the rows without a partner, which a join below marks.
    pub(in super::super) fn unmatched() -> Plan {
        let field = bigint(0);
        let nodes = [
            node(field, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(field, CALL, 0, S::UNARY_NOT_INT, &[0]),
        ];
        unsafe { bind_over(&[field], &[Below::MARK], &nodes, &[1], true, &dag()) }.unwrap()
    }

    /// `x < y` over two BIGINT columns.
    pub(in super::super) fn comparison() -> Plan {
        let field = bigint(0);
        let nodes = [
            node(field, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(field, COLUMN, 1, S::UNSPECIFIED, &[]),
            node(field, CALL, 0, S::LT_INT, &[0, 1]),
        ];
        unsafe { bind(&[field, field], &nodes, &[2], false, &dag()) }.unwrap()
    }

    /// A Filter `x + 1 < y` over two BIGINT columns.
    pub(in super::super) fn next_is_less() -> Plan {
        let field = bigint(0);
        let nodes = [
            node(field, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(field, COLUMN, 1, S::UNSPECIFIED, &[]),
            node(field, INT64, 1, S::UNSPECIFIED, &[]),
            node(field, CALL, 0, S::PLUS_INT, &[0, 2]),
            node(field, CALL, 0, S::LT_INT, &[3, 1]),
        ];
        unsafe { bind(&[field, field], &nodes, &[4], true, &dag()) }.unwrap()
    }

    fn expand(levels: &NativeLevels) -> stream::Member<'_> {
        stream::Member::Expand(unsafe { levels.get() }.unwrap().unwrap())
    }

    /// The total and the two keys `k` and `x + 1`. Each level is a page of its
    /// own, a Selection above reads a key or the id of each, and the host
    /// receives every column.
    #[test]
    fn an_expand_hands_on_one_page_for_each_level() {
        const NOT_NULL: i32 = 1;
        let (plan, by_key, by_id) = (plus_one(), is_true(0), is_true(UNSIGNED | NOT_NULL));
        let member = |plan, inputs, carried| {
            stream::Member::Expression(stream::PlannedPipe::new(plan, inputs, carried))
        };
        let levels = [
            [Level::null(0), Level::null(1), Level::number(0)],
            [Level::input(0), Level::null(1), Level::number(1)],
            [Level::input(0), Level::input(1), Level::number(u64::MAX)],
        ]
        .concat();
        let levels = NativeLevels::new(3, &levels);
        let keys = [1_i64, 0, 3, 7];
        let nulls = [0, 0, 0, 1];
        let values = [10_i64, 20, 30, 40];
        let columns = [
            crate::arrays::testing::bigints(&keys, Some(&nulls)),
            crate::arrays::testing::bigints(&values, None),
        ];
        let page = |k: &[Option<i128>], x: &[Option<i128>], id: u64| {
            let ids = vec![Some(i128::from(id)); k.len()];
            [(0, written(k)), (0, written(x)), (1, written(&ids))]
        };
        let (keys, sums) = (
            [Some(1), Some(0), Some(3), None],
            [Some(11), Some(21), Some(31), Some(41)],
        );
        let (kept, kept_sums) = ([Some(1), Some(3)], [Some(11), Some(31)]);
        for (above, reads, expected) in [
            (
                &by_id,
                &[2],
                [page(&keys, &[None; 4], 1), page(&keys, &sums, u64::MAX)],
            ),
            (
                &by_key,
                &[0],
                [
                    page(&kept, &[None; 2], 1),
                    page(&kept, &kept_sums, u64::MAX),
                ],
            ),
        ] {
            let members = [
                member(&plan, &[1], &[0]),
                expand(&levels),
                member(above, reads, &[]),
                // Reads `k`, so the host sends it.
                member(&plan, &[0], &[0, 1, 2]),
            ];
            let (output, conditions, failure) =
                stream::execute_fragment_written(&members, &columns, values.len());
            assert!(conditions.is_empty() && failure.is_none(), "{failure:?}");
            let output: Vec<_> = output.chunks(4).map(|page| page[..3].to_vec()).collect();
            assert_eq!(output, expected);
        }
    }

    /// TiFlash keeps two keys and a column that no level makes NULL, each a
    /// source. A Selection below or above reads `x` or the id.
    #[test]
    fn a_level_names_no_row_of_the_columns_it_makes_null() {
        const NOT_NULL: i32 = 1;
        let (by_value, by_id) = (is_true(0), is_true(UNSIGNED | NOT_NULL));
        let filter =
            |plan, inputs| stream::Member::Expression(stream::PlannedPipe::new(plan, inputs, &[]));
        let (on_value, on_id) = (filter(&by_value, &[0]), filter(&by_id, &[1]));
        let columns: Vec<_> = (0..3)
            .flat_map(|id| [Level::input(0), Level::number(id)])
            .collect();
        // The first level makes sources 0 and 1 NULL, the second source 1.
        let absent = [1, 1, 0, 0, 1, 0, 0, 0, 0];
        let levels = NativeLevels::new(3, &columns).with_absent(&absent);
        let expand = expand(&levels);
        let values = [1_i64, 0, 3, 7, 0];
        let input = [crate::arrays::testing::bigints(&values, None)];
        let run = |members: &[stream::Member<'_>], nullable: &[bool]| {
            stream::host_pages(members, &input, values.len(), nullable)
        };
        let kept = vec![Some(0), Some(2), Some(3)];
        let none = vec![None; kept.len()];
        let pages = [
            [none.clone(), none.clone(), kept.clone()],
            [kept.clone(), none, kept.clone()],
            [kept.clone(), kept.clone(), kept],
        ];
        let nullable = [true, true, false];
        for (members, pages) in [
            (vec![on_value, expand], &pages[..]),
            (vec![expand, on_value], &pages[..]),
            (vec![on_value, expand, on_id], &pages[1..]),
        ] {
            assert_eq!(run(&members, &nullable).unwrap(), pages);
        }
        for (nullable, text) in [
            (
                &[true, false, false][..],
                "level 0, host source 1: is NULL, but the host declares it NOT NULL",
            ),
            (&[true][..], "TiFlash levels of other host columns"),
        ] {
            assert_eq!(run(&[on_value, expand], nullable).unwrap_err().text, text);
        }
    }

    /// `x + 1` overflows on a level that keeps `x`. The pages before it have
    /// left. A LIMIT that they satisfy settles the error, and a LIMIT cuts
    /// inside any level.
    #[test]
    fn a_row_fails_on_the_level_that_has_its_value() {
        let plan = plus_one();
        let expression = stream::Member::Expression(stream::PlannedPipe::over_whole_page(&plan));
        let levels = [Level::null(0), Level::input(0)];
        let levels = NativeLevels::new(2, &levels);
        let values = [1_i64, i64::MAX];
        let columns = [crate::arrays::testing::bigints(&values, None)];
        let run = |members: &[stream::Member<'_>]| {
            let (output, conditions, _) =
                stream::execute_fragment_written(members, &columns, values.len());
            let output: Vec<_> = output.into_iter().map(|(_, page)| page).collect();
            (output, conditions.first().map(|&(_, code, ..)| code))
        };
        let total = written(&[None, None]);
        let all = vec![total.clone(), written(&[Some(2)])];
        assert_eq!(
            run(&[expand(&levels), expression]),
            (all.clone(), Some(1690))
        );
        for (limit, pages, code) in [
            (1, vec![written(&[None])], None),
            (2, vec![total], None),
            (3, all.clone(), None),
            (4, all, Some(1690)),
        ] {
            let members = [expand(&levels), expression, stream::Member::Limit(limit)];
            assert_eq!(run(&members), (pages, code), "LIMIT {limit}");
        }
    }

    /// A DECIMAL passes an Expand between two Projections in either layout: its
    /// NULL has the same storage. The Projection below never makes one.
    fn decimal_passes_an_expand(
        calls: Vec<Expr>,
        target: FieldType,
        layout: PhysicalLayout,
        squares: (FieldType, [i128; 2]),
    ) {
        const NOT_NULL: i32 = 1;
        let source = FieldType {
            collate: -63,
            ..bigint(NOT_NULL)
        };
        let (square_type, squares) = squares;
        let square = [
            node(target, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(square_type, CALL, 0, S::MULTIPLY_DECIMAL, &[0, 0]),
        ];
        let mut below = vec![node(source, COLUMN, 0, S::UNSPECIFIED, &[])];
        below.extend(calls);
        let root = below.len() - 1;
        let below = unsafe { bind(&[source], &below, &[root], false, &dag()) }.unwrap();
        let result = &below.outputs[0].1;
        assert_eq!(result.physical_layout(), layout);
        assert!(!result.result_type().nullable);
        let input = [Below::of(&below, 0)];
        let above = unsafe { bind_over(&[target], &input, &square, &[1], false, &dag()) }.unwrap();
        let levels = [Level::null(0), Level::input(0)];
        let levels = NativeLevels::new(2, &levels);
        let member = |plan| stream::Member::Expression(stream::PlannedPipe::over_whole_page(plan));
        let values = [3_i64, -7];
        let columns = [crate::arrays::testing::bigints(&values, None)];
        let (output, _, failure) = stream::execute_fragment_written(
            &[member(&below), expand(&levels), member(&above)],
            &columns,
            values.len(),
        );
        assert!(failure.is_none(), "{failure:?}");
        assert_eq!(
            output,
            [
                (14, written(&[None, None])),
                (14, written(&squares.map(Some))),
            ]
        );
    }

    /// The core's working words pass it. COALESCE has them where an argument
    /// has more integer digits than the result, which only the limit of 65 digits
    /// makes: `COALESCE(DECIMAL(65,0), DECIMAL(65,30))` is DECIMAL(65,30).
    #[test]
    fn a_working_decimal_passes_an_expand() {
        let target = decimal(65, 30, 128);
        let calls = vec![
            node(decimal(65, 0, 128), CALL, 0, S::CAST_INT_AS_DECIMAL, &[0]),
            node(target, CALL, 0, S::COALESCE_DECIMAL, &[1, 1]),
        ];
        let squares = (target, [9, 49].map(|square| square * 10_i128.pow(30)));
        decimal_passes_an_expand(calls, target, WORDS, squares);
    }

    /// So does a DECIMAL of its declared digits, which a CAST makes.
    #[test]
    fn a_fitted_decimal_passes_an_expand() {
        let target = decimal(20, 0, 128);
        let calls = vec![node(target, CALL, 0, S::CAST_INT_AS_DECIMAL, &[0])];
        let squares = (decimal(40, 0, 128), [9, 49]);
        decimal_passes_an_expand(calls, target, PhysicalLayout::Default, squares);
    }

    /// The host asks for no column it has: a Selection reports the rows it
    /// kept, by position in the host's block.
    #[test]
    fn a_selection_reports_the_rows_it_kept() {
        let field = bigint(0);
        let predicate = [node(field, COLUMN, 0, S::UNSPECIFIED, &[])];
        let filter = unsafe { bind(&[field], &predicate, &[0], true, &dag()) }.unwrap();
        let members = [
            stream::Member::Expression(stream::PlannedPipe::over_whole_page(&filter)),
            stream::Member::Limit(3),
        ];
        for (flags, kept) in [
            (&[1_i64, 1, 1][..], vec![0, 1, 2]),
            (&[0, 0, 5, 5, 0], vec![2, 3]),
            (&[1, 0, 1, 0, 1, 1], vec![0, 2, 4]),
            (&[0, 0], vec![]),
        ] {
            let columns = [crate::arrays::testing::bigints(flags, None)];
            let rows = stream::kept_rows(&members, &columns, flags.len()).unwrap();
            assert_eq!(rows, kept, "{flags:?}");
        }
    }

    /// Slots come from the host, so a wrong one is refused before a run.
    #[test]
    fn slots_outside_the_page_are_refused() {
        let plan = plus_one();
        for (inputs, carried) in [
            (&[1][..], &[][..]),
            (&[0], &[1]),
            (&[], &[]),
            (&[0, 0], &[]),
        ] {
            let member =
                stream::Member::Expression(stream::PlannedPipe::new(&plan, inputs, carried));
            let failure = Composition::new(1, &[member]).err().unwrap();
            assert_eq!(failure.origin, b"tiforth_protocol\0");
        }
        let member = stream::Member::Expression(stream::PlannedPipe::over_whole_page(&plan));
        let unread = Composition::new(2, &[member]).unwrap();
        assert_eq!(unread.import().err().unwrap().origin, b"tiforth_protocol\0");
        for (count, columns) in [
            (1, vec![Level::input(2)]),
            (1, vec![Level::null(2)]),
            // One declaration holds for a column on every level.
            (2, vec![Level::input(0), Level::input(1)]),
            (2, vec![Level::input(0), Level::null(1)]),
            (2, vec![Level::number(0), Level::input(0)]),
        ] {
            let levels = NativeLevels::new(count, &columns);
            let failure = Composition::new(2, &[expand(&levels)]).err().unwrap();
            assert_eq!(failure.origin, b"tiforth_protocol\0");
        }
    }

    #[test]
    fn projection_and_selection_only_read_relevant_settings() {
        let input = [bigint(0)];
        let exprs = [node(bigint(0), COLUMN, 0, S::UNSPECIFIED, &[])];
        let bad = crate::dag::tests::request(b"UTC\0bad", 0);
        let invalid = crate::dag::tests::invalid_precision();
        let time = FieldType {
            tp: 12,
            width: 19,
            ..bigint(0)
        };
        let cast = [
            node(time, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(bigint(0), CALL, 0, S::CAST_TIME_AS_INT, &[0]),
        ];
        for filter in [false, true] {
            unsafe { bind(&input, &exprs, &[0], filter, &bad) }.unwrap();
            let error = unsafe { bind(&input, &exprs, &[0], filter, &invalid) }
                .err()
                .unwrap();
            assert_eq!(error.origin, b"statement_settings\0");
            assert_eq!(
                error.text,
                Decline::Statement("div_precision_increment").to_string()
            );
            let error = unsafe { bind(&[time], &cast, &[1], filter, &bad) }
                .err()
                .unwrap();
            assert_eq!(error.origin, b"statement_settings\0");
            assert_eq!(error.text, Decline::Statement("time zone name").to_string());
        }
    }

    #[test]
    fn narrow_datetime_string_reports_go_truncation_warning() {
        use tiforth_functions::scalar::{ConditionLevel, EvalContext};
        use tiforth_types::statement::pushdown_flags::{
            FLAG_IN_SELECT_STMT, FLAG_TRUNCATE_AS_WARNING,
        };

        let time = FieldType {
            tp: 12,
            width: 26,
            decimal: 6,
            ..bigint(0)
        };
        let text = FieldType {
            tp: 0xfe,
            width: 21,
            decimal: -1,
            collate: -46,
            ..bigint(0)
        };
        let exprs = [
            node(time, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(text, CALL, 0, S::CAST_TIME_AS_STRING, &[0]),
        ];
        let plan = unsafe { bind(&[time], &exprs, &[1], false, &dag()) }
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        let input = [(
            "0".to_string(),
            host_binding().column(&wire_field(time, "")).unwrap(),
        )];
        let fields = fields(&input);
        let schema = LogicalSchema::new(&fields).unwrap();
        let program = Program::from_bound(&plan.outputs[0].1, schema).unwrap();
        let statement = statement(crate::dag::tests::flags(
            FLAG_IN_SELECT_STMT | FLAG_TRUNCATE_AS_WARNING,
        ));
        let mut warnings = Vec::new();
        let mut context = EvalContext {
            statement: &statement,
            report: &mut |_, level, report: tiforth_types::statement::RenderedCondition<'_>| {
                warnings.push((
                    level,
                    report.template.mysql_code,
                    report.template.sqlstate,
                    stream::display(report)?,
                ));
                Ok(())
            },
        };
        let packed =
            ((2020 * 13 + 1) << 46) | (1 << 41) | (10 << 36) | (20 << 30) | (30 << 24) | 123456;
        let result = program
            .execute_row_with_context(
                &[Scalar::DateTime(Some(
                    DateTimeValue::from_packed(packed, 6).unwrap(),
                ))],
                0,
                &mut context,
            )
            .unwrap();
        assert_eq!(
            result.as_bytes(),
            Some(Some(b"2020-01-01 10:20:30.1".as_slice()))
        );
        assert_eq!(
            warnings,
            [(
                ConditionLevel::Warning,
                1406,
                *b"22001",
                b"Data Too Long, field len 21, data len 26".to_vec(),
            )]
        );
    }

    /// MultiplyReal's DOUBLE overflow names Go's storage-side text of the
    /// whole expression, a nested MultiplyReal and a DOUBLE constant
    /// included (#refine:#73 F2).
    #[test]
    fn nested_real_multiply_preserves_go_overflow_text() {
        use tiforth_functions::scalar::{ConditionLevel, EvalContext};

        let double = FieldType {
            tp: 5,
            flags: 0,
            width: 22,
            decimal: -1,
            collate: 63,
            array: 0,
        };
        let exprs = [
            node(double, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(double, COLUMN, 1, S::UNSPECIFIED, &[]),
            node(double, CALL, 0, S::MULTIPLY_REAL, &[0, 1]),
            node(double, FLOAT64, 1e308_f64.to_bits(), S::UNSPECIFIED, &[]),
            node(double, CALL, 0, S::MULTIPLY_REAL, &[2, 3]),
        ];
        let source = [double, double];
        let plan = unsafe { bind(&source, &exprs, &[4], false, &dag()) }
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        let binding = host_binding();
        let input = source
            .iter()
            .enumerate()
            .map(|(i, t)| (i.to_string(), binding.column(&wire_field(*t, "")).unwrap()))
            .collect::<Vec<_>>();
        let fields = fields(&input);
        let schema = LogicalSchema::new(&fields).unwrap();
        let output = &plan.outputs[0].1;
        assert_eq!(output.result_type().sql_type.kind, SqlKind::Float64);
        let program = Program::from_bound(output, schema).unwrap();
        let statement = statement(DagSettings::default());
        let mut observed = Vec::new();
        let mut context = EvalContext {
            statement: &statement,
            report: &mut |_, level, report: tiforth_types::statement::RenderedCondition<'_>| {
                observed.push((
                    level,
                    report.template.mysql_code,
                    report.template.sqlstate,
                    stream::display(report)?,
                ));
                Ok(())
            },
        };
        let row = |right| [Scalar::F64(Some(1.0)), Scalar::F64(Some(right))];
        assert_eq!(
            program
                .execute_row_with_context(&row(0.5), 0, &mut context)
                .unwrap(),
            Scalar::F64(Some(5e307)),
        );
        assert!(
            program
                .execute_row_with_context(&row(1e308), 1, &mut context)
                .is_err()
        );
        assert_eq!(observed, [(
            ConditionLevel::Error, 1690, *b"22003",
            b"DOUBLE value is out of range in '(sig_*expression.builtinarithmeticmultiplyrealsig(Column#0, Column#0) * 1e+308)'".to_vec(),
        )]);
    }

    /// CASE WHEN, IF, IFNULL and COALESCE bind by their signature numbers with
    /// the declared result type; TiForth infers each result's nullability.
    #[test]
    fn special_forms_bind_with_their_declared_result_type() {
        let exprs = [
            node(bigint(0), COLUMN, 0, S::UNSPECIFIED, &[]),
            node(bigint(0), COLUMN, 1, S::UNSPECIFIED, &[]),
            node(bigint(1), INT64, 7, S::UNSPECIFIED, &[]),
            node(bigint(0), CALL, 0, S::IF_INT, &[0, 1, 2]),
            // CASE without ELSE is nullable; the declaration is too.
            node(bigint(0), CALL, 0, S::CASE_WHEN_INT, &[0, 2]),
            // A NOT NULL last argument: TiForth infers NOT NULL under a
            // nullable declaration, which the host keeps.
            node(bigint(0), CALL, 0, S::IF_NULL_INT, &[1, 2]),
            node(bigint(0), CALL, 0, S::COALESCE_INT, &[0, 1, 2]),
        ];
        let source = [bigint(0), bigint(0)];
        let plan = unsafe { bind(&source, &exprs, &[3, 4, 5, 6], false, &dag()) }
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        let nullable: Vec<_> = plan
            .outputs
            .iter()
            .map(|(_, output)| output.result_type().nullable)
            .collect();
        assert_eq!(nullable, [true, true, false, false]);
        assert_eq!(plan.output_nullable, [true; 4]);
    }

    /// A JSON, a YEAR, an ENUM and a column of type NULL, each read by a call.
    /// The YEAR and the NULL also leave as they are.
    #[test]
    fn json_year_enum_and_null_columns_enter_a_fragment() {
        use crate::arrays::{native, testing};
        let ty = |tp, collate| FieldType {
            tp,
            width: -1,
            decimal: -1,
            collate,
            ..bigint(0)
        };
        let (json, year, null) = (ty(0xf5, 63), ty(13, 63), ty(6, 63));
        let member = ty(ENUM, -46);
        let nodes = [
            node(json, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(bigint(0), CALL, 0, S::CAST_JSON_AS_INT, &[0]),
            node(year, COLUMN, 1, S::UNSPECIFIED, &[]),
            node(bigint(0), INT64, 1, S::UNSPECIFIED, &[]),
            node(bigint(0), CALL, 0, S::PLUS_INT, &[2, 3]),
            node(member, COLUMN, 2, S::UNSPECIFIED, &[]),
            node(bigint(0), CALL, 0, S::CAST_INT_AS_INT, &[5]),
            node(member, UINT64, 40_000, S::UNSPECIFIED, &[]),
            node(bigint(0), CALL, 0, S::CAST_INT_AS_INT, &[7]),
            node(null, COLUMN, 3, S::UNSPECIFIED, &[]),
            node(bigint(0), CALL, 0, S::CAST_STRING_AS_INT, &[9]),
            node(null, NULL, 0, S::UNSPECIFIED, &[]),
        ];
        let roots = [1, 2, 4, 6, 8, 9, 10, 11];
        let plan = unsafe { bind(&[json, year, member, null], &nodes, &roots, false, &dag()) }
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        // BinaryJSON's tag of a signed integer, then its eight bytes.
        let five = [9_u8, 5, 0, 0, 0, 0, 0, 0, 0];
        let years = [2024_i16, 0];
        let ordinals = [40_000_u16.cast_signed(), 0];
        let columns = [
            testing::strings(&five, &[0, 9, 9], Some(&[0, 1])),
            native::column(years.as_ptr().cast(), 0, None, 2),
            native::column(ordinals.as_ptr().cast(), 0, None, 9),
            native::column(std::ptr::null(), 0, None, 0),
        ];
        let output =
            stream::execute(&plan, &columns, 2).unwrap_or_else(|failure| panic!("{failure:?}"));
        assert_eq!(
            output,
            [
                (0, written(&[Some(5), None])),
                (10, written(&[Some(2024), Some(0)])),
                (0, written(&[Some(2025), Some(1)])),
                (0, written(&[Some(40_000), Some(0)])),
                (0, written(&[Some(40_000); 2])),
                (16, written(&[None; 2])),
                (0, written(&[None; 2])),
                (16, written(&[None; 2])),
            ]
        );
    }

    #[test]
    fn projection_evaluates_native_null_using_the_plan_output_declaration() {
        let source = [bigint(1)];
        let columns = [crate::arrays::testing::bigints(&[7, 99], Some(&[0, 1]))];
        for flags in [0, 1] {
            let nodes = [
                node(bigint(1), COLUMN, 0, S::UNSPECIFIED, &[]),
                node(bigint(1), INT64, 1, S::UNSPECIFIED, &[]),
                node(bigint(flags), CALL, 0, S::PLUS_INT, &[0, 1]),
            ];
            let plan = unsafe { bind(&source, &nodes, &[2], false, &dag()) }.unwrap();
            assert!(!plan.outputs[0].1.result_type().nullable);
            let output = stream::execute(&plan, &columns, 2);
            if flags == 0 {
                let output = output.unwrap();
                assert_eq!(output.len(), 1);
                assert_eq!(output[0].1, [Some(arrow_buffer::i256::from_i128(8)), None]);
            } else {
                let failure = output.unwrap_err();
                assert!(failure.text.contains("NullabilityViolation"), "{failure:?}");
            }
        }
    }

    /// Rows before an evaluation error at a pushed-down host (TiForth #237,
    /// `docs/requirements.md`): row 2 of the native block overflows BIGINT.
    /// The bridge writes rows 0 and 1 back, then reports the rendered 1690
    /// to the native boundary and fails the block. TiFlash discards that
    /// half-written page: in `tiforth/native/tiflash-bound/BoundTransform.cpp`
    /// `write` fills the columns of the page, `condition` keeps the error,
    /// and `checkPush` throws it before `takePage` makes a Block, so the
    /// client receives no row of the failing block, as with native TiFlash.
    /// Which earlier blocks reached the client depends on paging, not on
    /// TiForth (#refine:#237 msg=86525c2f).
    #[test]
    fn an_overflowing_row_writes_the_prefix_then_fails_its_block() {
        let source = [bigint(1)];
        let columns = [crate::arrays::testing::bigints(&[1, 2, 3, 4], None)];
        let nodes = [
            node(bigint(1), COLUMN, 0, S::UNSPECIFIED, &[]),
            node(bigint(1), INT64, (i64::MAX - 2) as u64, S::UNSPECIFIED, &[]),
            node(bigint(1), CALL, 0, S::PLUS_INT, &[0, 1]),
        ];
        let plan = unsafe { bind(&source, &nodes, &[2], false, &dag()) }.unwrap();
        let (written, conditions, failure) = stream::execute_written(&plan, &columns, 4);
        assert!(failure.is_some(), "row 2 overflows");
        let max = i128::from(i64::MAX);
        assert_eq!(
            written,
            [(
                0,
                vec![
                    Some(arrow_buffer::i256::from_i128(max - 1)),
                    Some(arrow_buffer::i256::from_i128(max)),
                ]
            )]
        );
        let [(warning, code, sqlstate, message)] = conditions.as_slice() else {
            panic!("one condition: {conditions:?}");
        };
        assert_eq!((*warning, *code, sqlstate), (false, 1690, b"22003"));
        assert!(
            message.starts_with(b"BIGINT value is out of range"),
            "{}",
            String::from_utf8_lossy(message)
        );
    }

    /// Go's MPP AVG split divides by `CASE WHEN count = 0 THEN 1 ELSE count
    /// END`, whose 0 and 1 are Int64 datums declared TINYINT UNSIGNED. They
    /// bind as unsigned literals and the CASE takes the 1 into its BIGINT
    /// result; a negative Int64 under an unsigned declaration has no single
    /// value and stays a transport failure.
    #[test]
    fn unsigned_declared_int64_literals_bind_by_value() {
        use tiforth_functions::scalar::EvalContext;

        const NOT_NULL: i32 = 1;
        let count = FieldType {
            width: 21,
            ..bigint(NOT_NULL)
        };
        let tiny_unsigned = FieldType {
            tp: 1,
            flags: UNSIGNED,
            width: 1,
            decimal: 0,
            collate: 63,
            array: 0,
        };
        // Go's comparison builtins return BIGINT(1).
        let compared = FieldType {
            width: 1,
            ..bigint(0)
        };
        let exprs = [
            node(count, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(tiny_unsigned, INT64, 0, S::UNSPECIFIED, &[]),
            node(compared, CALL, 0, S::EQ_INT, &[0, 1]),
            node(tiny_unsigned, INT64, 1, S::UNSPECIFIED, &[]),
            node(count, CALL, 0, S::CASE_WHEN_INT, &[2, 3, 0]),
        ];
        let plan = unsafe { bind(&[count], &exprs, &[2, 4], false, &dag()) }
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        let binding = host_binding();
        let input = [(
            "0".to_string(),
            binding.column(&wire_field(count, "")).unwrap(),
        )];
        let fields = fields(&input);
        let schema = LogicalSchema::new(&fields).unwrap();
        let statement = statement(DagSettings::default());
        let mut context = EvalContext {
            statement: &statement,
            report: &mut |_, _, _: tiforth_types::statement::RenderedCondition<'_>| Ok(()),
        };
        let guard = Program::from_bound(&plan.outputs[0].1, schema).unwrap();
        let divisor = Program::from_bound(&plan.outputs[1].1, schema).unwrap();
        for (row, (count, zero, expected)) in [(0, true, 1), (3, false, 3)].into_iter().enumerate()
        {
            let input = [Scalar::I64(Some(count))];
            assert_eq!(
                guard
                    .execute_row_with_context(&input, row, &mut context)
                    .unwrap(),
                Scalar::Boolean(Some(zero)),
            );
            assert_eq!(
                divisor
                    .execute_row_with_context(&input, row, &mut context)
                    .unwrap(),
                Scalar::I64(Some(expected)),
            );
        }

        // No Go plan has a number declared DATE: the request is malformed, and
        // the operator does not run natively instead.
        let date = FieldType {
            tp: 10,
            ..tiny_unsigned
        };
        let number = [node(date, INT64, 1, S::UNSPECIFIED, &[])];
        let failure = unsafe { bind(&[count], &number, &[0], false, &dag()) }
            .err()
            .expect("no such value");
        assert_eq!(failure.origin, b"host_adapter\0");
        assert!(
            failure
                .text
                .contains("constant Int64(1) has no value declared as"),
            "{}",
            failure.text
        );
    }

    /// Go rewrites a real for its declaration only in a string cast, so any
    /// other call declared UNSIGNED or (M,D) produces the plain DOUBLE.
    #[test]
    fn a_call_declared_unsigned_double_binds() {
        let double = FieldType {
            tp: 5,
            flags: 0,
            width: 22,
            decimal: -1,
            collate: 63,
            array: 0,
        };
        let rewritten = FieldType {
            flags: UNSIGNED,
            ..double
        };
        let exprs = [
            node(double, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(rewritten, CALL, 0, S::IF_NULL_REAL, &[0, 0]),
        ];
        let plan = unsafe { bind(&[double], &exprs, &[1], false, &dag()) }
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        let result = plan.outputs[0].1.result_type();
        assert_eq!(result.sql_type.kind, SqlKind::Float64);
    }

    /// JSON_UNQUOTE fails with Go's two errors and their texts: 3140, which
    /// it reports, and the one Go raises without a code.
    #[test]
    fn json_unquote_fails_with_go_text() {
        let varchar = FieldType {
            tp: 15,
            flags: 0,
            width: 64,
            decimal: 0,
            collate: -46,
            array: 0,
        };
        let exprs = [
            node(varchar, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(varchar, CALL, 0, S::JSON_UNQUOTE_SIG, &[0]),
        ];
        let plan = unsafe { bind(&[varchar], &exprs, &[1], false, &dag()) }.unwrap();
        let run = |text: &[u8]| {
            let offsets = [0, text.len() as i32];
            let column = [crate::arrays::testing::strings(text, &offsets, None)];
            let (written, conditions, failure) = stream::execute_written(&plan, &column, 1);
            assert!(written.is_empty());
            (conditions, failure.unwrap())
        };
        let (conditions, _) = run(br#"""a"""#);
        let text = b"Invalid JSON text: The document root must not be followed by other values.";
        assert_eq!(conditions, [(false, 3140, *b"22032", text.to_vec())]);
        let (conditions, failure) = run(br#""\uD800""#);
        assert_eq!(conditions, []);
        assert_eq!((failure.code, failure.state), (1105, "HY000"));
        assert_eq!(failure.text, "Invalid unicode: D800");
    }

    /// A pushed-down FromBinary carries no conversion policy on the wire, even
    /// under a string CAST: Go's coprocessor decoder rebuilds it with the
    /// strict default (`distsql_builtin.go:1120`), so the shared binding binds
    /// it the same way instead of declining (TiForth cde1deca).
    #[test]
    fn from_binary_under_a_string_cast_binds_with_the_strict_policy() {
        let blob = FieldType {
            tp: 0xfc,
            flags: 0,
            width: 64,
            decimal: 0,
            collate: 63,
            array: 0,
        };
        let varchar = FieldType {
            tp: 15,
            collate: -46,
            ..blob
        };
        let exprs = [
            node(blob, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(varchar, CALL, 0, S::FROM_BINARY, &[0]),
            node(varchar, CALL, 0, S::CAST_STRING_AS_STRING, &[1]),
        ];
        assert!(unsafe { bind(&[blob], &exprs, &[2], false, &dag()) }.is_ok());
    }

    fn decimal(width: i32, scale: i32, flags: i32) -> FieldType {
        FieldType {
            tp: 0xf6,
            flags,
            width,
            decimal: scale,
            collate: -63,
            array: 0,
        }
    }

    /// TiFlash's DECIMAL page payload: 32-byte little-endian coefficients.
    fn coefficients(values: &[i128]) -> Vec<[u8; 32]> {
        values
            .iter()
            .map(|&v| arrow_buffer::i256::from_i128(v).to_le_bytes())
            .collect()
    }

    fn decimal_column(values: &[[u8; 32]], nulls: Option<&[u8]>) -> crate::arrays::Column {
        crate::arrays::testing::decimals(values, nulls)
    }

    fn written(values: &[Option<i128>]) -> Vec<Option<arrow_buffer::i256>> {
        values
            .iter()
            .map(|v| v.map(arrow_buffer::i256::from_i128))
            .collect()
    }

    const WORDS: PhysicalLayout =
        PhysicalLayout::DecimalIntermediate(tiforth_types::DecimalIntermediateLayout::Words);

    /// The wire call TiFlash sends for AVG(bigint): a signed BIGINT column
    /// cast to DECIMAL(20,0) with InUnionMetadata false. An integer has all its
    /// digits in it, so TiForth writes the plain DECIMAL TiFlash carries.
    #[test]
    fn cast_int_as_decimal_root_is_written_as_a_fitted_decimal() {
        const IN_UNION_FALSE: [u8; 2] = [0x08, 0x00];
        let source = FieldType {
            collate: -63,
            ..bigint(0)
        };
        let mut cast = node(decimal(20, 0, 128), CALL, 0, S::CAST_INT_AS_DECIMAL, &[0]);
        cast.bytes = IN_UNION_FALSE.as_ptr();
        cast.size = IN_UNION_FALSE.len();
        let exprs = [node(source, COLUMN, 0, S::UNSPECIFIED, &[]), cast];
        let plan = unsafe { bind(&[source], &exprs, &[1], false, &dag()) }
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        assert_eq!(plan.outputs[0].1.physical_layout(), PhysicalLayout::Default);
        let values = [i64::MIN, -1_000_000_000, 0, 7, i64::MAX];
        let nulls = [0, 0, 1, 0, 0];
        let columns = [crate::arrays::native::column(
            values.as_ptr().cast(),
            0,
            Some(&nulls),
            4,
        )];
        let output = super::super::stream::execute(&plan, &columns, values.len())
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        assert_eq!(
            output,
            [(
                13,
                written(&[
                    Some(i128::from(i64::MIN)),
                    Some(-1_000_000_000),
                    None,
                    Some(7),
                    Some(i128::from(i64::MAX)),
                ])
            )]
        );
        // Go converts the operand of an UNSIGNED result through uint64.
        let exprs = [
            node(source, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(
                decimal(20, 0, 128 | UNSIGNED),
                CALL,
                0,
                S::CAST_INT_AS_DECIMAL,
                &[0],
            ),
        ];
        let plan = unsafe { bind(&[source], &exprs, &[1], false, &dag()) }
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        let output = super::super::stream::execute(&plan, &columns, values.len())
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        let word = |value: i64| Some(i128::from(value.cast_unsigned()));
        assert_eq!(
            output,
            [(
                13,
                written(&[
                    word(i64::MIN),
                    word(-1_000_000_000),
                    None,
                    word(7),
                    word(i64::MAX),
                ])
            )]
        );
    }

    /// A quotient and a product have the digits of their declared scale, which a
    /// plain DECIMAL holds.
    #[test]
    fn arithmetic_roots_are_fitted_decimals() {
        // DECIMAL(10,0) / DECIMAL(10,0) with div_precision_increment 4 is
        // DECIMAL(14,4): 1/6 is 0.1667, where Go computes with 0.166666666.
        let operand = decimal(10, 0, 0);
        let exprs = [
            node(operand, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(operand, COLUMN, 1, S::UNSPECIFIED, &[]),
            node(decimal(14, 4, 0), CALL, 0, S::DIVIDE_DECIMAL, &[0, 1]),
        ];
        let plan = unsafe { bind(&[operand, operand], &exprs, &[2], false, &dag()) }
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        assert_eq!(plan.outputs[0].1.physical_layout(), PhysicalLayout::Default);
        let left = coefficients(&[1, -1, 2, 5, 0]);
        let right = coefficients(&[6, 6, 3, 1, 7]);
        let nulls = [0, 0, 0, 1, 0];
        let columns = [
            decimal_column(&left, Some(&nulls)),
            decimal_column(&right, None),
        ];
        let output = super::super::stream::execute(&plan, &columns, 5)
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        assert_eq!(
            output,
            [(
                13,
                written(&[Some(1667), Some(-1667), Some(6667), None, Some(0)])
            )]
        );
        // DECIMAL(10,2) * DECIMAL(10,3) is DECIMAL(20,5).
        let (a, b) = (decimal(10, 2, 0), decimal(10, 3, 0));
        let exprs = [
            node(a, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(b, COLUMN, 1, S::UNSPECIFIED, &[]),
            node(decimal(20, 5, 0), CALL, 0, S::MULTIPLY_DECIMAL, &[0, 1]),
        ];
        let plan = unsafe { bind(&[a, b], &exprs, &[2], false, &dag()) }
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        assert_eq!(plan.outputs[0].1.physical_layout(), PhysicalLayout::Default);
        let left = coefficients(&[125, -350, 99_999_999]);
        let right = coefficients(&[2_001, 100, -9_999_999]);
        let columns = [decimal_column(&left, None), decimal_column(&right, None)];
        let output = super::super::stream::execute(&plan, &columns, 3)
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        assert_eq!(
            output,
            [(
                13,
                written(&[Some(250_125), Some(-35_000), Some(-999_999_890_000_001),])
            )]
        );
    }

    /// Go returns the selected argument of COALESCE at its own scale. The
    /// column TiFlash writes has the declared one, so 1.23 is 1.230 there, and
    /// TiForth computes it so.
    #[test]
    fn a_coalesce_of_two_scales_is_written_at_the_declared_scale() {
        let (d1, d2, result) = (decimal(10, 2, 0), decimal(5, 3, 0), decimal(11, 3, 0));
        let exprs = [
            node(d1, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(d2, COLUMN, 1, S::UNSPECIFIED, &[]),
            node(result, CALL, 0, S::COALESCE_DECIMAL, &[0, 1]),
        ];
        let plan = unsafe { bind(&[d1, d2], &exprs, &[2], false, &dag()) }
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        assert_eq!(plan.outputs[0].1.physical_layout(), PhysicalLayout::Default);
        let left = coefficients(&[123, 0, -4_560, 0]);
        let right = coefficients(&[9_999, -1_234, 0, 0]);
        let columns = [
            decimal_column(&left, Some(&[0, 1, 0, 1])),
            decimal_column(&right, Some(&[0, 0, 1, 1])),
        ];
        let output = super::super::stream::execute(&plan, &columns, 4)
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        assert_eq!(
            output,
            [(
                13,
                written(&[Some(1_230), Some(-1_234), Some(-45_600), None])
            )]
        );
    }

    /// Working words still flow between TiForth calls: only the root result
    /// is narrowed. A Selection writes its fitted input columns back as
    /// before.
    #[test]
    fn working_decimals_inside_a_fragment_and_selections_are_unchanged() {
        let source = FieldType {
            collate: -63,
            ..bigint(0)
        };
        // COALESCE has working words where an argument has more integer digits
        // than the result.
        let (cast, target) = (decimal(65, 0, 128), decimal(65, 30, 128));
        let exprs = [
            node(source, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(cast, CALL, 0, S::CAST_INT_AS_DECIMAL, &[0]),
            node(target, CALL, 0, S::COALESCE_DECIMAL, &[1, 1]),
            node(target, CALL, 0, S::MULTIPLY_DECIMAL, &[2, 2]),
        ];
        let plan = unsafe { bind(&[source], &exprs, &[3], false, &dag()) }
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        let values = [3_i64, -1_000_000_000, i64::MIN];
        let columns = [crate::arrays::native::column(
            values.as_ptr().cast(),
            0,
            None,
            4,
        )];
        let output = super::super::stream::execute(&plan, &columns, 3)
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        let square = |value: i64| {
            let value = arrow_buffer::i256::from_i128(value.into());
            Some(value * value * arrow_buffer::i256::from_i128(10_i128.pow(30)))
        };
        assert_eq!(output, [(14, values.map(square).to_vec())]);

        let flag = [1_i64, 0, 5];
        let amounts = coefficients(&[1234, -5, 0]);
        let amount = decimal(10, 2, 0);
        let exprs = [node(source, COLUMN, 0, S::UNSPECIFIED, &[])];
        let plan = unsafe { bind(&[source, amount], &exprs, &[0], true, &dag()) }
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        let columns = [
            crate::arrays::native::column(flag.as_ptr().cast(), 0, None, 4),
            decimal_column(&amounts, None),
        ];
        let output = super::super::stream::execute(&plan, &columns, 3)
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        assert_eq!(
            output,
            [
                (0, written(&[Some(1), Some(5)])),
                (13, written(&[Some(1234), Some(0)])),
            ]
        );
    }

    /// `SELECT q * 6 FROM (SELECT a / b q FROM t) s WHERE q < 0.1667`, or `>=`,
    /// as one fragment. 1/6 is 0.1667 as in a TiFlash column, so the row is not
    /// below 0.1667 and six times it is 1.0002, wherever the fragment ends. Go
    /// computes with 0.166666666 (docs/requirements.md of TiForth).
    #[test]
    fn a_fragment_computes_with_the_declared_digits_of_a_quotient() {
        let (operand, quotient) = (decimal(10, 0, 0), decimal(14, 4, 0));
        let divide = [
            node(operand, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(operand, COLUMN, 1, S::UNSPECIFIED, &[]),
            node(quotient, CALL, 0, S::DIVIDE_DECIMAL, &[0, 1]),
        ];
        let first = unsafe { bind(&[operand, operand], &divide, &[2], false, &dag()) }.unwrap();
        assert_eq!(
            first.outputs[0].1.physical_layout(),
            PhysicalLayout::Default
        );
        let below = [Below::of(&first, 0)];
        // 0.1667 and 6 as Go's `codec.EncodeDecimal` sends them.
        let constant = |ty, encoded: &'static [u8]| {
            let mut constant = node(ty, DECIMAL, 0, S::UNSPECIFIED, &[]);
            (constant.bytes, constant.size) = (encoded.as_ptr(), encoded.len());
            constant
        };
        let shown = || constant(decimal(4, 4, 0), &[4, 4, 0x86, 0x83]);
        let times = [
            node(quotient, COLUMN, 0, S::UNSPECIFIED, &[]),
            constant(decimal(1, 0, 0), &[1, 0, 0x86]),
            node(decimal(15, 4, 0), CALL, 0, S::MULTIPLY_DECIMAL, &[0, 1]),
        ];
        let last = unsafe { bind_over(&[quotient], &below, &times, &[2], false, &dag()) }.unwrap();
        let left = coefficients(&[1, 2, -1, 5, 0, 1667]);
        let right = coefficients(&[6, 3, 6, 1, 7, 10_000]);
        let nulls = [0, 0, 0, 1, 0, 0];
        let columns = [
            decimal_column(&left, Some(&nulls)),
            decimal_column(&right, None),
        ];
        for (signature, expected) in [
            (S::LT_DECIMAL, &[Some(-10_002), Some(0)][..]),
            (S::GE_DECIMAL, &[Some(10_002), Some(40_002), Some(10_002)]),
        ] {
            let predicate = [
                node(quotient, COLUMN, 0, S::UNSPECIFIED, &[]),
                shown(),
                node(bigint(0), CALL, 0, signature, &[0, 1]),
            ];
            let filter =
                unsafe { bind_over(&[quotient], &below, &predicate, &[2], true, &dag()) }.unwrap();
            let output = stream::execute_fragment(
                &[&first, &filter, &last].map(stream::PlannedPipe::over_whole_page),
                &columns,
                left.len(),
            )
            .unwrap_or_else(|failure| panic!("{failure:?}"));
            assert_eq!(output, [(13, written(expected))]);
        }
        let missing = [Below::of(&first, 1)];
        let column = [node(quotient, COLUMN, 0, S::UNSPECIFIED, &[])];
        let failure = unsafe { bind_over(&[quotient], &missing, &column, &[0], false, &dag()) }
            .err()
            .unwrap();
        assert_eq!(failure.origin, b"tiforth_protocol\0");
    }

    /// The operator with such a constant stays native, as with such a column.
    #[test]
    fn a_constant_of_an_unknown_collation_is_declined() {
        let text = FieldType {
            tp: 0xfe,
            collate: 0,
            ..bigint(0)
        };
        let mut constant = node(text, BYTES, 0, S::UNSPECIFIED, &[]);
        (constant.bytes, constant.size) = (b"a".as_ptr(), 1);
        let failure = unsafe { bind(&[], &[constant], &[0], false, &dag()) }
            .err()
            .expect("declined");
        assert_eq!(failure.origin, b"tiforth_catalog_decline\0");
        assert_eq!(failure.text, Decline::Collation(0).to_string());
    }

    /// A comparison is declared BIGINT and is a Boolean in TiForth.
    #[test]
    fn an_expression_reads_the_boolean_of_the_projection_below() {
        let field = bigint(0);
        let compare = [
            node(field, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(field, INT64, 1, S::UNSPECIFIED, &[]),
            node(field, CALL, 0, S::GT_INT, &[0, 1]),
        ];
        let first = unsafe { bind(&[field], &compare, &[2], false, &dag()) }.unwrap();
        let below = [Below::of(&first, 0)];
        let add = [
            node(field, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(field, INT64, 1, S::UNSPECIFIED, &[]),
            node(field, CALL, 0, S::PLUS_INT, &[0, 1]),
        ];
        let sum = unsafe { bind_over(&[field], &below, &add, &[2], false, &dag()) }.unwrap();
        let filter = unsafe { bind_over(&[field], &below, &add, &[0], true, &dag()) }.unwrap();
        let values = [0_i64, 1, 2];
        let columns = [crate::arrays::testing::bigints(&values, None)];
        for (members, expected) in [
            (&[&first, &sum][..], &[Some(1), Some(1), Some(2)][..]),
            (&[&first, &filter, &sum], &[Some(2)]),
        ] {
            let members: Vec<_> = members
                .iter()
                .map(|plan| stream::PlannedPipe::over_whole_page(plan))
                .collect();
            let output = stream::execute_fragment(&members, &columns, values.len())
                .unwrap_or_else(|failure| panic!("{failure:?}"));
            assert_eq!(output, [(0, written(expected))]);
        }
    }

    /// Every declaration the readers carry (each type the C++ planner admits
    /// as an input) is written by `arrays::output`, whether it is a
    /// Projection result or a Selection survivor. A code the readers do not
    /// carry is declined before that.
    #[test]
    fn every_carried_declaration_is_written() {
        let binding = host_binding();
        let mut checked = Vec::new();
        for code in 0..=255 {
            for flags in [0, UNSIGNED] {
                let ty = FieldType {
                    tp: code,
                    flags,
                    width: if code == 0xf6 { 41 } else { -1 },
                    decimal: if code == 0xf6 { 3 } else { -1 },
                    collate: -46,
                    array: 0,
                };
                let field = wire_field(ty, "");
                let output = binding.check_output(&field, binding.column_layout(&field));
                if !TIFLASH_CARRIERS.carries(&field) {
                    assert_eq!(output, Err(Decline::Carrier(code)), "code {code}");
                    continue;
                }
                let Ok(sql_type) = field.sql_type() else {
                    continue;
                };
                let layout = PhysicalLayout::Default
                    .arrow_data_type(sql_type)
                    .unwrap_or_else(|e| panic!("code {code}: {e:?}"));
                assert_eq!(output, Ok(()), "code {code} flags {flags}");
                crate::arrays::output(&arrow_array::new_empty_array(&layout))
                    .unwrap_or_else(|e| panic!("code {code} flags {flags}: {e:?}"));
                checked.push(code);
            }
        }
        for code in CARRIED_CODES {
            assert!(checked.contains(code), "code {code} was not checked");
        }
        // A comparison declared BIGINT binds as Boolean, which is written.
        assert!(crate::arrays::output(&arrow_array::new_empty_array(&DataType::Boolean)).is_ok());
    }
}
