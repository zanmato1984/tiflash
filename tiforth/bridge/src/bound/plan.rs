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
use std::ffi::{CStr, c_char};
use std::fmt;
use std::sync::{Arc, OnceLock};
use tiforth_expression::BoundExpression;
use tiforth_functions::scalar::{ResultType, Scalar, SessionCapabilities};
use tiforth_host_binding::{
    CallMetadata, CarrierSupport, ConstantKind, ConstantValue, DecimalCarrier, Decline,
    HostBinding, HostTree, NodeBinding, NodeKind, ScalarSig, TreeError, WireField,
    semantics::{HostSemantics, NanSign},
};
use tiforth_operator::{TiForthTypes, projection::Projection, selection::SelectionPlan};
use tiforth_types::{
    DateTimeValue, DecimalIntermediate, DecimalIntermediateLayout, LogicalField, LogicalSchema,
    SqlKind, SqlType, decimal_fits, mysql::WireFieldType, statement::KnownSourceFlags,
};

/// `BoundFlashField`: a node's tipb `FieldType` on the bound path. It adds
/// the declared charset and the ENUM/SET member count to `BoundFlashType`,
/// whose layout COUNT shares.
#[repr(C)]
pub struct Field {
    ty: FieldType,
    /// The declared charset, borrowed and NUL-terminated; null or `""` when
    /// the plan omits it.
    charset: *const c_char,
    elems: usize,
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

/// `BoundFlashExpr::tag`.
const COLUMN: u32 = 0;
const INT64: u32 = 1;
const UINT64: u32 = 2;
const FLOAT64: u32 = 3;
const BYTES: u32 = 4;
const TIME: u32 = 5;
const NULL: u32 = 6;
const CALL: u32 = 7;
/// tipb `MysqlBit`, Go's `KindBinaryLiteral` constant.
const BINARY_LITERAL: u32 = 8;
/// A TIME constant's nanoseconds.
const DURATION: u32 = 9;
/// A DECIMAL constant: its coefficient as a 32-byte little-endian word and its
/// own scale in `number`.
const DECIMAL: u32 = 10;
/// A VECTOR constant as Go stores it: the number of elements, then the elements.
const VECTOR: u32 = 11;

/// The declarations the page importer reads (`arrays::import`), by MySQL
/// type code. ENUM (0xf7) stays declined, so routing is unchanged; the
/// importer already reads TiFlash's Enum16 words as TiForth's UInt16
/// ordinal, see `arrays::native_storage`.
const INPUT_CODES: &[i32] = &[
    1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 0xe1, 15, 0xf6, 0xf9, 0xfa, 0xfb, 0xfc, 0xfd, 0xfe,
];
/// The declarations `arrays::output` writes back to TiFlash. NULL, TIME
/// (Duration) and VECTOR (List) have no result transport.
const OUTPUT_CODES: &[i32] = &[
    1, 2, 3, 4, 5, 7, 8, 9, 10, 12, 15, 0xf6, 0xf9, 0xfa, 0xfb, 0xfc, 0xfd, 0xfe,
];
/// A Projection's working DECIMAL result is narrowed to the fitted carrier
/// when it leaves TiForth (`arrays::narrow_output_decimals`).
const TIFLASH_CARRIERS: CarrierSupport =
    CarrierSupport::new(INPUT_CODES, false, DecimalCarrier::Fitted)
        .with_output_codes(OUTPUT_CODES)
        .with_decimal_outputs(&[DecimalCarrier::Fitted, DecimalCarrier::Working]);

/// TiFlash's process-wide binding: the standard catalog, SIGN's documented
/// zero result for NaN and the declarations this bridge carries.
fn host_binding() -> &'static HostBinding {
    static BINDING: OnceLock<HostBinding> = OnceLock::new();
    BINDING.get_or_init(|| {
        HostBinding::new(
            HostSemantics {
                nan_sign: NanSign::Zero,
            },
            TIFLASH_CARRIERS,
        )
    })
}

pub struct Plan {
    pub outputs: Vec<(String, BoundExpression)>,
    pub flags: KnownSourceFlags,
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

fn text<'a>(p: *const c_char) -> Result<&'a str, Failure> {
    if p.is_null() {
        return Ok("");
    }
    unsafe { CStr::from_ptr(p) }
        .to_str()
        .map_err(Failure::transport)
}

fn wire_field(ty: FieldType, charset: &str, elems: usize) -> WireField<'_> {
    WireField {
        ty: WireFieldType { elems, ..ty.wire() },
        collate: ty.collate,
        charset,
    }
}

/// A call the bridge keeps native after binding: see `on_bound`.
const JSON_UNQUOTE_DECLINE: Decline =
    Decline::Unsupported("JSON_UNQUOTE (TiFlash cannot render its invalid JSON conditions yet)");

fn declined(decline: Decline) -> Failure {
    Failure::declined(&decline)
}

fn tree_failure(error: TreeError<Failure>) -> Failure {
    match error {
        TreeError::Declined(decline) => declined(decline),
        TreeError::Host(failure) => failure,
        TreeError::Expression(error) => Failure::transport(error),
    }
}

/// A DECIMAL constant at the scale Go sent it with, which is the value's own
/// and not the declared one (`encodeDatum`, pkg/expression/expr_to_pb.go).
#[derive(Clone, Copy)]
struct DecimalConstant {
    coefficient: i256,
    scale: u8,
}

impl DecimalConstant {
    fn read(node: &Node<'_>) -> Option<Self> {
        Some(Self {
            coefficient: i256::from_le_bytes(node.bytes.try_into().ok()?),
            scale: node.number.try_into().ok()?,
        })
    }

    /// The value Go evaluates (`Constant.adjustDecimal`,
    /// pkg/expression/constant.go at 455ad14a): one with fewer fractional
    /// digits than declared is padded, one with more keeps them.
    fn declared(self, precision: u8, scale: u8) -> Option<Scalar<'static>> {
        let padding = scale.saturating_sub(self.scale);
        let coefficient = i256::from_i128(10)
            .checked_pow(padding.into())
            .and_then(|factor| self.coefficient.checked_mul(factor))?;
        let own = self.scale + padding;
        if own == scale && decimal_fits(coefficient, precision) {
            return Some(Scalar::Decimal { coefficient, scale });
        }
        DecimalIntermediate::from_fitted(coefficient, own, DecimalIntermediateLayout::Words)
            .ok()
            .map(Scalar::DecimalIntermediate)
    }
}

/// Go's `MyDecimal.String`, which a diagnostic prints.
impl fmt::Display for DecimalConstant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let scale = usize::from(self.scale);
        let digits = format!("{:0>1$}", self.coefficient.wrapping_abs(), scale + 1);
        let (integer, fraction) = digits.split_at(digits.len() - scale);
        if self.coefficient.is_negative() {
            f.write_str("-")?;
        }
        f.write_str(integer)?;
        if scale != 0 {
            write!(f, ".{fraction}")?;
        }
        Ok(())
    }
}

fn vector(bytes: &[u8]) -> Option<Vec<f32>> {
    let (count, elements) = bytes.split_first_chunk::<4>()?;
    let (elements, rest) = elements.as_chunks::<4>();
    (rest.is_empty() && elements.len() == u32::from_le_bytes(*count) as usize)
        .then(|| elements.iter().copied().map(f32::from_le_bytes).collect())
}

/// One node of the host's array, read once.
struct Node<'a> {
    declared: WireField<'a>,
    tag: u32,
    number: u64,
    bytes: &'a [u8],
    signature: ScalarSig,
    children: &'a [usize],
}

/// The host's postorder array as the shared walk reads it.
struct Tree<'a> {
    nodes: Vec<Node<'a>>,
    schema: LogicalSchema<'a>,
    binding: &'static HostBinding,
}

impl<'a> Tree<'a> {
    unsafe fn new(
        exprs: &'a [Expr],
        schema: LogicalSchema<'a>,
        width: usize,
        binding: &'static HostBinding,
    ) -> Result<Self, Failure> {
        let mut nodes = Vec::with_capacity(exprs.len());
        for (index, item) in exprs.iter().enumerate() {
            let children = unsafe { slice(item.children, item.arity)? };
            // An operand precedes its call.
            if children.iter().any(|child| *child >= index) {
                return Err(Failure::transport("forward expression reference"));
            }
            let signature = match item.tag {
                CALL => ScalarSig::from_raw(item.signature),
                COLUMN | INT64 | UINT64 | FLOAT64 | BYTES | TIME | NULL | BINARY_LITERAL
                | DURATION | DECIMAL | VECTOR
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
                BYTES | BINARY_LITERAL | CALL | DECIMAL | VECTOR => unsafe {
                    slice(item.bytes, item.size)?
                },
                _ => &[],
            };
            nodes.push(Node {
                declared: wire_field(item.field.ty, text(item.field.charset)?, item.field.elems),
                tag: item.tag,
                number: item.number,
                bytes,
                signature,
                children,
            });
        }
        Ok(Self {
            nodes,
            schema,
            binding,
        })
    }

    fn root_declaration(&self, root: usize) -> Result<WireField<'a>, Failure> {
        self.nodes
            .get(root)
            .map(|node| node.declared)
            .ok_or_else(|| Failure::transport("missing output"))
    }
}

/// The value of a constant other than bytes at its declared type. One TiForth
/// cannot hold there leaves the operator native: the plan is valid.
fn constant(node: &Node<'_>, ty: SqlType) -> Result<Scalar<'static>, Failure> {
    let civil = |fsp| DateTimeValue::from_packed(node.number, fsp).map_err(|_| unfit());
    Ok(match (node.tag, ty.kind) {
        (INT64, SqlKind::Signed { .. }) => Scalar::I64(Some(node.number.cast_signed())),
        (UINT64, SqlKind::Unsigned { .. }) => Scalar::U64(Some(node.number)),
        // Go encodes a constant by its datum, not its declaration: the
        // internal 0 and 1 (`NewZero`, `NewOne`) are Int64 datums typed
        // TINYINT UNSIGNED, as in the `count = 0` guard Go's MPP AVG
        // split pushes (`ConvertAvgForMPP`). A value both readings agree
        // on binds as the declared type.
        (INT64, SqlKind::Unsigned { .. }) if node.number.cast_signed() >= 0 => {
            Scalar::U64(Some(node.number))
        }
        (UINT64, SqlKind::Signed { .. }) if node.number.cast_signed() >= 0 => {
            Scalar::I64(Some(node.number.cast_signed()))
        }
        (FLOAT64, SqlKind::Float64) => Scalar::F64(Some(f64::from_bits(node.number))),
        // Go widens a FLOAT to a double, which narrows back exactly.
        (FLOAT64, SqlKind::Float32) => {
            let value = f64::from_bits(node.number);
            if f64::from(value as f32) != value {
                return Err(unfit());
            }
            Scalar::F32(value as f32)
        }
        (TIME, SqlKind::Date) => Scalar::Date(civil(0)?),
        (TIME, SqlKind::DateTime { fsp }) => Scalar::DateTime(Some(civil(fsp)?)),
        (TIME, SqlKind::Timestamp { fsp }) => Scalar::Timestamp(civil(fsp)?),
        (DURATION, SqlKind::Duration { fsp }) => Scalar::Duration {
            nanoseconds: node.number.cast_signed(),
            fsp,
        },
        (
            DECIMAL,
            SqlKind::Decimal {
                precision, scale, ..
            },
        ) => DecimalConstant::read(node)
            .and_then(|constant| constant.declared(precision, scale))
            .ok_or_else(unfit)?,
        (VECTOR, SqlKind::VectorFloat32 { .. }) => {
            Scalar::OwnedVectorFloat32(vector(node.bytes).ok_or_else(unfit)?.into())
        }
        (NULL, SqlKind::Signed { .. }) => Scalar::I64(None),
        (NULL, SqlKind::Unsigned { .. }) => Scalar::U64(None),
        (NULL, SqlKind::Binary(_)) => Scalar::Bytes(None),
        (NULL, SqlKind::Float64) => Scalar::F64(None),
        (NULL, SqlKind::DateTime { .. }) => Scalar::DateTime(None),
        (
            NULL,
            SqlKind::Float32
            | SqlKind::Decimal { .. }
            | SqlKind::Date
            | SqlKind::Timestamp { .. }
            | SqlKind::Duration { .. }
            | SqlKind::VectorFloat32 { .. },
        ) => Scalar::TypedNull(ty),
        _ => return Err(unfit()),
    })
}

fn unfit() -> Failure {
    declined(Decline::Unsupported(
        "a constant that does not fit its declared type",
    ))
}

impl HostTree for Tree<'_> {
    type Node = usize;
    type Error = Failure;

    fn kind(&self, node: usize) -> NodeKind {
        let node = &self.nodes[node];
        match node.tag {
            COLUMN => NodeKind::Column,
            CALL => NodeKind::Call(node.signature),
            BINARY_LITERAL => NodeKind::Constant(ConstantKind::BinaryLiteral),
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
        match node.tag {
            COLUMN => {
                return BoundExpression::column(node.number as usize, self.schema)
                    .map_err(Failure::transport);
            }
            // The tipb constant decoder has no BIT value yet.
            BINARY_LITERAL => return Err(declined(Decline::Unsupported("a MysqlBit constant"))),
            _ => {}
        }
        let ty = self
            .binding
            .column(&node.declared)
            .map_err(declined)?
            .sql_type;
        if node.tag == BYTES {
            return BoundExpression::owned_bytes_literal(ty, Some(node.bytes.to_vec()))
                .map_err(Failure::transport);
        }
        let value = constant(node, ty)?;
        BoundExpression::literal(ty, value).map_err(|_| unfit())
    }

    fn constant_value(&self, node: usize) -> Option<ConstantValue> {
        let node = &self.nodes[node];
        match node.tag {
            INT64 => Some(ConstantValue::Int64(node.number.cast_signed())),
            UINT64 => Some(ConstantValue::Uint64(node.number)),
            // A real constant travels as its double's bits; a FLOAT
            // declaration narrows it.
            FLOAT64 if node.declared.ty.code == 4 => {
                Some(ConstantValue::Float32(f64::from_bits(node.number) as f32))
            }
            FLOAT64 => Some(ConstantValue::Float64(f64::from_bits(node.number))),
            DECIMAL => {
                DecimalConstant::read(node).map(|value| ConstantValue::Decimal(Arc::new(value)))
            }
            NULL => Some(ConstantValue::Null),
            _ => None,
        }
    }

    fn on_bound(&mut self, node: usize, bound: &NodeBinding) -> Result<(), Failure> {
        // TiFlash cannot yet render JSON_UNQUOTE's invalid-JSON conditions
        // (the 3140 report and InvalidJsonUnicode), so a bound call stays
        // native until #refine:#88 declares and renders them (#refine:#76
        // Joe 1eddf142). Before S3-2 the bridge bound it without a declared
        // result and the catalog refused it; the route is unchanged.
        if self.nodes[node].signature == ScalarSig::JSON_UNQUOTE_SIG {
            return Err(declined(JSON_UNQUOTE_DECLINE));
        }
        if bound.call.requirements().may_suspend() {
            return Err(Failure::operator(UnsupportedOperator::new(
                "TiFlash expression",
                "session services in a synchronous block callback",
            )));
        }
        Ok(())
    }
}

/// Bind and prepare the plan. A catalog decline can leave the operator
/// native. Invalid bridge input and failures preparing a bound plan fail
/// the statement.
pub unsafe fn bind(
    source: &[FieldType],
    exprs: &[Expr],
    roots: &[usize],
    filter: bool,
    dag: &DagSettings,
) -> Result<Plan, Failure> {
    let binding = host_binding();
    let input = source
        .iter()
        .enumerate()
        .map(|(i, t)| {
            let column = binding.column(&wire_field(*t, "", 0)).map_err(declined)?;
            Ok((i.to_string(), column))
        })
        .collect::<Result<Vec<_>, Failure>>()?;
    let declared = fields(&input);
    let schema = LogicalSchema::new(&declared).map_err(Failure::transport)?;
    let mut tree = unsafe { Tree::new(exprs, schema, source.len(), binding)? };
    // A nested time operand can need the zone even under an integer root.
    let needs_zone = tree.nodes.iter().any(|node| {
        matches!(node.declared.ty.code, 7 | 10 | 12 | 14 | 17 | 18)
            || node.signature == ScalarSig::CAST_TIME_AS_INT
    });
    let settings = unsafe { dag.settings(needs_zone) }.map_err(Failure::settings)?;
    let services = SessionCapabilities::default();
    let mut outputs = Vec::with_capacity(roots.len());
    let mut output_nullable = Vec::with_capacity(roots.len());
    for (i, root) in roots.iter().enumerate() {
        let root_field = tree.root_declaration(*root)?;
        let bound = if filter {
            binding.bind_predicate(&mut tree, *root, services, &settings)
        } else {
            binding.bind_tree(&mut tree, *root, services, &settings)
        }
        .map_err(tree_failure)?;
        if !filter {
            binding
                .check_output(&root_field, bound.physical_layout())
                .map_err(declined)?;
        }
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
    let flags = settings.flags;
    let prepared = stream::prepare(&declared, selection, settings)?;
    Ok(Plan {
        outputs,
        flags,
        output_nullable,
        prepared,
    })
}

#[cfg(test)]
mod tests {
    use super::super::columns::Composition;
    use super::*;
    use arrow_schema::DataType;
    use tiforth_host_binding::ScalarSig as S;
    use tiforth_types::{PhysicalLayout, mysql::FieldPurpose};

    const UNSIGNED: i32 = 32;

    fn bigint(flags: i32) -> FieldType {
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

    // BoundBridge.h checks the same offsets when compiling the C++ adapter.
    #[test]
    fn bound_flash_expr_layout() {
        use std::mem::{align_of, offset_of, size_of};
        assert_eq!(size_of::<Expr>(), 88);
        assert_eq!(align_of::<Expr>(), 8);
        assert_eq!(offset_of!(Expr, field), 0);
        assert_eq!(offset_of!(Expr, tag), 40);
        assert_eq!(offset_of!(Expr, signature), 44);
        assert_eq!(offset_of!(Expr, number), 48);
        assert_eq!(offset_of!(Expr, bytes), 56);
        assert_eq!(offset_of!(Expr, size), 64);
        assert_eq!(offset_of!(Expr, children), 72);
        assert_eq!(offset_of!(Expr, arity), 80);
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
            (247, "tiforth_catalog_decline", "field type code 247"),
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

    fn node(
        ty: FieldType,
        tag: u32,
        number: u64,
        signature: ScalarSig,
        children: &'static [usize],
    ) -> Expr {
        Expr {
            field: Field {
                ty,
                charset: std::ptr::null(),
                elems: 0,
            },
            tag,
            number,
            bytes: std::ptr::null(),
            size: 0,
            signature: signature.raw(),
            children: children.as_ptr(),
            arity: children.len(),
        }
    }

    /// Every constant kind Go pushes down, at the value Go evaluates.
    #[test]
    fn constants_bind_at_the_value_go_evaluates() {
        let ty = |tp, width, decimal| FieldType {
            tp,
            flags: 0,
            width,
            decimal,
            collate: 63,
            array: 0,
        };
        let read = |ty, tag, number, bytes: &[u8]| {
            let node = Node {
                declared: wire_field(ty, "", 0),
                tag,
                number,
                bytes,
                signature: S::UNSPECIFIED,
                children: &[],
            };
            let sql_type = host_binding().column(&node.declared).unwrap().sql_type;
            constant(&node, sql_type).and_then(|value| {
                // The literal accepts the value at this type.
                BoundExpression::literal(sql_type, value.clone()).map_err(|_| unfit())?;
                Ok(value)
            })
        };
        let decimal = |precision, scale, coefficient: i256, own: u64| {
            read(
                ty(0xf6, precision, scale),
                DECIMAL,
                own,
                &coefficient.to_le_bytes(),
            )
        };
        let int = i256::from_i128;
        // Go's 1.5 as DECIMAL(2,1), and 1 declared DECIMAL(4,1), which it pads.
        for (precision, scale, coefficient, own, expected) in
            [(2, 1, 15, 1, 15), (4, 1, 1, 0, 10), (4, 2, -125, 2, -125)]
        {
            assert_eq!(
                decimal(precision, scale, int(coefficient), own).unwrap(),
                Scalar::Decimal {
                    coefficient: int(expected),
                    scale: scale as u8,
                }
            );
        }
        // More fraction digits, or more digits, than declared: Go keeps them.
        for (precision, scale, coefficient, own) in [(4, 1, 125, 2), (2, 1, 12345, 1)] {
            let expected = DecimalIntermediate::from_fitted(
                int(coefficient),
                own as u8,
                DecimalIntermediateLayout::Words,
            )
            .unwrap();
            assert_eq!(
                decimal(precision, scale, int(coefficient), own).unwrap(),
                Scalar::DecimalIntermediate(expected)
            );
        }
        let widest = i256::from_i128(10).pow(65) - i256::ONE;
        assert_eq!(
            decimal(65, 0, widest, 0).unwrap(),
            Scalar::Decimal {
                coefficient: widest,
                scale: 0
            }
        );
        // Padding past 65 digits stays native.
        let declines = |result: Result<Scalar<'static>, Failure>| {
            assert_eq!(
                result.expect_err("should decline").origin,
                b"tiforth_catalog_decline\0"
            );
        };
        declines(decimal(65, 1, widest, 0));

        let day = ((1994 * 13 + 1) << 46) | (1 << 41);
        let noon = day | (12 << 36);
        let packed = |number, fsp| DateTimeValue::from_packed(number, fsp).unwrap();
        for (ty, tag, number, expected) in [
            (ty(10, 10, 0), TIME, day, Scalar::Date(packed(day, 0))),
            (
                ty(12, 19, 0),
                TIME,
                noon,
                Scalar::DateTime(Some(packed(noon, 0))),
            ),
            (ty(7, 23, 3), TIME, noon, Scalar::Timestamp(packed(noon, 3))),
            (
                ty(11, 10, 0),
                DURATION,
                (-3_600_000_000_000_i64).cast_unsigned(),
                Scalar::Duration {
                    nanoseconds: -3_600_000_000_000,
                    fsp: 0,
                },
            ),
            (
                ty(4, 12, -1),
                FLOAT64,
                f64::from(1.1_f32).to_bits(),
                Scalar::F32(1.1),
            ),
        ] {
            assert_eq!(read(ty, tag, number, &[]).unwrap(), expected);
        }
        // A FLOAT that did not come from one, and a date with a time.
        declines(read(ty(4, 12, -1), FLOAT64, 1.1_f64.to_bits(), &[]));
        declines(read(ty(10, 10, 0), TIME, noon, &[]));

        let mut elements = 2_u32.to_le_bytes().to_vec();
        elements.extend([1.5_f32, -2.0].iter().flat_map(|v| v.to_le_bytes()));
        assert_eq!(
            read(ty(0xe1, 2, 0), VECTOR, 0, &elements).unwrap(),
            Scalar::OwnedVectorFloat32(vec![1.5, -2.0].into())
        );
        declines(read(ty(0xe1, 2, 0), VECTOR, 0, &elements[..8]));

        // A NULL of every type an expression can read.
        for tp in [1, 4, 5, 7, 8, 10, 11, 12, 15, 0xe1, 0xf6] {
            assert!(read(ty(tp, 10, 0), NULL, 0, &[]).unwrap().is_null());
        }
    }

    #[test]
    fn a_decimal_constant_prints_as_go_prints_it() {
        for (coefficient, scale, text) in [
            (15, 1, "1.5"),
            (-5, 2, "-0.05"),
            (0, 1, "0.0"),
            (120, 0, "120"),
        ] {
            let coefficient = i256::from_i128(coefficient);
            assert_eq!(DecimalConstant { coefficient, scale }.to_string(), text);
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
                    stream::PlannedPipe {
                        plan,
                        budget: None,
                        inputs: kept,
                        carried: &[],
                    },
                ],
                offered,
                flags.len(),
            )
            .unwrap();
            assert_eq!(output, [(0, written(&expected))]);
        }
    }

    /// `x + 1` over one BIGINT column.
    fn plus_one() -> Plan {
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
            stream::Member::Expression(stream::PlannedPipe {
                plan,
                budget: None,
                inputs,
                carried,
            })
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
            let member = stream::Member::Expression(stream::PlannedPipe {
                plan: &plan,
                budget: None,
                inputs,
                carried,
            });
            let failure = Composition::new(1, &[member]).err().unwrap();
            assert_eq!(failure.origin, b"tiforth_protocol\0");
        }
        let member = stream::Member::Expression(stream::PlannedPipe::over_whole_page(&plan));
        let unread = Composition::new(2, &[member]).unwrap();
        assert_eq!(unread.import().err().unwrap().origin, b"tiforth_protocol\0");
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
        use tiforth_expression::{CompiledExpression, compat::SynchronousEvaluation};
        use tiforth_functions::{
            cast::CivilTimeZone,
            scalar::{ConditionLevel, EvalContext},
            statement::StatementContext,
        };
        use tiforth_host_binding::{WireDagSettings, settings_from_dag_in_zone};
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
            host_binding().column(&wire_field(time, "", 0)).unwrap(),
        )];
        let fields = fields(&input);
        let schema = LogicalSchema::new(&fields).unwrap();
        let program = CompiledExpression::from_bound(&plan.outputs[0].1, schema).unwrap();
        let settings = settings_from_dag_in_zone(
            &WireDagSettings {
                flags: FLAG_IN_SELECT_STMT | FLAG_TRUNCATE_AS_WARNING,
                sql_mode: 0,
                time_zone_name: "",
                time_zone_offset: 0,
                div_precision_increment: None,
                max_allowed_packet: None,
                local_time_zone: None,
            },
            CivilTimeZone::UTC,
        )
        .unwrap();
        let statement = StatementContext::try_from(settings).unwrap();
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
        use tiforth_expression::{CompiledExpression, compat::SynchronousEvaluation};
        use tiforth_functions::{
            cast::{CivilTimeZone, NumericCondition},
            scalar::{ConditionLevel, EvalContext},
            statement::{StatementContext, StatementSettings},
        };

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
            .map(|(i, t)| {
                (
                    i.to_string(),
                    binding.column(&wire_field(*t, "", 0)).unwrap(),
                )
            })
            .collect::<Vec<_>>();
        let fields = fields(&input);
        let schema = LogicalSchema::new(&fields).unwrap();
        let output = &plan.outputs[0].1;
        assert_eq!(output.result_type().sql_type.kind, SqlKind::Float64);
        let program = CompiledExpression::from_bound(output, schema).unwrap();
        let statement = StatementContext::try_from(StatementSettings {
            flags: plan.flags,
            time_zone: CivilTimeZone::UTC,
            now: None,
            div_precision_increment: 4,
            default_week_format: None,
            max_allowed_packet: None,
            block_encryption_mode: None,
        })
        .unwrap();
        let mut observed = Vec::new();
        let mut context = EvalContext {
            statement: &statement,
            report: &mut |_, level, report: tiforth_types::statement::RenderedCondition<'_>| {
                observed.push((
                    level,
                    report.template.mysql_code,
                    report.template.sqlstate,
                    NumericCondition::from_report(report).unwrap().message(),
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
    /// to the native boundary and fails the block. Native TiFlash discards
    /// that half-written block: `tiforth/native/tiflash-bound/
    /// BoundTransform.cpp` appends written rows to its pending output
    /// (`write`, :258), the error condition becomes `callback_error` (:365),
    /// `checkPush` rethrows it (:247) inside `push` (:127), so the transform
    /// never reaches `finishOutput` (:129) and the client receives no row of
    /// the failing block, as with native TiFlash. Which earlier blocks
    /// reached the client depends on paging, not on TiForth (#refine:#237
    /// msg=86525c2f).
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
        use tiforth_expression::{CompiledExpression, compat::SynchronousEvaluation};
        use tiforth_functions::{
            cast::CivilTimeZone,
            scalar::EvalContext,
            statement::{StatementContext, StatementSettings},
        };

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
            binding.column(&wire_field(count, "", 0)).unwrap(),
        )];
        let fields = fields(&input);
        let schema = LogicalSchema::new(&fields).unwrap();
        let statement = StatementContext::try_from(StatementSettings {
            flags: plan.flags,
            time_zone: CivilTimeZone::UTC,
            now: None,
            div_precision_increment: 4,
            default_week_format: None,
            max_allowed_packet: None,
            block_encryption_mode: None,
        })
        .unwrap();
        let mut context = EvalContext {
            statement: &statement,
            report: &mut |_, _, _: tiforth_types::statement::RenderedCondition<'_>| Ok(()),
        };
        let guard = CompiledExpression::from_bound(&plan.outputs[0].1, schema).unwrap();
        let divisor = CompiledExpression::from_bound(&plan.outputs[1].1, schema).unwrap();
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

        let negative = [node(
            tiny_unsigned,
            INT64,
            (-1_i64).cast_unsigned(),
            S::UNSPECIFIED,
            &[],
        )];
        let failure = unsafe { bind(&[count], &negative, &[0], false, &dag()) }
            .err()
            .expect("no single value");
        // Go can send it, so the operator stays native.
        assert_eq!(failure.origin, b"tiforth_catalog_decline\0");
        assert!(
            failure.text.contains("does not fit its declared type"),
            "{}",
            failure.text
        );
    }

    /// A call declaring a result Go rewrites as it produces it (FLOAT or
    /// DOUBLE (M,D), UNSIGNED real) is declined by the shared result
    /// mapping, which replaced the C++ `declaresUnproducedResult` pre-check.
    #[test]
    fn call_results_that_go_rewrites_are_declined() {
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
        let failure = unsafe { bind(&[double], &exprs, &[1], false, &dag()) }
            .err()
            .expect("declined");
        assert_eq!(failure.origin, b"tiforth_catalog_decline\0");
        assert_eq!(failure.text, Decline::FieldType(5).to_string());
    }

    /// JSON_UNQUOTE binds in the shared layer but stays native until TiFlash
    /// renders its invalid JSON conditions (#refine:#76, #refine:#88).
    #[test]
    fn json_unquote_stays_native() {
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
        let failure = unsafe { bind(&[varchar], &exprs, &[1], false, &dag()) }
            .err()
            .expect("declined");
        assert_eq!(failure.origin, b"tiforth_catalog_decline\0");
        assert_eq!(failure.text, JSON_UNQUOTE_DECLINE.to_string());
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
    /// cast to DECIMAL(20,0) with InUnionMetadata false. TiForth keeps Go's
    /// working words; the bridge writes the plain DECIMAL TiFlash carries.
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
        assert_eq!(plan.outputs[0].1.physical_layout(), WORDS);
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
        // DECIMAL UNSIGNED stays native: SqlType does not record the flag
        // under which Go converts a signed operand through uint64.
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
        let failure = unsafe { bind(&[source], &exprs, &[1], false, &dag()) }
            .err()
            .expect("declined");
        assert_eq!(failure.text, Decline::FieldType(0xf6).to_string());
    }

    /// Go's working quotient and product, presented at their declared scale.
    #[test]
    fn working_arithmetic_roots_are_written_as_fitted_decimals() {
        // DECIMAL(10,0) / DECIMAL(10,0) with div_precision_increment 4 is
        // DECIMAL(14,4): Go keeps 0.166666666 and presents 0.1667.
        let operand = decimal(10, 0, 0);
        let exprs = [
            node(operand, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(operand, COLUMN, 1, S::UNSPECIFIED, &[]),
            node(decimal(14, 4, 0), CALL, 0, S::DIVIDE_DECIMAL, &[0, 1]),
        ];
        let plan = unsafe { bind(&[operand, operand], &exprs, &[2], false, &dag()) }
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        assert_eq!(plan.outputs[0].1.physical_layout(), WORDS);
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
        assert_eq!(plan.outputs[0].1.physical_layout(), WORDS);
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

    /// Working words still flow between TiForth calls: only the root result
    /// is narrowed. A Selection writes its fitted input columns back as
    /// before.
    #[test]
    fn working_decimals_inside_a_fragment_and_selections_are_unchanged() {
        let source = FieldType {
            collate: -63,
            ..bigint(0)
        };
        let target = decimal(20, 0, 128);
        let exprs = [
            node(source, COLUMN, 0, S::UNSPECIFIED, &[]),
            node(target, CALL, 0, S::CAST_INT_AS_DECIMAL, &[0]),
            node(decimal(40, 0, 128), CALL, 0, S::MULTIPLY_DECIMAL, &[1, 1]),
        ];
        let plan = unsafe { bind(&[source], &exprs, &[2], false, &dag()) }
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
        let min = arrow_buffer::i256::from_i128(i128::from(i64::MIN));
        assert_eq!(
            output,
            [(
                14,
                vec![
                    Some(arrow_buffer::i256::from_i128(9)),
                    Some(arrow_buffer::i256::from_i128(1_000_000_000_000_000_000)),
                    Some(min * min),
                ]
            )]
        );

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

    /// Every declaration the readers carry (each type the C++ planner admits
    /// as an input) is either written by `arrays::output` or declined as a
    /// fragment output with `Decline::Output(code)`, whether it is a
    /// Projection result or a Selection survivor. A code the readers do not
    /// carry is declined before that.
    #[test]
    fn every_carried_declaration_is_written_or_declined() {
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
                let field = wire_field(ty, "", 0);
                let output = binding.check_output(&field, binding.column_layout(&field));
                if !TIFLASH_CARRIERS.carries(&field) {
                    assert_eq!(output, Err(Decline::Carrier(code)), "code {code}");
                    continue;
                }
                for purpose in [FieldPurpose::InputColumn, FieldPurpose::Result] {
                    let Ok(sql_type) = field.sql_type(purpose) else {
                        continue;
                    };
                    let layout = PhysicalLayout::Default
                        .arrow_data_type(sql_type)
                        .unwrap_or_else(|e| panic!("code {code}: {e:?}"));
                    let writable =
                        crate::arrays::output(&arrow_array::new_empty_array(&layout)).is_ok();
                    let expected = if writable {
                        Ok(())
                    } else {
                        Err(Decline::Output(code))
                    };
                    assert_eq!(output, expected, "code {code} flags {flags} {purpose:?}");
                    checked.push(code);
                }
            }
        }
        for code in INPUT_CODES {
            assert!(checked.contains(code), "code {code} was not checked");
        }
        // TIME is read as Duration and has no result transport.
        assert!(!OUTPUT_CODES.contains(&11));
        // A comparison declared BIGINT binds as Boolean, which is written.
        assert!(crate::arrays::output(&arrow_array::new_empty_array(&DataType::Boolean)).is_ok());
    }
}
