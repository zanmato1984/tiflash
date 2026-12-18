//! Decode the host's resolved TiFlash types and expression offsets. All scalar
//! support decisions, including unknown overloads, belong to TiForth's catalog.
use super::{
    Failure, UnsupportedOperator,
    native_type::FieldType,
    slice,
    source_policy::{SourcePushdownFacts, reconstruct_source_pushdown_flags},
};
use std::ffi::{CStr, c_char};
use std::sync::{Arc, OnceLock};
use tiforth_expression::BoundExpression;
use tiforth_functions::scalar::{
    BindingRequest, BytesCast, CallOptions, CharsetConversion, FunctionRegistry, ResultType,
    Scalar, SessionCapabilities,
};
use tiforth_operator::selection::{SelectionPlan, bind_truth};
use tiforth_types::statement::{KnownSourceFlags, RawSourceFlags, SQL_MODE_DECLARED_MASK};
use tiforth_types::{DateTimeValue, LogicalField, LogicalSchema, SqlKind, mysql::FieldPurpose};

#[repr(C)]
pub struct Expr {
    ty: FieldType,
    tag: u32,
    number: u64,
    bytes: *const u8,
    size: usize,
    signature: *const c_char,
    storage_charset: *const c_char,
    children: *const usize,
    arity: usize,
}
pub struct Plan {
    pub input: Vec<(String, ResultType)>,
    pub outputs: Vec<(String, BoundExpression)>,
    pub selection: Option<Arc<SelectionPlan>>,
    pub flags: KnownSourceFlags,
    /// The host's NOT NULL declaration of each Projection output. The
    /// host-receipt check applies it to every emitted block, see
    /// docs/requirements.md#declared-not-null-at-host-receipt.
    pub output_nullable: Vec<bool>,
}
impl Plan {
    pub fn fields(&self) -> Vec<LogicalField<'_>> {
        fields(&self.input)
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

fn go_storage_operand(exprs: &[Expr], index: usize) -> Option<String> {
    let item = exprs.get(index)?;
    match item.tag {
        // Go PBToExpr keeps the column offset for evaluation and leaves the
        // UniqueID that Column.StringWithCtx displays at zero.
        0 => Some("Column#0".into()),
        1 => Some((item.number as i64).to_string()),
        2 => Some(item.number.to_string()),
        7 if !item.signature.is_null() => {
            let name = unsafe { CStr::from_ptr(item.signature) }.to_bytes();
            let children = unsafe { slice(item.children, item.arity).ok()? };
            let [left, right] = children else {
                return None;
            };
            if name != b"PlusInt" {
                return None;
            }
            let prior = &exprs[..index];
            Some(format!(
                "sig_*expression.builtinarithmeticplusintsig({}, {})",
                go_storage_operand(prior, *left)?,
                go_storage_operand(prior, *right)?
            ))
        }
        _ => None,
    }
}

/// Whether the shared mapping lets TiForth produce a value of this declared
/// call result (`FieldPurpose::Result`). BoundPlan.cpp asks this for each call
/// before it submits a plan, because most calls bind without their declared
/// result. Byte semantics take no part in the decision. Whether this bridge
/// has a carrier for the type is not part of it either.
/// See docs/mysql-field-mapping.md#input-real-and-decimal-attributes.
pub fn admits_result(declared: FieldType) -> bool {
    declared
        .wire()
        .field_metadata(None, FieldPurpose::Result)
        .is_ok()
}

pub unsafe fn bind(
    source: &[FieldType],
    exprs: &[Expr],
    outputs: &[usize],
    filter: bool,
    sql_mode: u64,
    flags: u64,
) -> Result<Plan, Failure> {
    let input = source
        .iter()
        .enumerate()
        .map(|(i, t)| Ok((i.to_string(), t.logical(FieldPurpose::InputColumn)?)))
        .collect::<Result<Vec<_>, Failure>>()?;
    let declared = fields(&input);
    static REGISTRY: OnceLock<FunctionRegistry> = OnceLock::new();
    let registry = REGISTRY.get_or_init(FunctionRegistry::new);
    let schema = LogicalSchema::new(&declared).map_err(Failure::transport)?;
    let mut bound: Vec<BoundExpression> = Vec::with_capacity(exprs.len());
    for item in exprs {
        let children = unsafe { slice(item.children, item.arity)? };
        let args = children
            .iter()
            .map(|i| {
                bound
                    .get(*i)
                    .cloned()
                    .ok_or_else(|| Failure::transport("forward expression reference"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let node = match item.tag {
            0 => {
                BoundExpression::column(item.number as usize, schema).map_err(Failure::transport)?
            }
            1..=6 => {
                let ty = item.ty.logical(FieldPurpose::InputColumn)?.sql_type;
                if item.tag == 4 {
                    BoundExpression::owned_bytes_literal(
                        ty,
                        Some(unsafe { slice(item.bytes, item.size)? }.to_vec()),
                    )
                    .map_err(Failure::transport)?
                } else {
                    let value = match (item.tag, ty.kind) {
                        (1, SqlKind::Signed { .. }) => Scalar::I64(Some(item.number as i64)),
                        (2, SqlKind::Unsigned { .. }) => Scalar::U64(Some(item.number)),
                        (3, SqlKind::Float64) => Scalar::F64(Some(f64::from_bits(item.number))),
                        (5, SqlKind::DateTime { fsp }) => Scalar::DateTime(Some(
                            DateTimeValue::from_packed(item.number, fsp)
                                .map_err(Failure::transport)?,
                        )),
                        (6, SqlKind::Signed { .. }) => Scalar::I64(None),
                        (6, SqlKind::Unsigned { .. }) => Scalar::U64(None),
                        (6, SqlKind::Binary(_)) => Scalar::Bytes(None),
                        (6, SqlKind::Float64) => Scalar::F64(None),
                        (6, SqlKind::DateTime { .. }) => Scalar::DateTime(None),
                        _ => return Err(Failure::transport("literal differs from its bound type")),
                    };
                    BoundExpression::literal(ty, value).map_err(Failure::transport)?
                }
            }
            7 => {
                if item.signature.is_null() {
                    return Err(Failure::transport("missing native signature"));
                }
                let name = unsafe { CStr::from_ptr(item.signature) }
                    .to_str()
                    .map_err(Failure::transport)?;
                let options = match name {
                    "Hour" | "Month" => CallOptions {
                        propagate_operand_errors: true,
                        ..CallOptions::default()
                    },
                    "Sign" => CallOptions {
                        nan_as_zero: true,
                        ..CallOptions::default()
                    },
                    "Locate2Args" | "Locate3Args" | "Locate2ArgsUTF8" | "Locate3ArgsUTF8" => {
                        CallOptions::collation(item.ty.collation()?)
                    }
                    "CastIntAsString" | "CastRealAsString" | "CastTimeAsString"
                    | "CastStringAsString" => {
                        let source = unsafe { slice(item.children, item.arity)? }
                            .first()
                            .and_then(|i| exprs.get(*i))
                            .ok_or_else(|| Failure::transport("cast without an argument"))?;
                        CallOptions {
                            result: Some(item.ty.logical(FieldPurpose::Result)?.sql_type),
                            bytes_cast: Some(BytesCast {
                                source_width: source.ty.metadata(FieldPurpose::InputColumn)?.length,
                                target_width: item.ty.metadata(FieldPurpose::Result)?.length,
                                pad_to_width: item.ty.tp == 254
                                    && item.ty.collate.unsigned_abs() == 63,
                            }),
                            ..CallOptions::default()
                        }
                    }
                    // BoundPlan.cpp supplies the missing-policy marker for
                    // a decoder under CAST whose old wire has no policy. A
                    // decoder bound without a result or a conversion policy
                    // is refused by the catalog, as the marker was.
                    "FromBinary" if item.number == 2 => CallOptions::default(),
                    "ToBinary" | "FromBinary" => CallOptions {
                        result: Some(item.ty.logical(FieldPurpose::Result)?.sql_type),
                        charset_conversion: Some(CharsetConversion {
                            storage_charset_id: if item.storage_charset.is_null() {
                                0
                            } else {
                                let name = unsafe { CStr::from_ptr(item.storage_charset) }
                                    .to_str()
                                    .map_err(Failure::transport)?;
                                tiforth_collation::charset::Charset::from_name(name)
                                    .map_or(0, |charset| charset.id())
                            },
                            invalid_as_warning: item.number != 0,
                        }),
                        ..CallOptions::default()
                    },
                    "CastStringAsInt" => CallOptions {
                        result: Some(item.ty.logical(FieldPurpose::Result)?.sql_type),
                        in_union: item.number != 0,
                        ..CallOptions::default()
                    },
                    // CASE WHEN, IF, IFNULL and COALESCE take the result type
                    // the plan chose for all branches; TiForth binds them by
                    // ID as special forms and infers the result's nullability.
                    "IfInt" | "IfReal" | "IfDecimal" | "IfString" | "IfTime" | "IfDuration"
                    | "IfJson" | "CaseWhenInt" | "CaseWhenReal" | "CaseWhenDecimal"
                    | "CaseWhenString" | "CaseWhenTime" | "CaseWhenDuration" | "CaseWhenJson"
                    | "IfNullInt" | "IfNullReal" | "IfNullDecimal" | "IfNullString"
                    | "IfNullTime" | "IfNullDuration" | "IfNullJson" | "CoalesceInt"
                    | "CoalesceReal" | "CoalesceDecimal" | "CoalesceString" | "CoalesceTime"
                    | "CoalesceDuration" | "CoalesceJson" => {
                        CallOptions::result(item.ty.logical(FieldPurpose::Result)?.sql_type)
                    }
                    _ => CallOptions::default(),
                };
                let types = args
                    .iter()
                    .map(BoundExpression::result_type)
                    .collect::<Vec<_>>();
                let mut function = registry
                    .bind(
                        BindingRequest {
                            resolved_name: name,
                            arguments: &types,
                            result: None,
                            options,
                            host_declaration: None,
                        },
                        SessionCapabilities::default(),
                    )
                    .map_err(Failure::binding)?;
                if function.requirements().may_suspend() {
                    return Err(Failure::operator(UnsupportedOperator::new(
                        "TiFlash expression",
                        "session services in a synchronous block callback",
                    )));
                }
                if name == "PlusInt"
                    && let [left, right] = children
                    && let (Some(left), Some(right)) = (
                        go_storage_operand(&exprs[..bound.len()], *left),
                        go_storage_operand(&exprs[..bound.len()], *right),
                    )
                {
                    function = function
                        .with_arithmetic_diagnostic_expression(Arc::from(format!(
                            "({left} + {right})"
                        )))
                        .map_err(Failure::transport)?;
                }
                BoundExpression::from_bound_call(function, args).map_err(Failure::transport)?
            }
            _ => return Err(Failure::transport("unknown bound expression encoding")),
        };
        bound.push(node);
    }
    let output_nullable = outputs
        .iter()
        .map(|idx| {
            exprs
                .get(*idx)
                .map(|item| item.ty.wire().declared_nullable())
                .ok_or_else(|| Failure::transport("missing output"))
        })
        .collect::<Result<Vec<_>, Failure>>()?;
    let mut outputs = outputs
        .iter()
        .enumerate()
        .map(|(i, idx)| {
            Ok((
                i.to_string(),
                bound
                    .get(*idx)
                    .cloned()
                    .ok_or_else(|| Failure::transport("missing output"))?,
            ))
        })
        .collect::<Result<Vec<_>, Failure>>()?;
    if !filter
        && outputs.iter().any(|(_, value)| {
            matches!(
                value.result_type().sql_type.kind,
                SqlKind::Float32 | SqlKind::Duration { .. } | SqlKind::VectorFloat32 { .. }
            )
        })
    {
        return Err(Failure::operator(UnsupportedOperator::new(
            "TiFlash projection",
            "output column requires a native carrier",
        )));
    }
    let selection = if filter {
        for (_, predicate) in &mut outputs {
            *predicate = bind_truth(predicate.clone()).map_err(Failure::transport)?;
        }
        let predicates: Vec<_> = outputs
            .iter()
            .map(|(_, predicate)| predicate.clone())
            .collect();
        Some(SelectionPlan::compile_local(&predicates, schema).map_err(Failure::transport)?)
    } else {
        None
    };
    let raw = KnownSourceFlags::try_from_raw(RawSourceFlags {
        sql_mode_raw: sql_mode,
        sql_mode_known: sql_mode & SQL_MODE_DECLARED_MASK,
        conversion_flags_raw: 0,
        pushdown_flags_raw: Some(flags),
        error_levels_raw: [0; 7],
    })
    .map_err(Failure::transport)?;
    let facts = SourcePushdownFacts {
        in_restricted_sql: false,
        in_insert: false,
        in_update: false,
        in_delete: false,
        in_select: false,
        in_load_data: false,
    };
    let (flags, _) = reconstruct_source_pushdown_flags(raw, facts).map_err(Failure::transport)?;
    Ok(Plan {
        input,
        outputs,
        selection,
        flags,
        output_nullable,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// CASE WHEN, IF, IFNULL and COALESCE bind by their signature names with
    /// the declared result type; TiForth infers each result's nullability.
    #[test]
    fn special_forms_bind_with_their_declared_result_type() {
        let bigint = |flags| FieldType {
            tp: 8,
            flags,
            width: 20,
            decimal: 0,
            collate: 63,
            array: 0,
        };
        let null = std::ptr::null();
        let node = |ty, tag, number, signature: &'static [u8], children: &'static [usize]| Expr {
            ty,
            tag,
            number,
            bytes: null,
            size: 0,
            signature: if signature.is_empty() {
                std::ptr::null()
            } else {
                signature.as_ptr().cast()
            },
            storage_charset: std::ptr::null(),
            children: children.as_ptr(),
            arity: children.len(),
        };
        let exprs = [
            node(bigint(0), 0, 0, b"", &[]),
            node(bigint(0), 0, 1, b"", &[]),
            node(bigint(1), 1, 7, b"", &[]),
            node(bigint(0), 7, 0, b"IfInt\0", &[0, 1, 2]),
            // CASE without ELSE is nullable; the declaration is too.
            node(bigint(0), 7, 0, b"CaseWhenInt\0", &[0, 2]),
            // A NOT NULL last argument: TiForth infers NOT NULL under a
            // nullable declaration, which the host keeps.
            node(bigint(0), 7, 0, b"IfNullInt\0", &[1, 2]),
            node(bigint(0), 7, 0, b"CoalesceInt\0", &[0, 1, 2]),
        ];
        let source = [bigint(0), bigint(0)];
        let plan = unsafe { bind(&source, &exprs, &[3, 4, 5, 6], false, 0, 0) }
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
    fn call_results_that_go_rewrites_are_not_admitted() {
        let double = FieldType {
            tp: 5,
            flags: 0,
            width: 22,
            decimal: -1,
            collate: 63,
            array: 0,
        };
        let decimal = FieldType {
            tp: 0xf6,
            width: 10,
            decimal: 2,
            ..double
        };
        for rejected in [
            FieldType {
                flags: 32,
                ..double
            },
            FieldType {
                width: 10,
                decimal: 2,
                ..double
            },
            FieldType {
                tp: 4,
                width: 7,
                decimal: 2,
                ..double
            },
            FieldType {
                flags: 32,
                ..decimal
            },
        ] {
            assert!(!admits_result(rejected));
            // A stored column with the same declaration is still read.
            assert!(
                rejected
                    .wire()
                    .field_metadata(None, FieldPurpose::InputColumn)
                    .is_ok()
            );
        }
        for admitted in [
            double,
            FieldType {
                width: -1,
                ..double
            },
            FieldType {
                width: 10,
                ..double
            },
            decimal,
            FieldType {
                tp: 8,
                flags: 32,
                width: 20,
                decimal: 0,
                ..double
            },
        ] {
            assert!(admits_result(admitted));
        }
    }
}
