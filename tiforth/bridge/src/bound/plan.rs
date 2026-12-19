//! Decode the host's resolved TiFlash types and expression offsets. All scalar
//! support decisions, including unknown overloads, belong to TiForth's catalog.
use super::{
    Failure, UnsupportedOperator, arrays,
    native_type::FieldType,
    slice,
    source_policy::{SourcePushdownFacts, reconstruct_source_pushdown_flags},
};
use std::ffi::{CStr, c_char};
use std::fmt;
use std::sync::{Arc, OnceLock};
use tiforth_expression::BoundExpression;
use tiforth_functions::scalar::{
    BindingRequest, BytesCast, CallOptions, CharsetConversion, FunctionRegistry, ResultType,
    Scalar, SessionCapabilities,
};
use tiforth_operator::selection::{SelectionPlan, bind_truth};
use tiforth_types::statement::{KnownSourceFlags, RawSourceFlags, SQL_MODE_DECLARED_MASK};
use tiforth_types::{
    DateTimeValue, LogicalField, LogicalSchema, SqlKind, SqlType, mysql::FieldPurpose,
};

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

fn go_storage_arithmetic(name: &[u8]) -> Option<(&'static str, &'static str)> {
    Some(match name {
        b"PlusInt" => ("+", "builtinarithmeticplusintsig"),
        b"MultiplyReal" => ("*", "builtinarithmeticmultiplyrealsig"),
        _ => return None,
    })
}

fn go_storage_real(value: impl fmt::Display + fmt::LowerExp) -> String {
    let scientific = format!("{value:e}");
    if let Some((mantissa, exponent)) = scientific.split_once('e') {
        let exponent: i32 = exponent.parse().expect("finite real exponent");
        if !(-4..6).contains(&exponent) {
            return format!("{mantissa}e{exponent:+03}");
        }
    }
    match scientific.as_str() {
        "inf" => "+Inf".into(),
        "-inf" => "-Inf".into(),
        _ => value.to_string(),
    }
}

fn go_storage_operand(exprs: &[Expr], index: usize) -> Option<String> {
    let item = exprs.get(index)?;
    match item.tag {
        // Go PBToExpr keeps the column offset for evaluation and leaves the
        // UniqueID that Column.StringWithCtx displays at zero.
        0 => Some("Column#0".into()),
        1 => Some((item.number as i64).to_string()),
        2 => Some(item.number.to_string()),
        3 if item.ty.tp == 4 => Some(go_storage_real(f64::from_bits(item.number) as f32)),
        3 => Some(go_storage_real(f64::from_bits(item.number))),
        6 => Some("<nil>".into()),
        7 if !item.signature.is_null() => {
            let (_, name) =
                go_storage_arithmetic(unsafe { CStr::from_ptr(item.signature) }.to_bytes())?;
            let children = unsafe { slice(item.children, item.arity).ok()? };
            let [left, right] = children else {
                return None;
            };
            let prior = &exprs[..index];
            Some(format!(
                "sig_*expression.{name}({}, {})",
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

/// Decline a plan that would hand TiFlash a column the host cannot write
/// (`arrays::output`): a Selection returns its input columns, a Projection its
/// results. The decline takes the catalog's origin although no call is
/// unknown, because both are facts known at binding, before any row: TiFlash
/// then plans the stage natively and the query returns the rows Go and native
/// TiFlash return. Failing it instead would reject a query the host answers.
/// `code` is the wire field type code of the column, as in TiForth's
/// `OutputDecline::Output`.
fn check_writable(code: i32, ty: SqlType) -> Result<(), Failure> {
    if arrays::writable(ty) {
        Ok(())
    } else {
        Err(Failure::decline(format!(
            "the host cannot write field type code {code}"
        )))
    }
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
    if filter {
        for (field, (_, ty)) in source.iter().zip(&input) {
            check_writable(field.tp, ty.sql_type)?;
        }
    }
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
                if let Some((operator, _)) = go_storage_arithmetic(name.as_bytes())
                    && let [left, right] = children
                    && let (Some(left), Some(right)) = (
                        go_storage_operand(&exprs[..bound.len()], *left),
                        go_storage_operand(&exprs[..bound.len()], *right),
                    )
                {
                    function = function
                        .with_arithmetic_diagnostic_expression(Arc::from(format!(
                            "({left} {operator} {right})"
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
    if !filter {
        for idx in outputs {
            let (Some(item), Some(value)) = (exprs.get(*idx), bound.get(*idx)) else {
                return Err(Failure::transport("missing output"));
            };
            // A column reference carries no declaration of its own.
            let code = match item.tag {
                0 => source
                    .get(item.number as usize)
                    .map_or(item.ty.tp, |f| f.tp),
                _ => item.ty.tp,
            };
            check_writable(code, value.result_type().sql_type)?;
        }
    }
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
        let node = |tag, number, children: &'static [usize]| Expr {
            ty: double,
            tag,
            number,
            bytes: std::ptr::null(),
            size: 0,
            signature: if tag == 7 {
                c"MultiplyReal".as_ptr()
            } else {
                std::ptr::null()
            },
            storage_charset: std::ptr::null(),
            children: children.as_ptr(),
            arity: children.len(),
        };
        let exprs = [
            node(0, 0, &[]),
            node(0, 1, &[]),
            node(7, 0, &[0, 1]),
            node(3, 1e308_f64.to_bits(), &[]),
            node(7, 0, &[2, 3]),
        ];
        // SAFETY: All argument slices and signature strings live through binding.
        let plan = unsafe { bind(&[double, double], &exprs, &[4], false, 0, 0) }
            .unwrap_or_else(|failure| panic!("{failure:?}"));
        let input = plan.fields();
        let schema = LogicalSchema::new(&input).unwrap();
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
            report: &mut |_, level, report| {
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

    /// Every column a bound plan hands back to TiFlash goes through
    /// `arrays::output`. For each wire type code, as a Selection input (the
    /// bridge's input mapping) and as a Projection result (the shared result
    /// mapping), binding either admits a column `output` writes or declines
    /// the plan to native TiFlash naming the code. No third outcome.
    #[test]
    fn returned_columns_are_writable_or_declined_by_code() {
        use arrow_array::new_null_array;
        let declared = |tp, width, decimal| FieldType {
            tp,
            flags: 0,
            width,
            decimal,
            collate: 63,
            array: 0,
        };
        let bigint = declared(8, 20, 0);
        let node = |ty, number| Expr {
            ty,
            tag: 0,
            number,
            bytes: std::ptr::null(),
            size: 0,
            signature: std::ptr::null(),
            storage_charset: std::ptr::null(),
            children: std::ptr::null(),
            arity: 0,
        };
        let writes = |ty: SqlType| {
            let column = new_null_array(&ty.arrow_data_type().unwrap(), 1);
            crate::arrays::output(&column).is_ok()
        };
        let outcome = |code: i32, ty: SqlType, bound: Result<(), Failure>| {
            assert_eq!(arrays::writable(ty), writes(ty), "code {code}: {ty:?}");
            match bound {
                Ok(_) => {
                    assert!(writes(ty), "code {code}: admitted {ty:?}");
                    None
                }
                Err(failure) => {
                    assert!(!writes(ty), "code {code}: {failure:?}");
                    assert_eq!(failure.origin, b"tiforth_catalog_decline\0");
                    assert_eq!(
                        failure.text,
                        format!("the host cannot write field type code {code}")
                    );
                    Some(code)
                }
            }
        };
        let (mut inputs, mut results) = (Vec::new(), Vec::new());
        let (mut selection_declines, mut projection_declines) = (Vec::new(), Vec::new());
        let mut result_declines = Vec::new();
        for code in 0..=255 {
            // DECIMAL and BIT need a length; the others read it as unspecified.
            for field in [declared(code, -1, -1), declared(code, 10, 2)] {
                if let Ok(input) = field.logical(FieldPurpose::InputColumn) {
                    let ty = input.sql_type;
                    inputs.push(code);
                    // The predicate is the BIGINT; column 0 is returned as is.
                    let source = [field, bigint];
                    let selection =
                        unsafe { bind(&source, &[node(bigint, 1)], &[0], true, 0, 0) }.map(drop);
                    selection_declines.extend(outcome(code, ty, selection));
                    let projection =
                        unsafe { bind(&source, &[node(field, 0)], &[0], false, 0, 0) }.map(drop);
                    projection_declines.extend(outcome(code, ty, projection));
                }
                let bytes = field.collation().ok();
                if let Ok(ty) = field
                    .wire()
                    .field_metadata(bytes, FieldPurpose::Result)
                    .and_then(|metadata| metadata.sql_type())
                {
                    results.push(code);
                    result_declines.extend(outcome(code, ty, check_writable(code, ty)));
                }
            }
        }
        for list in [
            &mut inputs,
            &mut results,
            &mut selection_declines,
            &mut projection_declines,
            &mut result_declines,
        ] {
            list.dedup();
        }
        eprintln!("input codes {inputs:?}\nresult codes {results:?}");
        eprintln!(
            "declined: selection {selection_declines:?} projection {projection_declines:?} \
             result {result_declines:?}"
        );
        // FLOAT, NULL, TIME and VECTOR(FLOAT32) inputs are declined both as a
        // Selection's passthrough and as a Projection's column.
        assert_eq!(selection_declines, [4, 6, 11, 0xe1]);
        assert_eq!(projection_declines, selection_declines);
        // DECIMAL also reaches a Projection as a call result.
        assert_eq!(result_declines, [4, 6, 11, 0xe1, 0xf6]);

        // Declarations no wire code produces, by kind.
        let binary = declared(15, 10, -1)
            .logical(FieldPurpose::InputColumn)
            .unwrap();
        let SqlKind::Binary(bytes) = binary.sql_type.kind else {
            unreachable!()
        };
        for (kind, admitted) in [
            (SqlKind::Float32, false),
            (SqlKind::Null, false),
            (SqlKind::Duration { fsp: 3 }, false),
            (SqlKind::VectorFloat32 { dimension: None }, false),
            (
                SqlKind::Decimal {
                    precision: 10,
                    scale: 2,
                },
                false,
            ),
            (
                SqlKind::Decimal {
                    precision: 65,
                    scale: 30,
                },
                false,
            ),
            (SqlKind::LargeBinary(bytes), false),
            (SqlKind::Binary(bytes), true),
            (SqlKind::Float64, true),
            (SqlKind::Boolean, true),
            (SqlKind::DateTime { fsp: 6 }, true),
        ] {
            let ty = SqlType::new(kind).unwrap();
            assert_eq!(arrays::writable(ty), admitted, "{kind:?}");
            assert_eq!(writes(ty), admitted, "{kind:?}");
        }
    }
}
