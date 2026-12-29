//! Convert the TiFlash physical declaration into an Arrow-side logical type.

use crate::native_error::NativeError;
use tiforth_collation::{Collation, CollationMode};
use tiforth_functions::scalar::ResultType;
use tiforth_types::{
    ByteSemantics, SqlKind, SqlType,
    mysql::{FieldMetadata, WireFieldType},
};

/// The collation of a tipb `FieldType.collate`, which is negative under the new
/// collations.
pub(crate) fn collation(id: i32) -> Result<ByteSemantics, NativeError> {
    let mode = if id < 0 {
        CollationMode::New
    } else {
        CollationMode::Legacy
    };
    Collation::semantics(id.unsigned_abs(), mode)
        .ok_or_else(|| NativeError::transport(format!("unknown bound TiFlash collation {id}")))
}

/// `ty` for values that compare as strings of the collation `id` do, if they are
/// strings.
pub(crate) fn compared(ty: SqlType, id: i32) -> Result<SqlType, NativeError> {
    Ok(match ty.kind {
        SqlKind::Binary(_) => SqlType {
            kind: SqlKind::Binary(collation(id)?),
        },
        _ => ty,
    })
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct FieldType {
    pub(crate) tp: i32,
    pub(crate) flags: i32,
    pub(crate) width: i32,
    pub(crate) decimal: i32,
    pub(crate) collate: i32,
    pub(crate) array: i32,
}
impl FieldType {
    /// BIGINT NOT NULL.
    pub(super) const BIGINT: Self = Self {
        tp: 8,
        flags: 1,
        width: 20,
        decimal: 0,
        collate: 63,
        array: 0,
    };

    pub(super) fn collation(self) -> Result<ByteSemantics, NativeError> {
        collation(self.collate)
    }
    /// The wire declaration as Go TiDB serializes it, without the members of an
    /// ENUM or SET.
    pub(crate) fn wire(self) -> WireFieldType {
        WireFieldType {
            code: self.tp,
            flags: self.flags.cast_unsigned(),
            flen: self.width,
            decimal: self.decimal,
            elems: 0,
            empty_member: false,
            array: self.array != 0,
        }
    }
    /// TiForth's shared mapping of this declaration. The code list is the
    /// set of native column carriers this bridge can import or emit.
    /// An aggregate reads a YEAR as the SMALLINT that TiFlash stores and never
    /// reads an ENUM, so neither is in it.
    pub(super) fn metadata(self) -> Result<FieldMetadata, NativeError> {
        let bytes = match self.tp {
            1..=12 | 0xe1 | 0xf5 | 0xf6 => None,
            15 | 249..=254 => Some(self.collation()?),
            code => {
                return Err(NativeError::transport(format!(
                    "unsupported bound TiFlash field type {code}"
                )));
            }
        };
        self.wire()
            .field_metadata(bytes)
            .map_err(NativeError::transport)
    }
    pub(super) fn logical(self) -> Result<ResultType, NativeError> {
        Ok(ResultType {
            sql_type: self
                .metadata()?
                .sql_type()
                .map_err(NativeError::transport)?,
            nullable: self.wire().declared_nullable(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn datetime_field_precision_preserves_unspecified_and_rejects_invalid() {
        let field = FieldType {
            tp: 12,
            flags: 0,
            width: 19,
            decimal: -1,
            collate: 63,
            array: 0,
        };
        let kind = |f: FieldType| f.logical().ok().map(|x| x.sql_type.kind);
        assert!(matches!(kind(field), Some(SqlKind::DateTime { fsp: 0 })));
        assert!(matches!(
            kind(FieldType {
                decimal: 6,
                ..field
            }),
            Some(SqlKind::DateTime { fsp: 6 })
        ));
        assert!(
            kind(FieldType {
                decimal: -2,
                ..field
            })
            .is_none()
        );
        assert!(
            kind(FieldType {
                decimal: 7,
                ..field
            })
            .is_none()
        );
    }

    #[test]
    fn real_attributes_keep_the_carrier_of_the_plain_type() {
        let float = FieldType {
            tp: 4,
            flags: 0,
            width: 7,
            decimal: 2,
            collate: 63,
            array: 0,
        };
        let unsigned_double = FieldType {
            tp: 5,
            flags: 32,
            width: -1,
            decimal: -1,
            ..float
        };
        for field in [float, unsigned_double] {
            assert!(field.logical().is_ok());
        }
    }

    #[test]
    fn not_null_flag_is_the_declared_nullability() {
        let field = FieldType {
            tp: 8,
            flags: 1,
            width: 20,
            decimal: 0,
            collate: 63,
            array: 0,
        };
        assert!(!field.logical().ok().is_some_and(|x| x.nullable));
        assert!(
            FieldType { flags: 0, ..field }
                .logical()
                .ok()
                .is_some_and(|x| x.nullable)
        );
    }
}
