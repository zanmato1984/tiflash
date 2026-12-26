//! Convert the TiFlash physical declaration into an Arrow-side logical type.

use crate::native_error::NativeError;
use tiforth_collation::{Collation, CollationMode};
use tiforth_functions::scalar::ResultType;
use tiforth_types::{
    ByteSemantics,
    mysql::{FieldMetadata, FieldPurpose, WireFieldType},
};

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
    pub(super) fn collation(self) -> Result<ByteSemantics, NativeError> {
        let mode = if self.collate < 0 {
            CollationMode::New
        } else {
            CollationMode::Legacy
        };
        Collation::semantics(self.collate.unsigned_abs(), mode).ok_or_else(|| {
            NativeError::transport(format!("unknown bound TiFlash collation {}", self.collate))
        })
    }
    /// The wire declaration as Go TiDB serializes it. This FFI field has no
    /// ENUM/SET member count; the bound path's `bound::plan::Field` adds it.
    /// No member names reach the bridge, so '' is never known to be a member.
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
    /// ENUM (0xf7) stays declined, so routing is unchanged; the page importer
    /// already reads TiFlash's Enum16 words as TiForth's UInt16 ordinal, see
    /// `arrays::native_storage` for the known difference above 32767.
    pub(super) fn metadata(self, purpose: FieldPurpose) -> Result<FieldMetadata, NativeError> {
        let bytes = match self.tp {
            1..=12 | 0xe1 | 0xf6 => None,
            15 | 249..=254 => Some(self.collation()?),
            code => {
                return Err(NativeError::transport(format!(
                    "unsupported bound TiFlash field type {code}"
                )));
            }
        };
        self.wire()
            .field_metadata(bytes, purpose)
            .map_err(NativeError::transport)
    }
    /// Input columns and literals use `FieldPurpose::InputColumn`; call
    /// results use `FieldPurpose::Result`.
    pub(super) fn logical(self, purpose: FieldPurpose) -> Result<ResultType, NativeError> {
        Ok(ResultType {
            sql_type: self
                .metadata(purpose)?
                .sql_type()
                .map_err(NativeError::transport)?,
            nullable: self.wire().declared_nullable(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tiforth_types::SqlKind;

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
        let kind = |f: FieldType| {
            f.logical(FieldPurpose::InputColumn)
                .ok()
                .map(|x| x.sql_type.kind)
        };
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
    fn real_and_decimal_rewrites_are_read_but_never_produced() {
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
            assert!(field.logical(FieldPurpose::InputColumn).is_ok());
            assert!(field.logical(FieldPurpose::Result).is_err());
        }
        assert!(
            FieldType {
                width: -1,
                decimal: -1,
                ..float
            }
            .logical(FieldPurpose::Result)
            .is_ok()
        );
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
        assert!(
            !field
                .logical(FieldPurpose::InputColumn)
                .ok()
                .is_some_and(|x| x.nullable)
        );
        assert!(
            FieldType { flags: 0, ..field }
                .logical(FieldPurpose::InputColumn)
                .ok()
                .is_some_and(|x| x.nullable)
        );
    }
}
