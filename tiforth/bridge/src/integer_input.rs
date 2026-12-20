//! Borrowed Arrow views of TiFlash integer columns.
use crate::invalid;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, UInt64Array};
use arrow_buffer::{Buffer, NullBuffer, ScalarBuffer};
use arrow_schema::{ArrowError, DataType, SchemaRef};
use broken_pipeline::traits::arrow::Batch;
use std::ffi::{CStr, c_char, c_void};
use std::ptr::NonNull;
use std::sync::Arc;
use tiforth_memory::{BitmapLayout, HostMemory, SiteId};

#[repr(C)]
pub struct FlashField {
    pub(crate) name: *const c_char,
    pub(crate) node: usize,
    pub(crate) kind: u8,
    pub(crate) nullable: u8,
    pub(crate) display_width: i32,
}
impl FlashField {
    pub(crate) fn name(&self) -> Result<&str, ArrowError> {
        if self.name.is_null() {
            return Err(invalid("null field name"));
        }
        unsafe { CStr::from_ptr(self.name) }
            .to_str()
            .map_err(invalid)
    }
}
#[repr(C)]
struct FlashColumn {
    values: *const c_void,
    null_map: *const u8,
}
#[repr(C)]
pub(crate) struct FlashInput {
    columns: *const FlashColumn,
    width: usize,
    rows: usize,
    owner: *mut c_void,
    release: unsafe extern "C" fn(*mut c_void),
}
// SAFETY: the transferred native Block and descriptors are immutable. All its
// ColumnPtrs remain live through the custom Arrow buffer owner's final release.
unsafe impl Send for FlashInput {}
unsafe impl Sync for FlashInput {}
impl Drop for FlashInput {
    fn drop(&mut self) {
        unsafe { (self.release)(self.owner) }
    }
}
pub(crate) fn import(
    schema: &SchemaRef,
    memory: &HostMemory,
    input: Arc<FlashInput>,
) -> Result<Batch, ArrowError> {
    if input.width != schema.fields.len() || input.columns.is_null() {
        return Err(invalid("unexpected TiFlash block shape"));
    }
    let bytes = input
        .rows
        .checked_mul(size_of::<i64>())
        .filter(|b| *b <= isize::MAX as usize)
        .ok_or_else(|| invalid("oversized TiFlash input"))?;
    let mut arrays = Vec::with_capacity(input.width);
    for (col, field) in unsafe { std::slice::from_raw_parts(input.columns, input.width) }
        .iter()
        .zip(&schema.fields)
    {
        // A real, typed zero-row block still carries its native BlockInfo.
        // Its custom Arrow buffer retains the owner and needs no value pointer.
        let pointer = if bytes == 0 {
            NonNull::<i64>::dangling()
        } else {
            NonNull::new(col.values.cast::<i64>().cast_mut())
                .filter(|p| p.is_aligned())
                .ok_or_else(|| invalid("invalid 64-bit integer values"))?
        };
        if bytes != 0 && field.is_nullable() == col.null_map.is_null() {
            return Err(invalid("native null map differs from its binding"));
        }
        let nulls = if col.null_map.is_null() {
            None
        } else {
            let map = unsafe { std::slice::from_raw_parts(col.null_map, input.rows) };
            if map.iter().any(|n| *n != 0) {
                let mut valid = BitmapLayout::try_new(input.rows, 0)
                    .and_then(|layout| layout.try_allocate(memory, SiteId::host(0x5120)))
                    .map_err(invalid)?;
                for (i, &n) in map.iter().enumerate() {
                    if n == 0 {
                        valid.as_mut_bytes()[i / 8] |= 1 << (i % 8);
                    }
                }
                Some(NullBuffer::new(valid.freeze()))
            } else {
                None
            }
        };
        // SAFETY: the native lease owns a full block of immutable Int64 columns.
        let buffer =
            unsafe { Buffer::from_custom_allocation(pointer.cast(), bytes, input.clone()) };
        if bytes != 0 && buffer.as_ptr().cast::<c_void>() != col.values {
            return Err(invalid("input values were copied"));
        }
        let array: ArrayRef = match field.data_type() {
            DataType::Int64 => Arc::new(Int64Array::new(
                ScalarBuffer::new(buffer, 0, input.rows),
                nulls,
            )),
            DataType::UInt64 => Arc::new(UInt64Array::new(
                ScalarBuffer::new(buffer, 0, input.rows),
                nulls,
            )),
            _ => return Err(invalid("unsupported borrowed column type")),
        };
        arrays.push(array);
    }
    Ok(Arc::new(RecordBatch::try_new(schema.clone(), arrays)?))
}
