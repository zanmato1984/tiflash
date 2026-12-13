//! Import the host's compatible immutable buffers. The C++ lease retains the
//! Block and its converted legacy columns until the last Arrow owner drops.
use crate::native_error::{NativeError, slice};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, DurationNanosecondArray, Float32Array,
    Float64Array, Int64Array, ListArray, NullArray, RecordBatch, RecordBatchOptions, StructArray,
    UInt8Array, UInt64Array,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use std::{ffi::c_void, ptr::NonNull, sync::Arc};
use tiforth_memory::{BitmapLayout, HostMemory, RetainedLayout, SiteId, freeze_allocation};
use tiforth_types::DateTimeValue;

#[repr(C)]
pub struct Column {
    values: *const c_void,
    offsets: *const i32,
    nulls: *const u8,
    bytes: usize,
}
#[repr(C)]
pub struct Page {
    columns: *const Column,
    width: usize,
    rows: usize,
    owner: *mut c_void,
    release: unsafe extern "C" fn(*mut c_void),
}
unsafe impl Send for Page {}
unsafe impl Sync for Page {}
impl Drop for Page {
    fn drop(&mut self) {
        unsafe { (self.release)(self.owner) }
    }
}
fn buffer<T>(ptr: *const T, count: usize, owner: &Arc<Page>) -> Result<Buffer, NativeError> {
    let bytes = count
        .checked_mul(size_of::<T>())
        .filter(|v| *v <= isize::MAX as usize)
        .ok_or_else(|| NativeError::transport("oversized array"))?;
    let ptr = if bytes == 0 {
        NonNull::<T>::dangling()
    } else {
        NonNull::new(ptr.cast_mut())
            .filter(|p| p.is_aligned())
            .ok_or_else(|| NativeError::transport("invalid array pointer"))?
    };
    Ok(unsafe { Buffer::from_custom_allocation(ptr.cast(), bytes, owner.clone()) })
}
pub fn import(
    page: Arc<Page>,
    schema: &SchemaRef,
    memory: &HostMemory,
    fsp: &[u8],
) -> Result<RecordBatch, NativeError> {
    let n = page.rows;
    if page.width != schema.fields().len() {
        return Err(NativeError::transport("wrong input width"));
    }
    let mut result = Vec::with_capacity(page.width);
    for (i, col) in unsafe { slice(page.columns, page.width)? }
        .iter()
        .enumerate()
    {
        let dtype = schema.field(i).data_type();
        if dtype == &DataType::Null {
            result.push(Arc::new(NullArray::new(n)) as ArrayRef);
            continue;
        }
        let nulls = if col.nulls.is_null() {
            None
        } else {
            let map = unsafe { slice(col.nulls, n)? };
            if map.iter().any(|v| *v != 0) {
                let mut valid = BitmapLayout::try_new(n, 0)
                    .and_then(|v| v.try_allocate(memory, SiteId::host(0x5180)))
                    .map_err(NativeError::memory)?;
                for (j, v) in map.iter().enumerate() {
                    if *v == 0 {
                        valid.as_mut_bytes()[j / 8] |= 1 << (j % 8);
                    }
                }
                Some(NullBuffer::new(valid.freeze()))
            } else {
                None
            }
        };
        let array: ArrayRef = match dtype {
            DataType::Int64 => Arc::new(Int64Array::new(
                buffer(col.values.cast::<i64>(), n, &page)?.into(),
                nulls,
            )),
            DataType::UInt64 => Arc::new(UInt64Array::new(
                buffer(col.values.cast::<u64>(), n, &page)?.into(),
                nulls,
            )),
            DataType::Float32 => Arc::new(Float32Array::new(
                buffer(col.values.cast::<f32>(), n, &page)?.into(),
                nulls,
            )),
            DataType::Duration(TimeUnit::Nanosecond) => Arc::new(DurationNanosecondArray::new(
                buffer(col.values.cast::<i64>(), n, &page)?.into(),
                nulls,
            )),
            DataType::List(item) => {
                let offset_count = n
                    .checked_add(1)
                    .ok_or_else(|| NativeError::transport("oversized vector offsets"))?;
                let offsets = OffsetBuffer::new(buffer(col.offsets, offset_count, &page)?.into());
                if col.bytes % std::mem::size_of::<f32>() != 0 {
                    return Err(NativeError::transport("invalid vector element buffer"));
                }
                let values = Float32Array::new(
                    buffer(
                        col.values.cast::<f32>(),
                        col.bytes / std::mem::size_of::<f32>(),
                        &page,
                    )?
                    .into(),
                    None,
                );
                Arc::new(
                    ListArray::try_new(item.clone(), offsets, Arc::new(values), nulls)
                        .map_err(NativeError::transport)?,
                )
            }
            DataType::Float64 => Arc::new(Float64Array::new(
                buffer(col.values.cast::<f64>(), n, &page)?.into(),
                nulls,
            )),
            DataType::Binary => {
                let offsets = OffsetBuffer::new(ScalarBuffer::from(buffer(
                    col.offsets,
                    n.checked_add(1)
                        .ok_or_else(|| NativeError::transport("oversized offsets"))?,
                    &page,
                )?));
                Arc::new(
                    BinaryArray::try_new(
                        offsets,
                        buffer(col.values.cast::<u8>(), col.bytes, &page)?,
                        nulls,
                    )
                    .map_err(NativeError::transport)?,
                )
            }
            DataType::Boolean => {
                let data = buffer(col.values.cast::<u8>(), n.div_ceil(8), &page)?;
                Arc::new(BooleanArray::new(BooleanBuffer::new(data, 0, n), nulls))
            }
            DataType::Struct(fields) => {
                let packed =
                    UInt64Array::new(buffer(col.values.cast::<u64>(), n, &page)?.into(), None);
                let layout = RetainedLayout::new(n, 1, 0).map_err(NativeError::memory)?;
                let mut grant = memory
                    .try_allocate(layout, SiteId::host(0x5181))
                    .map_err(NativeError::memory)?;
                for (row, value) in packed.values().iter().enumerate() {
                    if nulls.as_ref().is_none_or(|m| m.is_valid(row)) {
                        grant.as_mut_slice()[row] = DateTimeValue::from_packed(*value, fsp[i])
                            .map_err(NativeError::transport)?
                            .status_code();
                    }
                }
                let status = UInt8Array::new(freeze_allocation(grant).into(), None);
                Arc::new(
                    StructArray::try_new(
                        fields.clone(),
                        vec![Arc::new(packed), Arc::new(status)],
                        nulls,
                    )
                    .map_err(NativeError::transport)?,
                )
            }
            _ => return Err(NativeError::transport("unsupported native column encoding")),
        };
        result.push(array);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(n));
    RecordBatch::try_new_with_options(schema.clone(), result, &options)
        .map_err(NativeError::transport)
}
#[repr(C)]
pub struct Output {
    kind: u32,
    values: *const c_void,
    offsets: *const i32,
    validity: *const u8,
    bit_offset: usize,
    valid_offset: usize,
}
pub fn output(array: &ArrayRef) -> Result<Output, NativeError> {
    let (kind, values, offsets, bit_offset) = match array.data_type() {
        DataType::Int64 => (
            0,
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .as_ptr()
                .cast(),
            std::ptr::null(),
            0,
        ),
        DataType::UInt64 => (
            1,
            array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .values()
                .as_ptr()
                .cast(),
            std::ptr::null(),
            0,
        ),
        DataType::Boolean => {
            let v = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .values();
            (2, v.values().as_ptr().cast(), std::ptr::null(), v.offset())
        }
        DataType::Float64 => (
            3,
            array
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .values()
                .as_ptr()
                .cast(),
            std::ptr::null(),
            0,
        ),
        DataType::Binary => {
            let v = array.as_any().downcast_ref::<BinaryArray>().unwrap();
            (
                4,
                v.value_data().as_ptr().cast(),
                v.value_offsets().as_ptr(),
                0,
            )
        }
        DataType::Struct(_) => {
            let v = array
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap()
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            (5, v.values().as_ptr().cast(), std::ptr::null(), 0)
        }
        _ => {
            return Err(NativeError::transport(
                "unsupported native result transport",
            ));
        }
    };
    let (validity, valid_offset) = array.nulls().map_or((std::ptr::null(), 0), |n| {
        (n.validity().as_ptr(), n.offset())
    });
    Ok(Output {
        kind,
        values,
        offsets,
        validity,
        bit_offset,
        valid_offset,
    })
}
