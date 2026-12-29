//! Import the host's compatible immutable buffers. The C++ lease retains the
//! Block and its converted string offsets until the last Arrow owner drops.
use crate::boundary::{self, Boundary};
use crate::native_error::{NativeError, slice};
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, BinaryArray, BooleanArray, DurationNanosecondArray,
    FixedSizeBinaryArray, Float32Array, ListArray, NullArray, PrimitiveArray, RecordBatch,
    StructArray, UInt8Array, UInt64Array,
    types::{
        Decimal128Type, Decimal256Type, DecimalType, DurationNanosecondType, Float32Type,
        Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type,
        UInt64Type,
    },
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer, i256};
use arrow_schema::{DataType, Schema, SchemaRef, TimeUnit};
use std::{
    ffi::c_void,
    ptr::NonNull,
    sync::{Arc, OnceLock},
};
use tiforth_memory::{
    BitmapLayout, HostMemory, MemoryError, RetainedLayout, ScalarLayout, SiteId, freeze_allocation,
};
use tiforth_types::{
    BatchPage, DateTimeValue, DecimalIntermediate, DecimalIntermediateLayout, IntegerStorage,
    IntegerWord, PageColumn, SqlKind, with_integer_storage,
};

// Host sites of the converting integer handoff (#bootstrap:#130). TiFlash
// stores every integer at its declared width and the bridge borrows it. A
// carrier of another width (an Int64 column declared SMALLINT, a UInt8 column
// declared BIGINT UNSIGNED) is still admitted and copied once into the
// declared width; each direction is metered under its own site.
/// A narrower native carrier copied into its wider declared storage.
const WIDENED_INTEGER_SITE: SiteId = SiteId::host(0x5182);
/// A wider native carrier copied, range checked, into its narrower declared storage.
const NARROWED_INTEGER_SITE: SiteId = SiteId::host(0x5183);

#[repr(C)]
pub struct Column {
    values: *const c_void,
    offsets: *const i32,
    nulls: *const u8,
    bytes: usize,
    /// `BoundFlashInteger` in BoundBridge.h; zero for a non-integer column.
    integer: u32,
    /// `BoundFlashDecimal` in BoundBridge.h; zero for a non-DECIMAL column.
    decimal: u32,
    /// Reads the coefficients of a Decimal256 column, whose layout only the
    /// host knows; null for any other column.
    coefficients: Option<ReadCoefficients>,
    /// The buffers hold one value, which every row of the page has.
    constant: bool,
}
/// Write `rows` coefficients of `values` from `first` as little-endian two's
/// complement words. False if one needs more than 256 bits with its sign; its
/// words are then another number's.
type ReadCoefficients =
    unsafe extern "C" fn(values: *const c_void, first: usize, rows: usize, words: *mut u8) -> bool;
/// The storage of a native integer carrier.
fn native_storage(code: u32) -> Option<IntegerStorage> {
    use IntegerStorage as S;
    Some(match code {
        1 => S::Int8,
        2 => S::Int16,
        3 => S::Int32,
        4 => S::Int64,
        5 => S::UInt8,
        6 => S::UInt16,
        7 => S::UInt32,
        8 => S::UInt64,
        // TiFlash's Enum16 (DataTypeEnum<Int16>) stores Go's unsigned ENUM
        // ordinal in Int16 words: ordinals above 32767 are negative there.
        // TiForth's ENUM ordinal is UInt16, and the same bytes read as UInt16
        // are the ordinal. Known difference: TiFlash's own native functions
        // see those ordinals as negative; TiFlash native is unchanged.
        9 => S::UInt16,
        _ => return None,
    })
}
#[repr(C)]
pub struct Page {
    columns: *const Column,
    width: usize,
    rows: usize,
    owner: *mut c_void,
    release: unsafe extern "C" fn(*mut c_void),
    /// The host lane's receipt boundary; null without the route receipt.
    boundary: *mut Boundary,
}
unsafe impl Send for Page {}
unsafe impl Sync for Page {}
impl Drop for Page {
    fn drop(&mut self) {
        unsafe { (self.release)(self.owner) }
    }
}
impl Page {
    pub(crate) fn boundary(&self) -> *mut Boundary {
        self.boundary
    }

    pub(crate) fn rows(&self) -> usize {
        self.rows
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
/// Whether `native` words are the `declared` ones as they are. TiFlash stores
/// a YEAR that the plan does not flag UNSIGNED as Int16; no YEAR is negative.
/// The host admits no other declaration of the other sign (`sameInputLayout`).
fn reads_in_place(native: IntegerStorage, declared: IntegerStorage) -> bool {
    native == declared || (native, declared) == (IntegerStorage::Int16, IntegerStorage::UInt16)
}
/// An integer column at its declared storage.
fn integer(
    col: &Column,
    declared: IntegerStorage,
    n: usize,
    nulls: Option<NullBuffer>,
    page: &Arc<Page>,
    memory: &HostMemory,
) -> Result<ArrayRef, NativeError> {
    let native = native_storage(col.integer)
        .ok_or_else(|| NativeError::transport("missing native integer carrier"))?;
    if reads_in_place(native, declared) {
        return with_integer_storage!(declared, T => borrow::<T>(col, n, nulls, page));
    }
    // Admission matches signedness; only the width may differ.
    if native.is_signed() != declared.is_signed() {
        return Err(NativeError::transport(
            "native integer signedness differs from its declaration",
        ));
    }
    with_integer_storage!(native, N => {
        with_integer_storage!(declared, D => convert::<N, D>(col.values, n, nulls, memory))
    })
}
/// Zero-copy: Arrow retains the page lease over TiFlash's own
/// `ColumnVector<T>` buffer at its native width.
fn borrow<T: IntegerWord>(
    col: &Column,
    n: usize,
    nulls: Option<NullBuffer>,
    page: &Arc<Page>,
) -> Result<ArrayRef, NativeError> {
    let values = buffer(col.values.cast::<T::Native>(), n, page)?;
    if n != 0 && values.as_ptr().cast::<c_void>() != col.values {
        return Err(NativeError::transport("input values were copied"));
    }
    Ok(Arc::new(PrimitiveArray::<T>::new(values.into(), nulls)))
}
/// The converting handoff of a native carrier whose width differs from its
/// declaration. A value that does not fit the declared width is an error;
/// the word under a NULL is not checked.
fn convert<N: IntegerWord, D: IntegerWord>(
    values: *const c_void,
    n: usize,
    nulls: Option<NullBuffer>,
    memory: &HostMemory,
) -> Result<ArrayRef, NativeError> {
    let source = unsafe { slice(values.cast::<N::Native>(), n)? };
    let site = if size_of::<D::Native>() > size_of::<N::Native>() {
        WIDENED_INTEGER_SITE
    } else {
        NARROWED_INTEGER_SITE
    };
    let valid = |row: usize| nulls.as_ref().is_none_or(|m| m.is_valid(row));
    let (stored, overflow) = ScalarLayout::<D::Native>::try_new(n, 0)
        .and_then(|layout| {
            layout.try_collect(
                memory,
                site,
                source.iter().enumerate().map(|(row, &value)| {
                    let word = N::word(value);
                    let stored = D::store(word);
                    if D::word(stored) == word || !valid(row) {
                        Ok(stored)
                    } else {
                        Err(word)
                    }
                }),
            )
        })
        .map_err(NativeError::memory)?;
    if let Some((row, word)) = overflow {
        return Err(NativeError::Transport(format!(
            "native integer {word} at row {row} exceeds its declared {:?} storage",
            D::STORAGE
        )));
    }
    Ok(Arc::new(PrimitiveArray::<D>::new(stored.freeze(), nulls)))
}
const DECIMAL_IMPORT_SITE: SiteId = SiteId::host(0x5184);

/// The native carrier of a DECIMAL column.
enum NativeDecimal<'a> {
    Decimal32(&'a [i32]),
    Decimal64(&'a [i64]),
    Decimal128(&'a [i128]),
    /// The host reads its own signed magnitude words.
    Decimal256(ReadCoefficients, *const c_void),
}

/// Coefficients the host unpacks at a time when each is converted further.
const COEFFICIENT_RUN: usize = 64;

impl<'a> NativeDecimal<'a> {
    fn new(col: &'a Column, rows: usize) -> Result<Self, NativeError> {
        Ok(match (col.decimal, col.coefficients) {
            (1, _) => Self::Decimal32(unsafe { slice(col.values.cast(), rows)? }),
            (2, _) => Self::Decimal64(unsafe { slice(col.values.cast(), rows)? }),
            (3, _) => Self::Decimal128(unsafe { slice(col.values.cast(), rows)? }),
            (4, Some(read)) => Self::Decimal256(read, col.values),
            _ => return Err(NativeError::transport("missing native DECIMAL carrier")),
        })
    }

    /// Every coefficient in row order, each read once, or a row that is not
    /// NULL and whose coefficient no `i256` holds.
    fn coefficients<'b>(
        &'b self,
        rows: usize,
        nulls: Option<&'b NullBuffer>,
    ) -> impl ExactSizeIterator<Item = Result<i256, usize>> + 'b {
        let mut run = [[0u8; 32]; COEFFICIENT_RUN];
        (0..rows).map(move |row| {
            Ok(match *self {
                Self::Decimal32(values) => i256::from_i128(values[row].into()),
                Self::Decimal64(values) => i256::from_i128(values[row].into()),
                Self::Decimal128(values) => i256::from_i128(values[row]),
                Self::Decimal256(read, values) => {
                    let slot = row % COEFFICIENT_RUN;
                    if slot == 0 {
                        let count = (rows - row).min(COEFFICIENT_RUN);
                        read_words(read, values, row, run[..count].as_flattened_mut(), nulls)?;
                    }
                    i256::from_le_bytes(run[slot])
                }
            })
        })
    }
}

/// Fill `words` with the coefficients of `values` from `first`. A NULL row can
/// have any; the error is the first other row that does not fit its words.
fn read_words(
    read: ReadCoefficients,
    values: *const c_void,
    first: usize,
    words: &mut [u8],
    nulls: Option<&NullBuffer>,
) -> Result<(), usize> {
    const WIDTH: usize = size_of::<i256>();
    let rows = words.len() / WIDTH;
    if rows == 0 || unsafe { read(values, first, rows, words.as_mut_ptr()) } {
        return Ok(());
    }
    let mut word = [0u8; WIDTH];
    let lost = (first..first + rows).find(|&row| {
        nulls.is_none_or(|valid| valid.is_valid(row))
            && !unsafe { read(values, row, 1, word.as_mut_ptr()) }
    });
    lost.map_or(Ok(()), Err)
}

fn carrier_overflow(row: usize) -> NativeError {
    NativeError::transport(format!("DECIMAL carrier overflow at row {row}"))
}

fn stored<T>(
    rows: usize,
    memory: &HostMemory,
    values: impl Iterator<Item = Result<T, usize>>,
) -> Result<ScalarBuffer<T>, NativeError>
where
    T: Copy + arrow_buffer::ArrowNativeType,
{
    let (stored, overflow) = ScalarLayout::<T>::try_new(rows, 0)
        .and_then(|layout| layout.try_collect(memory, DECIMAL_IMPORT_SITE, values))
        .map_err(NativeError::memory)?;
    match overflow {
        Some((_, row)) => Err(carrier_overflow(row)),
        None => Ok(stored.freeze()),
    }
}

/// A native DECIMAL column as Arrow's 128-bit words: borrowed when TiFlash
/// stores the same words, otherwise converted once.
fn decimal128(
    col: &Column,
    rows: usize,
    nulls: Option<&NullBuffer>,
    page: &Arc<Page>,
    memory: &HostMemory,
) -> Result<ScalarBuffer<i128>, NativeError> {
    let native = NativeDecimal::new(col, rows)?;
    match native {
        NativeDecimal::Decimal128(_) => Ok(buffer(col.values.cast::<i128>(), rows, page)?.into()),
        NativeDecimal::Decimal32(values) => {
            stored(rows, memory, values.iter().map(|&value| Ok(value.into())))
        }
        NativeDecimal::Decimal64(values) => {
            stored(rows, memory, values.iter().map(|&value| Ok(value.into())))
        }
        NativeDecimal::Decimal256(..) => stored(
            rows,
            memory,
            native
                .coefficients(rows, nulls)
                .enumerate()
                .map(|(row, value)| {
                    let value = value?;
                    if nulls.is_some_and(|valid| !valid.is_valid(row)) {
                        return Ok(0);
                    }
                    value.to_i128().ok_or(row)
                }),
        ),
    }
}

/// A native DECIMAL column as Arrow's 256-bit words, converted once.
fn decimal256(
    col: &Column,
    rows: usize,
    nulls: Option<&NullBuffer>,
    memory: &HostMemory,
) -> Result<ScalarBuffer<i256>, NativeError> {
    fn widened<T: Copy + Into<i128>>(
        values: &[T],
        memory: &HostMemory,
    ) -> Result<ScalarBuffer<i256>, NativeError> {
        let wide = values
            .iter()
            .map(|&value| Ok(i256::from_i128(value.into())));
        stored(values.len(), memory, wide)
    }
    let (read, values) = match NativeDecimal::new(col, rows)? {
        NativeDecimal::Decimal32(values) => return widened(values, memory),
        NativeDecimal::Decimal64(values) => return widened(values, memory),
        NativeDecimal::Decimal128(values) => return widened(values, memory),
        NativeDecimal::Decimal256(read, values) => (read, values),
    };
    let bytes = rows
        .checked_mul(size_of::<i256>())
        .ok_or_else(|| NativeError::transport("oversized DECIMAL column"))?;
    let layout = RetainedLayout::new(bytes, align_of::<i256>(), 0).map_err(NativeError::memory)?;
    let mut words = memory
        .try_allocate(layout, DECIMAL_IMPORT_SITE)
        .map_err(NativeError::memory)?;
    read_words(read, values, 0, words.as_mut_slice(), nulls).map_err(carrier_overflow)?;
    // Arrow keeps an i256 as its little-endian words, as the host wrote them.
    const _: () = assert!(cfg!(target_endian = "little"));
    Ok(ScalarBuffer::new(freeze_allocation(words), 0, rows))
}

fn import_decimal_intermediate(
    column: &Column,
    field: &arrow_schema::Field,
    rows: usize,
    nulls: Option<NullBuffer>,
    memory: &HostMemory,
) -> Result<FixedSizeBinaryArray, NativeError> {
    let Some((layout, ty)) =
        DecimalIntermediateLayout::from_arrow_field(field).map_err(NativeError::transport)?
    else {
        return Err(NativeError::transport(
            "unsupported native fixed-width column",
        ));
    };
    let SqlKind::Decimal { scale, .. } = ty.kind else {
        return Err(NativeError::transport(
            "non-DECIMAL intermediate declaration",
        ));
    };
    pack_decimal_intermediate(
        NativeDecimal::new(column, rows)?.coefficients(rows, nulls.as_ref()),
        nulls.clone(),
        scale,
        layout,
        memory,
        DECIMAL_IMPORT_SITE,
    )
}

pub(crate) fn pack_decimal_intermediate(
    coefficients: impl ExactSizeIterator<Item = Result<i256, usize>>,
    nulls: Option<NullBuffer>,
    scale: u8,
    layout: DecimalIntermediateLayout,
    memory: &HostMemory,
    site: SiteId,
) -> Result<FixedSizeBinaryArray, NativeError> {
    let width = DecimalIntermediate::WIDTH;
    let bytes = coefficients
        .len()
        .checked_mul(width)
        .ok_or_else(|| NativeError::transport("oversized DECIMAL column"))?;
    let allocation = RetainedLayout::new(bytes, 1, 0).map_err(NativeError::memory)?;
    let mut values = memory
        .try_allocate(allocation, site)
        .map_err(NativeError::memory)?;
    for (row, (destination, coefficient)) in values
        .as_mut_slice()
        .chunks_exact_mut(width)
        .zip(coefficients)
        .enumerate()
    {
        let coefficient = coefficient.map_err(carrier_overflow)?;
        if nulls.as_ref().is_some_and(|valid| !valid.is_valid(row)) {
            continue;
        }
        let decimal = DecimalIntermediate::from_fitted(coefficient, scale, layout)
            .map_err(NativeError::transport)?;
        destination.copy_from_slice(&decimal.encode());
    }
    FixedSizeBinaryArray::try_new(width as i32, freeze_allocation(values), nulls)
        .map_err(NativeError::transport)
}

/// The native bytes `import` takes in place for one column: the receipt's
/// borrowed bytes. Strings and vector offsets arrive in the host's conversion
/// buffers, which the host counts as converted.
fn borrowed_bytes(dtype: &DataType, col: &Column, n: usize) -> u64 {
    let bytes = match dtype {
        DataType::Float32 => n * 4,
        DataType::Float64 | DataType::Duration(_) | DataType::Struct(_) => n * 8,
        DataType::List(_) => col.bytes,
        DataType::Boolean => n.div_ceil(8),
        DataType::Decimal128(..) if col.decimal == 3 => n * size_of::<i128>(),
        _ => {
            let native = native_storage(col.integer);
            let declared = IntegerStorage::from_data_type(dtype);
            if native
                .zip(declared)
                .is_some_and(|(n, d)| reads_in_place(n, d))
            {
                n * dtype.primitive_width().unwrap_or(0)
            } else {
                0
            }
        }
    };
    bytes as u64
}

pub fn import(
    page: Arc<Page>,
    schema: &SchemaRef,
    memory: &HostMemory,
    fsp: &[u8],
) -> Result<BatchPage, NativeError> {
    // Metered only with the host's route receipt (plan #190 §10).
    let metered = page.boundary;
    let Some(metered) = (unsafe { metered.as_mut() }) else {
        return convert_page(page, schema, memory, fsp, None);
    };
    boundary::import(metered, memory, |memory, metered| {
        convert_page(page, schema, memory, fsp, Some(metered))
    })
}

/// The validity of a native null map, one byte a row and nonzero for NULL.
/// `None` when no row is NULL.
pub(crate) fn null_buffer(
    map: &[u8],
    memory: &HostMemory,
    site: SiteId,
) -> Result<Option<NullBuffer>, MemoryError> {
    let no_null = |rows: &[u8]| rows.iter().fold(0, |any, row| any | row) == 0;
    if map.chunks(256).all(no_null) {
        return Ok(None);
    }
    let mut valid = BitmapLayout::try_new(map.len(), 0)?.try_allocate(memory, site)?;
    let (rows, rest) = map.as_chunks::<8>();
    let (last, bytes) = (rows.len(), valid.as_mut_bytes());
    for (byte, rows) in bytes.iter_mut().zip(rows) {
        // The high bit of each byte that is not zero, then those eight bits
        // moved next to each other, the first row lowest.
        const LOW: u64 = u64::from_le_bytes([0x7f; 8]);
        let rows = u64::from_le_bytes(*rows);
        let null = ((((rows & LOW) + LOW) | rows) & !LOW) >> 7;
        *byte = !(null.wrapping_mul(0x0102_0408_1020_4080) >> 56) as u8;
    }
    for (row, _) in rest.iter().enumerate().filter(|(_, null)| **null == 0) {
        bytes[last] |= 1 << row;
    }
    Ok(Some(NullBuffer::new(valid.freeze())))
}

fn convert_page(
    page: Arc<Page>,
    schema: &SchemaRef,
    memory: &HostMemory,
    fsp: &[u8],
    mut metered: Option<&mut Boundary>,
) -> Result<BatchPage, NativeError> {
    if page.width != schema.fields().len() {
        return Err(NativeError::transport("wrong input width"));
    }
    let mut result = Vec::with_capacity(page.width);
    for (i, col) in unsafe { slice(page.columns, page.width)? }
        .iter()
        .enumerate()
    {
        let dtype = schema.field(i).data_type();
        let n = if col.constant { 1 } else { page.rows };
        let kept: fn(ArrayRef) -> PageColumn = if col.constant {
            PageColumn::Constant
        } else {
            PageColumn::Dense
        };
        if let Some(metered) = metered.as_deref_mut() {
            metered.borrowed_bytes += borrowed_bytes(dtype, col, n);
        }
        if dtype == &DataType::Null {
            result.push(kept(Arc::new(NullArray::new(n))));
            continue;
        }
        let nulls = if col.nulls.is_null() {
            None
        } else {
            let map = unsafe { slice(col.nulls, n)? };
            null_buffer(map, memory, SiteId::host(0x5180)).map_err(NativeError::memory)?
        };
        if let Some(declared) = IntegerStorage::from_data_type(dtype) {
            result.push(kept(integer(col, declared, n, nulls, &page, memory)?));
            continue;
        }
        let array: ArrayRef = match dtype {
            DataType::Decimal128(precision, scale) => {
                let values = decimal128(col, n, nulls.as_ref(), &page, memory)?;
                Arc::new(
                    PrimitiveArray::<Decimal128Type>::new(values, nulls)
                        .with_precision_and_scale(*precision, *scale)
                        .map_err(NativeError::transport)?,
                )
            }
            DataType::Decimal256(precision, scale) => {
                let values = decimal256(col, n, nulls.as_ref(), memory)?;
                Arc::new(
                    PrimitiveArray::<Decimal256Type>::new(values, nulls)
                        .with_precision_and_scale(*precision, *scale)
                        .map_err(NativeError::transport)?,
                )
            }
            DataType::FixedSizeBinary(_) => Arc::new(import_decimal_intermediate(
                col,
                schema.field(i),
                n,
                nulls,
                memory,
            )?),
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
            DataType::Float64 => Arc::new(PrimitiveArray::<Float64Type>::new(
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
        result.push(kept(array));
    }
    BatchPage::with_source_validity(schema, result, page.rows).map_err(NativeError::transport)
}
#[repr(C)]
pub struct Output {
    pub(super) kind: u32,
    values: *const c_void,
    offsets: *const i32,
    validity: *const u8,
    bit_offset: usize,
    valid_offset: usize,
}

/// Restore the host's output nullability on the fitted result layout. The
/// declaration is shared by the lanes of one bound operator.
pub(crate) struct DeclaredOutput {
    nullable: Vec<bool>,
    schema: OnceLock<SchemaRef>,
}

impl DeclaredOutput {
    pub(crate) fn new(nullable: Vec<bool>) -> Self {
        Self {
            nullable,
            schema: OnceLock::new(),
        }
    }

    pub(crate) fn schema(&self, physical: &Schema) -> Option<&SchemaRef> {
        if self.nullable.len() != physical.fields().len() {
            return None;
        }
        Some(self.schema.get_or_init(|| {
            Arc::new(Schema::new_with_metadata(
                physical
                    .fields()
                    .iter()
                    .zip(&self.nullable)
                    .map(|(field, nullable)| field.as_ref().clone().with_nullable(*nullable))
                    .collect::<Vec<_>>(),
                physical.metadata().clone(),
            ))
        }))
    }
}

/// Fit aggregate working decimals only when they leave TiForth. Internal
/// grouping, merge and spill preserve the original state layout.
pub(crate) fn fit_aggregate_decimals(
    batch: &RecordBatch,
    memory: &HostMemory,
) -> Result<RecordBatch, NativeError> {
    fit_working_decimals(batch, memory, AGGREGATE_FIT_SITE, |decimal, scale| {
        decimal.round_half_up(scale).map_err(NativeError::transport)
    })
}

/// Aggregate results fitted to their declared DECIMAL.
const AGGREGATE_FIT_SITE: SiteId = SiteId::host(0x5185);
/// Projection results narrowed from working words to their declared DECIMAL.
const OUTPUT_NARROW_SITE: SiteId = SiteId::host(0x5186);

/// Narrow the working DECIMAL results of a Projection to the fitted
/// coefficients TiFlash writes back, or `None` when no result is working.
/// TiFlash's Decimal columns keep no working header, so the native boundary
/// is where Go's value is presented: rounded half up to the declared scale, as
/// Go's `MyDecimal.String` rounds to `resultFrac` (types/mydecimal.go:277-282
/// at 455ad14a). The value's own result scale is the declared one, or a larger
/// one under a constant that Go sends with more digits than it declares (a
/// folded 1/3 is 0.333333333 declared DECIMAL(6,4)), or a smaller one: COALESCE
/// returns an argument at the argument's scale, 1.23 under DECIMAL(11,3)
/// (`builtin_compare.go:248-256`). A TiFlash column has one scale, so that value
/// is 1.230 here, as native TiFlash writes it (TiForth #198). Working values
/// between TiForth operators keep their words.
pub(crate) fn narrow_output_decimals(
    batch: &RecordBatch,
    memory: &HostMemory,
) -> Result<Option<RecordBatch>, NativeError> {
    let working = batch
        .schema_ref()
        .fields()
        .iter()
        .try_fold(false, |any, field| {
            DecimalIntermediateLayout::from_arrow_field(field)
                .map(|layout| any || layout.is_some())
                .map_err(NativeError::transport)
        })?;
    if !working {
        return Ok(None);
    }
    fit_working_decimals(batch, memory, OUTPUT_NARROW_SITE, narrow_output).map(Some)
}

/// One working result at its declared `scale`.
fn narrow_output(
    decimal: DecimalIntermediate,
    scale: u8,
) -> Result<DecimalIntermediate, NativeError> {
    if decimal.words().is_none() {
        return Err(NativeError::transport(
            "a working DECIMAL result is not in the words layout",
        ));
    }
    decimal.round_half_up(scale).map_err(NativeError::transport)
}

/// The working DECIMAL columns of `batch` as coefficients of their declared
/// storage. A value may have more digits than its declaration, as in a native
/// column: SUM declares at most 65, and ROUND none for its carry. One that the
/// storage does not hold is an internal error, never a truncation.
fn fit_working_decimals(
    batch: &RecordBatch,
    memory: &HostMemory,
    site: SiteId,
    fit: impl Fn(DecimalIntermediate, u8) -> Result<DecimalIntermediate, NativeError> + Copy,
) -> Result<RecordBatch, NativeError> {
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (field, column) in batch.schema_ref().fields().iter().zip(batch.columns()) {
        let Some((layout, ty)) =
            DecimalIntermediateLayout::from_arrow_field(field).map_err(NativeError::transport)?
        else {
            fields.push(field.clone());
            columns.push(column.clone());
            continue;
        };
        let output = ty
            .arrow_field(field.name(), field.is_nullable())
            .map_err(NativeError::transport)?;
        let values = column
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .ok_or_else(|| NativeError::transport("working DECIMAL result is not fixed-width"))?;
        let column = match *output.data_type() {
            DataType::Decimal128(precision, scale) => fit_decimal::<Decimal128Type>(
                values,
                layout,
                (memory, site),
                (precision, scale),
                fit,
                i256::to_i128,
            )?,
            DataType::Decimal256(precision, scale) => fit_decimal::<Decimal256Type>(
                values,
                layout,
                (memory, site),
                (precision, scale),
                fit,
                Some,
            )?,
            _ => {
                return Err(NativeError::transport(
                    "working DECIMAL has a non-DECIMAL declaration",
                ));
            }
        };
        fields.push(Arc::new(output));
        columns.push(column);
    }
    let schema = Schema::new_with_metadata(fields, batch.schema_ref().metadata().clone());
    RecordBatch::try_new(Arc::new(schema), columns).map_err(NativeError::transport)
}

fn fit_decimal<T: DecimalType>(
    values: &FixedSizeBinaryArray,
    layout: DecimalIntermediateLayout,
    (memory, site): (&HostMemory, SiteId),
    (precision, scale): (u8, i8),
    round: impl Fn(DecimalIntermediate, u8) -> Result<DecimalIntermediate, NativeError>,
    fit: impl Fn(i256) -> Option<T::Native>,
) -> Result<ArrayRef, NativeError> {
    let sql_scale = u8::try_from(scale).map_err(NativeError::transport)?;
    let (stored, failure) = ScalarLayout::<T::Native>::try_new(values.len(), 0)
        .and_then(|layout_storage| {
            layout_storage.try_collect(
                memory,
                site,
                (0..values.len()).map(|row| {
                    if values.is_null(row) {
                        return Ok(T::Native::default());
                    }
                    let decimal = DecimalIntermediate::decode(values.value(row), layout)
                        .map_err(NativeError::transport)?;
                    let rounded = round(decimal, sql_scale)?;
                    let coefficient = rounded.coefficient().map_err(NativeError::transport)?;
                    fit(coefficient).ok_or_else(|| {
                        NativeError::transport("DECIMAL coefficient exceeds native storage")
                    })
                }),
            )
        })
        .map_err(NativeError::memory)?;
    if let Some((_, error)) = failure {
        return Err(error);
    }
    let array = PrimitiveArray::<T>::new(stored.freeze(), values.nulls().cloned())
        .with_precision_and_scale(precision, scale)
        .map_err(NativeError::transport)?;
    Ok(Arc::new(array))
}

fn primitive_values<T: ArrowPrimitiveType>(array: &ArrayRef) -> *const c_void {
    array
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .unwrap()
        .values()
        .as_ptr()
        .cast()
}
/// `BoundFlashOutput::kind`: 0 Int64, 1 UInt64, 2 Boolean, 3 Float64, 4 bytes,
/// 5 DATETIME; 6..=11 the narrower declared integer storages Int8, Int16,
/// Int32, UInt8, UInt16, UInt32, 12 Float32, 13/14 for packed
/// Decimal128/Decimal256 coefficients in the native Arrow layout, 15 VECTOR as
/// Float32 elements with their offsets, 16 NULL in every row. TIME crosses as
/// Int64 nanoseconds.
pub fn output(array: &ArrayRef) -> Result<Output, NativeError> {
    let word = |kind: u32, values: *const c_void| -> (u32, *const c_void, *const i32, usize) {
        (kind, values, std::ptr::null(), 0)
    };
    let (kind, values, offsets, bit_offset) = match array.data_type() {
        DataType::Int64 => word(0, primitive_values::<Int64Type>(array)),
        DataType::Duration(TimeUnit::Nanosecond) => {
            word(0, primitive_values::<DurationNanosecondType>(array))
        }
        DataType::Null => word(16, std::ptr::null()),
        DataType::UInt64 => word(1, primitive_values::<UInt64Type>(array)),
        DataType::Int8 => word(6, primitive_values::<Int8Type>(array)),
        DataType::Int16 => word(7, primitive_values::<Int16Type>(array)),
        DataType::Int32 => word(8, primitive_values::<Int32Type>(array)),
        DataType::UInt8 => word(9, primitive_values::<UInt8Type>(array)),
        DataType::UInt16 => word(10, primitive_values::<UInt16Type>(array)),
        DataType::UInt32 => word(11, primitive_values::<UInt32Type>(array)),
        DataType::Boolean => {
            let v = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .values();
            (2, v.values().as_ptr().cast(), std::ptr::null(), v.offset())
        }
        DataType::Float32 => word(12, primitive_values::<Float32Type>(array)),
        DataType::Decimal128(_, _) => word(13, primitive_values::<Decimal128Type>(array)),
        DataType::Decimal256(_, _) => word(14, primitive_values::<Decimal256Type>(array)),
        DataType::Float64 => (
            3,
            primitive_values::<Float64Type>(array),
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
        DataType::List(item) if item.data_type() == &DataType::Float32 => {
            let v = array.as_any().downcast_ref::<ListArray>().unwrap();
            (
                15,
                primitive_values::<Float32Type>(v.values()),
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

/// Native pages built by tests in other modules. The test owns every
/// borrowed buffer and keeps it alive until the bridge releases the page.
#[cfg(test)]
pub(crate) mod testing {
    use super::{Column, Page};
    use std::{ffi::c_void, ptr};

    unsafe extern "C" fn keep(_: *mut c_void) {}

    /// A native BIGINT column: Int64 words and an optional null map, one
    /// byte per row, nonzero for NULL.
    pub(crate) fn bigints(values: &[i64], nulls: Option<&[u8]>) -> Column {
        Column {
            values: values.as_ptr().cast(),
            offsets: ptr::null(),
            nulls: nulls.map_or(ptr::null(), <[u8]>::as_ptr),
            bytes: 0,
            integer: 4,
            decimal: 0,
            coefficients: None,
            constant: false,
        }
    }

    /// A page of BIGINT columns of the same length. It holds them until the
    /// bridge releases it, as a page of TiFlash holds its Block.
    pub(crate) fn block(columns: &[&[Option<i64>]]) -> Page {
        struct Block {
            _values: Vec<(Vec<i64>, Vec<u8>)>,
            columns: Vec<Column>,
        }
        unsafe extern "C" fn release(block: *mut c_void) {
            drop(unsafe { Box::from_raw(block.cast::<Block>()) });
        }
        let copy = |column: &&[Option<i64>]| {
            // The word of a NULL means nothing.
            let values = column.iter().map(|value| value.unwrap_or(99)).collect();
            let nulls = column.iter().map(|value| value.is_none().into()).collect();
            (values, nulls)
        };
        let values: Vec<(Vec<i64>, Vec<u8>)> = columns.iter().map(copy).collect();
        let column = |(values, nulls): &(Vec<i64>, Vec<u8>)| bigints(values, Some(nulls));
        let block = Box::new(Block {
            columns: values.iter().map(column).collect(),
            _values: values,
        });
        Page {
            columns: block.columns.as_ptr(),
            width: columns.len(),
            rows: columns.first().map_or(0, |column| column.len()),
            owner: Box::into_raw(block).cast(),
            release,
            boundary: ptr::null_mut(),
        }
    }

    unsafe extern "C" fn words(
        values: *const c_void,
        first: usize,
        rows: usize,
        words: *mut u8,
    ) -> bool {
        let values = unsafe { values.cast::<[u8; 32]>().add(first) };
        unsafe { ptr::copy_nonoverlapping(values, words.cast(), rows) };
        true
    }

    /// A native Decimal256 column of a host that keeps its coefficients as
    /// two's complement words.
    pub(crate) fn decimals(coefficients: &[[u8; 32]], nulls: Option<&[u8]>) -> Column {
        Column {
            values: coefficients.as_ptr().cast(),
            offsets: ptr::null(),
            nulls: nulls.map_or(ptr::null(), <[u8]>::as_ptr),
            bytes: 0,
            integer: 0,
            decimal: 4,
            coefficients: Some(words),
            constant: false,
        }
    }

    /// A native FLOAT or DOUBLE column: TiFlash's ColumnFloat32 or
    /// ColumnFloat64 words, borrowed without an integer carrier.
    pub(crate) fn floats<T: Copy>(values: &[T], nulls: Option<&[u8]>) -> Column {
        Column {
            values: values.as_ptr().cast(),
            offsets: ptr::null(),
            nulls: nulls.map_or(ptr::null(), <[u8]>::as_ptr),
            bytes: 0,
            integer: 0,
            decimal: 0,
            coefficients: None,
            constant: false,
        }
    }

    /// A string column as NativeBlock.h converts it: Arrow Binary offsets and
    /// payload.
    pub(crate) fn strings(bytes: &[u8], offsets: &[i32], nulls: Option<&[u8]>) -> Column {
        Column {
            values: bytes.as_ptr().cast(),
            offsets: offsets.as_ptr(),
            nulls: nulls.map_or(ptr::null(), <[u8]>::as_ptr),
            bytes: bytes.len(),
            integer: 0,
            decimal: 0,
            coefficients: None,
            constant: false,
        }
    }

    /// A native UInt64 column, the carrier of DATE and DATETIME packed civil
    /// words (NativeBlock.h, BoundFlashUInt64).
    pub(crate) fn unsigned_words(values: &[u64], nulls: Option<&[u8]>) -> Column {
        Column {
            values: values.as_ptr().cast(),
            offsets: ptr::null(),
            nulls: nulls.map_or(ptr::null(), <[u8]>::as_ptr),
            bytes: 0,
            integer: 8,
            decimal: 0,
            coefficients: None,
            constant: false,
        }
    }

    /// A page of `columns`; the bridge takes it over when it is offered.
    pub(crate) fn page(columns: &[Column], rows: usize) -> Page {
        Page {
            columns: columns.as_ptr(),
            width: columns.len(),
            rows,
            owner: ptr::null_mut(),
            release: keep,
            boundary: std::ptr::null_mut(),
        }
    }
}

/// Native pages and results as the C++ host passes them, for tests that run
/// a bound plan end to end.
#[cfg(test)]
pub(crate) mod native {
    use super::{Column, Output, Page};
    use arrow_buffer::i256;
    use std::ffi::c_void;

    unsafe extern "C" fn keep(_: *mut c_void) {}

    /// `values` holds `bytes` bytes (zero for an integer column), and a
    /// nonzero byte of `nulls` marks a NULL row.
    pub(crate) fn column(
        values: *const c_void,
        bytes: usize,
        nulls: Option<&[u8]>,
        integer: u32,
    ) -> Column {
        Column {
            values,
            offsets: std::ptr::null(),
            nulls: nulls.map_or(std::ptr::null(), <[u8]>::as_ptr),
            bytes,
            integer,
            decimal: 0,
            coefficients: None,
            constant: false,
        }
    }

    /// The caller keeps `columns` and their buffers alive while the page is used.
    pub(crate) fn page(columns: &[Column], rows: usize) -> Page {
        Page {
            columns: columns.as_ptr(),
            width: columns.len(),
            rows,
            owner: std::ptr::null_mut(),
            release: keep,
            boundary: std::ptr::null_mut(),
        }
    }

    /// The written coefficients or integers of one result, by its kind:
    /// Int64 (0), UInt64 (1), Boolean (2), Int8 (6), UInt16 (10), Decimal128
    /// (13), Decimal256 (14) or Null (16).
    ///
    /// # Safety
    /// `output` describes `rows` values the host has not released.
    pub(crate) unsafe fn values(output: &Output, rows: usize) -> (u32, Vec<Option<i256>>) {
        let set = |bits: *const u8, bit: usize| {
            let byte = unsafe { *bits.add(bit / 8) };
            byte & (1 << (bit % 8)) != 0
        };
        let valid = |row: usize| {
            output.validity.is_null() || set(output.validity, output.valid_offset + row)
        };
        let values = (0..rows)
            .map(|row| {
                (valid(row) && output.kind != 16).then(|| unsafe {
                    match output.kind {
                        0 => i256::from_i128(i128::from(*output.values.cast::<i64>().add(row))),
                        1 => i256::from_i128(i128::from(*output.values.cast::<u64>().add(row))),
                        2 => i256::from_i128(i128::from(set(
                            output.values.cast(),
                            output.bit_offset + row,
                        ))),
                        6 => i256::from_i128(i128::from(*output.values.cast::<i8>().add(row))),
                        10 => i256::from_i128(i128::from(*output.values.cast::<u16>().add(row))),
                        13 => i256::from_i128(*output.values.cast::<i128>().add(row)),
                        14 => *output.values.cast::<i256>().add(row),
                        kind => panic!("unexpected result kind {kind}"),
                    }
                })
            })
            .collect();
        (output.kind, values)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::cast::AsArray;
    use arrow_schema::{Field, Schema};
    use std::ptr;
    use tiforth_test_host::TestHost;

    #[test]
    fn null_maps_of_any_length_keep_every_row() {
        let host = TestHost::new(1 << 16);
        let site = SiteId::host(0x5180);
        for len in [0, 1, 7, 8, 9, 64, 255, 256, 257, 1000] {
            for every in [1, 3, 200, usize::MAX] {
                // TiFlash writes 1 for NULL; any other nonzero byte counts too.
                let null = |row: usize| (row + 1).is_multiple_of(every);
                let map = (0..len)
                    .map(|row| {
                        if null(row) {
                            [1, 2, 0x80, 0xff][row % 4]
                        } else {
                            0
                        }
                    })
                    .collect::<Vec<u8>>();
                let valid = null_buffer(&map, &host.memory(), site).unwrap();
                assert_eq!(valid.is_some(), (0..len).any(null));
                if let Some(valid) = valid {
                    assert_eq!(valid.len(), len);
                    assert!((0..len).all(|row| valid.is_null(row) == null(row)));
                }
            }
        }
        assert_eq!(host.stats().live_bytes, 0);
    }

    // The test owns every borrowed buffer and drops its batches first.
    unsafe extern "C" fn keep(_: *mut c_void) {}

    fn column<T>(values: &[T], integer: u32, nulls: Option<&[u8]>) -> Column {
        Column {
            values: values.as_ptr().cast(),
            offsets: ptr::null(),
            nulls: nulls.map_or(ptr::null(), <[u8]>::as_ptr),
            bytes: 0,
            integer,
            decimal: 0,
            coefficients: None,
            constant: false,
        }
    }

    fn import_columns(
        columns: &[Column],
        types: &[DataType],
        rows: usize,
        memory: &HostMemory,
    ) -> Result<RecordBatch, NativeError> {
        let page = import_page(columns, types, rows, memory, ptr::null_mut())?;
        Ok(RecordBatch::clone(
            page.dense().expect("a page without constants"),
        ))
    }

    fn import_page(
        columns: &[Column],
        types: &[DataType],
        rows: usize,
        memory: &HostMemory,
        boundary: *mut Boundary,
    ) -> Result<BatchPage, NativeError> {
        let schema = Arc::new(Schema::new(
            types
                .iter()
                .enumerate()
                .map(|(i, t)| Field::new(i.to_string(), t.clone(), true))
                .collect::<Vec<_>>(),
        ));
        let page = Arc::new(Page {
            columns: columns.as_ptr(),
            width: columns.len(),
            rows,
            owner: ptr::null_mut(),
            release: keep,
            boundary,
        });
        import(page, &schema, memory, &vec![0; types.len()])
    }

    /// A host column that repeats one value arrives as that value, whatever
    /// the page's rows: every conversion admits the bytes of one row.
    #[test]
    fn a_constant_column_is_imported_as_one_value() {
        let constant = |column| Column {
            constant: true,
            ..column
        };
        for rows in [0, 1, 1000] {
            let host = TestHost::new(1 << 20);
            let live = Arc::new(boundary::Live::default());
            let mut metered = Boundary::new(boundary::testing::tick, &live);
            let dense = vec![5i64; rows];
            let columns = [
                constant(column(&[7i64], 4, None)),
                constant(column(&[0i64], 4, Some(&[1]))),
                constant(column(&[7i32], 3, None)),
                constant(decimal(&[7i64], 2, None)),
                Column {
                    values: b"abc".as_ptr().cast(),
                    offsets: [0, 3].as_ptr(),
                    bytes: 3,
                    ..constant(column::<u8>(&[], 0, None))
                },
                column(&dense, 4, None),
            ];
            let types = [
                DataType::Int64,
                DataType::Int64,
                DataType::Int64,
                DataType::Decimal128(18, 0),
                DataType::Binary,
                DataType::Int64,
            ];
            let page =
                import_page(&columns, &types, rows, &host.memory(), &raw mut metered).unwrap();
            assert_eq!(page.num_rows(), rows);
            for slot in 0..5 {
                assert!(page.column(slot).is_constant(), "slot {slot}");
                assert_eq!(page.column(slot).into_array().len(), 1);
            }
            assert!(!page.column(5).is_constant());
            assert!(page.column(1).into_array().is_null(0));
            assert_eq!(
                page.column(4).into_array().as_binary::<i32>().value(0),
                b"abc"
            );
            let size = |layout: RetainedLayout| layout.layout().size() as u64;
            let bitmap = size(BitmapLayout::try_new(1, 0).unwrap().retained_layout());
            let widened = size(
                ScalarLayout::<i64>::try_new(1, 0)
                    .unwrap()
                    .retained_layout(),
            );
            let coefficient = size(
                ScalarLayout::<i128>::try_new(1, 0)
                    .unwrap()
                    .retained_layout(),
            );
            assert_eq!(metered.converted_bytes, bitmap + widened + coefficient);
            // The two BIGINT values and the dense column.
            assert_eq!(metered.borrowed_bytes, 16 + 8 * rows as u64);
        }
    }

    /// With the receipt (plan #190 §10), an import counts the native bytes it
    /// borrows and the bytes it converts, and times its own part on the host's
    /// clock. Its conversions are live until their arrays drop.
    #[test]
    fn a_metered_import_counts_borrowed_and_converted_bytes() {
        let host = TestHost::new(1 << 20);
        let live = Arc::new(boundary::Live::default());
        let mut metered = Boundary::new(boundary::testing::tick, &live);
        let bigint = [1i64, 2, 3, 4];
        let int = [1i32, 2, 3, 4];
        let null_map = [0u8, 1, 0, 0];
        let small = [1i64, 2, 3, 4];
        let wide = [1i128, 2, 3, 4];
        let columns = [
            column(&bigint, 4, None),
            column(&bigint, 4, Some(&null_map)),
            column(&int, 3, None),
            decimal(&small, 2, None),
            decimal(&wide, 3, None),
        ];
        let types = [
            DataType::Int64,
            DataType::Int64,
            DataType::Int64,
            DataType::Decimal128(18, 0),
            DataType::Decimal128(19, 0),
        ];
        let batch = import_page(&columns, &types, 4, &host.memory(), &raw mut metered).unwrap();
        let size = |layout: RetainedLayout| layout.layout().size() as u64;
        let bitmap = size(BitmapLayout::try_new(4, 0).unwrap().retained_layout());
        let widened = size(
            ScalarLayout::<i64>::try_new(4, 0)
                .unwrap()
                .retained_layout(),
        );
        let decimals = size(
            ScalarLayout::<i128>::try_new(4, 0)
                .unwrap()
                .retained_layout(),
        );
        // Both BIGINT value buffers and the Decimal128 words are borrowed; the
        // INT and Decimal64 carriers are widened once.
        let converted = bitmap + widened + decimals;
        assert_eq!(metered.borrowed_bytes, 128);
        assert_eq!(metered.converted_bytes, converted);
        assert_eq!(host.stats().live_bytes as u64, converted);
        assert!(metered.import_ns > 0);
        assert!(metered.imported_at > 0 && metered.output_ns == 0);
        assert_eq!(live.current(), converted as i64);
        drop(batch);
        assert_eq!(live.current(), 0);
        assert_eq!(live.peak(), converted as i64);
        assert_eq!(host.stats().live_bytes, 0);

        // A second page accumulates on the same lane; the peak holds.
        let before = metered.import_ns;
        let batch = import_page(
            &columns[..1],
            &types[..1],
            4,
            &host.memory(),
            &raw mut metered,
        )
        .unwrap();
        assert_eq!(metered.borrowed_bytes, 160);
        assert_eq!(metered.converted_bytes, converted);
        assert!(metered.import_ns > before);
        drop(batch);
        assert_eq!(live.peak(), converted as i64);
    }

    fn borrowed<T: ArrowPrimitiveType>(batch: &RecordBatch, slot: usize, source: &[T::Native]) {
        let values = batch.column(slot).as_primitive::<T>().values();
        assert_eq!(values.as_ptr(), source.as_ptr(), "slot {slot} was copied");
        assert_eq!(&values[..], source);
    }

    #[test]
    fn every_declared_integer_width_is_borrowed_without_an_allocation() {
        let host = TestHost::new(1 << 20);
        let memory = host.memory();
        let bigint = [1i64, -2, i64::MAX, i64::MIN];
        let int = [1i32, -2, i32::MAX, i32::MIN];
        let tiny = [0i8, -1, i8::MAX, i8::MIN];
        let small_unsigned = [0u16, 1, 32768, u16::MAX];
        let null_map = [0u8, 1, 0, 0];
        let columns = [
            column(&bigint, 4, None),
            column(&int, 3, None),
            column(&tiny, 1, None),
            column(&small_unsigned, 6, None),
        ];
        let types = [
            DataType::Int64,
            DataType::Int32,
            DataType::Int8,
            DataType::UInt16,
        ];
        let batch = import_columns(&columns, &types, 4, &memory).unwrap();
        borrowed::<Int64Type>(&batch, 0, &bigint);
        borrowed::<Int32Type>(&batch, 1, &int);
        borrowed::<Int8Type>(&batch, 2, &tiny);
        borrowed::<UInt16Type>(&batch, 3, &small_unsigned);
        // As for the 64-bit carriers, no value buffer is allocated.
        assert_eq!(host.stats().allocations, 0);
        drop(batch);

        // A NULL allocates only the validity bitmap; the values stay borrowed.
        let columns = [column(&int, 3, Some(&null_map)), column(&tiny, 1, None)];
        let batch =
            import_columns(&columns, &[DataType::Int32, DataType::Int8], 4, &memory).unwrap();
        borrowed::<Int32Type>(&batch, 0, &int);
        borrowed::<Int8Type>(&batch, 1, &tiny);
        assert_eq!(batch.column(0).null_count(), 1);
        let stats = host.stats();
        assert_eq!(stats.allocations, 1);
        assert_eq!(stats.last_site, Some(SiteId::host(0x5180)));
        drop(batch);
        assert_eq!(host.stats().live_bytes, 0);
    }

    #[test]
    fn tiflash_enum16_ordinals_are_the_borrowed_unsigned_ordinal() {
        // TiFlash's Int16 words of ordinals 0, 32767, 32768 and 65535.
        let words = [0i16, 32767, -32768, -1];
        let host = TestHost::new(1 << 20);
        let batch = import_columns(
            &[column(&words, 9, None)],
            &[DataType::UInt16],
            words.len(),
            &host.memory(),
        )
        .unwrap();
        let ordinals = batch.column(0).as_primitive::<UInt16Type>().values();
        assert_eq!(&ordinals[..], &[0, 32767, 32768, 65535]);
        assert_eq!(ordinals.as_ptr().cast::<i16>(), words.as_ptr());
        assert_eq!(host.stats().allocations, 0);
    }

    /// TiFlash's YEAR is Int16, or UInt16 where the plan flags it UNSIGNED.
    #[test]
    fn a_year_of_either_native_type_is_borrowed() {
        let years = [0i16, 1901, 2155];
        for carrier in [2, 6] {
            let host = TestHost::new(1 << 20);
            let batch = import_columns(
                &[column(&years, carrier, None)],
                &[DataType::UInt16],
                years.len(),
                &host.memory(),
            )
            .unwrap();
            let words = batch.column(0).as_primitive::<UInt16Type>().values();
            assert_eq!(&words[..], &[0, 1901, 2155]);
            assert_eq!(words.as_ptr().cast::<i16>(), years.as_ptr());
            assert_eq!(host.stats().allocations, 0);
        }
    }

    #[test]
    fn a_carrier_of_another_width_is_converted_under_its_own_site() {
        let host = TestHost::new(1 << 20);
        let memory = host.memory();
        // An Int64 carrier declared SMALLINT.
        let wide = [1i64, -2, 32767, -32768];
        let batch =
            import_columns(&[column(&wide, 4, None)], &[DataType::Int16], 4, &memory).unwrap();
        let values = batch.column(0).as_primitive::<Int16Type>().values();
        assert_eq!(&values[..], &[1, -2, 32767, -32768]);
        let stats = host.stats();
        assert_eq!(stats.allocations, 1);
        assert_eq!(stats.last_site, Some(NARROWED_INTEGER_SITE));
        drop(batch);

        // A UInt8 carrier declared BIGINT UNSIGNED.
        let narrow = [0u8, 7, u8::MAX];
        let batch =
            import_columns(&[column(&narrow, 5, None)], &[DataType::UInt64], 3, &memory).unwrap();
        let values = batch.column(0).as_primitive::<UInt64Type>().values();
        assert_eq!(&values[..], &[0, 7, 255]);
        let stats = host.stats();
        assert_eq!(stats.allocations, 2);
        assert_eq!(stats.last_site, Some(WIDENED_INTEGER_SITE));
        drop(batch);

        // A word outside the declared width is an error, unless it is NULL.
        let outside = [1i64, 40000];
        assert!(
            import_columns(&[column(&outside, 4, None)], &[DataType::Int16], 2, &memory).is_err()
        );
        let nulls = [0u8, 1];
        let batch = import_columns(
            &[column(&outside, 4, Some(&nulls))],
            &[DataType::Int16],
            2,
            &memory,
        )
        .unwrap();
        assert!(batch.column(0).is_null(1));
        drop(batch);

        // Signedness is never converted, and every integer names its carrier.
        assert!(
            import_columns(&[column(&wide, 4, None)], &[DataType::UInt64], 4, &memory).is_err()
        );
        assert!(import_columns(&[column(&wide, 0, None)], &[DataType::Int64], 4, &memory).is_err());
        assert_eq!(host.stats().live_bytes, 0);
    }

    fn decimal<T>(values: &[T], carrier: u32, nulls: Option<&[u8]>) -> Column {
        Column {
            decimal: carrier,
            ..column(values, 0, nulls)
        }
    }

    /// Each native DECIMAL width reaches each declared layout in one
    /// conversion, and a Decimal128 column in none.
    #[test]
    fn a_native_decimal_is_converted_at_most_once() {
        let nulls = [0u8, 0, 1];
        let (d32, d64) = ([-7i32, 9, i32::MIN], [-7i64, 9, i64::MIN]);
        let d128 = [-7i128, 9, i128::MIN];
        let d256 = [-7i128, 9, 0].map(|v| i256::from_i128(v).to_le_bytes());
        let columns = [
            decimal(&d32, 1, Some(&nulls)),
            decimal(&d64, 2, Some(&nulls)),
            decimal(&d128, 3, Some(&nulls)),
            testing::decimals(&d256, Some(&nulls)),
        ];
        let bitmap = 1;
        for (slot, column) in columns.iter().enumerate() {
            let host = TestHost::new(1 << 20);
            let memory = host.memory();
            for (dtype, conversions) in [
                (DataType::Decimal128(38, 2), usize::from(slot != 2)),
                (DataType::Decimal256(65, 2), 1),
            ] {
                let before = host.stats().allocations;
                let batch =
                    import_columns(std::slice::from_ref(column), &[dtype], 3, &memory).unwrap();
                assert_eq!(host.stats().allocations - before, bitmap + conversions);
                let values: Vec<_> = match batch.column(0).data_type() {
                    DataType::Decimal128(..) => {
                        let values = batch.column(0).as_primitive::<Decimal128Type>();
                        if slot == 2 {
                            assert_eq!(values.values().as_ptr(), d128.as_ptr());
                        }
                        values.iter().map(|v| v.map(i256::from_i128)).collect()
                    }
                    _ => batch
                        .column(0)
                        .as_primitive::<Decimal256Type>()
                        .iter()
                        .collect(),
                };
                let expected = [Some(-7), Some(9), None].map(|v| v.map(i256::from_i128));
                assert_eq!(values, expected);
            }
            assert_eq!(host.stats().live_bytes, 0);
        }
    }

    /// More rows than the host unpacks at a time.
    #[test]
    fn every_run_of_decimal256_coefficients_is_read() {
        let host = TestHost::new(1 << 20);
        let rows = 2 * COEFFICIENT_RUN + 3;
        let words: Vec<_> = (0..rows)
            .map(|row| i256::from_i128(row as i128 - 70).to_le_bytes())
            .collect();
        let columns = [testing::decimals(&words, None)];
        let types = [DataType::Decimal128(38, 0)];
        let batch = import_columns(&columns, &types, rows, &host.memory()).unwrap();
        let values = batch.column(0).as_primitive::<Decimal128Type>();
        assert!(
            values
                .values()
                .iter()
                .enumerate()
                .all(|(row, &value)| value == row as i128 - 70)
        );
    }

    /// TiFlash's own words have a sign apart from their 256 bits, so not every
    /// coefficient is an `i256`. Here the words of `i256::MIN` stand for one
    /// that is not.
    #[test]
    fn a_coefficient_that_no_i256_holds_is_an_error() {
        unsafe extern "C" fn read(
            values: *const c_void,
            first: usize,
            rows: usize,
            words: *mut u8,
        ) -> bool {
            let values = unsafe { slice(values.cast::<[u8; 32]>().add(first), rows) }.unwrap();
            let words = unsafe { std::slice::from_raw_parts_mut(words.cast::<[u8; 32]>(), rows) };
            words.copy_from_slice(values);
            values.iter().all(|word| *word != i256::MIN.to_le_bytes())
        }
        let host = TestHost::new(1 << 20);
        let field = DecimalIntermediateLayout::Words
            .arrow_field("0", true, decimal_type(38, 0))
            .unwrap();
        let rows = 2 * COEFFICIENT_RUN + 3;
        for lost in [0, 1, COEFFICIENT_RUN - 1, COEFFICIENT_RUN + 1, rows - 1] {
            let mut words = vec![i256::from_i128(7).to_le_bytes(); rows];
            words[lost] = i256::MIN.to_le_bytes();
            let mut nulls = vec![0u8; rows];
            nulls[lost] = 1;
            for ty in [
                DataType::Decimal128(38, 0),
                DataType::Decimal256(65, 0),
                field.data_type().clone(),
            ] {
                let import = |nulls: Option<&[u8]>| {
                    let mut column = testing::decimals(&words, nulls);
                    column.coefficients = Some(read);
                    let page = Arc::new(Page {
                        columns: &column,
                        width: 1,
                        rows,
                        owner: ptr::null_mut(),
                        release: keep,
                        boundary: ptr::null_mut(),
                    });
                    let field = match ty {
                        DataType::FixedSizeBinary(_) => field.clone(),
                        _ => Field::new("0", ty.clone(), true),
                    };
                    let schema = Arc::new(Schema::new(vec![field]));
                    super::import(page, &schema, &host.memory(), &[0]).map(|batch| batch.num_rows())
                };
                assert_eq!(import(Some(&nulls)).unwrap(), rows, "{ty:?} {lost}");
                let Err(NativeError::Transport(error)) = import(None) else {
                    panic!("{ty:?} {lost}");
                };
                let text = format!("\"DECIMAL carrier overflow at row {lost}\"");
                assert_eq!(error, text, "{ty:?}");
            }
        }
        assert_eq!(host.stats().live_bytes, 0);
    }

    #[test]
    fn decimal_coefficients_keep_sign_precision_and_nulls_across_the_bridge() {
        let host = TestHost::new(1 << 20);
        let small = [i256::from_i128(-12345).to_le_bytes(), [0; 32]];
        let wide_coeff = i256::from_i128(u64::MAX as i128 + 1);
        let wide = [wide_coeff.to_le_bytes(), (-wide_coeff).to_le_bytes()];
        let nulls = [0, 1];
        let columns = [
            testing::decimals(&small, Some(&nulls)),
            testing::decimals(&wide, None),
        ];
        let types = [DataType::Decimal128(20, 2), DataType::Decimal256(41, 0)];
        let batch = import_columns(&columns, &types, 2, &host.memory()).unwrap();
        let small = batch.column(0).as_primitive::<Decimal128Type>();
        assert_eq!(small.value(0), -12345);
        assert!(small.is_null(1));
        let wide = batch.column(1).as_primitive::<Decimal256Type>();
        assert_eq!(wide.values().as_ref(), &[wide_coeff, -wide_coeff]);
        for (slot, kind) in [(0, 13), (1, 14)] {
            assert_eq!(batch.column(slot).data_type(), &types[slot]);
            assert_eq!(output(batch.column(slot)).unwrap().kind, kind);
        }
        drop(batch);
        assert_eq!(host.stats().live_bytes, 0);
    }

    #[test]
    fn decimal_aggregate_inputs_use_metered_working_words() {
        use tiforth_types::SqlType;

        let host = TestHost::new(1 << 20);
        let coefficient = i256::from_i128(-18_446_744_073_709_551_616_125);
        let coefficients = [coefficient.to_le_bytes(), i256::MIN.to_le_bytes()];
        let null_map = [0, 1];
        let column = testing::decimals(&coefficients, Some(&null_map));
        let layout = DecimalIntermediateLayout::Words;
        let ty = SqlType::new(SqlKind::Decimal {
            precision: 41,
            scale: 3,
        })
        .unwrap();
        let field = layout.arrow_field("input", true, ty).unwrap();
        let schema = Arc::new(Schema::new(vec![field]));
        let page = Arc::new(Page {
            columns: &column,
            width: 1,
            rows: 2,
            owner: ptr::null_mut(),
            release: keep,
            boundary: std::ptr::null_mut(),
        });
        let batch = import(page, &schema, &host.memory(), &[0]).unwrap();
        let values = batch
            .column(0)
            .into_array()
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap();
        let decimal = DecimalIntermediate::decode(values.value(0), layout).unwrap();
        assert_eq!(
            decimal,
            DecimalIntermediate::from_fitted(coefficient, 3, layout).unwrap()
        );
        assert!(values.is_null(1));
        assert_eq!(host.stats().last_site, Some(DECIMAL_IMPORT_SITE));
        drop(batch);
        assert_eq!(host.stats().live_bytes, 0);
    }

    #[test]
    fn aggregate_working_decimals_are_fitted_at_the_declared_scale() {
        use arrow_array::builder::FixedSizeBinaryBuilder;
        use tiforth_types::{SqlKind, SqlType};

        let layout = DecimalIntermediateLayout::Words;
        let ty = SqlType::new(SqlKind::Decimal {
            precision: 41,
            scale: 2,
        })
        .unwrap();
        let field = layout.arrow_field("sum", true, ty).unwrap();
        let mut values = FixedSizeBinaryBuilder::new(DecimalIntermediate::WIDTH as i32);
        let coefficient = i256::from_i128(-18_446_744_073_709_551_616_125);
        let intermediate = DecimalIntermediate::from_fitted(coefficient, 3, layout).unwrap();
        values.append_value(intermediate.encode()).unwrap();
        values.append_null();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![field])),
            vec![Arc::new(values.finish())],
        )
        .unwrap();
        let host = TestHost::new(1 << 20);
        let native = fit_aggregate_decimals(&batch, &host.memory()).unwrap();
        let values = native.column(0).as_primitive::<Decimal256Type>();
        assert_eq!(values.data_type(), &DataType::Decimal256(41, 2));
        assert_eq!(
            values.value(0),
            i256::from_i128(-1_844_674_407_370_955_161_613)
        );
        assert!(values.is_null(1));
        drop(native);
        assert_eq!(host.stats().live_bytes, 0);
    }

    /// Go caps the declaration at 65 digits and returns the longer value.
    #[test]
    fn a_result_declared_at_the_cap_keeps_more_digits() {
        let host = TestHost::new(1 << 20);
        // 1999...999.80: 64 integer digits, 66 in all.
        let coefficient =
            i256::from_i128(2) * i256::from_i128(10).checked_pow(65).unwrap() - i256::from_i128(20);
        let value = |coefficient| {
            DecimalIntermediate::from_fitted(coefficient, 2, DecimalIntermediateLayout::Words)
        };
        let batch = working_batch(
            decimal_type(65, 2),
            &[
                Some(value(coefficient).unwrap()),
                None,
                Some(value(-coefficient).unwrap()),
            ],
        );
        for native in [
            fit_aggregate_decimals(&batch, &host.memory()).unwrap(),
            narrow_output_decimals(&batch, &host.memory())
                .unwrap()
                .unwrap(),
        ] {
            let values = native.column(0).as_primitive::<Decimal256Type>();
            assert_eq!(values.value(0), coefficient);
            assert!(values.is_null(1));
            assert_eq!(values.value(2), -coefficient);
        }
        // Go's words hold 81 digits, the native column 256 bits.
        let batch = working_batch(
            decimal_type(65, 0),
            &[Some(words(false, 81, 0, 0, &[999_999_999; 9]))],
        );
        assert!(fit_aggregate_decimals(&batch, &host.memory()).is_err());
        assert_eq!(host.stats().live_bytes, 0);
    }

    /// A Projection's working results, in Go's word images, narrowed at the
    /// native boundary.
    fn working_batch(
        ty: tiforth_types::SqlType,
        values: &[Option<DecimalIntermediate>],
    ) -> RecordBatch {
        use arrow_array::builder::FixedSizeBinaryBuilder;
        let field = DecimalIntermediateLayout::Words
            .arrow_field("0", true, ty)
            .unwrap();
        let mut builder = FixedSizeBinaryBuilder::new(DecimalIntermediate::WIDTH as i32);
        for value in values {
            match value {
                Some(value) => builder.append_value(value.encode()).unwrap(),
                None => builder.append_null(),
            }
        }
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![field])),
            vec![Arc::new(builder.finish())],
        )
        .unwrap()
    }

    fn decimal_type(precision: u8, scale: u8) -> tiforth_types::SqlType {
        tiforth_types::SqlType::new(SqlKind::Decimal { precision, scale }).unwrap()
    }

    fn words(
        negative: bool,
        integer: u8,
        fraction: u8,
        result: u8,
        words: &[u32],
    ) -> DecimalIntermediate {
        let mut image = [0; 9];
        image[..words.len()].copy_from_slice(words);
        DecimalIntermediate::from_words(negative, integer, fraction, result, image).unwrap()
    }

    #[test]
    fn working_outputs_narrow_to_the_declared_decimal() {
        let host = TestHost::new(1 << 20);
        // CAST(-1000000000 AS DECIMAL(20,0)): Go's FromInt image, nine
        // integer digits per word.
        let batch = working_batch(
            decimal_type(20, 0),
            &[
                Some(words(true, 18, 0, 0, &[1, 0])),
                None,
                Some(words(false, 9, 0, 0, &[0])),
            ],
        );
        let native = narrow_output_decimals(&batch, &host.memory())
            .unwrap()
            .unwrap();
        let values = native.column(0).as_primitive::<Decimal128Type>();
        assert_eq!(values.data_type(), &DataType::Decimal128(20, 0));
        assert_eq!(values.value(0), -1_000_000_000);
        assert!(values.is_null(1));
        assert_eq!(values.value(2), 0);
        drop(native);
        // DECIMAL(15,4) quotients: Go keeps nine fraction digits with
        // resultFrac 4 and presents them with Round(4, ModeHalfUp), so
        // 1/6 = 0.166666666 is 0.1667 and an exact half (hidden 5 then
        // zeros) rounds away from zero for either sign.
        let cases: [(bool, u8, &[u32], i128); 10] = [
            (false, 0, &[166_666_666], 1667),
            (true, 0, &[166_666_666], -1667),
            (false, 0, &[166_650_000], 1667),
            (true, 0, &[166_650_000], -1667),
            (false, 0, &[166_649_999], 1666),
            (true, 0, &[166_649_999], -1666),
            (false, 9, &[2, 499_950_000], 25000),
            (true, 9, &[2, 499_950_000], -25000),
            (false, 9, &[9, 999_950_000], 100_000),
            (true, 9, &[9, 999_950_000], -100_000),
        ];
        let batch = working_batch(
            decimal_type(15, 4),
            &cases
                .iter()
                .map(|&(negative, integer, image, _)| Some(words(negative, integer, 9, 4, image)))
                .collect::<Vec<_>>(),
        );
        let native = narrow_output_decimals(&batch, &host.memory())
            .unwrap()
            .unwrap();
        let values = native.column(0).as_primitive::<Decimal128Type>();
        for (row, &(_, _, image, expected)) in cases.iter().enumerate() {
            assert_eq!(values.value(row), expected, "{image:?}");
        }
        drop(native);
        // A wide declaration narrows to Decimal256.
        let batch = working_batch(
            decimal_type(65, 30),
            &[Some(words(false, 9, 30, 30, &[7, 0, 0, 0, 0]))],
        );
        let native = narrow_output_decimals(&batch, &host.memory())
            .unwrap()
            .unwrap();
        let values = native.column(0).as_primitive::<Decimal256Type>();
        assert_eq!(values.data_type(), &DataType::Decimal256(65, 30));
        assert_eq!(
            values.value(0),
            i256::from_i128(7) * i256::from_i128(10).checked_pow(30).unwrap()
        );
        drop(native);
        assert_eq!(host.stats().live_bytes, 0);
    }

    #[test]
    fn working_outputs_past_the_declared_scale_are_rounded_to_it() {
        let host = TestHost::new(1 << 20);
        // 9.989 and 1.245 times 0.333333333, the 1/3 that Go sends.
        let batch = working_batch(
            decimal_type(18, 7),
            &[
                Some(words(false, 9, 12, 12, &[3, 329_666_663, 337_000_000])),
                Some(words(true, 9, 12, 12, &[0, 414_999_999, 585_000_000])),
                None,
            ],
        );
        let native = narrow_output_decimals(&batch, &host.memory())
            .unwrap()
            .unwrap();
        let values = native.column(0).as_primitive::<Decimal128Type>();
        assert_eq!(values.value(0), 33_296_667);
        assert_eq!(values.value(1), -4_150_000);
        assert!(values.is_null(2));
        drop(native);
        assert_eq!(host.stats().live_bytes, 0);
    }

    /// COALESCE over DECIMAL(10,2) and DECIMAL(5,3) returns each argument at
    /// its own scale, and a quotient of one is printed with fewer digits.
    #[test]
    fn working_outputs_below_the_declared_scale_are_filled_with_zeros() {
        let host = TestHost::new(1 << 20);
        let batch = working_batch(
            decimal_type(11, 3),
            &[
                Some(words(false, 9, 2, 2, &[1, 230_000_000])),
                Some(words(true, 9, 3, 3, &[1, 234_000_000])),
                None,
                Some(words(false, 9, 0, 0, &[7])),
            ],
        );
        let native = narrow_output_decimals(&batch, &host.memory())
            .unwrap()
            .unwrap();
        let values = native.column(0).as_primitive::<Decimal128Type>();
        assert_eq!(values.value(0), 1_230);
        assert_eq!(values.value(1), -1_234);
        assert!(values.is_null(2));
        assert_eq!(values.value(3), 7_000);
        drop(native);
        // 1.24 / 3 keeps nine digits and is printed at six. The column's
        // seventh digit is the quotient's, as native TiFlash computes it.
        let batch = working_batch(
            decimal_type(15, 7),
            &[Some(words(false, 0, 9, 6, &[413_333_333]))],
        );
        let native = narrow_output_decimals(&batch, &host.memory())
            .unwrap()
            .unwrap();
        let values = native.column(0).as_primitive::<Decimal128Type>();
        assert_eq!(values.value(0), 4_133_333);
        drop(native);
        assert_eq!(host.stats().live_bytes, 0);
    }

    /// The declaration does not bound a value, the 128 or 256 bits of its Arrow
    /// storage do. A column of 32 or 64 bits is checked where TiFlash appends to
    /// it (`appendDecimalsTo` in NativeBlock.h).
    #[test]
    fn working_outputs_may_be_longer_than_their_declaration() {
        let host = TestHost::new(1 << 20);
        let power = |digits| i256::from_i128(10).checked_pow(digits).unwrap();
        let most = i256::from_i128(i128::MAX);
        let least = i256::from_i128(i128::MIN);
        let one = i256::from_i128(1);
        let whole = |coefficient| {
            DecimalIntermediate::from_fitted(coefficient, 0, DecimalIntermediateLayout::Words)
                .unwrap()
        };
        let small = |value| Some(i256::from_i128(value));
        for (ty, value, expected) in [
            // Six integer digits under DECIMAL(5,0).
            (
                decimal_type(5, 0),
                words(false, 9, 0, 0, &[123_456]),
                small(123_456),
            ),
            // 99999.99995 rounds to 100000.0000 under DECIMAL(9,4).
            (
                decimal_type(9, 4),
                words(false, 9, 9, 4, &[99_999, 999_950_000]),
                small(1_000_000_000),
            ),
            (
                decimal_type(9, 4),
                words(true, 9, 9, 4, &[99_999, 999_950_000]),
                small(-1_000_000_000),
            ),
            // 12345.6 needs seven digits as DECIMAL(6,2).
            (
                decimal_type(6, 2),
                words(false, 9, 1, 1, &[12_345, 600_000_000]),
                small(1_234_560),
            ),
            (decimal_type(38, 0), whole(power(38)), Some(power(38))),
            (decimal_type(38, 0), whole(most), Some(most)),
            (decimal_type(38, 0), whole(least), Some(least)),
            (decimal_type(64, 0), whole(power(64)), Some(power(64))),
            (decimal_type(65, 0), whole(i256::MAX), Some(i256::MAX)),
            (decimal_type(65, 0), whole(-i256::MAX), Some(-i256::MAX)),
            // The column of 38 digits has 128 bits, never a part of the value.
            (decimal_type(38, 0), whole(most + one), None),
            (decimal_type(38, 0), whole(least - one), None),
            // Go's words hold 81 digits, the native column 256 bits. The words
            // of the least i256 have no way back to it either.
            (decimal_type(65, 0), whole(i256::MIN), None),
            (
                decimal_type(65, 0),
                words(false, 81, 0, 0, &[999_999_999; 9]),
                None,
            ),
        ] {
            let batch = working_batch(ty, &[Some(value)]);
            for native in [
                fit_aggregate_decimals(&batch, &host.memory()),
                narrow_output_decimals(&batch, &host.memory()).map(Option::unwrap),
            ] {
                let read = native.map(|native| {
                    let column = native.column(0);
                    match column.data_type() {
                        DataType::Decimal128(..) => {
                            i256::from_i128(column.as_primitive::<Decimal128Type>().value(0))
                        }
                        _ => column.as_primitive::<Decimal256Type>().value(0),
                    }
                });
                match expected {
                    Some(expected) => assert_eq!(read.unwrap(), expected, "{ty:?}"),
                    None => assert!(matches!(read, Err(NativeError::Transport(_))), "{ty:?}"),
                }
            }
        }
        assert_eq!(host.stats().live_bytes, 0);
        // A batch without a working result is left as it is.
        let plain = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("0", DataType::Int64, true)])),
            vec![Arc::new(PrimitiveArray::<Int64Type>::from(vec![1]))],
        )
        .unwrap();
        assert!(
            narrow_output_decimals(&plain, &host.memory())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn narrow_integer_results_name_their_width() {
        let arrays: [(ArrayRef, u32); 8] = [
            (Arc::new(PrimitiveArray::<Int64Type>::from(vec![1])), 0),
            (Arc::new(PrimitiveArray::<UInt64Type>::from(vec![1])), 1),
            (Arc::new(PrimitiveArray::<Int8Type>::from(vec![1])), 6),
            (Arc::new(PrimitiveArray::<Int16Type>::from(vec![1])), 7),
            (Arc::new(PrimitiveArray::<Int32Type>::from(vec![1])), 8),
            (Arc::new(PrimitiveArray::<UInt8Type>::from(vec![1])), 9),
            (Arc::new(PrimitiveArray::<UInt16Type>::from(vec![1])), 10),
            (Arc::new(PrimitiveArray::<UInt32Type>::from(vec![1])), 11),
        ];
        for (array, kind) in arrays {
            let out = output(&array).unwrap();
            assert_eq!(out.kind, kind);
            assert_eq!(out.values, array.to_data().buffers()[0].as_ptr().cast());
            assert!(out.offsets.is_null() && out.validity.is_null());
        }
    }

    #[test]
    fn time_vector_and_null_results_cross_in_their_own_buffers() {
        let time = DurationNanosecondArray::from(vec![Some(-1_500_000_000), None]);
        let out = output(&(Arc::new(time.clone()) as ArrayRef)).unwrap();
        assert_eq!((out.kind, out.values), (0, time.values().as_ptr().cast()));
        assert!(!out.validity.is_null());

        // A sliced VECTOR keeps offsets into the whole element buffer.
        let item = Arc::new(Field::new("item", DataType::Float32, false));
        let elements = Arc::new(Float32Array::from(vec![1.0, 2.0, 3.0]));
        let vectors = ListArray::new(
            item,
            OffsetBuffer::new(vec![0, 1, 1, 3].into()),
            elements.clone(),
            None,
        );
        let tail = vectors.slice(1, 2);
        let out = output(&(Arc::new(tail) as ArrayRef)).unwrap();
        assert_eq!(
            (out.kind, out.values),
            (15, elements.values().as_ptr().cast())
        );
        assert_eq!(
            unsafe { std::slice::from_raw_parts(out.offsets, 3) },
            [1, 1, 3]
        );

        let out = output(&(Arc::new(NullArray::new(2)) as ArrayRef)).unwrap();
        assert_eq!(out.kind, 16);
        assert!(out.values.is_null() && out.validity.is_null());
    }
}
