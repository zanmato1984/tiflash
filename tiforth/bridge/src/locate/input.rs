//! Convert native zero-terminated ColumnString slots into contiguous Arrow Binary offsets and bytes.
use super::invalid;
use arrow_array::BinaryArray;
use arrow_buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::ArrowError;
use std::slice;
use tiforth_memory::{HostMemory, RetainedLayout, SiteId, freeze_allocation};

#[repr(C)]
pub struct LocatePage {
    chars: *const u8,
    ends: *const u64,
    nulls: *const u8,
    bytes: usize,
    physical_rows: usize,
    pub(super) rows: usize,
    pub(super) constant: bool,
}

// SAFETY: the C++ calling transform retains this immutable native column throughout the call.
pub unsafe fn pack(page: &LocatePage, memory: &HostMemory) -> Result<BinaryArray, ArrowError> {
    let m = page.physical_rows;
    let expected_slots = if page.constant { 1 } else { page.rows };
    if m != expected_slots
        || page.rows == 0
        || page.bytes < m
        || page.bytes > isize::MAX as usize
        || m > isize::MAX as usize / size_of::<u64>()
        || (m > 0 && (page.ends.is_null() || !page.ends.is_aligned()))
        || (page.bytes > 0 && page.chars.is_null())
    {
        return Err(invalid("invalid native byte column"));
    }
    let chars = if page.bytes == 0 {
        &[]
    } else {
        unsafe { slice::from_raw_parts(page.chars, page.bytes) }
    };
    let ends = if m == 0 {
        &[]
    } else {
        unsafe { slice::from_raw_parts(page.ends, m) }
    };
    let nulls = if m == 0 || page.nulls.is_null() {
        &[]
    } else {
        unsafe { slice::from_raw_parts(page.nulls, m) }
    };
    if ends.last().copied().unwrap_or(0) != page.bytes as u64 {
        return Err(invalid("native byte offsets do not cover the column"));
    }
    let bytes = page.bytes - m;
    if bytes > i32::MAX as usize {
        return Err(invalid("oversized Arrow Binary payload"));
    }
    let offset_bytes = m
        .checked_add(1)
        .and_then(|v| v.checked_mul(size_of::<i32>()))
        .ok_or_else(|| invalid("oversized Arrow offsets"))?;
    let bitmap = if nulls.iter().any(|&v| v != 0) {
        m.div_ceil(8)
    } else {
        0
    };
    let size = offset_bytes
        .checked_add(bytes)
        .and_then(|v| v.checked_add(bitmap))
        .ok_or_else(|| invalid("oversized Arrow input"))?;
    // A single originating query grant owns all three immutable Arrow buffers.
    let layout = RetainedLayout::new(size, arrow_buffer::alloc::ALIGNMENT, 0).map_err(invalid)?;
    let mut grant = memory
        .try_allocate(layout, SiteId::host(0x512a))
        .map_err(invalid)?;
    let (offsets, rest) = grant.as_mut_slice()[..size].split_at_mut(offset_bytes);
    let (payload, validity) = rest.split_at_mut(bytes);
    let mut cursor = 0;
    for i in 0..m {
        let begin = if i == 0 { 0 } else { ends[i - 1] as usize };
        let end = ends[i] as usize;
        let value = chars
            .get(begin..end)
            .and_then(|v| v.strip_suffix(&[0]))
            .ok_or_else(|| invalid("invalid native string terminator or offset"))?;
        let next = cursor + value.len();
        payload[cursor..next].copy_from_slice(value);
        offsets[(i + 1) * 4..(i + 2) * 4].copy_from_slice(&(next as i32).to_ne_bytes());
        if bitmap != 0 && nulls[i] == 0 {
            validity[i / 8] |= 1 << (i % 8);
        }
        cursor = next;
    }
    let packed = freeze_allocation(grant);
    let offsets = OffsetBuffer::new(ScalarBuffer::new(packed.clone(), 0, m + 1));
    let values = packed.slice_with_length(offset_bytes, bytes);
    let validity = (bitmap != 0).then(|| {
        NullBuffer::new(BooleanBuffer::new(
            packed.slice_with_length(offset_bytes + bytes, bitmap),
            0,
            m,
        ))
    });
    BinaryArray::try_new(offsets, values, validity)
}

#[cfg(test)]
impl LocatePage {
    pub(super) fn borrowed(
        chars: &[u8],
        ends: &[u64],
        nulls: &[u8],
        rows: usize,
        constant: bool,
    ) -> Self {
        assert_eq!(ends.len(), nulls.len());
        Self {
            chars: chars.as_ptr(),
            ends: ends.as_ptr(),
            nulls: nulls.as_ptr(),
            bytes: chars.len(),
            physical_rows: ends.len(),
            rows,
            constant,
        }
    }
}
