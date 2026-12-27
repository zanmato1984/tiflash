//! The historical and scheduled Count fixtures can read the same retained page shape.

use std::ffi::c_void;

use arrow_array::{Int64Array, RecordBatch};

use crate::failure;

const OK: i32 = 0;
const FAILED: i32 = 2;

fn i64_column(page: &RecordBatch, slot: usize) -> Option<&Int64Array> {
    page.column(slot).as_any().downcast_ref::<Int64Array>()
}

/// Read both values from the retained slice.
///
/// # Safety
/// A nonnull handle must be a live result from this bridge. Output pointers
/// must be distinct aligned writable i64 slots and must not alias the slice.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_count_slice_read(
    slice: *const c_void,
    key: *mut i64,
    count: *mut i64,
) -> i32 {
    if slice.is_null() || key.is_null() || count.is_null() {
        return failure::fail("retained COUNT read: null slice or output", FAILED);
    }
    // SAFETY: caller retains the handle throughout this read.
    let page = unsafe { &*slice.cast::<RecordBatch>() };
    let (Some(keys), Some(counts)) = (i64_column(page, 0), i64_column(page, 1)) else {
        return failure::fail("retained COUNT read: expected two Int64 columns", FAILED);
    };
    // SAFETY: both output pointers satisfy the caller contract. Only nonempty
    // one-row RecordBatch slices are returned by the scheduled COUNT adapter.
    unsafe {
        key.write(keys.value(0));
        count.write(counts.value(0));
    }
    OK
}

/// Release the escaped row. A null handle is allowed.
///
/// # Safety
/// A nonnull handle must be uniquely owned, live, and no longer borrowed by any read.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn flash_count_slice_drop(slice: *mut c_void) {
    if !slice.is_null() {
        // SAFETY: restores the Box created by this bridge; Arrow frees the retained hosts.
        drop(unsafe { Box::from_raw(slice.cast::<RecordBatch>()) });
    }
}
