//! Errors shared by TiFlash's native column and field views.

use tiforth_memory::MemoryError;

#[derive(Debug)]
pub(crate) enum NativeError {
    InvalidSlice,
    Memory(MemoryError),
    Transport(String),
}

impl NativeError {
    pub(crate) fn transport(error: impl std::fmt::Debug) -> Self {
        Self::Transport(format!("{error:?}"))
    }

    pub(crate) fn memory(error: MemoryError) -> Self {
        Self::Memory(error)
    }
}

// The caller supplies a readable foreign slice with a lifetime covering its use.
pub(crate) unsafe fn slice<'a, T>(p: *const T, n: usize) -> Result<&'a [T], NativeError> {
    if n == 0 {
        return Ok(&[]);
    }
    if p.is_null() || !p.is_aligned() || n > isize::MAX as usize / size_of::<T>() {
        return Err(NativeError::InvalidSlice);
    }
    Ok(unsafe { std::slice::from_raw_parts(p, n) })
}
