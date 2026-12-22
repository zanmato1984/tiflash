//! The one channel through which native entry points report why they failed.
//!
//! A failure status or a null handle carries no text across the C ABI, so
//! each catch site records its reason here, and the C++ caller takes it on
//! the same thread right after the failed call. A thread-local slot needs no
//! handle: it also serves constructors that return null and entry points that
//! reject a null handle. Statuses that are not failures (EOF, more input, a
//! soft stop, a native quota refusal the host classifies itself) record
//! nothing.
//!
//! A fragment constructor also classifies its failure ([`FailureKind`]), so
//! the host can tell a capability TiForth declines, which it runs natively
//! before committing the route, from a broken request, which is an internal
//! error. A decline names the part of the request it is about
//! ([`DeclineScope`]), from which the host picks its inventory code. Every
//! other failure is an [`FailureKind::Error`].

use std::any::Any;
use std::cell::Cell;
use std::ffi::{c_char, c_void};
use std::fmt::Display;

/// How a failure relates to the host's request. The kind and the decline's
/// scope cross the C ABI as two `u32` values (BridgeFailure.h,
/// `FailureKind` and `DeclineScope`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FailureKind {
    /// An execution or host failure: the statement fails.
    Error,
    /// TiForth does not support this part of the request: the host may run
    /// the aggregate natively.
    Decline(DeclineScope),
    /// The host's request broke the bridge contract: an internal error.
    Mismatch,
}

/// The part of a request a constructor declined, known from the binding
/// step that refused it, never from the error's text.
#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeclineScope {
    /// The execution phase or mode: a streaming, local or parallel shape.
    Phase = 1,
    /// A grouping key.
    Key = 2,
    /// An aggregate function other than COUNT, or its value type.
    Function = 3,
    /// A COUNT or COUNT DISTINCT call.
    Count = 4,
}

impl FailureKind {
    /// The `(kind, scope)` pair the C ABI carries: kind 0 Error, 1 Decline,
    /// 2 Mismatch; the scope is 0 except for a decline.
    fn abi(self) -> (u32, u32) {
        match self {
            Self::Error => (0, 0),
            Self::Decline(scope) => (1, scope as u32),
            Self::Mismatch => (2, 0),
        }
    }
}

struct Failure {
    kind: FailureKind,
    reason: String,
}

thread_local! {
    static LAST: Cell<Option<Failure>> = const { Cell::new(None) };
}

/// Record `reason` as this thread's failure, replacing any reason no caller
/// took, and return the entry point's failure `status`.
pub(crate) fn fail<T>(reason: impl Display, status: T) -> T {
    fail_as(FailureKind::Error, reason, status)
}

/// [`fail`] with the failure's `kind`.
pub(crate) fn fail_as<T>(kind: FailureKind, reason: impl Display, status: T) -> T {
    let reason = reason.to_string();
    // During thread teardown there is no caller left to take the reason.
    let _ = LAST.try_with(|last| last.set(Some(Failure { kind, reason })));
    status
}

/// Record a panic caught at the boundary, with its message when the payload
/// carries one, and return the entry point's failure `status`.
pub(crate) fn panicked<T>(payload: &(dyn Any + Send), status: T) -> T {
    let message = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str));
    match message {
        Some(message) => fail(
            format_args!("Rust panic at the TiFlash boundary: {message}"),
            status,
        ),
        None => fail("Rust panic at the TiFlash boundary", status),
    }
}

/// Remove and return this thread's pending failure.
pub(crate) fn take() -> Option<String> {
    take_classified().map(|(_, reason)| reason)
}

/// Remove and return this thread's pending failure with its kind.
pub(crate) fn take_classified() -> Option<(FailureKind, String)> {
    LAST.try_with(Cell::take)
        .ok()
        .flatten()
        .map(|failure| (failure.kind, failure.reason))
}

/// Pass the reason left by the last failed bridge call on this thread to
/// `write` and clear it. Returns false, without calling `write`, when no
/// reason is pending.
///
/// # Safety
/// `write` must not unwind. It borrows the UTF-8 text, which is not NUL
/// terminated, only for the duration of the call; `state` is passed through.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiforth_bridge_take_failure(
    state: *mut c_void,
    write: unsafe extern "C" fn(*mut c_void, *const c_char, usize),
) -> bool {
    let Some(reason) = take() else {
        return false;
    };
    unsafe { write(state, reason.as_ptr().cast(), reason.len()) };
    true
}

/// As [`tiforth_bridge_take_failure`], and `write` also receives the
/// failure's [`FailureKind`] and, for a decline, its [`DeclineScope`] as
/// `u32` values ([`FailureKind::abi`]).
///
/// # Safety
/// As for [`tiforth_bridge_take_failure`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiforth_bridge_take_classified_failure(
    state: *mut c_void,
    write: unsafe extern "C" fn(*mut c_void, u32, u32, *const c_char, usize),
) -> bool {
    let Some((kind, reason)) = take_classified() else {
        return false;
    };
    let (kind, scope) = kind.abi();
    unsafe { write(state, kind, scope, reason.as_ptr().cast(), reason.len()) };
    true
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::panic::catch_unwind;

    /// Take this thread's failure through the exported C ABI, as C++ does.
    pub(crate) fn take_through_abi() -> Option<String> {
        unsafe extern "C" fn copy(state: *mut c_void, text: *const c_char, len: usize) {
            let bytes = unsafe { std::slice::from_raw_parts(text.cast::<u8>(), len) };
            unsafe {
                *state.cast::<Option<String>>() = Some(String::from_utf8_lossy(bytes).into())
            };
        }
        let mut out = None;
        let pending =
            unsafe { tiforth_bridge_take_failure(std::ptr::from_mut(&mut out).cast(), copy) };
        assert_eq!(pending, out.is_some());
        out
    }

    /// Take this thread's failure, its kind and its decline scope through
    /// the exported C ABI.
    pub(crate) fn take_classified_through_abi() -> Option<((u32, u32), String)> {
        unsafe extern "C" fn copy(
            state: *mut c_void,
            kind: u32,
            scope: u32,
            text: *const c_char,
            len: usize,
        ) {
            let bytes = unsafe { std::slice::from_raw_parts(text.cast::<u8>(), len) };
            unsafe {
                *state.cast::<Option<((u32, u32), String)>>() =
                    Some(((kind, scope), String::from_utf8_lossy(bytes).into()))
            };
        }
        let mut out = None;
        let pending = unsafe {
            tiforth_bridge_take_classified_failure(std::ptr::from_mut(&mut out).cast(), copy)
        };
        assert_eq!(pending, out.is_some());
        out
    }

    /// Assert that the last call left a reason containing `expected`, and that
    /// taking it consumed it.
    pub(crate) fn assert_failed(expected: &str) {
        let reason = take_through_abi().expect("a failed bridge call left no reason");
        assert!(
            reason.contains(expected),
            "reason {reason:?} lacks {expected:?}"
        );
        assert_eq!(take_through_abi(), None);
    }

    /// As [`assert_failed`], and the failure has `kind`.
    pub(crate) fn assert_failed_as(kind: FailureKind, expected: &str) {
        let (taken, reason) =
            take_classified_through_abi().expect("a failed bridge call left no reason");
        assert_eq!(taken, kind.abi(), "reason {reason:?}");
        assert!(
            reason.contains(expected),
            "reason {reason:?} lacks {expected:?}"
        );
        assert_eq!(take_classified_through_abi(), None);
    }

    #[test]
    fn a_failure_is_taken_once_and_the_latest_wins() {
        take();
        assert_eq!(take_through_abi(), None);
        assert_eq!(fail("first", 2), 2);
        assert!(fail("second", std::ptr::null_mut::<u8>()).is_null());
        assert_failed("second");
    }

    #[test]
    fn a_failure_keeps_its_kind_through_either_taker() {
        take();
        assert_eq!(take_classified_through_abi(), None);
        // An unclassified failure is an execution error.
        fail("running", 2);
        assert_failed_as(FailureKind::Error, "running");
        let scopes = [
            DeclineScope::Phase,
            DeclineScope::Key,
            DeclineScope::Function,
            DeclineScope::Count,
        ];
        for kind in scopes
            .map(FailureKind::Decline)
            .into_iter()
            .chain([FailureKind::Mismatch])
        {
            assert_eq!(fail_as(kind, format_args!("constructing {kind:?}"), 2), 2);
            assert_failed_as(kind, &format!("constructing {kind:?}"));
        }
        // The values BridgeFailure.h reads.
        assert_eq!(
            [FailureKind::Error, FailureKind::Mismatch]
                .into_iter()
                .chain(scopes.map(FailureKind::Decline))
                .map(FailureKind::abi)
                .collect::<Vec<_>>(),
            [(0, 0), (2, 0), (1, 1), (1, 2), (1, 3), (1, 4)]
        );
        // The unclassified taker consumes a classified failure too.
        fail_as(FailureKind::Decline(DeclineScope::Function), "declined", 2);
        assert_failed("declined");
        assert_eq!(take_classified_through_abi(), None);
    }

    #[test]
    fn a_failure_stays_on_its_thread() {
        fail("here", 2);
        std::thread::spawn(|| assert_eq!(take(), None))
            .join()
            .unwrap();
        assert_failed("here");
    }

    #[test]
    fn a_caught_panic_keeps_its_message() {
        for (payload, expected) in [
            (
                catch_unwind(|| panic!("static text")).unwrap_err(),
                "static text",
            ),
            (
                catch_unwind(|| panic!("formatted {}", 7)).unwrap_err(),
                "formatted 7",
            ),
            (
                catch_unwind(|| std::panic::panic_any(7_u8)).unwrap_err(),
                "Rust panic at the TiFlash boundary",
            ),
        ] {
            assert_eq!(panicked(&*payload, 2), 2);
            assert_failed(expected);
        }
    }
}
