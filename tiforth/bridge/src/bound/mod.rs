//! TiFlash host adapter for complete, already bound expression programs.

use super::{
    arrays, memory,
    native_error::{NativeError, slice},
    native_type,
};
mod plan;
mod stream;
use std::{
    ffi::{c_char, c_void},
    panic::{AssertUnwindSafe, catch_unwind},
    ptr,
};
use tiforth_functions::scalar::RegistryError;
use tiforth_host_binding::Decline;
use tiforth_operator::UnsupportedOperator;
#[derive(Debug)]
struct Failure {
    code: u16,
    state: &'static str,
    origin: &'static [u8],
    text: String,
}
impl Failure {
    fn transport(e: impl std::fmt::Debug) -> Self {
        Self::transport_text(format!("{e:?}"))
    }
    fn transport_text(text: String) -> Self {
        Self {
            code: 0,
            state: "HY000",
            origin: b"host_adapter\0",
            text,
        }
    }
    // The C++ caller must see the original settings failure even at bind.
    fn settings(error: Decline) -> Self {
        Self {
            code: 0,
            state: "HY000",
            origin: b"statement_settings\0",
            text: error.to_string(),
        }
    }
    fn operator(e: UnsupportedOperator) -> Self {
        Self {
            code: UnsupportedOperator::ERROR_CODE,
            state: UnsupportedOperator::SQLSTATE,
            origin: b"tiforth_operator\0",
            text: e.to_string(),
        }
    }
    /// The shared binding declined part of the plan: the host keeps its
    /// native operator.
    fn declined(decline: &Decline) -> Self {
        let text = match decline {
            Decline::Catalog(RegistryError::Unregistered(name)) => {
                format!("TiForth does not support the resolved call {name}")
            }
            decline => decline.to_string(),
        };
        Self::decline(text)
    }
    /// TiForth does not take this stage: BoundPlan.cpp records the text as the
    /// stage's catalog decline and TiFlash plans the stage natively.
    fn decline(text: String) -> Self {
        Self {
            code: 0,
            state: "HY000",
            origin: b"tiforth_catalog_decline\0",
            text,
        }
    }
    /// Binding is the plan stage: the host still holds its native operator,
    /// so this bridge's own failure there keeps the plan native too. A call
    /// that would wait for session services stays an error, as in TiKV, and
    /// so does a panic, which `Message::run` reports outside this mapping.
    fn at_bind(self) -> Self {
        if self.origin == b"host_adapter\0" {
            Self {
                origin: b"host_adapter_decline\0",
                ..self
            }
        } else {
            self
        }
    }
}
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

impl From<NativeError> for Failure {
    fn from(error: NativeError) -> Self {
        match error {
            NativeError::InvalidSlice => Self::transport("invalid native slice"),
            NativeError::Memory(error) => Self::transport(error),
            NativeError::Transport(text) => Self::transport_text(text),
        }
    }
}

#[repr(C)]
pub struct Message {
    state: *mut c_void,
    write:
        unsafe extern "C" fn(*mut c_void, u16, *const c_char, *const c_char, *const c_char, usize),
}
impl Message {
    pub(crate) fn run_settings<T>(&self, f: impl FnOnce() -> Result<T, Decline>) -> Option<T> {
        self.run(|| f().map_err(Failure::settings))
    }

    #[cfg(test)]
    pub(crate) fn capture_settings_error(output: &mut String) -> Self {
        unsafe extern "C" fn capture(
            state: *mut c_void,
            _code: u16,
            _sqlstate: *const c_char,
            origin: *const c_char,
            text: *const c_char,
            len: usize,
        ) {
            let origin = unsafe { std::ffi::CStr::from_ptr(origin) };
            let text = unsafe { std::slice::from_raw_parts(text.cast::<u8>(), len) };
            unsafe {
                *state.cast::<String>() = format!(
                    "{} {}",
                    origin.to_string_lossy(),
                    String::from_utf8_lossy(text)
                )
            };
        }
        Self {
            state: std::ptr::from_mut(output).cast(),
            write: capture,
        }
    }

    fn run<T>(&self, f: impl FnOnce() -> Result<T, Failure>) -> Option<T> {
        match catch_unwind(AssertUnwindSafe(f))
            .unwrap_or_else(|_| Err(Failure::transport("Rust panic at TiFlash boundary")))
        {
            Ok(value) => Some(value),
            Err(e) => {
                unsafe {
                    (self.write)(
                        self.state,
                        e.code,
                        e.state.as_ptr().cast(),
                        e.origin.as_ptr().cast(),
                        e.text.as_ptr().cast(),
                        e.text.len(),
                    )
                };
                None
            }
        }
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_bind_plan(
    fields: *const native_type::FieldType,
    width: usize,
    exprs: *const plan::Expr,
    nodes: usize,
    roots: *const usize,
    outputs: usize,
    filter: bool,
    dag: crate::dag::DagSettings,
    msg: Message,
) -> *mut plan::Plan {
    msg.run(|| {
        let at_bind = |error: NativeError| Failure::from(error).at_bind();
        unsafe {
            plan::bind(
                slice(fields, width).map_err(at_bind)?,
                slice(exprs, nodes).map_err(at_bind)?,
                slice(roots, outputs).map_err(at_bind)?,
                filter,
                &dag,
            )
        }
        .map_err(Failure::at_bind)
    })
    .map_or(ptr::null_mut(), |p| Box::into_raw(Box::new(p)))
}
#[unsafe(no_mangle)]
pub extern "C" fn tiflash_plan_may_report(plan: &plan::Plan) -> bool {
    plan.outputs.iter().any(|(_, expr)| expr.may_report())
}
/// `out` is a writable slot supplied by the native planner.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_plan_warning_bound(plan: &plan::Plan, out: &mut usize) -> bool {
    let per_row = plan.outputs.iter().try_fold(0usize, |total, (_, expr)| {
        total.checked_add(expr.warning_bound_per_row(plan.flags)?)
    });
    if let Some(per_row) = per_row {
        *out = per_row;
        true
    } else {
        false
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_drop_plan(p: *mut plan::Plan) {
    if !p.is_null() {
        drop(unsafe { Box::from_raw(p) })
    }
}
#[repr(C)]
pub struct WarningBudget {
    slots: usize,
    max_rows: usize,
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_start_plan(
    p: *const plan::Plan,
    warning_budget: *const WarningBudget,
    mem: memory::FlashMemory,
    sink: stream::Sink,
    msg: Message,
) -> *mut stream::Run {
    msg.run(|| {
        stream::Run::start(
            unsafe { p.as_ref() }.ok_or_else(|| Failure::transport("missing plan"))?,
            mem,
            sink,
            unsafe { warning_budget.as_ref() }.map(|budget| {
                tiforth_expression::ReadOnlyWarningBudget::Remaining {
                    slots: budget.slots,
                    max_rows: budget.max_rows,
                }
            }),
        )
    })
    .map_or(ptr::null_mut(), |r| Box::into_raw(Box::new(r)))
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_push_plan(
    p: *mut stream::Run,
    page: *const arrays::Page,
    msg: Message,
) -> i32 {
    let page = (!page.is_null()).then(|| unsafe { ptr::read(page) });
    i32::from(
        msg.run(|| {
            unsafe { p.as_mut() }
                .ok_or_else(|| Failure::transport("missing task"))?
                .push(page)
        })
        .is_none(),
    )
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn tiflash_drop_task(p: *mut stream::Run) {
    if !p.is_null() {
        drop(unsafe { Box::from_raw(p) })
    }
}
