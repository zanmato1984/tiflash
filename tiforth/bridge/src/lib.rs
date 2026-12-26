//! TiForth’s native TiFlash bridge.
#![deny(clippy::disallowed_methods, clippy::disallowed_types)]

mod arrays;
mod bound;
mod boundary;
mod count;
mod dag;
mod failure;
mod integer_input;
mod locate;
mod memory;
mod native_error;
mod native_host;
mod native_type;
mod projection;
mod retained_count;
mod selection;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the driver of spilling operators is not written yet"
    )
)]
mod spill;

fn invalid(message: impl std::fmt::Display) -> arrow_schema::ArrowError {
    arrow_schema::ArrowError::ComputeError(message.to_string())
}
