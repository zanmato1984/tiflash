//! The single Rust static library linked into TiFlash server and tests.
//!
//! The underlying crates define the existing C ABI symbols. Linking them as
//! Rust library dependencies lets rustc include the standard library once.
pub use process_metrics::get_process_metrics;
pub use symbolization::_tiflash_symbolize;
pub use tiforth_tiflash as bridge;
