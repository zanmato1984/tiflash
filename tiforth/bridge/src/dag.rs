//! Borrow a DAGRequest only during physical binding. Both expressions and
//! grouping use the same conversion, before the native plan is replaced.
use crate::native_error::slice;
use std::ffi::c_char;
use tiforth_functions::{
    cast::CivilTimeZone,
    statement::{StatementInstant, StatementSettings},
};
use tiforth_host_binding::{Decline, WireDagSettings, dag_time_zone, settings_from_dag};

/// The C++ BoundFlashDagSettings. A protobuf string can contain NUL bytes.
#[repr(C)]
#[cfg_attr(test, derive(Default))]
pub struct DagSettings {
    flags: u64,
    sql_mode: u64,
    time_zone_name: *const c_char,
    time_zone_len: usize,
    time_zone_offset: i64,
    has_div_precision_increment: bool,
    div_precision_increment: u32,
    has_max_allowed_packet: bool,
    max_allowed_packet: u64,
    now_seconds: i64,
    now_nanos: u32,
}

impl DagSettings {
    /// The settings of a request, in its own zone. A zone TiForth does not
    /// have fails only a plan that `needs_zone`.
    pub(crate) unsafe fn settings(&self, needs_zone: bool) -> Result<StatementSettings, Decline> {
        let time_zone = match unsafe { self.zone() } {
            Err(_) if !needs_zone => CivilTimeZone::UTC,
            zone => zone?,
        };
        settings_from_dag(&WireDagSettings {
            flags: self.flags,
            sql_mode: self.sql_mode,
            div_precision_increment: self
                .has_div_precision_increment
                .then_some(self.div_precision_increment),
            max_allowed_packet: self
                .has_max_allowed_packet
                .then_some(self.max_allowed_packet),
            time_zone,
            now: StatementInstant::from_unix(self.now_seconds, self.now_nanos)
                .ok_or(Decline::Statement("request clock"))?,
        })
    }

    unsafe fn zone(&self) -> Result<CivilTimeZone, Decline> {
        let name = unsafe { slice(self.time_zone_name.cast::<u8>(), self.time_zone_len) }
            .ok()
            .and_then(|name| std::str::from_utf8(name).ok())
            .ok_or(Decline::Statement("time zone name"))?;
        // `System` is the zone of the node's process.
        dag_time_zone(name, self.time_zone_offset, CivilTimeZone::Local)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn request(name: &'static [u8], offset: i64) -> DagSettings {
        DagSettings {
            time_zone_name: name.as_ptr().cast(),
            time_zone_len: name.len(),
            time_zone_offset: offset,
            ..Default::default()
        }
    }

    #[test]
    fn named_zone_precedes_offset_and_uses_the_entire_wire_name() {
        let zone =
            |name, offset| unsafe { request(name, offset).settings(true) }.map(|s| s.time_zone);
        let ny = CivilTimeZone::named("America/New_York").unwrap();
        assert_eq!(zone(b"America/New_York", i64::MAX), Ok(ny));
        assert_eq!(zone(b"", 20700), Ok(CivilTimeZone::fixed(20700).unwrap()));
        assert!(zone(b"", 1 << 32).is_err());
        assert!(zone(b"", -86400).is_err());
        for bad in [b"UTC\0bad".as_slice(), b"\xff", b"system", b"Bad/Name"] {
            assert!(zone(bad, 0).is_err());
            let unread = unsafe { request(bad, 0).settings(false) };
            assert_eq!(unread.unwrap().time_zone, CivilTimeZone::UTC);
        }
        let unread = unsafe { request(b"America/New_York", 0).settings(false) };
        assert_eq!(unread.unwrap().time_zone, ny);
    }

    pub(crate) fn flags(flags: u64) -> DagSettings {
        DagSettings {
            flags,
            ..Default::default()
        }
    }

    pub(crate) fn invalid_precision() -> DagSettings {
        DagSettings {
            has_div_precision_increment: true,
            div_precision_increment: 256,
            ..Default::default()
        }
    }

    #[test]
    fn the_clock_is_the_one_the_host_read_for_the_request() {
        let dag = DagSettings {
            now_seconds: 1_709_251_199,
            now_nanos: 999_999_000,
            ..Default::default()
        };
        let now = unsafe { dag.settings(false) }.unwrap().now;
        assert_eq!(
            (now.unix_seconds(), now.subsec_nanos()),
            (1_709_251_199, 999_999_000)
        );
    }

    #[test]
    fn system_uses_the_nodes_local_rules() {
        let dag = request(b"System", 20700);
        assert_eq!(
            unsafe { dag.settings(true) }.unwrap().time_zone,
            CivilTimeZone::Local
        );
    }
}
