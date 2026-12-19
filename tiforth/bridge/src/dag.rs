//! Borrow a DAGRequest only during physical binding. Both expressions and
//! grouping use the same conversion, before the native plan is replaced.
use crate::native_error::slice;
use std::ffi::c_char;
use tiforth_functions::statement::StatementSettings;
use tiforth_host_binding::{Decline, WireDagSettings, settings_from_dag};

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
}

impl DagSettings {
    /// The name is readable for time_zone_len bytes until this call returns.
    pub(crate) unsafe fn settings(&self) -> Result<StatementSettings, Decline> {
        unsafe {
            self.settings_with(|| match std::env::var("TZ") {
                Ok(name) => Some(name),
                Err(std::env::VarError::NotPresent) => iana_time_zone::get_timezone().ok(),
                Err(_) => None,
            })
        }
    }

    unsafe fn settings_with(
        &self,
        local: impl FnOnce() -> Option<String>,
    ) -> Result<StatementSettings, Decline> {
        let bytes = unsafe { slice(self.time_zone_name.cast::<u8>(), self.time_zone_len) }
            .map_err(|_| Decline::Statement("time zone name"))?;
        let name = std::str::from_utf8(bytes).map_err(|_| Decline::Statement("time zone name"))?;
        // System denotes this storage node's local rules, never today's
        // offset. Ordinary DAGs need no environment or OS lookup.
        let local = (name == "System").then(local).flatten();
        settings_from_dag(&WireDagSettings {
            flags: self.flags,
            sql_mode: self.sql_mode,
            time_zone_name: name,
            time_zone_offset: self.time_zone_offset,
            div_precision_increment: self
                .has_div_precision_increment
                .then_some(self.div_precision_increment),
            max_allowed_packet: self
                .has_max_allowed_packet
                .then_some(self.max_allowed_packet),
            local_time_zone: local.as_deref().map(|s| s.strip_prefix(':').unwrap_or(s)),
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use tiforth_functions::cast::CivilTimeZone;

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
        let zone = |name, offset| {
            unsafe { request(name, offset).settings_with(|| panic!("unexpected local lookup")) }
                .map(|s| s.time_zone)
        };
        let ny = CivilTimeZone::named("America/New_York").unwrap();
        assert_eq!(zone(b"America/New_York", i64::MAX), Ok(ny));
        assert_eq!(zone(b"", 20700), Ok(CivilTimeZone::fixed(20700).unwrap()));
        assert!(zone(b"", 1 << 32).is_err());
        assert!(zone(b"", -86400).is_err());
        for bad in [b"UTC\0bad".as_slice(), b"\xff", b"system", b"Bad/Name"] {
            assert!(zone(bad, 0).is_err());
        }
    }

    #[test]
    fn system_requires_resolved_local_rules() {
        let dag = request(b"System", 20700);
        let zone = |local: Option<&str>| {
            unsafe { dag.settings_with(|| local.map(str::to_owned)) }.map(|s| s.time_zone)
        };
        let ny = CivilTimeZone::named("America/New_York").unwrap();
        assert_eq!(zone(Some("America/New_York")), Ok(ny));
        assert_eq!(zone(Some(":America/New_York")), Ok(ny));
        for local in [None, Some(""), Some("Bad/Name"), Some("<+08>-8")] {
            assert_eq!(zone(local), Err(Decline::Statement("System time zone")));
        }
    }
}
