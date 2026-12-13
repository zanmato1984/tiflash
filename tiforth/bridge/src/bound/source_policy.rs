//! Pinned Go pushdown-flag reconstruction, not a complete SQL context.
#![forbid(unsafe_code)]

use tiforth_types::statement::{
    KnownSourceFlags, RawSourceFlags, SourceErrorGroup, SourceErrorLevel, conversion_flags as cf,
    pushdown_flags as pb,
};

/// Independent source facts; overlaps are accepted with Go producer precedence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SourcePushdownFacts {
    pub(super) in_insert: bool,
    pub(super) in_update: bool,
    pub(super) in_delete: bool,
    pub(super) in_select: bool,
    pub(super) in_load_data: bool,
    pub(super) in_restricted_sql: bool,
}

/// Finite inline failures; never a SQL warning or allocated message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SourcePolicyError {
    MissingPushdownFlags,
}

const DEFAULT_FLAGS: u16 = cf::FLAG_ALLOW_NEGATIVE_TO_UNSIGNED | cf::FLAG_IGNORE_ZERO_DATE_ERR;

fn set(flags: &mut u16, bit: u16, enabled: bool) {
    if enabled {
        *flags |= bit;
    } else {
        *flags &= !bit;
    }
}

fn resolve(ignore: bool, warn: bool) -> u8 {
    if ignore {
        SourceErrorLevel::Ignore as u8
    } else if warn {
        SourceErrorLevel::Warn as u8
    } else {
        SourceErrorLevel::Error as u8
    }
}

// These operations only alter declared bits and valid levels in a Known value.
// The existing constructor keeps the representation private; no new public bypass.
fn known_after_source_transform(raw: RawSourceFlags) -> KnownSourceFlags {
    KnownSourceFlags::try_from_raw(raw).expect("source transform preserves known domains")
}

/// Explicit Go StatementContext setter semantics, never implicit capture validation.
fn normalize_source_statement_context_flags(captured: KnownSourceFlags) -> KnownSourceFlags {
    let mut raw = captured.raw();
    raw.error_levels_raw[SourceErrorGroup::Truncate as usize] =
        captured.conversion_truncation_level() as u8;
    known_after_source_transform(raw)
}

/// Partial final Go PB reconstruction; retains incoming PB, five levels and prior facts.
pub(super) fn reconstruct_source_pushdown_flags(
    captured: KnownSourceFlags,
    prior_facts: SourcePushdownFacts,
) -> Result<(KnownSourceFlags, SourcePushdownFacts), SourcePolicyError> {
    let incoming = captured
        .pushdown_flags_raw()
        .ok_or(SourcePolicyError::MissingPushdownFlags)?;
    let facts = SourcePushdownFacts {
        in_insert: incoming & pb::FLAG_IN_INSERT_STMT != 0,
        in_delete: incoming & pb::FLAG_IN_UPDATE_OR_DELETE_STMT != 0,
        in_select: incoming & pb::FLAG_IN_SELECT_STMT != 0,
        ..prior_facts
    };
    let mut raw = captured.raw();
    raw.error_levels_raw[SourceErrorGroup::DividedByZero as usize] =
        resolve(false, incoming & pb::FLAG_DIVIDED_BY_ZERO_AS_WARNING != 0);
    let mut flags = DEFAULT_FLAGS;
    set(
        &mut flags,
        cf::FLAG_IGNORE_TRUNCATE_ERR,
        incoming & pb::FLAG_IGNORE_TRUNCATE != 0,
    );
    set(
        &mut flags,
        cf::FLAG_TRUNCATE_AS_WARNING,
        incoming & pb::FLAG_TRUNCATE_AS_WARNING != 0,
    );
    set(
        &mut flags,
        cf::FLAG_IGNORE_ZERO_IN_DATE_ERR,
        incoming & pb::FLAG_IGNORE_ZERO_IN_DATE != 0,
    );
    set(
        &mut flags,
        cf::FLAG_ALLOW_NEGATIVE_TO_UNSIGNED,
        !facts.in_insert,
    );
    raw.conversion_flags_raw = flags;
    let flags = normalize_source_statement_context_flags(known_after_source_transform(raw));
    Ok((flags, facts))
}

#[cfg(test)]
mod tests;
