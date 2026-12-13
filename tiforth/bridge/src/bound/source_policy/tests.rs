use super::*;
use tiforth_types::statement::SQL_MODE_DECLARED_MASK;

fn policy_raw(flags: u16, levels: [u8; 7], pb: Option<u64>) -> RawSourceFlags {
    RawSourceFlags {
        sql_mode_raw: SQL_MODE_DECLARED_MASK,
        sql_mode_known: SQL_MODE_DECLARED_MASK,
        conversion_flags_raw: flags,
        pushdown_flags_raw: pb,
        error_levels_raw: levels,
    }
}
fn known(flags: u16, levels: [u8; 7], pb: Option<u64>) -> KnownSourceFlags {
    KnownSourceFlags::try_from_raw(policy_raw(flags, levels, pb)).unwrap()
}
fn facts(bits: u8) -> SourcePushdownFacts {
    SourcePushdownFacts {
        in_insert: bits & 1 != 0,
        in_update: bits & 2 != 0,
        in_delete: bits & 4 != 0,
        in_select: bits & 8 != 0,
        in_load_data: bits & 16 != 0,
        in_restricted_sql: bits & 32 != 0,
    }
}
fn trunc(bits: u16) -> u8 {
    match bits & 3 {
        1 | 3 => 2,
        2 => 1,
        _ => 0,
    }
}

#[test]
fn all_pb_patterns_prior_facts_and_supplied_levels() {
    let mut count = 0;
    for pb in 0..4096 {
        for p in 0..8 {
            let prior = SourcePushdownFacts {
                in_insert: true,
                in_update: p & 1 != 0,
                in_delete: true,
                in_select: true,
                in_load_data: p & 2 != 0,
                in_restricted_sql: p & 4 != 0,
            };
            for t in 0..3 {
                for d in 0..3 {
                    let old = known(1023, [t, 2, 1, 0, d, 1, 2], Some(pb));
                    let (flags, facts) = reconstruct_source_pushdown_flags(old, prior).unwrap();
                    let f = 8
                        + 4 * u16::from(pb & 8 == 0)
                        + (pb & 3) as u16
                        + 16 * u16::from(pb & 128 != 0);
                    assert_eq!(
                        flags.raw(),
                        RawSourceFlags {
                            conversion_flags_raw: f,
                            error_levels_raw: [trunc(f), 2, 1, 0, u8::from(pb & 256 != 0), 1, 2],
                            ..old.raw()
                        },
                        "PB={pb} prior={p} supplied truncate={t} div={d}"
                    );
                    assert_eq!(
                        facts,
                        SourcePushdownFacts {
                            in_insert: pb & 8 != 0,
                            in_delete: pb & 16 != 0,
                            in_select: pb & 32 != 0,
                            ..prior
                        }
                    );
                    count += 1;
                }
            }
        }
        for group in [1, 2, 3, 5, 6] {
            for level in 0..3 {
                let mut levels = [0; 7];
                levels[group] = level;
                let (flags, _) =
                    reconstruct_source_pushdown_flags(known(0, levels, Some(pb)), facts(0))
                        .unwrap();
                assert_eq!(flags.raw().error_levels_raw[group], level);
            }
        }
    }
    assert_eq!(count, 294912);
    assert_eq!(
        reconstruct_source_pushdown_flags(known(0, [0; 7], None), facts(0)),
        Err(SourcePolicyError::MissingPushdownFlags)
    );
}

#[test]
fn reconstruction_normalizes_truncation_from_incoming_pushdown_flags() {
    let old = known(0, [2, 1, 2, 1, 2, 1, 2], Some(0));
    assert_eq!(
        old.error_level(SourceErrorGroup::Truncate),
        SourceErrorLevel::Ignore
    );
    let (flags, statement_facts) = reconstruct_source_pushdown_flags(old, facts(2)).unwrap();
    assert_eq!(flags.raw().error_levels_raw, [0, 1, 2, 1, 0, 1, 2]);
    assert_eq!(flags.conversion_flags_raw(), 12);
    assert!(statement_facts.in_update);
    let mut traces = 0;
    for old_conversion in 0..4 {
        for supplied in 0..3 {
            for new_pb in 0..4 {
                for div in [0, 256] {
                    let old = known(
                        old_conversion,
                        [supplied, 1, 2, 0, 2, 1, 2],
                        Some(new_pb | div),
                    );
                    let (flags, _) = reconstruct_source_pushdown_flags(old, facts(0)).unwrap();
                    assert_eq!(
                        flags.raw().error_levels_raw,
                        [trunc(new_pb as u16), 1, 2, 0, u8::from(div != 0), 1, 2]
                    );
                    traces += 1;
                }
            }
        }
    }
    assert_eq!(traces, 96);
}
