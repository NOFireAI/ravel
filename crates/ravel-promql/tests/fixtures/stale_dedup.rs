//! One float series `m` written by two sources that share some timestamps.
// Each including test uses a subset of these items.
#![allow(dead_code)]

const MIN_NS: i64 = 60_000_000_000;

/// The staleness marker bit pattern (`STALE_NAN_BITS`).
pub const STALE_BITS: u64 = 0x7ff0_0000_0000_0002;
/// A quiet NaN whose payload is not the marker's.
const NAN_PAYLOAD: u64 = 0x7ff8_0000_0000_beef;

/// The earlier write.
pub const SOURCE_A: u8 = 1;
/// The later write: served over [`SOURCE_A`] at any shared timestamp, whatever
/// the value bits.
pub const SOURCE_B: u8 = 2;

#[derive(Clone, Copy, Debug)]
pub struct Candidate {
    pub minute: i64,
    pub source: u8,
    pub bits: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct StaleDedupFixture {
    pub name: &'static str,
    pub candidates: &'static [Candidate],
}

const fn a(minute: i64, bits: u64) -> Candidate {
    Candidate {
        minute,
        source: SOURCE_A,
        bits,
    }
}

const fn b(minute: i64, bits: u64) -> Candidate {
    Candidate {
        minute,
        source: SOURCE_B,
        bits,
    }
}

const fn v(x: f64) -> u64 {
    x.to_bits()
}

/// B's marker wins 50m over A's -2.5, whose bit pattern is above the marker's,
/// and 100m over A's 7.0.
const MARKER_WINS: &[Candidate] = &[
    a(10, v(1.0)),
    a(20, v(2.0)),
    a(30, v(3.0)),
    a(40, v(4.0)),
    a(50, v(-2.5)),
    a(60, v(5.0)),
    a(70, v(6.0)),
    a(80, v(7.5)),
    a(90, v(8.0)),
    a(100, v(7.0)),
    a(110, v(9.0)),
    a(120, v(10.0)),
    a(130, v(11.0)),
    a(140, v(12.5)),
    a(150, v(13.0)),
    a(160, v(14.0)),
    a(170, v(15.5)),
    b(50, STALE_BITS),
    b(100, STALE_BITS),
];

/// A's marker loses 50m to B's 5.0, whose bit pattern is below the marker's,
/// 100m to B's -0.0 and 140m to B's NaN payload.
const MARKER_LOSES: &[Candidate] = &[
    a(10, v(1.0)),
    a(20, v(2.0)),
    a(30, v(3.0)),
    a(40, v(4.0)),
    a(50, STALE_BITS),
    a(60, v(5.0)),
    a(70, v(6.0)),
    a(80, v(7.5)),
    a(90, v(8.0)),
    a(100, STALE_BITS),
    a(110, v(9.0)),
    a(120, v(10.0)),
    a(130, v(11.0)),
    a(140, STALE_BITS),
    a(150, v(13.0)),
    a(160, v(14.0)),
    a(170, v(15.5)),
    b(50, v(5.0)),
    b(100, v(-0.0)),
    b(140, NAN_PAYLOAD),
];

pub const STALE_DEDUP_FIXTURES: &[StaleDedupFixture] = &[
    StaleDedupFixture {
        name: "stale_dedup_marker_wins",
        candidates: MARKER_WINS,
    },
    StaleDedupFixture {
        name: "stale_dedup_marker_loses",
        candidates: MARKER_LOSES,
    },
];

/// A port of the ADR-0010 duplicate order, the source standing for the write
/// order: one sample per minute, in ascending time, the candidate with the
/// greatest `(source, bits)` at each minute. Markers are kept. ravel-query's
/// `merge_soa_runs` is not called.
pub fn merged(fixture: &StaleDedupFixture) -> Vec<(i64, f64)> {
    let mut winners: Vec<Candidate> = Vec::new();
    for c in fixture.candidates {
        match winners.iter_mut().find(|w| w.minute == c.minute) {
            Some(w) if (c.source, c.bits) > (w.source, w.bits) => *w = *c,
            Some(_) => {}
            None => winners.push(*c),
        }
    }
    winners.sort_by_key(|c| c.minute);
    winners
        .iter()
        .map(|c| (c.minute * MIN_NS, f64::from_bits(c.bits)))
        .collect()
}

/// The evaluator's result on [`merged`], by bit pattern, for each fixture,
/// window and float row; `None` is no value.
pub const STALE_DEDUP_EXPECTED: &[(&str, &str, &str, Option<u64>)] = &[
    (
        "stale_dedup_marker_wins",
        "(0m,180m]",
        "count_over_time",
        Some(0x402e_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(0m,180m]",
        "min_over_time",
        Some(0x3ff0_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(0m,180m]",
        "max_over_time",
        Some(0x402f_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(0m,180m]",
        "last_over_time",
        Some(0x402f_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(0m,180m]",
        "present_over_time",
        Some(0x3ff0_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(0m,180m]",
        "absent_over_time",
        None,
    ),
    (
        "stale_dedup_marker_wins",
        "(0m,180m]",
        "resets",
        Some(0x0000_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(0m,180m]",
        "changes",
        Some(0x402c_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(0m,180m]",
        "irate",
        Some(0x3f64_7ae1_47ae_147b),
    ),
    (
        "stale_dedup_marker_wins",
        "(0m,180m]",
        "idelta",
        Some(0x3ff8_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(0m,180m]",
        "delta",
        Some(0x4030_5000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(0m,180m]",
        "increase",
        Some(0x4030_5000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(0m,180m]",
        "rate",
        Some(0x3f58_bf25_8bf2_58c0),
    ),
    (
        "stale_dedup_marker_wins",
        "(25m,50m]",
        "count_over_time",
        Some(0x4000_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(25m,50m]",
        "min_over_time",
        Some(0x4008_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(25m,50m]",
        "max_over_time",
        Some(0x4010_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(25m,50m]",
        "last_over_time",
        Some(0x4010_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(25m,50m]",
        "present_over_time",
        Some(0x3ff0_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(25m,50m]",
        "absent_over_time",
        None,
    ),
    (
        "stale_dedup_marker_wins",
        "(25m,50m]",
        "resets",
        Some(0x0000_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(25m,50m]",
        "changes",
        Some(0x3ff0_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(25m,50m]",
        "irate",
        Some(0x3f5b_4e81_b4e8_1b4f),
    ),
    (
        "stale_dedup_marker_wins",
        "(25m,50m]",
        "idelta",
        Some(0x3ff0_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(25m,50m]",
        "delta",
        Some(0x4004_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(25m,50m]",
        "increase",
        Some(0x4004_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_wins",
        "(25m,50m]",
        "rate",
        Some(0x3f5b_4e81_b4e8_1b4f),
    ),
    (
        "stale_dedup_marker_loses",
        "(0m,180m]",
        "count_over_time",
        Some(0x4031_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(0m,180m]",
        "min_over_time",
        Some(0x8000_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(0m,180m]",
        "max_over_time",
        Some(0x402f_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(0m,180m]",
        "last_over_time",
        Some(0x402f_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(0m,180m]",
        "present_over_time",
        Some(0x3ff0_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(0m,180m]",
        "absent_over_time",
        None,
    ),
    (
        "stale_dedup_marker_loses",
        "(0m,180m]",
        "resets",
        Some(0x3ff0_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(0m,180m]",
        "changes",
        Some(0x402e_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(0m,180m]",
        "irate",
        Some(0x3f64_7ae1_47ae_147b),
    ),
    (
        "stale_dedup_marker_loses",
        "(0m,180m]",
        "idelta",
        Some(0x3ff8_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(0m,180m]",
        "delta",
        Some(0x4030_5000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(0m,180m]",
        "increase",
        Some(0x4038_e7ff_ffff_ffff),
    ),
    (
        "stale_dedup_marker_loses",
        "(0m,180m]",
        "rate",
        Some(0x3f62_e450_6728_94ab),
    ),
    (
        "stale_dedup_marker_loses",
        "(25m,50m]",
        "count_over_time",
        Some(0x4008_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(25m,50m]",
        "min_over_time",
        Some(0x4008_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(25m,50m]",
        "max_over_time",
        Some(0x4014_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(25m,50m]",
        "last_over_time",
        Some(0x4014_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(25m,50m]",
        "present_over_time",
        Some(0x3ff0_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(25m,50m]",
        "absent_over_time",
        None,
    ),
    (
        "stale_dedup_marker_loses",
        "(25m,50m]",
        "resets",
        Some(0x0000_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(25m,50m]",
        "changes",
        Some(0x4000_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(25m,50m]",
        "irate",
        Some(0x3f5b_4e81_b4e8_1b4f),
    ),
    (
        "stale_dedup_marker_loses",
        "(25m,50m]",
        "idelta",
        Some(0x3ff0_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(25m,50m]",
        "delta",
        Some(0x4004_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(25m,50m]",
        "increase",
        Some(0x4004_0000_0000_0000),
    ),
    (
        "stale_dedup_marker_loses",
        "(25m,50m]",
        "rate",
        Some(0x3f5b_4e81_b4e8_1b4f),
    ),
];
