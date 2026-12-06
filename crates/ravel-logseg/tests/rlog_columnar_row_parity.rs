//! Row and columnar write-path parity under every writer setting the RLOG
//! compactor applies (issue #4906). `ravel-maintain`'s `build_writer` sets the
//! zstd level, page choice, blocks per row group and records per block on an
//! otherwise default [`RlogConfig`], then the write version, the POSTINGS and
//! KEY_IDX fields, the sort descriptor with its clustering generation and the
//! bloom scope, and finishes with `finish_compacted_with_stats`. Each case here
//! builds one object from [`RlogWriter::push`] of every record and the same
//! object from [`RlogWriter::push_columnar`] (one batch, and two batches), and
//! asserts the bytes are identical.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/parity.rs"]
mod parity;

use parity::*;
use proptest::prelude::*;
use ravel_logseg::{ColumnarLogBatch, LogRecord, RlogConfig};

/// The test's record-to-batch conversion: the library's own
/// [`ColumnarLogBatch::from_records`].
fn to_batch(records: &[LogRecord]) -> ColumnarLogBatch {
    ColumnarLogBatch::from_records(records)
}

/// The columnar path over `records` cut at each of `cuts`, one batch per
/// piece. An empty piece is still pushed: the writer accepts and drops it.
fn write_columnar(s: &Settings, records: &[LogRecord], cuts: &[usize]) -> Built {
    let mut w = writer(s);
    let mut start = 0;
    for &cut in cuts.iter().chain(std::iter::once(&records.len())) {
        w.push_columnar(to_batch(&records[start..cut]))
            .map_err(|e| e.to_string())?;
        start = cut;
    }
    finish(w)
}

/// How a parity case ended when both paths agreed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    /// Both paths built an object and every shape's bytes were compared; the
    /// object's footer `block_count` and its PAGE_DIR row-group count.
    Compared { blocks: u64, groups: usize },
    /// Both paths failed with the same error.
    BothFailed,
}

/// Asserts the columnar path builds the row path's object (or fails with the
/// same error) for `records` cut into batches at each of `shapes`.
fn assert_parity(
    s: &Settings,
    records: &[LogRecord],
    shapes: &[&[usize]],
) -> Result<Outcome, String> {
    let row = write_rows(s, records);
    for cuts in shapes {
        let col = write_columnar(s, records, cuts);
        match (&row, &col) {
            (Ok((rb, rs)), Ok((cb, cs))) => {
                if rb != cb {
                    return Err(format!(
                        "bytes differ (cuts {cuts:?}, {} records): first differing section {}, settings {s:?}",
                        records.len(),
                        first_differing_section(rb, cb)
                    ));
                }
                if rs != cs {
                    return Err(format!(
                        "write stats differ (cuts {cuts:?}): row {rs:?} columnar {cs:?}, settings {s:?}"
                    ));
                }
            }
            (Err(re), Err(ce)) => {
                if re != ce {
                    return Err(format!(
                        "errors differ (cuts {cuts:?}): row {re:?} columnar {ce:?}"
                    ));
                }
            }
            (r, c) => {
                return Err(format!(
                    "one path failed (cuts {cuts:?}): row ok {} columnar ok {}: {:?} / {:?}, settings {s:?}",
                    r.is_ok(),
                    c.is_ok(),
                    r.as_ref().err(),
                    c.as_ref().err()
                ));
            }
        }
    }
    match &row {
        Ok((bytes, _)) => {
            let (blocks, groups) = footer_shape(bytes)?;
            Ok(Outcome::Compared { blocks, groups })
        }
        Err(_) => Ok(Outcome::BothFailed),
    }
}

/// The full cross, each point over a single-record object, an empty one, and
/// a fixed corpus: 1,100 records where the block target is 1024, so the object
/// has several blocks and, at one block per group, several row groups; 300
/// records where it is the default, which fits one block either way.
#[test]
fn every_compactor_setting_builds_identical_objects() {
    let cross = settings_cross();
    assert_eq!(cross.len(), 864 * write_versions().len());
    let multi_block = corpus(1_100);
    let one_block = corpus(300);
    let single = corpus(1);
    let mut failures = Vec::new();
    let mut checked = 0;
    for s in &cross {
        let corpus = if s.block_target_records == 1024 {
            &multi_block
        } else {
            &one_block
        };
        for records in [&corpus[..], &single[..], &[][..]] {
            checked += 1;
            let mid = records.len() / 2;
            if let Err(e) = assert_parity(s, records, &[&[], &[mid]]) {
                failures.push(e);
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {checked} cases diverge; first: {}",
        failures.len(),
        failures[0]
    );

    let shape = |group_target_blocks| {
        let s = Settings {
            group_target_blocks,
            block_target_records: 1024,
            ..cross[0].clone()
        };
        blocks_and_groups(&write_rows(&s, &multi_block).expect("row path").0)
    };
    let (blocks, groups) = shape(1);
    assert!(blocks >= 2, "{blocks} blocks");
    assert_eq!(groups, blocks);
    assert_eq!(shape(RlogConfig::default().group_target_blocks).1, 1);
}

/// Records per random case, at most. With the small block targets below this
/// gives objects of many blocks and many row groups.
const RECORD_MAX: usize = 200;

/// Random cases. Each builds one row object and three columnar ones.
const CASES: u32 = 512;

/// Block targets the random cases draw from: small ones that cut a
/// `RECORD_MAX`-record object into many blocks, and the compactor's real
/// values. The writer refuses none of them; its smallest effective target is
/// one record per block (zero behaves as one).
const BLOCK_TARGETS: [usize; 6] = [1, 2, 3, 7, 1024, 8192];

/// Row-group targets the random cases draw from, ending with the default.
/// Zero behaves as one block per group, so one is the smallest.
const GROUP_TARGETS: [usize; 4] = [1, 2, 3, 32];

/// What the random cases reached, tallied across the run.
#[derive(Debug, Default)]
struct Tally {
    compared: u32,
    both_failed: u32,
    max_blocks: u64,
    max_groups: usize,
    partial_last_block: u32,
    partial_last_group: u32,
}

/// Random records under a random point of the cross with a random block and
/// row-group target, as one batch, two batches cut at a random row, and an
/// empty batch followed by all rows. At least 90% of cases must reach the byte
/// comparison, and the run must include objects with several blocks, several
/// row groups, a short last block and a short last group.
#[test]
fn random_records_under_random_settings_build_identical_objects() {
    use proptest::test_runner::{Config, TestCaseError, TestRunner};
    use std::cell::RefCell;

    let cross = settings_cross();
    let tally = RefCell::new(Tally::default());
    let mut runner = TestRunner::new(Config {
        cases: CASES,
        source_file: Some(file!()),
        ..Config::default()
    });
    let strategy = (
        arb_records(RECORD_MAX),
        any::<prop::sample::Index>(),
        prop::sample::select(BLOCK_TARGETS.to_vec()),
        prop::sample::select(GROUP_TARGETS.to_vec()),
        any::<prop::sample::Index>(),
    );
    let run = runner.run(
        &strategy,
        |(records, pick, block_target, group_target, cut)| {
            let s = Settings {
                block_target_records: block_target,
                group_target_blocks: group_target,
                ..cross[pick.index(cross.len())].clone()
            };
            let cut = cut.index(records.len() + 1);
            let outcome =
                assert_parity(&s, &records, &[&[], &[cut], &[0]]).map_err(TestCaseError::fail)?;
            let mut t = tally.borrow_mut();
            match outcome {
                Outcome::Compared { blocks, groups } => {
                    t.compared += 1;
                    t.max_blocks = t.max_blocks.max(blocks);
                    t.max_groups = t.max_groups.max(groups);
                    if blocks > 1 && records.len() % block_target != 0 {
                        t.partial_last_block += 1;
                    }
                    if groups > 1 && blocks % group_target as u64 != 0 {
                        t.partial_last_group += 1;
                    }
                }
                Outcome::BothFailed => t.both_failed += 1,
            }
            Ok(())
        },
    );
    if let Err(e) = run {
        panic!("{e}");
    }
    let t = tally.into_inner();
    let total = t.compared + t.both_failed;
    // Proptest replays any checked-in regression seeds on top of `CASES`, so
    // the run can hold more cases than that, never fewer.
    assert!(total >= CASES, "{t:?}");
    assert!(
        u64::from(t.compared) * 10 >= u64::from(total) * 9,
        "only {} of {total} cases reached the byte comparison: {t:?}",
        t.compared
    );
    assert!(t.max_blocks > 1, "no case had more than one block: {t:?}");
    assert!(
        t.max_groups > 1,
        "no case had more than one row group: {t:?}"
    );
    assert!(
        t.partial_last_block > 0,
        "no case had a short last block: {t:?}"
    );
    assert!(
        t.partial_last_group > 0,
        "no case had a short last group: {t:?}"
    );
    println!("random parity tally: {t:?}");
}
