//! The count-index builder inside compaction
//! (docs/adrs/5255-persistent-count-index.md decision 7): every term's counts
//! follow the bytes that are PUT, whichever encode produced them, across
//! level-2 workers; a staging overflow abandons the index and the compaction
//! completes; a part whose staged blocks differ from its bytes abandons the
//! index; a failed tokenizer check starts no builder; with the build off
//! nothing is built.

use ravel_codec::bloom::VALUE_MEMO_BYTES;
use ravel_codec::count_index::{
    AbandonCause, CountIndexOutput, MIN_SHARE_BYTES, merge_scratch_bytes,
};
use ravel_logseg::columns::ColumnSelection;
use ravel_logseg::tokenizer::for_each_token;

use super::*;
use crate::rlog::count_index::{
    GeometryFault, IndexPlan, NOT_BUILT_SHARE_TOO_SMALL, NOT_BUILT_TOKENIZER, plan_for,
    tokenizer_check,
};
use crate::{BuiltOutput, CountIndexReport, CountIndexResult};

/// Per published block, in OBJECTS order, each body token and the rows
/// holding it: what a scan of the output counts.
pub(super) async fn scanned_counts(store: &dyn ObjectStoreBackend) -> Vec<BTreeMap<Vec<u8>, u64>> {
    let (rec, parts) = read_output(store).await;
    let indexes: Vec<u32> = rec.parts.iter().map(|p| p.part_index).collect();
    let mut sorted = indexes.clone();
    sorted.sort_unstable();
    assert_eq!(
        indexes, sorted,
        "the record lists parts in part-index order"
    );
    let mut out = Vec::new();
    for part in &parts {
        let reader = RlogReader::new(part, &RlogConfig::default()).expect("open part");
        let mut scan = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan");
        while let Some(rows) = scan.next_block(&part[..]).expect("block") {
            let mut block: BTreeMap<Vec<u8>, u64> = BTreeMap::new();
            for r in rows {
                let mut distinct = BTreeSet::new();
                for_each_token(&r.body, |t| {
                    distinct.insert(t.to_vec());
                });
                for t in distinct {
                    *block.entry(t).or_default() += 1;
                }
            }
            out.push(block);
        }
    }
    out
}

/// Every selected term's per-block counts, `df` and row total equal the
/// scan's, and the selection is CI(1/16, 4,096) over the scan: every term
/// the scan finds in at least a sixteenth of the blocks is selected (the
/// fixtures stay under the cap).
pub(super) fn assert_counts_follow_the_scan(
    out: &CountIndexOutput,
    scanned: &[BTreeMap<Vec<u8>, u64>],
) {
    assert_eq!(out.abandoned, None, "{:?}", out.stats);
    assert_eq!(out.total_blocks, scanned.len() as u64);
    assert!(!out.terms.is_empty());
    for t in &out.terms {
        let (mut df, mut rows) = (0u64, 0u64);
        for (b, block) in scanned.iter().enumerate() {
            let want = block.get(&t.term).copied().unwrap_or(0);
            assert_eq!(
                t.count_at(b as u64).expect("count"),
                want,
                "term {:?} block {b}",
                String::from_utf8_lossy(&t.term)
            );
            df += u64::from(want > 0);
            rows += want;
        }
        assert_eq!((t.df, t.rows_total), (df, rows));
    }
    let mut dfs: BTreeMap<&[u8], u64> = BTreeMap::new();
    for block in scanned {
        for term in block.keys() {
            *dfs.entry(term.as_slice()).or_default() += 1;
        }
    }
    let blocks = scanned.len() as u64;
    let passing: BTreeSet<&[u8]> = dfs
        .iter()
        .filter(|(_, df)| **df * 16 >= blocks)
        .map(|(t, _)| *t)
        .collect();
    assert!(passing.len() < 4_096, "{} passing terms", passing.len());
    let selected: BTreeSet<&[u8]> = out.terms.iter().map(|t| t.term.as_slice()).collect();
    assert_eq!(selected, passing);
}

pub(super) fn built(report: &CountIndexReport) -> CountIndexOutput {
    let mut outputs = report.take_outputs();
    assert_eq!(outputs.len(), 1, "{outputs:?}");
    match outputs.pop() {
        Some(CountIndexResult::Built(out)) => out,
        other => panic!("not built: {other:?}"),
    }
}

/// The range fixture with the index built and `workers` range workers.
fn indexed(per_input: u64, workers: usize, name: &str) -> (CompactorConfig, CountIndexReport) {
    let report = CountIndexReport::new();
    let config = CompactorConfig {
        count_index_build: true,
        count_index_report: Some(report.clone()),
        ..range_worker_config(per_input, workers, fresh_scratch(name))
    };
    (config, report)
}

/// Decision 7, "Counts follow the bytes that are PUT": with two level-2
/// workers, the index of an output whose every part closed through the
/// stored-target probe's bytes, of one where no probe ran, and of one mixing
/// probe-closed parts with parts `into_encoded` wrote, equals a scan of the
/// published parts, term by term and block by block. Each worker's blocks
/// sit at its first part's ordinal. The parts are the bytes the same merge
/// publishes with the index off.
#[tokio::test]
async fn counts_follow_put_bytes() {
    let (_, _, per_input) = single_level_oracle().await;
    // The probe-off output's largest part, which sizes the mixed run.
    let mut largest = 0u64;
    for (run_name, stored) in [
        ("probe-off", None),
        ("every-probe", Some(1)),
        ("mixed", None),
    ] {
        let (base, report) = indexed(per_input, 2, &format!("count-index-{run_name}"));
        let stored = match run_name {
            "mixed" => Some(largest / 2),
            _ => stored,
        };
        let config = CompactorConfig {
            rlog_max_l1_part_bytes: stored,
            ..base
        };
        let (outcome, run, store, _) = compact_two_level(&config).await;
        assert!(
            matches!(outcome, Ok(CompactionOutcome::Compacted { .. })),
            "{run_name}: {outcome:?}"
        );
        assert_eq!(run.report.level2_workers, 2, "{run_name}");
        let (rec, parts) = read_output(&store).await;
        let n = rec.parts.len() as u64;
        let (probes, stored_flushes) = (
            run.tracker.probes_run(),
            run.tracker.stored_target_flushes(),
        );
        match run_name {
            "probe-off" => {
                assert_eq!(probes, 0, "{run_name}");
                largest = parts.iter().map(|p| p.len() as u64).max().unwrap_or(0);
                assert!(largest > 0);
            }
            "every-probe" => {
                assert_eq!(n, 2_400, "{run_name}: one record per part");
                assert_eq!(
                    stored_flushes, n,
                    "{run_name}: every part closed by its probe"
                );
                assert_eq!(probes, n, "{run_name}: no probe failed to close");
            }
            _ => {
                assert!(
                    stored_flushes > 0,
                    "{run_name}: {stored_flushes} probe closes"
                );
                assert!(
                    stored_flushes < n,
                    "{run_name}: {stored_flushes} probe closes of {n} parts"
                );
                assert!(
                    probes > stored_flushes,
                    "{run_name}: some probes did not close"
                );
            }
        }
        let out = built(&report);
        assert_counts_follow_the_scan(&out, &scanned_counts(&store).await);
        assert_eq!(report.count_index_abandoned(), 0);

        // The same merge with the index off publishes the same bytes.
        let off = CompactorConfig {
            count_index_build: false,
            ..config
        };
        let (outcome, _, off_store, _) = compact_two_level(&off).await;
        assert!(outcome.is_ok(), "{run_name} off: {outcome:?}");
        assert!(
            output_of(&off_store).await == output_of(&store).await,
            "{run_name}: index on and off publish the same parts"
        );
        assert!(
            report.take_outputs().is_empty(),
            "{run_name}: off builds nothing"
        );
    }
}

/// One level-2 worker keeps the encode pipeline, whose part encodes run on
/// their own tasks while the merge fills the next part: each part's counts
/// still commit in part order.
#[tokio::test]
async fn counts_follow_put_bytes_through_the_encode_pipeline() {
    let (_, _, per_input) = single_level_oracle().await;
    let (config, report) = indexed(per_input, 1, "count-index-pipeline");
    let (outcome, run, store, _) = compact_two_level(&config).await;
    assert!(
        matches!(outcome, Ok(CompactionOutcome::Compacted { .. })),
        "{outcome:?}"
    );
    assert_eq!(run.report.level2_workers, 1);
    assert!(run.report.encode_builders > 1, "{:?}", run.report);
    assert_counts_follow_the_scan(&built(&report), &scanned_counts(&store).await);
}

/// The single-level merge builds the same way, its parts closed by probes and
/// by `into_encoded`.
#[tokio::test]
async fn counts_follow_put_bytes_on_a_single_level_merge() {
    let report = CountIndexReport::new();
    let base = CompactorConfig {
        count_index_build: true,
        count_index_report: Some(report.clone()),
        ..at_range_quantum(two_level_config(
            64 << 20,
            crate::RLOG_RUN_MEMORY_TARGET_BYTES,
            None,
        ))
    };
    let (outcome, run, store, _) = compact_two_level(&base).await;
    assert!(
        matches!(outcome, Ok(CompactionOutcome::Compacted { .. })),
        "{outcome:?}"
    );
    assert_eq!(run.report.level1_groups, 0, "single level");
    assert_eq!(run.tracker.probes_run(), 0);
    assert_counts_follow_the_scan(&built(&report), &scanned_counts(&store).await);
    let (_, parts) = read_output(&store).await;
    let largest = parts.iter().map(|p| p.len() as u64).max().unwrap_or(0);

    let config = CompactorConfig {
        rlog_max_l1_part_bytes: Some(largest / 2),
        ..base
    };
    let (outcome, run, store, _) = compact_two_level(&config).await;
    assert!(
        matches!(outcome, Ok(CompactionOutcome::Compacted { .. })),
        "{outcome:?}"
    );
    let (rec, _) = read_output(&store).await;
    let closed = run.tracker.stored_target_flushes();
    assert!(
        closed > 0 && closed < rec.parts.len() as u64,
        "{closed} probe closes"
    );
    assert_counts_follow_the_scan(&built(&report), &scanned_counts(&store).await);
}

/// The records per block the stored-cap fixture's parts are written with, so
/// each part holds several blocks.
pub(super) const PROBE_PART_BLOCK: usize = 32;

/// The stored cap of the stored-cap fixture.
pub(super) const PROBE_CAP: u64 = 24 << 10;

/// The stored-cap fixture: 2 inputs of 4 streams, 900 records per stream per
/// input, whose bodies repeat a handful of words and compress far below the
/// payload proxy, so a part of them closes only after several probes. Every
/// record carries a key `k` of `a`, `b` or `c`, which its body names too, and
/// every input is clustered on it within one day, so the writer re-sorts each
/// part by key and its blocks do not hold the records in the order the merge
/// buffered them. Input 0 also carries one record of key `a` with 96 KiB of
/// random 4-character words in the stream with the lowest id, which the merge
/// emits first, after that stream's first 32 records of key `a` in input 0.
/// Those 32 keep the proxy under [`PROBE_CAP`], and the one record takes the
/// proxy past it with bytes that barely compress, so the first part closes on
/// its first probe.
pub(super) fn probe_inputs() -> Vec<L0Input> {
    probe_inputs_with(|_, _, body| body)
}

/// [`probe_inputs`] with each ordinary record's body, given its input and
/// ordinal, passed through `body`.
fn probe_inputs_with(body: impl Fn(i64, i64, String) -> String) -> Vec<L0Input> {
    const ALNUM: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    const PRELUDE: i64 = 32;
    let first = (0..4u32)
        .min_by_key(|s| stream_ident(*s).0)
        .expect("streams");
    let mut seed = 0x5268_u64;
    let mut word = move || {
        seed = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = seed;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        (0..4)
            .map(|b| char::from(ALNUM[((z >> (b * 8)) % 62) as usize]))
            .collect::<String>()
    };
    let giant = (0..(96 << 10) / 5)
        .map(|_| word())
        .collect::<Vec<_>>()
        .join(" ");
    let ts = |k: i64, i: i64| 1_000 + k * 4 + i;
    let key = |k: i64| {
        vec![(
            "k".to_string(),
            AttrValue::Str(["a", "b", "c"][(k % 3) as usize].to_string()),
        )]
    };
    (0..2i64)
        .map(|i| {
            let mut records: Vec<LogRecord> = (0..4u32)
                .flat_map(|s| (0..900i64).map(move |k| (s, k)))
                .map(|(s, k)| {
                    let base = format!(
                        "error code {} key {} retry {}",
                        k % 5,
                        ["a", "b", "c"][(k % 3) as usize],
                        i
                    );
                    record(s, ts(k, i), &body(i, k, base), key(k))
                })
                .collect();
            if i == 0 {
                // Key `a` holds every third record, so this one sorts after
                // the stream's first `PRELUDE` records of key `a`.
                records.push(record(first, ts(3 * PRELUDE, 0) - 1, &giant, key(0)));
            }
            L0Input {
                records,
                cfg: stream_blocked_cfg(300),
                clustering: Some((keyed_on_k(footer::SortBucketWidth::OneDay), 1)),
            }
        })
        .collect()
}

/// Compacts the stored-cap fixture in one level with the index built, the
/// part memory target far above `stored_cap` so only the stored cap closes
/// parts before the trailing one, and every part written in blocks of
/// [`PROBE_PART_BLOCK`] records.
async fn compact_probe_fixture(
    stored_cap: Option<u64>,
    build: bool,
) -> (CompactionOutcome, Run, ProbeStore, CountIndexReport) {
    let report = CountIndexReport::new();
    let config = probe_config(stored_cap, build, &report);
    let (outcome, run, store) = compact_probe_inputs(&probe_inputs(), &config).await;
    (outcome, run, store, report)
}

/// The stored-cap fixture's configuration, reporting into `report`.
pub(super) fn probe_config(
    stored_cap: Option<u64>,
    build: bool,
    report: &CountIndexReport,
) -> CompactorConfig {
    CompactorConfig {
        count_index_build: build,
        count_index_report: Some(report.clone()),
        rlog_l1_part_memory_target_bytes: Some(64 << 20),
        rlog_max_l1_part_bytes: stored_cap,
        ..two_level_config(64 << 20, crate::RLOG_RUN_MEMORY_TARGET_BYTES, None)
    }
}

/// Compacts `inputs` as [`compact_probe_fixture`] does, under `config`.
async fn compact_probe_inputs(
    inputs: &[L0Input],
    config: &CompactorConfig,
) -> (CompactionOutcome, Run, ProbeStore) {
    let store = ProbeStore::new();
    seed_inputs(&store, inputs).await;
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(Some(PROBE_PART_BLOCK)));
    let (outcome, run) = compact_logged(&store, config).await;
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(None));
    let outcome = outcome.expect("compact");
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
    assert_eq!(run.report.level1_groups, 0, "single level");
    (outcome, run, store)
}

/// Each published part's block count, in part order.
pub(super) async fn blocks_per_part(store: &dyn ObjectStoreBackend) -> Vec<u64> {
    let (_, parts) = read_output(store).await;
    parts
        .iter()
        .map(|part| {
            let reader = RlogReader::new(part, &RlogConfig::default()).expect("open part");
            let scan = reader
                .scan_blocks(
                    &Predicate::And(Vec::new()),
                    &[],
                    &ColumnSelection::fixed_only(),
                )
                .expect("scan");
            u64::from(scan.stats().blocks_total)
        })
        .collect()
}

/// Decision 7, "Counts follow the bytes that are PUT", with a stored cap
/// below the part memory target: every part but the trailing one closes on a
/// stored-target probe whose bytes are PUT, one of them on its first probe
/// and others after several, and each holds several blocks. The index equals
/// a scan of the published parts term by term and block by block, and the
/// parts are the bytes the same merge publishes with the index off. Each
/// read-back starts with the probe's object, exactly the part's bytes, in
/// the run tracker's probe term, which is empty once the merge returns.
#[tokio::test]
async fn read_back_counts_follow_probe_closed_parts() {
    let (_, run, store, report) = compact_probe_fixture(Some(PROBE_CAP), true).await;
    let (rec, part_bytes) = read_output(&store).await;
    let n = rec.parts.len();
    assert!(n >= 4, "{n} parts");
    let probes = report.part_probes();
    assert_eq!(
        probes.iter().map(|p| p.part_index).collect::<Vec<_>>(),
        (0..n as u32).collect::<Vec<_>>(),
        "every part closed once, in order"
    );
    let probe_closed: Vec<_> = probes.iter().filter(|p| p.probe_closed).collect();
    assert_eq!(
        probe_closed.len() as u64,
        run.tracker.stored_target_flushes()
    );
    assert!(probe_closed.len() + 1 >= n, "{probes:?}");
    assert!(
        probe_closed.iter().any(|p| p.probes == 1),
        "a part closed by its first probe: {probes:?}"
    );
    assert!(
        probe_closed.iter().any(|p| p.probes >= 5),
        "a part closed after several probes: {probes:?}"
    );
    let blocks = blocks_per_part(&store).await;
    for p in &probe_closed {
        assert!(blocks[p.part_index as usize] >= 2, "{blocks:?}");
    }
    assert_eq!(
        report.probe_terms(),
        probe_closed
            .iter()
            .map(|p| part_bytes[p.part_index as usize].len() as u64)
            .collect::<Vec<_>>(),
        "the probe term holds the object through each read-back"
    );
    assert_eq!(run.tracker.live_bytes().probe, 0);

    let out = built(&report);
    assert_counts_follow_the_scan(&out, &scanned_counts(&store).await);
    assert_eq!(report.count_index_abandoned(), 0);

    let (_, _, off_store, _) = compact_probe_fixture(Some(PROBE_CAP), false).await;
    assert!(
        output_of(&off_store).await == output_of(&store).await,
        "index on and off publish the same parts"
    );
}

/// Decision 7: a stored-target probe that leaves its part open stages
/// nothing, and a part a probe closes is not encoded again. On the stored-cap
/// fixture, 27 probes over 5 parts, 4 of them closed by a probe, the builder
/// opens exactly one staging per published part, and the encodes run for
/// published parts are the probes plus one per part no probe closed: 28.
#[tokio::test]
async fn probes_stage_nothing_and_closing_probes_are_not_reencoded() {
    let (_, run, store, report) = compact_probe_fixture(Some(PROBE_CAP), true).await;
    let (rec, _) = read_output(&store).await;
    let parts = rec.parts.len() as u64;
    let probes = run.tracker.probes_run();
    let probe_closed = run.tracker.stored_target_flushes();
    assert_eq!(
        (probes, parts, probe_closed),
        (27, 5, 4),
        "the fixture's probe, part and probe-close counts"
    );
    assert_eq!(report.count_index_published_encodes(), 28);
    assert_eq!(report.count_index_stagings(), parts, "one staging per part");
    assert_eq!(
        report.count_index_published_encodes(),
        probes + (parts - probe_closed),
        "{probes} probes, {probe_closed} of {parts} parts closed by one"
    );
    assert_eq!(built(&report).abandoned, None);
}

/// [`probe_inputs`] with some bodies empty, in multi-byte Unicode with `İ`,
/// or holding words past the 64-byte token cap in one- and two-byte
/// characters.
fn edge_probe_inputs() -> Vec<L0Input> {
    probe_inputs_with(|i, k, base| match k % 29 {
        3 => String::new(),
        7 => format!("Grüße aus İstanbul 東京 Ελλάδα naïve {base}"),
        11 => format!("{} {base}", "x".repeat(200)),
        13 => format!("{}ü{} {base}", "é".repeat(40), "ß".repeat(40 + i as usize)),
        _ => base,
    })
}

/// Decision 7 as amended, with the writer as the oracle: for every part a
/// stored-target probe closes, the counts read back from the probe's bytes
/// are, block by block, row by row and term by term, what the writer's own
/// sink stages when it encodes the same records into the same bytes. The
/// bodies include empty ones, multi-byte Unicode and words past the token
/// cap, and the output's index equals a scan of the published parts.
#[tokio::test]
async fn read_back_is_the_writer_on_probe_closed_parts() {
    let report = CountIndexReport::new();
    report.enable_oracle();
    let config = probe_config(Some(PROBE_CAP), true, &report);
    let (_, run, store) = compact_probe_inputs(&edge_probe_inputs(), &config).await;
    let oracle = report.oracle();
    let closed = run.tracker.stored_target_flushes();
    assert!(closed >= 3, "{closed} probe-closed parts");
    assert_eq!(
        oracle.len() as u64,
        closed,
        "one oracle per probe-closed part"
    );
    let mut terms: BTreeMap<Vec<u8>, u64> = BTreeMap::new();
    for part in &oracle {
        let p = part.part_index;
        assert!(
            part.bytes_match,
            "part {p}: the oracle encode is the probe's"
        );
        assert!(part.writer.blocks.len() >= 2, "part {p}");
        assert_eq!(part.read_back, part.writer, "part {p}");
        for (_, block) in &part.writer.blocks {
            for (t, n) in block {
                *terms.entry(t.clone()).or_default() += n;
            }
        }
    }
    let x64 = "x".repeat(64).into_bytes();
    for term in [
        &b"istanbul"[..],
        "東京".as_bytes(),
        "grüße".as_bytes(),
        &x64,
    ] {
        assert!(
            terms.get(term).copied().unwrap_or(0) > 0,
            "{:?} in a probe-closed part",
            String::from_utf8_lossy(term)
        );
    }
    let out = built(&report);
    assert_counts_follow_the_scan(&out, &scanned_counts(&store).await);
}

/// Decision 7 as amended, "Memory": with a builder share that holds its
/// filter, its merge scratch and the small blocks of the first part but not
/// the read-back's bound for the block holding the fixture's 96 KiB record,
/// the first read-back stages the blocks before it, is refused that block
/// before decoding it, and the index is abandoned with `StagingOverflow`.
/// No part opens a staging after that, and the compaction publishes the
/// parts the index-off merge publishes.
#[tokio::test]
async fn a_read_back_block_too_large_for_the_share_abandons_and_publishes() {
    let report = CountIndexReport::new();
    let share = (merge_scratch_bytes(1) + VALUE_MEMO_BYTES) * 5 / 4 + 64 * 1024;
    let config = CompactorConfig {
        count_index_builder_budget_bytes: share,
        ..probe_config(Some(PROBE_CAP), true, &report)
    };
    let (_, run, store) = compact_probe_inputs(&probe_inputs(), &config).await;
    assert!(run.tracker.stored_target_flushes() >= 4);
    let read_backs = report.read_backs();
    let [first] = read_backs.as_slice() else {
        panic!("one read-back: {read_backs:?}");
    };
    assert!(first.refused, "{first:?}");
    assert!(first.blocks_decoded >= 1, "{first:?}");
    assert_eq!(report.count_index_stagings(), 1);
    let out = built(&report);
    assert_eq!(out.abandoned, Some(AbandonCause::StagingOverflow));
    assert!(out.terms.is_empty());
    assert_eq!(report.count_index_abandoned(), 1);
    let (_, _, off_store, _) = compact_probe_fixture(Some(PROBE_CAP), false).await;
    assert!(
        output_of(&off_store).await == output_of(&store).await,
        "the parts do not move"
    );
}

/// A read-back that fails to decode the part's freshly encoded bytes (here a
/// corrupted copy handed to the read-back only) abandons the output's index
/// with `BuilderError`, logs one warning naming the bucket, the output and the
/// error, and publishes the probe's own bytes: the parts the index-off merge
/// publishes.
#[tokio::test]
async fn a_read_back_decode_error_warns_once_and_publishes() {
    let report = CountIndexReport::new();
    report.corrupt_read_backs();
    let config = probe_config(Some(PROBE_CAP), true, &report);
    let (_, run, store) = compact_probe_inputs(&probe_inputs(), &config).await;
    assert!(run.tracker.stored_target_flushes() >= 4);
    let out = built(&report);
    assert_eq!(out.abandoned, Some(AbandonCause::BuilderError));
    assert_eq!(report.count_index_abandoned(), 1);
    assert!(report.read_backs().is_empty());
    let warned: Vec<&str> = run
        .log
        .lines()
        .filter(|l| l.contains("count-index read-back of a probe-closed part failed to decode"))
        .collect();
    let [line] = warned.as_slice() else {
        panic!("one warning: {}", run.log);
    };
    assert!(line.contains("WARN"), "{line}");
    let (rec, _) = read_output(&store).await;
    for field in [
        format!("tenant_hash={}", bucket().tenant_hash.to_hex()),
        "signal=Logs".to_string(),
        format!("shard={}", bucket().shard),
        format!("ingest_hour_bucket={}", bucket().ingest_hour_bucket),
        format!("input_set_hash={}", hex::encode(&rec.input_set_hash)),
        "part_index=0".to_string(),
        "page crc mismatch".to_string(),
    ] {
        assert!(line.contains(&field), "{field} in {line}");
    }
    let (_, _, off_store, _) = compact_probe_fixture(Some(PROBE_CAP), false).await;
    assert!(
        output_of(&off_store).await == output_of(&store).await,
        "the probe's own bytes are published"
    );
}

/// Decision 7, "When a share fills": a builder share that holds its filter,
/// its part of the merge scratch and the value memos of its encodes, but not
/// one part's staged counts, abandons the output's index. The compaction
/// still publishes every part, `count_index_abandoned` is 1, and the output
/// holds no terms.
#[tokio::test]
async fn staging_overflow_abandons_index() {
    let (_, _, per_input) = single_level_oracle().await;
    let (base, report) = indexed(per_input, 2, "count-index-overflow");
    // After the filter's fifth, the worker's part of the merge scratch and one
    // encode's value memo, about 3 KiB of the share is left for staging.
    let share = (merge_scratch_bytes(2).div_ceil(2) + VALUE_MEMO_BYTES) * 5 / 4 + 4 * 1024;
    let config = CompactorConfig {
        count_index_builder_budget_bytes: 2 * share,
        ..base
    };
    let (outcome, _, store, _) = compact_two_level(&config).await;
    assert!(
        matches!(outcome, Ok(CompactionOutcome::Compacted { .. })),
        "{outcome:?}"
    );
    let out = built(&report);
    assert_eq!(report.count_index_abandoned(), 1, "{:?}", out.stats);
    assert_eq!(out.abandoned, Some(AbandonCause::StagingOverflow));
    assert!(out.terms.is_empty());
    // An abandoned worker stages no more parts, so the output counts only the
    // blocks staged before it gave up.
    assert!(out.total_blocks <= scanned_counts(&store).await.len() as u64);
    assert_eq!(out.stats.share_bytes, 2 * share);
    let records = published_records(&store).await;
    assert_eq!(records.len(), 2_400, "every record is published");
}

/// A per-worker share under the builder's minimum, on the two-level route
/// with two range workers and on the single-level route, starts no builder:
/// the output is `NotBuilt` with `share_too_small`, the compaction completes,
/// and its parts are the bytes the index-off merge publishes.
#[tokio::test]
async fn a_share_too_small_reports_not_built_and_compacts() {
    let (_, _, per_input) = single_level_oracle().await;
    let (two_level, report) = indexed(per_input, 2, "count-index-share-too-small");
    let single_level = CompactorConfig {
        count_index_build: true,
        count_index_report: Some(report.clone()),
        ..at_range_quantum(two_level_config(
            64 << 20,
            crate::RLOG_RUN_MEMORY_TARGET_BYTES,
            None,
        ))
    };
    for (route, base) in [("two-level", two_level), ("single-level", single_level)] {
        let config = CompactorConfig {
            // Two shares of one byte under the builder's minimum.
            count_index_builder_budget_bytes: 2 * MIN_SHARE_BYTES - 2,
            ..base
        };
        let (outcome, run, store, _) = compact_two_level(&config).await;
        assert!(
            matches!(outcome, Ok(CompactionOutcome::Compacted { .. })),
            "{route}: {outcome:?}"
        );
        assert_eq!(
            run.report.level1_groups == 0,
            route == "single-level",
            "{route}: {:?}",
            run.report
        );
        assert_eq!(
            report.take_outputs(),
            vec![CountIndexResult::NotBuilt {
                reason: NOT_BUILT_SHARE_TOO_SMALL
            }],
            "{route}"
        );
        assert_eq!(report.count_index_abandoned(), 0);
        assert_eq!(published_records(&store).await.len(), 2_400, "{route}");
        let off = CompactorConfig {
            count_index_build: false,
            ..config
        };
        let (outcome, _, off_store, _) = compact_two_level(&off).await;
        assert!(outcome.is_ok(), "{route} off: {outcome:?}");
        assert!(
            output_of(&off_store).await == output_of(&store).await,
            "{route}: the parts do not move"
        );
    }
}

/// With `count_index_build` off a report installed beside the merge receives
/// nothing: no builder ran.
#[tokio::test]
async fn index_off_builds_nothing() {
    let (_, _, per_input) = single_level_oracle().await;
    let (base, report) = indexed(per_input, 2, "count-index-off");
    let config = CompactorConfig {
        count_index_build: false,
        ..base
    };
    let (outcome, _, _, _) = compact_two_level(&config).await;
    assert!(
        matches!(outcome, Ok(CompactionOutcome::Compacted { .. })),
        "{outcome:?}"
    );
    assert!(report.take_outputs().is_empty());
    assert_eq!(report.count_index_abandoned(), 0);
}

/// With `count_index_scatter_build` off, the scatter route builds no index
/// and says so.
#[tokio::test]
async fn the_scatter_route_reports_no_index() {
    let (_, _, per_input) = single_level_oracle().await;
    let (base, report) = indexed(per_input, 2, "count-index-scatter");
    let config = CompactorConfig {
        rlog_scatter_route: true,
        ..base
    };
    let (outcome, run, _, _) = compact_two_level(&config).await;
    assert!(
        matches!(outcome, Ok(CompactionOutcome::Compacted { .. })),
        "{outcome:?}"
    );
    let r = &run.report;
    assert_eq!((r.scatter_rows, r.level1_groups), (2_400, 0), "{r:?}");
    assert_eq!(
        report.take_outputs(),
        vec![CountIndexResult::NotBuilt {
            reason: crate::rlog::count_index::NOT_BUILT_SCATTER
        }]
    );
    assert_eq!(report.count_index_abandoned(), 0);
}

/// The one "count index abandoned" warning `log` holds.
pub(super) fn abandon_warning(log: &str) -> &str {
    let warned: Vec<&str> = log
        .lines()
        .filter(|l| l.contains("count index abandoned for this compaction output"))
        .collect();
    let [line] = warned.as_slice() else {
        panic!("one abandon warning: {log}");
    };
    line
}

/// The stored-cap fixture's published part count.
pub(super) const PROBE_PARTS: usize = 5;

/// Writer-scope amendment, the writer's block check: part 0 stages its first
/// two blocks as one and part 1 stages its first block as two, so the staged
/// blocks sum to the published total while one block has moved from the
/// first part to the second. The commit of part 0 compares its staging with
/// SKIP_IDX level 0 of the bytes it PUTs, abandons the index with
/// `block_geometry`, and the compaction publishes the 5 parts the index-off
/// merge publishes.
#[tokio::test]
async fn block_shifted_between_parts_abandons_index() {
    let report = CountIndexReport::new();
    report.fault_geometry([
        Some(GeometryFault::JoinFirstTwo),
        Some(GeometryFault::SplitFirst),
    ]);
    let config = probe_config(Some(PROBE_CAP), true, &report);
    let (_, run, store) = compact_probe_inputs(&probe_inputs(), &config).await;
    let (rec, _) = read_output(&store).await;
    assert_eq!(rec.parts.len(), PROBE_PARTS);
    let blocks = blocks_per_part(&store).await;
    let out = built(&report);
    assert_eq!(out.abandoned, Some(AbandonCause::BlockGeometry));

    let checks = report.geometry_checks();
    let [first] = checks.as_slice() else {
        panic!("one block check, the abandoned part's: {checks:?}");
    };
    assert_eq!(first.part_index, 0);
    assert_eq!(first.put.len() as u64, blocks[0], "{first:?}");
    assert!(first.put.len() >= 2, "{first:?}");
    assert_eq!(first.staged.len() + 1, first.put.len(), "{first:?}");
    assert_eq!(first.staged[0], first.put[0] + first.put[1], "{first:?}");
    assert_eq!(first.staged[1..], first.put[2..], "{first:?}");

    assert_eq!(out.abandoned.map(|c| c.reason()), Some("block_geometry"));
    assert!(out.terms.is_empty());
    assert_eq!(report.count_index_abandoned(), 1);
    assert_eq!(report.count_index_stagings(), 1, "no part stages after it");
    let line = abandon_warning(&run.log);
    for field in [
        "WARN",
        "reason=block_geometry",
        "signal=Logs",
        &format!("shard={}", bucket().shard),
    ] {
        assert!(line.contains(field), "{field} in {line}");
    }

    let (_, _, off_store, _) = compact_probe_fixture(Some(PROBE_CAP), false).await;
    assert!(
        output_of(&off_store).await == output_of(&store).await,
        "both parts are published unchanged"
    );
}

/// Writer-scope amendment, the writer's block check: part 1 stages as many
/// blocks as its bytes hold, but the second block's first row in the first
/// block. Part 0 matches its bytes and commits; part 1's rows per block
/// differ from SKIP_IDX level 0 of its bytes, so the index is abandoned with
/// `block_geometry` and the 5 parts are published as the index-off merge
/// publishes them.
#[tokio::test]
async fn same_count_shifted_rows_abandons_index() {
    let report = CountIndexReport::new();
    report.fault_geometry([None, Some(GeometryFault::MoveRow)]);
    let config = probe_config(Some(PROBE_CAP), true, &report);
    let (_, run, store) = compact_probe_inputs(&probe_inputs(), &config).await;
    let (rec, _) = read_output(&store).await;
    assert_eq!(rec.parts.len(), PROBE_PARTS);
    let out = built(&report);
    assert_eq!(out.abandoned, Some(AbandonCause::BlockGeometry));

    let checks = report.geometry_checks();
    let [first, second] = checks.as_slice() else {
        panic!("two block checks, up to the abandoned part's: {checks:?}");
    };
    assert_eq!(first.part_index, 0);
    assert_eq!(first.staged, first.put, "{first:?}");
    assert_eq!(second.part_index, 1);
    assert_eq!(second.staged.len(), second.put.len(), "{second:?}");
    assert!(second.put[1] >= 2, "{second:?}");
    assert_eq!(second.staged[0], second.put[0] + 1, "{second:?}");
    assert_eq!(second.staged[1], second.put[1] - 1, "{second:?}");
    assert_eq!(second.staged[2..], second.put[2..], "{second:?}");

    assert!(out.terms.is_empty());
    assert_eq!(report.count_index_abandoned(), 1);
    assert!(abandon_warning(&run.log).contains("reason=block_geometry"));

    let (_, _, off_store, _) = compact_probe_fixture(Some(PROBE_CAP), false).await;
    assert!(
        output_of(&off_store).await == output_of(&store).await,
        "the parts do not move"
    );
}

/// Decision 2: a process whose tokenizer check fails plans no index for a
/// logs output (`tokenizer`), starts no builder, opens no staging, runs no
/// encode for one, and the compaction publishes the 5 parts the index-off
/// merge publishes. The check passing plans the build.
#[tokio::test]
async fn tokenizer_digest_mismatch_at_start_disables_index() {
    let report = CountIndexReport::new();
    let config = probe_config(Some(PROBE_CAP), true, &report);
    assert!(tokenizer_check(&config), "this build's digest matches");
    report.fail_tokenizer_check();
    assert!(!tokenizer_check(&config));

    let (_, run, store) = compact_probe_inputs(&probe_inputs(), &config).await;
    assert!(run.tracker.stored_target_flushes() >= 4);
    assert_eq!(report.count_index_stagings(), 0, "no builder ran");
    assert_eq!(report.count_index_published_encodes(), 0, "no builder ran");
    assert_eq!(
        report.take_outputs(),
        vec![CountIndexResult::NotBuilt {
            reason: NOT_BUILT_TOKENIZER
        }]
    );
    assert_eq!(report.count_index_abandoned(), 0);
    let (rec, _) = read_output(&store).await;
    assert_eq!(rec.parts.len(), PROBE_PARTS);
    let (_, _, off_store, _) = compact_probe_fixture(Some(PROBE_CAP), false).await;
    assert!(
        output_of(&off_store).await == output_of(&store).await,
        "the parts do not move"
    );

    assert_eq!(NOT_BUILT_TOKENIZER, "tokenizer");
    assert_eq!(
        plan_for(&config, Signal::Logs, || false),
        IndexPlan::NotBuilt(NOT_BUILT_TOKENIZER)
    );
    assert_eq!(plan_for(&config, Signal::Logs, || true), IndexPlan::Build);
}

/// `RlogCodec::build_parts` over the stored-cap fixture, as compaction calls
/// it, on a fresh store.
async fn build_probe_parts(config: &CompactorConfig) -> BuiltOutput {
    let store = ProbeStore::new();
    seed_inputs(&store, &probe_inputs()).await;
    let b = bucket();
    let commit_keys = crate::read::list_bucket(&store, &b)
        .await
        .expect("list")
        .commit_keys;
    let inputs = crate::read::load_inputs(&store, &b, &commit_keys, 1)
        .await
        .expect("inputs");
    let hash = crate::read::input_set_hash(&inputs);
    let mut catalogs = Vec::new();
    for input in &inputs {
        catalogs.push(
            RlogCodec::load_input_catalog(&store, config, input)
                .await
                .expect("catalog"),
        );
    }
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(Some(PROBE_PART_BLOCK)));
    let built = RlogCodec::build_parts(&store, config, &b, &inputs, catalogs, &hash).await;
    PART_BLOCK_TARGET_OVERRIDE.with(|c| c.set(None));
    built.expect("build_parts")
}

/// `build_parts` returns the output's count index beside its parts: the
/// output the installed report records when the plan built one, abandoned or
/// not, and `None` when it did not (a failed tokenizer check) or with the
/// build off. The parts are the same each time.
#[tokio::test]
async fn build_parts_returns_the_output_index() {
    let hashes = |b: &BuiltOutput| -> Vec<Vec<u8>> {
        b.parts
            .iter()
            .map(|p| p.part.content_hash.clone())
            .collect()
    };
    let report = CountIndexReport::new();
    let config = probe_config(Some(PROBE_CAP), true, &report);
    let on = build_probe_parts(&config).await;
    assert_eq!(on.parts.len(), PROBE_PARTS);
    let on_hashes = hashes(&on);
    let index = on.count_index.expect("the built index is returned");
    assert_eq!(index.output.abandoned, None);
    assert!(!index.output.terms.is_empty());
    // Every published part, in part order, with its checked block count.
    assert_eq!(
        index.part_blocks.iter().map(|p| p.0).collect::<Vec<_>>(),
        on.parts
            .iter()
            .map(|p| p.part.part_index)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        index.part_blocks.iter().map(|p| p.1).sum::<u64>(),
        index.output.total_blocks
    );
    assert_eq!(
        report.take_outputs(),
        vec![CountIndexResult::Built(index.output)]
    );

    report.fault_geometry([None, Some(GeometryFault::MoveRow)]);
    let abandoned = build_probe_parts(&config).await;
    assert_eq!(
        abandoned.count_index.map(|i| i.output.abandoned),
        Some(Some(AbandonCause::BlockGeometry))
    );
    assert_eq!(report.take_outputs().len(), 1);

    report.fail_tokenizer_check();
    let not_built = build_probe_parts(&config).await;
    assert!(not_built.count_index.is_none());
    assert_eq!(
        report.take_outputs(),
        vec![CountIndexResult::NotBuilt {
            reason: NOT_BUILT_TOKENIZER
        }]
    );

    let off = build_probe_parts(&CompactorConfig {
        count_index_build: false,
        ..config
    })
    .await;
    assert!(off.count_index.is_none());
    assert!(report.take_outputs().is_empty());
    assert_eq!(on_hashes, hashes(&off));
    assert_eq!(hashes(&not_built), hashes(&off));
}
