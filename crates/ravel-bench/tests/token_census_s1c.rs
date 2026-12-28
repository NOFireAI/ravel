//! S1c (issue #5263, ADR-5255 decision 11) on MemoryStore fixtures: the
//! shipping count-index builder runs inside a real compaction of each
//! output's rows, and its counts are compared with the unbounded census of
//! the parts that compaction published.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Command;

use bytes::Bytes;
use ravel_bench::token_census::count_index::ExpectRows;
use ravel_bench::token_census::s1c::{
    ExpectIndexed, ExpectRoute, RangeWorkers, S1cCell, S1cCellName, S1cError, S1cGates,
    S1cGeometry, S1cOutput, S1cOverrides, S1cParts, S1cPartsKind, S1cResult, S1cRoute, S1cSource,
    SEED_SPILL_ROWS, SeededOutput, ServerHost, derive_default_server_parts,
    derived_worker_budget_shares, exactness_mismatches, part_closing_row, run_cell, run_output,
    s1c_complete, s1c_decide, s1c_figure_names, s1c_figures, seed_output,
};
use ravel_bench::token_census::{Decision, Figure, OutputKey, figure};
use ravel_codec::bloom::VALUE_MEMO_BYTES;
use ravel_codec::count_index::{CountStream, MIN_SHARE_BYTES, merge_scratch_bytes};
use ravel_logseg::footer::{SortBucketWidth, SortDescriptor, SortKeyColumn, SortKeyType};
use ravel_logseg::key_index::KeyType;
use ravel_logseg::{AttrValue, BloomScope, LogRecord, ObjectIdentity, RlogConfig, RlogWriter};
use ravel_maintain::compact::{UnitGrant, route_unit_estimate};
use ravel_maintain::{CountIndexReport, MergeMemoryTracker, RequestLedger};
use ravel_object_store::{GetRange, ObjectStoreBackend, list_all};
use ravel_types::declared_stats::DeclaredStatType;
use ravel_types::{TenantHash, TenantId};

const HOUR: u32 = 495_000;
const NS_PER_HOUR: i64 = 3_600_000_000_000;

fn tenant() -> TenantHash {
    TenantId::new("s1c-fixture").hash()
}

/// splitmix64's finalizer: distinct inputs give distinct, poorly
/// compressible tokens.
fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Row `n`'s body: `error` in every third row, `payment` in every seventh,
/// eight tokens no other row holds.
fn body(n: u64) -> String {
    let mut b = String::new();
    if n.is_multiple_of(3) {
        b.push_str("error ");
    }
    if n.is_multiple_of(7) {
        b.push_str("payment ");
    }
    b.push_str("request");
    for k in 0..8 {
        b.push_str(&format!(" z{:016x}", mix(n * 8 + k)));
    }
    b
}

fn rows_holding(rows: std::ops::Range<u64>, every: u64) -> u64 {
    rows.filter(|n| n % every == 0).count() as u64
}

/// Row `n` of a fixture: stream `n % streams`, at `n` µs into `hour`, with
/// a string attribute `k` and an i64 attribute `status`.
fn row(n: u64, hour: u32, streams: u64) -> LogRecord {
    use ravel_types::logstream::log_stream_id;
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str(format!("svc{}", n % streams)),
    )];
    let base = i64::from(hour) * NS_PER_HOUR;
    LogRecord {
        stream_id: log_stream_id(&resource, "s1c", "1", &[]),
        stream_attrs: ravel_logseg::stream_attrs_bytes(&resource, "s1c", "1", &[]),
        ts_ns: base + n as i64 * 1_000,
        observed_ts_ns: base + n as i64 * 1_000,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: body(n),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: vec![
            ("k".to_string(), AttrValue::Str(format!("k{}", n % 5))),
            ("status".to_string(), AttrValue::I64((n % 7) as i64)),
        ],
    }
}

/// One RLOG object of `rows`, 64 rows to a block, so its blocks are not the
/// blocks compaction writes; `with` configures the writer.
fn object_of(
    rows: Vec<LogRecord>,
    seq: u64,
    with: impl FnOnce(RlogWriter) -> RlogWriter,
) -> Vec<u8> {
    let cfg = RlogConfig {
        block_target_records: 64,
        ..RlogConfig::default()
    };
    let mut w = with(RlogWriter::new(
        cfg,
        ObjectIdentity {
            tenant_hash: tenant().0,
            shard: 0,
            writer_id: [0x51; 16],
            writer_epoch: 1,
            writer_seq: seq,
        },
    ));
    for r in rows {
        w.push(r).expect("push");
    }
    w.finish().expect("finish")
}

/// One RLOG object of rows `rows` over four streams.
fn object(rows: std::ops::Range<u64>, hour: u32, seq: u64) -> Vec<u8> {
    object_of(rows.map(|n| row(n, hour, 4)).collect(), seq, |w| w)
}

/// `objects` as served objects keyed `prefix-<n>`, with no declared column.
fn sources(prefix: &str, objects: Vec<Vec<u8>>) -> Vec<(S1cSource, Bytes)> {
    objects
        .into_iter()
        .enumerate()
        .map(|(n, b)| {
            (
                S1cSource {
                    key: format!("{prefix}-{n}"),
                    declared: Vec::new(),
                },
                Bytes::from(b),
            )
        })
        .collect()
}

fn geometry(name: &str, stored_target_bytes: u64, budget_bytes: u64) -> S1cGeometry {
    let dir = std::env::temp_dir().join(format!("ravel-s1c-test-{}-{name}", std::process::id()));
    S1cGeometry {
        parts: S1cParts::Cli,
        budget_bytes,
        memory_target_bytes: 256 << 20,
        memory_target_source: "test",
        stored_target_bytes,
        scratch_dir: dir,
        seed_input_rows: 1_000,
        seed_spill_rows: SEED_SPILL_ROWS,
        level2_workers: None,
        range_workers: None,
        overrides: S1cOverrides::default(),
        scatter_route: false,
        grant: None,
    }
}

/// The gates of a decision taken as a cell would be: 5 repeats, a cell
/// named, W2 pinned, every output expected single-level and on it, and no
/// output's input order in doubt.
fn gates<'a>(
    expect_rows: &'a [ExpectRows],
    expect_indexed: &'a [ExpectIndexed],
    budget_bytes: u64,
    parts: S1cPartsKind,
) -> S1cGates<'a> {
    S1cGates {
        expect_rows,
        expect_indexed,
        budget_bytes,
        parts,
        part_closings: Vec::new(),
        repeat: 5,
        cell: Some(S1cCellName::A),
        expect_route: ExpectRoute::Single,
        route_mismatches: Vec::new(),
        level2_workers: Some(2),
        range_workers: None,
        order_offenders: Vec::new(),
        not_built: Vec::new(),
        scatter_route: false,
        mixed_route_pairs: Vec::new(),
        mixed_worker_pairs: Vec::new(),
    }
}

const ROWS_PER_OUTPUT: u64 = 4_000;
/// Parts close on the stored-target probe at this size, so an output's
/// 4,000 rows land in more than 16 one-block parts: a token one row holds is
/// then under the 1/16 rule.
const STORED_TARGET: u64 = 16 << 10;

/// Output `i` of the small tenant: rows `i * 4000 ..` in two source objects.
fn output_objects(i: u64) -> Vec<Vec<u8>> {
    let start = i * ROWS_PER_OUTPUT;
    let mid = start + ROWS_PER_OUTPUT / 2;
    let hour = HOUR + i as u32;
    vec![
        object(start..mid, hour, 2 * i + 1),
        object(mid..start + ROWS_PER_OUTPUT, hour, 2 * i + 2),
    ]
}

async fn run(i: u64, g: &S1cGeometry, tokens: &[String], repeat: usize) -> (S1cOutput, u64) {
    let key = OutputKey {
        shard: 0,
        ingest_hour_bucket: HOUR + i as u32,
    };
    let objects = sources(&format!("source-{i}"), output_objects(i));
    let live = objects.iter().map(|(_, b)| b.len() as u64).sum();
    let seeded = seed_output(tenant(), key, g, &objects).await.expect("seed");
    let out = run_output(&seeded, g, tokens, repeat)
        .await
        .expect("run output");
    (out, live)
}

fn tokens() -> Vec<String> {
    vec!["error".to_string(), "payment".to_string()]
}

fn expect_rows(outputs: u64) -> Vec<ExpectRows> {
    let all = 0..outputs * ROWS_PER_OUTPUT;
    vec![
        ExpectRows {
            token: "error".into(),
            rows: rows_holding(all.clone(), 3),
        },
        ExpectRows {
            token: "payment".into(),
            rows: rows_holding(all, 7),
        },
    ]
}

fn value(figs: &[Figure], name: &str) -> f64 {
    figure(figs, name).unwrap_or_else(|| panic!("{name} absent or repeated: {figs:?}"))
}

/// Two outputs at the default budget, parts closed by the stored-target
/// probe: every indexed term's counts equal the census's, no output is
/// abandoned, `error` and `payment` are indexed in both and their indexed
/// rows sum to the registered totals, every figure is present once, and the
/// cell is GO. The CPU row is a timing: the run measured one pair per
/// repeat, and the decision is taken with the pairs pinned equal so the
/// test does not depend on this box's noise.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1c_exact_on_a_small_tenant() {
    let g = geometry("exact", STORED_TARGET, 160 << 20);
    let toks = tokens();
    let mut outputs = Vec::new();
    let mut live_bytes = 0;
    for i in 0..2 {
        let (o, live) = run(i, &g, &toks, 2).await;
        live_bytes += live;
        outputs.push(o);
    }
    for o in &outputs {
        assert_eq!(o.result, S1cResult::Indexed, "{}", o.line());
        assert_eq!(o.mismatches, 0, "{}", o.line());
        assert_eq!(o.rows, ROWS_PER_OUTPUT);
        assert!(o.blocks > 16 && o.parts == o.blocks, "{}", o.line());
        assert!(o.probe_closed_parts > 0, "{}", o.line());
        assert_eq!((o.cpu_on_s.len(), o.cpu_off_s.len()), (2, 2));
        assert!(o.index_bytes > 0 && o.indexed_terms > 0, "{}", o.line());
        assert!(o.peak_staged_bytes > 0, "{}", o.line());
        assert!(
            o.terms
                .iter()
                .all(|t| t.indexed && t.rows == t.rows_indexed)
        );
    }
    let mut cell = S1cCell {
        geometry: g.clone(),
        live_bytes,
        outputs,
    };
    for o in &mut cell.outputs {
        o.cpu_on_s = vec![1.0, 1.0];
        o.cpu_off_s = vec![1.0, 1.0];
    }
    let expects = expect_rows(2);
    let indexed = vec![ExpectIndexed {
        token: "error".into(),
        outputs: 2,
    }];
    let figs = s1c_figures(&cell, &toks, &expects);
    assert!(s1c_complete(&figs, &toks, &expects, false), "{figs:?}");
    assert_eq!(figs.len(), s1c_figure_names(&toks, &expects, false).len());
    assert_eq!(value(&figs, "s1c_exactness_mismatches"), 0.0);
    assert_eq!(value(&figs, "s1c_error_outputs_indexed"), 2.0);
    assert_eq!(value(&figs, "s1c_error_rows_scanned"), 0.0);
    assert_eq!(
        value(&figs, "s1c_expect_rows.error"),
        expects[0].rows as f64
    );
    assert_eq!(
        value(&figs, "s1c_expect_rows.payment"),
        expects[1].rows as f64
    );
    assert_eq!(value(&figs, "s1c_abandoned_outputs"), 0.0);
    assert_eq!(value(&figs, "s1c_unindexed_blocks"), 0.0);
    assert!(value(&figs, "s1c_ci_share") <= 0.02, "{figs:?}");
    assert!(value(&figs, "s1c_tracked_peak_max") <= (160u64 << 20) as f64);
    assert_eq!(value(&figs, "s1c_order_out_of_hour_rows"), 0.0);
    assert_eq!(value(&figs, "s1c_order_fallback_rows"), 0.0);
    let mut cell_gates = gates(&expects, &indexed, g.budget_bytes, S1cPartsKind::Cli);
    cell_gates.route_mismatches = cell.route_mismatches(ExpectRoute::Single);
    cell_gates.order_offenders = cell.order_offenders();
    let (lines, decision) = s1c_decide(&figs, &cell_gates);
    assert_eq!(decision, Some(Decision::Go), "{lines:#?}");
    assert!(
        lines.contains(
            &"ci_decide s1c.order GO s1c_order_out_of_hour_rows=0 s1c_order_fallback_rows=0 \
              (GO each <= 1 per mille of every output's rows, above is between, no STOP)"
                .to_string()
        ),
        "{lines:#?}"
    );
    assert_eq!(lines.last().map(String::as_str), Some("s1c_decide GO"));
}

/// An output whose rows carry an observed time a loader set to their
/// historical event time, spread over four hours around the output's ingest
/// hour: its inputs are cut by event time, not ingest order. The seed counts
/// the 3,000 of 4,000 rows ordered outside the hour, the figure reports them,
/// and the order row makes a cell that is otherwise GO between, not STOP.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn out_of_hour_rows_make_order_experimental() {
    let g = geometry("order", STORED_TARGET, 160 << 20);
    let step = 4 * NS_PER_HOUR / ROWS_PER_OUTPUT as i64;
    let start = (i64::from(HOUR) - 2) * NS_PER_HOUR;
    let historical = |range: std::ops::Range<u64>| -> Vec<LogRecord> {
        range
            .map(|n| {
                let mut r = row(n, HOUR, 4);
                r.ts_ns = start + n as i64 * step;
                r.observed_ts_ns = r.ts_ns;
                r
            })
            .collect()
    };
    let half = ROWS_PER_OUTPUT / 2;
    let objects = sources(
        "historical",
        vec![
            object_of(historical(0..half), 1, |w| w),
            object_of(historical(half..ROWS_PER_OUTPUT), 2, |w| w),
        ],
    );
    let live = objects.iter().map(|(_, b)| b.len() as u64).sum();
    let key = OutputKey {
        shard: 0,
        ingest_hour_bucket: HOUR,
    };
    let seeded = seed_output(tenant(), key, &g, &objects)
        .await
        .expect("seed");
    assert_eq!(seeded.out_of_hour_rows, 3_000);
    assert_eq!(seeded.ts_fallback_rows, 0);
    let toks = tokens();
    let mut out = run_output(&seeded, &g, &toks, 1).await.expect("run");
    assert_eq!(out.mismatches, 0, "{}", out.line());
    assert!(
        out.line()
            .contains(" ts_fallback_rows=0 out_of_hour_rows=3000 "),
        "{}",
        out.line()
    );
    out.cpu_on_s = vec![1.0];
    out.cpu_off_s = vec![1.0];
    let cell = S1cCell {
        geometry: g.clone(),
        live_bytes: live,
        outputs: vec![out],
    };
    let expects = expect_rows(1);
    let figs = s1c_figures(&cell, &toks, &expects);
    assert!(s1c_complete(&figs, &toks, &expects, false), "{figs:?}");
    assert_eq!(value(&figs, "s1c_order_out_of_hour_rows"), 3_000.0);
    assert_eq!(value(&figs, "s1c_order_fallback_rows"), 0.0);
    assert_eq!(
        cell.order_offenders(),
        vec![format!("0/{HOUR}=3000:0/4000")]
    );
    let mut cell_gates = gates(&expects, &[], g.budget_bytes, S1cPartsKind::Cli);
    cell_gates.route_mismatches = cell.route_mismatches(ExpectRoute::Single);
    cell_gates.order_offenders = cell.order_offenders();
    let (lines, decision) = s1c_decide(&figs, &cell_gates);
    assert_eq!(decision, Some(Decision::Experimental), "{lines:#?}");
    assert!(
        lines.contains(&format!(
            "ci_decide s1c.order EXPERIMENTAL s1c_order_out_of_hour_rows=3000 \
             s1c_order_fallback_rows=0 (GO each <= 1 per mille of every output's rows, above \
             is between, no STOP; inputs cut by event time, not ingest order, in: \
             0/{HOUR}=3000:0/4000)"
        )),
        "{lines:#?}"
    );
    // Every other row is GO: the order row alone keeps the cell from going.
    let others: Vec<&String> = lines
        .iter()
        .filter(|l| l.starts_with("ci_decide ") && !l.starts_with("ci_decide s1c.order "))
        .filter(|l| !l.contains(" GO "))
        .collect();
    assert!(others.is_empty(), "{lines:#?}");
}

/// A budget whose staging room fills on the first part abandons the
/// output's index. The output then counts as not indexed in every coverage
/// row: its `error` rows are all scanned and still sum to the total, and its
/// blocks are the census's, not the abandoned builder's `total_blocks`,
/// which counts only the blocks committed before it gave up. Abandonment is
/// between on CLI parts and STOP with server parts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1c_counts_an_abandoned_output_as_not_indexed() {
    // After the filter's fifth, the merge scratch and one encode's value
    // memo, about 3 KiB of the one builder's share is left for staging.
    let budget = (merge_scratch_bytes(1) + VALUE_MEMO_BYTES) * 5 / 4 + 4 * 1024;
    let g = geometry("abandon", STORED_TARGET, budget);
    let toks = tokens();
    let (o, live) = run(0, &g, &toks, 1).await;
    assert!(
        matches!(o.result, S1cResult::Abandoned { .. }),
        "{}",
        o.line()
    );
    let total_blocks = o.abandoned_total_blocks.expect("total_blocks kept");
    assert!(total_blocks < o.blocks, "{total_blocks} vs {}", o.line());
    assert_eq!((o.index_bytes, o.indexed_terms), (0, 0));
    let cell = S1cCell {
        geometry: g.clone(),
        live_bytes: live,
        outputs: vec![o.clone()],
    };
    let expects = expect_rows(1);
    let figs = s1c_figures(&cell, &toks, &expects);
    assert!(s1c_complete(&figs, &toks, &expects, false));
    assert_eq!(value(&figs, "s1c_abandoned_outputs"), 1.0);
    // Its one builder started, so the share was not too small.
    let line = one_line(&cell, "s1c_builder_run ");
    assert_eq!(field(&line, "builders_started"), "1", "{line}");
    assert_eq!(field(&line, "share_too_small"), "0", "{line}");
    assert_eq!(field(&line, "index_abandoned"), "1", "{line}");
    let line = one_line(&cell, "s1c_builders ");
    assert_eq!(field(&line, "share_too_small"), "0", "{line}");
    assert_eq!(field(&line, "abandoned_outputs"), "1", "{line}");
    assert_eq!(value(&figs, "s1c_outputs_indexed"), 0.0);
    assert_eq!(value(&figs, "s1c_error_outputs_indexed"), 0.0);
    assert_eq!(value(&figs, "s1c_error_rows_indexed"), 0.0);
    assert_eq!(
        value(&figs, "s1c_error_rows_scanned"),
        expects[0].rows as f64
    );
    assert_eq!(
        value(&figs, "s1c_expect_rows.error"),
        expects[0].rows as f64
    );
    assert_eq!(value(&figs, "s1c_unindexed_blocks"), o.blocks as f64);
    assert_eq!(value(&figs, "s1c_index_bytes"), 0.0);
    let indexed = vec![ExpectIndexed {
        token: "error".into(),
        outputs: 1,
    }];
    let (lines, _) = s1c_decide(
        &figs,
        &gates(&expects, &indexed, g.budget_bytes, S1cPartsKind::Cli),
    );
    assert!(
        lines.contains(
            &"ci_decide s1c.abandoned EXPERIMENTAL s1c_abandoned_outputs=1 \
              (GO 0, any is between (CLI parts))"
                .to_string()
        ),
        "{lines:#?}"
    );
    assert!(
        lines.contains(
            &"ci_decide s1c.outputs_indexed.error EXPERIMENTAL s1c_error_outputs_indexed=0 \
              (GO >= 1, fewer is between, no STOP)"
                .to_string()
        ),
        "{lines:#?}"
    );
    let (lines, decision) = s1c_decide(
        &figs,
        &gates(&expects, &indexed, g.budget_bytes, S1cPartsKind::Server),
    );
    assert_eq!(decision, Some(Decision::Stop), "{lines:#?}");
}

/// One per-block count changed in the compared output, or one `rows_total`,
/// is a mismatch against the census, and the cell is STOP.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1c_flags_a_mismatch() {
    let g = geometry("mismatch", STORED_TARGET, 160 << 20);
    let toks = tokens();
    let (mut o, live) = run(0, &g, &toks, 1).await;
    assert_eq!(o.mismatches, 0, "{}", o.line());
    let clean = o.index.clone().expect("indexed");

    // A count moved one row up: df and rows_total unchanged, the counts not.
    let mut counted = clean.clone();
    let t = &mut counted.terms[0];
    let mut pairs: Vec<(u64, u64)> = t.counts.iter().map(|p| p.unwrap()).collect();
    pairs[0].1 += 1;
    t.rows_total += 1;
    t.counts = CountStream::from_counts(pairs).unwrap();
    assert_eq!(
        exactness_mismatches(&counted, &o.census_passing, o.blocks).unwrap(),
        1
    );
    // rows_total alone.
    let mut rows = clean.clone();
    rows.terms[1].rows_total += 1;
    assert_eq!(
        exactness_mismatches(&rows, &o.census_passing, o.blocks).unwrap(),
        1
    );

    o.index = Some(counted);
    o.recheck().unwrap();
    assert_eq!(o.mismatches, 1);
    o.cpu_on_s = vec![1.0];
    o.cpu_off_s = vec![1.0];
    let cell = S1cCell {
        geometry: g.clone(),
        live_bytes: live,
        outputs: vec![o],
    };
    let expects = expect_rows(1);
    let figs = s1c_figures(&cell, &toks, &expects);
    assert_eq!(value(&figs, "s1c_exactness_mismatches"), 1.0);
    let (lines, decision) = s1c_decide(
        &figs,
        &gates(&expects, &[], g.budget_bytes, S1cPartsKind::Cli),
    );
    assert_eq!(decision, Some(Decision::Stop), "{lines:#?}");
    assert!(
        lines.contains(
            &"ci_decide s1c.exactness STOP s1c_exactness_mismatches=1 (GO 0, STOP any)".to_string()
        ),
        "{lines:#?}"
    );
}

/// A figure left out or printed twice fails completeness, and the decision
/// is missing rather than taken without it.
#[test]
fn s1c_missing_figure_fails() {
    let toks = tokens();
    let expects = expect_rows(1);
    let names = s1c_figure_names(&toks, &expects, false);
    let full: Vec<Figure> = names
        .iter()
        .map(|n| Figure {
            name: n.clone(),
            value: Some(0.0),
            noisy: false,
        })
        .collect();
    assert!(s1c_complete(&full, &toks, &expects, false));
    for gated in [
        "s1c_ci_share",
        "s1c_exactness_mismatches",
        "s1c_expect_rows.error",
    ] {
        let missing: Vec<Figure> = full.iter().filter(|f| f.name != gated).cloned().collect();
        assert!(!s1c_complete(&missing, &toks, &expects, false), "{gated}");
        let (lines, decision) = s1c_decide(
            &missing,
            &gates(&expects, &[], 160 << 20, S1cPartsKind::Cli),
        );
        assert_eq!(decision, None, "{gated}: {lines:#?}");
        let mut twice = full.clone();
        twice.push(full.iter().find(|f| f.name == gated).unwrap().clone());
        assert!(!s1c_complete(&twice, &toks, &expects, false), "{gated}");
        let (_, decision) = s1c_decide(&twice, &gates(&expects, &[], 160 << 20, S1cPartsKind::Cli));
        assert_eq!(decision, None, "{gated}");
    }
    // A reported-only figure missing still fails the run.
    let missing: Vec<Figure> = full
        .iter()
        .filter(|f| f.name != "s1c_peak_staged_bytes")
        .cloned()
        .collect();
    assert!(!s1c_complete(&missing, &toks, &expects, false));
    let mut valueless = full.clone();
    valueless[0].value = None;
    assert!(!s1c_complete(&valueless, &toks, &expects, false));
}

/// The binary's --s1c run on its fixture tenant prints the stamps, one
/// `s1c_output` line per output and every figure line exactly once, then the
/// gated rows and the cell decision, and exits 0 although the fixture's
/// share makes it STOP: S1c is report-only.
#[test]
fn s1c_fixture_run_prints_every_figure_once_and_exits_zero_on_stop() {
    let out_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("token_census_s1c_{}.json", std::process::id()));
    let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
        .args(["--fixture", "--s1c", "--repeat", "1"])
        .args(["--term", "ERROR", "--expect-rows", "error=4"])
        .args(["--expect-indexed", "error=2", "--server-parts"])
        .arg("--out")
        .arg(&out_path)
        .output()
        .expect("run token_census");
    let stdout = String::from_utf8(out.stdout).expect("utf-8 stdout");
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert_eq!(out.status.code(), Some(0), "{stdout}{stderr}");
    let lines: Vec<&str> = stdout.lines().collect();
    let count = |prefix: &str| lines.iter().filter(|l| l.starts_with(prefix)).count();
    assert_eq!(count("stamp "), 1, "{stdout}");
    assert_eq!(count("s1c_stamp geometry=server_parts "), 1, "{stdout}");
    assert!(
        lines[0].ends_with(
            " store=memory outputs_selected=all counts_cover=all_served_outputs rows=13"
        ),
        "{}",
        lines[0]
    );
    // Each output's line once, on stdout only.
    assert_eq!(count("s1c_output "), 3, "{stdout}");
    assert_eq!(
        stderr.lines().filter(|l| l.contains("s1c_output")).count(),
        0,
        "{stderr}"
    );
    assert_eq!(count("s1c_input_settings shard="), 3, "{stdout}");
    // W2 not pinned: the warning once, and the stamp says where W2 came from.
    assert_eq!(
        count("s1c_warning --level2-workers not given"),
        1,
        "{stdout}"
    );
    let stamp = lines
        .iter()
        .find(|l| l.starts_with("s1c_stamp "))
        .expect("s1c_stamp");
    for field in [
        " level2_workers=derived ",
        " w2_source=derived_on_census_host ",
        " seed_input_cut=time ",
        " seed_input_rows=65536 ",
        " input_settings=copied_from_served_objects ",
        " config_overrides=none ",
        " min_compaction_inputs=1 ",
        " expect_route=any ",
        " cell=none",
    ] {
        assert!(stamp.contains(field), "{field}: {stamp}");
    }
    assert_eq!(
        count("ci_decide s1c.cell EXPERIMENTAL cell=none "),
        1,
        "{stdout}"
    );
    assert_eq!(
        count("ci_decide s1c.cpu EXPERIMENTAL s1c_build_cpu_us_per_row="),
        1,
        "{stdout}"
    );
    // No --level2-workers and no --expect-route: neither can go.
    assert_eq!(
        count("ci_decide s1c.w2 EXPERIMENTAL w2_source=derived_on_census_host "),
        1,
        "{stdout}"
    );
    assert_eq!(
        count("ci_decide s1c.route EXPERIMENTAL expect_route=any "),
        1,
        "{stdout}"
    );
    let expects = vec![ExpectRows {
        token: "error".into(),
        rows: 4,
    }];
    let toks = vec!["error".to_string()];
    for name in s1c_figure_names(&toks, &expects, false) {
        let prefix = format!("figure {name} ");
        let hits: Vec<&&str> = lines.iter().filter(|l| l.starts_with(&prefix)).collect();
        assert_eq!(hits.len(), 1, "{name}: {stdout}");
        assert!(!hits[0].ends_with(" missing"), "{name}: {stdout}");
    }
    for row in [
        "ci_decide s1c.exactness GO ",
        "ci_decide s1c.expect_rows.error GO ",
        "ci_decide s1c.outputs_indexed.error GO ",
        "ci_decide s1c.ci_share STOP ",
        "ci_decide s1c.tracked_peak GO ",
        "ci_decide s1c.cpu ",
        "ci_decide s1c.abandoned GO ",
        "ci_decide s1c.not_built GO s1c_not_built_outputs=0 ",
        "s1c_band s1c_not_built_outputs ",
        // The fixture tenant's rows carry observed times in hour 0 and sit in
        // hour-1 outputs: every one is ordered outside its output's hour.
        "ci_decide s1c.order EXPERIMENTAL s1c_order_out_of_hour_rows=5 s1c_order_fallback_rows=0 ",
        "figure s1c_order_out_of_hour_rows 5",
        "figure s1c_order_fallback_rows 0",
        "s1c_band w2 ",
        "s1c_band order ",
    ] {
        assert_eq!(count(row), 1, "{row}: {stdout}");
    }
    assert_eq!(count("s1c_decide STOP"), 1, "{stdout}");
    let report: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&out_path).expect("report")).expect("json");
    assert_eq!(report["complete"], true);
    assert_eq!(report["decision"], "STOP");
    assert_eq!(report["cell"]["outputs"].as_array().map(Vec::len), Some(3));
}

/// Streams in the ingest-shaped fixture: every one is active throughout the
/// hour, interleaved row by row.
const STREAMS: u64 = 32;
const INTERLEAVED_ROWS: u64 = STREAMS * 1_000;

/// The ingest-shaped output as compaction served it: two stream-sorted parts,
/// the first holding streams 0..16 over the whole hour, the second 16..32.
fn interleaved_parts() -> Vec<(S1cSource, Bytes)> {
    let hour = HOUR;
    let (low, high): (Vec<u64>, Vec<u64>) =
        (0..INTERLEAVED_ROWS).partition(|n| n % STREAMS < STREAMS / 2);
    sources(
        "interleaved",
        vec![
            object_of(
                low.into_iter().map(|n| row(n, hour, STREAMS)).collect(),
                1,
                |w| w,
            ),
            object_of(
                high.into_iter().map(|n| row(n, hour, STREAMS)).collect(),
                2,
                |w| w,
            ),
        ],
    )
}

/// The compactor settings that let a 32,000-row output reach the route a
/// census-sized one reaches at the defaults: a read ceiling that forces the
/// cursor merge, no decoded-row floor, and ranges of 4,000 records.
fn two_level_geometry(name: &str, level2_workers: Option<usize>) -> S1cGeometry {
    let mut g = geometry(name, 128 << 10, 160 << 20);
    g.memory_target_bytes = 512 << 10;
    g.level2_workers = level2_workers;
    g.overrides = S1cOverrides {
        merge_resident_ceiling_bytes: Some(16 << 20),
        geometry_floor_decoded_rows: Some(0),
        rlog_range_records: Some(4_000),
        level1_workers: Some(1),
        rlog_run_memory_target_bytes: Some(1 << 20),
    };
    g
}

async fn seed_interleaved(g: &S1cGeometry) -> SeededOutput {
    let key = OutputKey {
        shard: 0,
        ingest_hour_bucket: HOUR,
    };
    seed_output(tenant(), key, g, &interleaved_parts())
        .await
        .expect("seed")
}

/// A seeder that holds more decoded rows than its spill threshold encodes
/// the largest open inputs aside and reads them back when it writes them:
/// the inputs it writes are byte-identical to those of a seeder that never
/// spilled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1c_spilled_inputs_are_the_unspilled_inputs() {
    let whole = seed_interleaved(&geometry("nospill", STORED_TARGET, 160 << 20)).await;
    assert_eq!(whole.spills, 0);
    let mut g = geometry("spill", STORED_TARGET, 160 << 20);
    g.seed_spill_rows = 5_000;
    let spilled = seed_interleaved(&g).await;
    assert!(spilled.spills > 0);
    let mut keys = Vec::new();
    for s in [&whole, &spilled] {
        let listed: Vec<String> = list_all(&s.store, "")
            .await
            .expect("list")
            .into_iter()
            .map(|m| m.key)
            .collect();
        keys.push(listed);
    }
    let (a, b) = (&keys[0], &keys[1]);
    assert_eq!(a.len() as u64, 2 * whole.inputs);
    assert_eq!(a, b);
}

/// Inputs cut by ingest time from stream-sorted parts each hold all 32
/// streams, as ingest flushes do, so the geometry check sees each stream's
/// cursor decode every input's blocks and routes the output to two levels.
/// Every input holds exactly 1,000 rows. Dealt round robin from the
/// stream-sorted rows, an input would hold a few adjacent streams and the
/// output would stay single-level.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1c_time_cut_inputs_reach_the_two_level_route() {
    let g = two_level_geometry("route", None);
    let seeded = seed_interleaved(&g).await;
    assert_eq!(seeded.rows, INTERLEAVED_ROWS);
    assert_eq!(seeded.inputs, INTERLEAVED_ROWS / 1_000);
    assert_eq!(seeded.input_rows_max, 1_000);
    // Every seeded input spans every stream.
    let mut inputs = 0;
    for meta in list_all(&seeded.store, "").await.expect("list") {
        let got = seeded
            .store
            .get(&meta.key, GetRange::Full)
            .await
            .expect("get");
        // Commit records are not RLOG objects.
        let Ok(ftr) = ravel_logseg::footer::open(&got.data) else {
            continue;
        };
        inputs += 1;
        assert_eq!(ftr.stream_count, STREAMS, "{}", meta.key);
        assert_eq!(ftr.record_count, 1_000, "{}", meta.key);
    }
    assert_eq!(inputs, seeded.inputs);
    let out = run_output(&seeded, &g, &tokens(), 1).await.expect("run");
    assert_eq!(out.route, S1cRoute::TwoLevel, "{}", out.line());
    assert!(out.line().contains(" route=two-level "), "{}", out.line());
    assert_eq!(out.result, S1cResult::Indexed, "{}", out.line());
    assert_eq!(out.mismatches, 0, "{}", out.line());
    let cell = S1cCell {
        geometry: g.clone(),
        live_bytes: 1,
        outputs: vec![out],
    };
    assert!(cell.route_mismatches(ExpectRoute::TwoLevel).is_empty());
    assert_eq!(
        cell.route_mismatches(ExpectRoute::Single),
        vec![format!("0/{HOUR}=two-level")]
    );
    let stamp = cell.stamp_line(1, ExpectRoute::TwoLevel);
    assert!(stamp.contains(" two_level_outputs=1 "), "{stamp}");
    assert!(stamp.contains(" min_compaction_inputs=1 "), "{stamp}");
    assert!(stamp.contains(" expect_route=two-level "), "{stamp}");
}

/// A pinned W2 is the level-2 worker count the compactor runs, one builder
/// each, and the stamp says it came from the flag. The pin is chosen to
/// differ from what the compactor derives on this host, so a run that
/// dropped the pin would show the derived count.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1c_pinned_level2_workers_reach_the_builders() {
    let derived_g = two_level_geometry("w2-derived", None);
    let seeded = seed_interleaved(&derived_g).await;
    let derived = run_output(&seeded, &derived_g, &tokens(), 1)
        .await
        .expect("run");
    assert_eq!(derived.route, S1cRoute::TwoLevel, "{}", derived.line());
    let pin = if derived.builders > 1 {
        derived.builders - 1
    } else {
        2
    };
    let g = two_level_geometry("w2", Some(pin as usize));
    let out = run_output(&seeded, &g, &tokens(), 1).await.expect("run");
    assert_eq!(out.route, S1cRoute::TwoLevel, "{}", out.line());
    assert_ne!(out.builders, derived.builders, "{}", out.line());
    assert_eq!(out.builders, pin, "{}", out.line());
    assert_eq!(out.mismatches, 0, "{}", out.line());
    let cell = S1cCell {
        geometry: g.clone(),
        live_bytes: 1,
        outputs: vec![out],
    };
    let stamp = cell.stamp_line(1, ExpectRoute::Any);
    assert!(
        stamp.contains(&format!(" level2_workers={pin} w2_source=flag ")),
        "{stamp}"
    );
    assert!(
        stamp.contains(&format!(" builders_per_output={pin} ")),
        "{stamp}"
    );
}

/// Each published part of a two-level output is restaged at the builder
/// share its level-2 worker had, the merge budget over W2, not the whole
/// budget: with W2 pinned to 2, `restage_share_bytes` is half the budget.
/// The budget is chosen so that half of it still clears the builder's
/// minimum, where a whole-budget restage would read twice as large.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1c_two_level_parts_restage_at_the_worker_share() {
    let g = two_level_geometry("restage-share", Some(2));
    assert!(g.budget_bytes / 2 > MIN_SHARE_BYTES);
    let seeded = seed_interleaved(&g).await;
    let out = run_output(&seeded, &g, &tokens(), 1).await.expect("run");
    assert_eq!(out.route, S1cRoute::TwoLevel, "{}", out.line());
    assert_eq!(out.builders, 2, "{}", out.line());
    assert_eq!(
        out.restage_share_bytes,
        g.budget_bytes / 2,
        "{}",
        out.line()
    );
    assert_eq!(out.mismatches, 0, "{}", out.line());
    assert!(
        out.line()
            .ends_with(&format!(" restage_share_bytes={}", g.budget_bytes / 2)),
        "{}",
        out.line()
    );
}

/// Each repeat's index-on CPU, the figure the CPU row is taken from, is its
/// compaction's process CPU plus encoding the `.cidx` object, which took a
/// non-zero time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1c_cpu_includes_the_index_encode() {
    let g = geometry("encode", STORED_TARGET, 160 << 20);
    let (o, _) = run(0, &g, &tokens(), 2).await;
    assert_eq!(o.result, S1cResult::Indexed, "{}", o.line());
    assert_eq!(o.cpu_on_s.len(), 2);
    assert_eq!(o.compaction_cpu_on_s.len(), 2);
    assert_eq!(o.encode_cpu_s.len(), 2);
    for r in 0..2 {
        let (on, compaction, encode) = (o.cpu_on_s[r], o.compaction_cpu_on_s[r], o.encode_cpu_s[r]);
        assert!(encode > 0.0, "{:?}", o.encode_cpu_s);
        assert_eq!(
            on.to_bits(),
            (compaction + encode).to_bits(),
            "{on} {compaction} {encode}"
        );
    }
    assert!(o.index_bytes > 0);
}

fn clustered() -> SortDescriptor {
    SortDescriptor {
        bucket_width: SortBucketWidth::OneHour,
        key_columns: vec![SortKeyColumn {
            name: "k".into(),
            ty: SortKeyType::Str,
        }],
    }
}

/// A served object written the way a tenant with settings compacts: `k`
/// with a POSTINGS entry and a KEY_IDX field, a sort descriptor on `k` at
/// generation 3, and a bloom over the text columns only.
fn configured(rows: std::ops::Range<u64>, seq: u64, sort: Option<SortDescriptor>) -> Vec<u8> {
    object_of(rows.map(|n| row(n, HOUR, 4)).collect(), seq, |w| {
        w.with_indexed_fields(vec!["k".into()])
            .with_key_index_fields(vec![("k".into(), KeyType::Str)])
            .with_sort_descriptor(sort, 3)
            .with_bloom_scope(BloomScope::Text)
    })
}

/// What compaction learns from its inputs is read from the served objects
/// and every seeded input is written with it: POSTINGS field, KEY_IDX field,
/// sort descriptor and generation, bloom scope, and the declared column on
/// each input's commit record. Written with the default settings, the inputs
/// would carry none of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1c_seeded_inputs_carry_the_served_settings() {
    let g = geometry("settings", STORED_TARGET, 160 << 20);
    let declared = vec![("status".to_string(), DeclaredStatType::I64)];
    let objects: Vec<(S1cSource, Bytes)> = [
        configured(0..2_000, 1, Some(clustered())),
        configured(2_000..4_000, 2, Some(clustered())),
    ]
    .into_iter()
    .enumerate()
    .map(|(n, b)| {
        (
            S1cSource {
                key: format!("configured-{n}"),
                declared: declared.clone(),
            },
            Bytes::from(b),
        )
    })
    .collect();
    let key = OutputKey {
        shard: 0,
        ingest_hour_bucket: HOUR,
    };
    let seeded = seed_output(tenant(), key, &g, &objects)
        .await
        .expect("seed");
    let s = &seeded.settings;
    assert_eq!(s.sort_descriptor, Some(clustered()));
    assert_eq!(s.clustering_generation, 3);
    assert_eq!(s.indexed_fields, vec!["k".to_string()]);
    assert_eq!(s.key_index_fields, vec![("k".to_string(), KeyType::Str)]);
    assert_eq!(s.bloom_scope, BloomScope::Text);
    assert_eq!(s.declared, declared);

    let (mut inputs, mut records) = (0, 0);
    for meta in list_all(&seeded.store, "").await.expect("list") {
        let got = seeded
            .store
            .get(&meta.key, GetRange::Full)
            .await
            .expect("get");
        if let Ok(ftr) = ravel_logseg::footer::open(&got.data) {
            inputs += 1;
            assert_eq!(ftr.sort_descriptor, Some(clustered()), "{}", meta.key);
            assert_eq!(ftr.clustering_generation, 3, "{}", meta.key);
            let fields = ravel_logseg::key_index::key_index_fields(&ftr, |r| {
                Ok::<_, ravel_logseg::LogSegError>(
                    got.data[r.start as usize..r.end as usize].to_vec(),
                )
            })
            .expect("key_idx");
            assert_eq!(fields, vec![("k".to_string(), KeyType::Str)]);
        } else if let Ok(rec) = ravel_commit::record::decode(&got.data) {
            records += 1;
            let covered = ravel_commit::declared_stats::read_commit_record(&rec);
            let names: Vec<&str> = covered.covered().iter().map(|c| c.name()).collect();
            assert_eq!(names, ["status"], "{}", meta.key);
        }
    }
    assert_eq!((inputs, records), (seeded.inputs, seeded.inputs));

    let out = run_output(&seeded, &g, &tokens(), 1).await.expect("run");
    assert_eq!(out.mismatches, 0, "{}", out.line());
    let line = out.settings_line();
    for field in [
        " indexed_fields=k ",
        " key_index_fields=k:Str ",
        " declared_columns=status:I64 ",
        " sort_descriptor=OneHour/k:Str ",
        " clustering_generation=3 ",
        " bloom_scope=text",
    ] {
        assert!(line.contains(field), "{field}: {line}");
    }
}

/// Served objects of one output that disagree on the sort descriptor cannot
/// be reproduced by one set of inputs: the seed refuses with the setting
/// named.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1c_refuses_a_setting_it_cannot_reproduce() {
    let g = geometry("refuse", STORED_TARGET, 160 << 20);
    let objects = sources(
        "mixed",
        vec![
            configured(0..2_000, 1, Some(clustered())),
            configured(2_000..4_000, 2, None),
        ],
    );
    let key = OutputKey {
        shard: 0,
        ingest_hour_bucket: HOUR,
    };
    let err = seed_output(tenant(), key, &g, &objects)
        .await
        .err()
        .expect("refused");
    match &err {
        S1cError::Setting {
            setting, object, ..
        } => {
            assert_eq!(*setting, "sort_descriptor");
            assert_eq!(object, "mixed-1");
        }
        other => panic!("{other:?}"),
    }
    assert!(err.to_string().contains("sort_descriptor"), "{err}");
}

/// --cell presets the registered rows: on the fixture tenant `--cell A`
/// gates `error` and `payment` against A's totals, so the cell cannot go,
/// and the stamp names the cell. Giving --cell with an expectation of its
/// own is refused before anything runs.
#[test]
fn s1c_cell_presets_the_rows_and_refuses_overrides() {
    let out_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("token_census_s1c_cell_{}.json", std::process::id()));
    let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
        .args(["--fixture", "--s1c", "--repeat", "1", "--cell", "A"])
        .args(["--level2-workers", "2", "--expect-route", "any"])
        .arg("--out")
        .arg(&out_path)
        .output()
        .expect("run token_census");
    let stdout = String::from_utf8(out.stdout).expect("utf-8 stdout");
    assert_eq!(
        out.status.code(),
        Some(0),
        "{stdout}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let lines: Vec<&str> = stdout.lines().collect();
    let count = |prefix: &str| lines.iter().filter(|l| l.starts_with(prefix)).count();
    for prefix in [
        "figure s1c_expect_rows.error ",
        "figure s1c_expect_rows.payment ",
        "figure s1c_error_outputs_indexed ",
        "ci_decide s1c.expect_rows.error STOP s1c_expect_rows.error=4 (GO = 93638388,",
        "ci_decide s1c.expect_rows.payment STOP ",
        "ci_decide s1c.outputs_indexed.error EXPERIMENTAL ",
        "ci_decide s1c.cell GO cell=A ",
        "ci_decide s1c.w2 GO level2_workers=2 w2_source=flag",
        "ci_decide s1c.route EXPERIMENTAL expect_route=any ",
        "s1c_decide STOP",
    ] {
        assert_eq!(count(prefix), 1, "{prefix}: {stdout}");
    }
    assert_eq!(count("s1c_warning"), 0, "{stdout}");
    let stamp = lines
        .iter()
        .find(|l| l.starts_with("s1c_stamp "))
        .expect("s1c_stamp");
    assert!(stamp.contains(" geometry=cli_parts "), "{stamp}");
    assert!(
        stamp.contains(" level2_workers=2 w2_source=flag "),
        "{stamp}"
    );
    assert!(stamp.ends_with(" cell=A"), "{stamp}");

    for extra in [
        &["--expect-rows", "error=4"][..],
        &["--expect-indexed", "error=1"][..],
        &["--server-parts"][..],
        &["--default-server-parts"][..],
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
            .args(["--fixture", "--s1c", "--cell", "A2"])
            .args(extra)
            .output()
            .expect("run token_census");
        assert_eq!(out.status.code(), Some(2), "{extra:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("cannot be used with"),
            "{extra:?}: {stderr}"
        );
    }
}

const GIB: u64 = 1 << 30;

/// The calibration host: a ravel-server started with default flags on an
/// n2d-standard-8 logged this host profile at startup (image at main
/// e47511ee2, 2026-12-17).
fn calibration_host() -> ServerHost {
    ServerHost {
        cores: 8,
        mem_total_bytes: Some(33_658_269_696),
        mem_available_bytes: Some(32_392_822_784),
        own_rss_bytes: Some(20_791_296),
        cgroup_limit_bytes: None,
        flags: vec!["cores", "mem_total", "mem_available", "rss", "cgroup_limit"],
    }
}

/// The figures that server logged, the oracle of the tests below.
const LOGGED_MEMORY_BUDGET: u64 = 30_266_130_432;
const LOGGED_MERGE_BUDGET: u64 = 8_791_293_952;
const LOGGED_WRITER_OFF_TARGET: u64 = 274_727_936;
/// 20 GiB, `merge_cursor_budget_bytes`: a route unit's grant at `k = 1`.
const ROUTE_CEILING: u64 = 21_474_836_480;
/// The writer-on target: the logged merge budget less 4 x 160 MiB is
/// 8,120,205,312, and `/ 8 / 4` is 253,756,416, under the 256 MiB floor.
const WRITER_ON_TARGET: u64 = 268_435_456;

/// The default-server derivation on the calibration host gives the figures
/// that server logged: a `derived-available` memory budget of
/// 30,266,130,432 and, with the index writer off, a part target of
/// 274,727,936 bound by the memory share of a merge budget of 8,791,293,952
/// over 4 merges. With the writer on, 4 x 160 MiB is deducted first and the
/// target is the 256 MiB floor. A host model that takes `MemTotal` less the
/// reserve and ignores `MemAvailable` derives 313,623,424 on this host, and
/// 335,544,320 on one of exactly 32 GiB.
#[test]
fn calibration_host_derives_the_logged_targets() {
    let d = derive_default_server_parts(calibration_host()).expect("derives");
    assert_eq!(d.memory_budget_bytes, LOGGED_MEMORY_BUDGET);
    assert_eq!(d.memory_budget_source, "derived-available");
    assert_eq!(d.unit_concurrency, 4);
    assert_eq!(d.merge_memory_budget_bytes, Some(LOGGED_MERGE_BUDGET));
    assert_eq!(d.writer_off_target_bytes, LOGGED_WRITER_OFF_TARGET);
    assert_eq!(d.writer_off_target_bound, "memory_share");
    assert_eq!(d.count_index_deduction_bytes, 4 * (160 << 20));
    assert_eq!(d.memory_target_bytes, WRITER_ON_TARGET);
    assert_eq!(d.memory_target_bound, "floor");
    assert_eq!(d.stored_target_bytes, WRITER_ON_TARGET);
    assert_eq!(
        (d.steady_plan.reason.label(), d.steady_plan.cores),
        ("share", 3)
    );
    assert_eq!(d.steady_plan.usable_cores, 8);
    assert!(d.scatter_route_available);

    let g = S1cGeometry::default_server(calibration_host(), std::env::temp_dir(), None)
        .expect("derives");
    assert_eq!(g.memory_target_bytes, WRITER_ON_TARGET);
    assert_eq!(g.stored_target_bytes, WRITER_ON_TARGET);
    assert_eq!(g.name(), "default_server_parts");

    let total_only = ServerHost {
        mem_available_bytes: None,
        own_rss_bytes: None,
        ..calibration_host()
    };
    let d = derive_default_server_parts(total_only.clone()).expect("derives");
    assert_eq!(d.writer_off_target_bytes, 313_623_424);
    let d = derive_default_server_parts(ServerHost {
        mem_total_bytes: Some(32 * GIB),
        ..total_only
    })
    .expect("derives");
    assert_eq!(d.writer_off_target_bytes, 335_544_320);
}

/// Seeded inputs whose commit records price the unit as `inputs` of `rows`
/// rows and `bytes` stored bytes each.
fn priced_as(mut seeded: SeededOutput, inputs: usize, rows: u64, bytes: u64) -> SeededOutput {
    seeded.input_records = vec![rows; inputs];
    seeded.input_object_sizes = vec![bytes; inputs];
    seeded
}

/// On the calibration host a steady-state unit of 117,000,000 rows fits the
/// admission limit at no grant of `k` of 2 or more, and its `k = 1` grant on
/// the CPU share, priced by the scatter route model at 807.3 s, fits: reason
/// `share`, not forced, a core share of 3 and a unit concurrency of 1, with
/// the whole 20 GiB cursor budget as its ceiling. A first-hour unit of 3,000 rows fits at `k = 3`: the logged
/// `share`, a core share of 1 and a unit concurrency of 3. `config()` runs
/// each output on its grant: the concurrency, the ceiling and a CPU plan
/// whose core share the merge divides into W1 and W2. The cell geometry
/// with no grant keeps the server's configured concurrency of 4 and a
/// quarter of the budget, which is what a run that ignored admission would
/// use.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_server_runs_each_output_on_its_admission_grant() {
    let g = S1cGeometry::default_server(calibration_host(), std::env::temp_dir(), None)
        .expect("derives");
    let tracker = MergeMemoryTracker::new();
    let (report, ledger) = (CountIndexReport::new(), RequestLedger::new());
    let ungranted = g.config(true, &report, &tracker, &ledger);
    assert_eq!(ungranted.unit_concurrency, 4);
    assert_eq!(
        ungranted.merge_resident_ceiling_bytes,
        Some(ROUTE_CEILING / 4)
    );
    assert!(ungranted.unit_pacing.is_none());

    let key = OutputKey {
        shard: 0,
        ingest_hour_bucket: HOUR,
    };
    let seeded = seed_output(tenant(), key, &g, &sources("granted", output_objects(0)))
        .await
        .expect("seed");
    let census_cores = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
    let route = priced_as(seeded, 117, 1_000_000, 60_000_000);
    if census_cores < 3 {
        let e = g
            .for_output(&route)
            .expect_err("fewer census cores than the grant");
        assert!(e.contains("W1 and W2 would derive on other cores"), "{e}");
        return;
    }
    let og = g.for_output(&route).expect("grant");
    let grant = og.grant.clone().expect("grant");
    assert_eq!(grant.reason, "share", "{grant:?}");
    assert_eq!(
        (grant.core_share, grant.unit_concurrency),
        (3, 1),
        "{grant:?}"
    );
    assert_eq!(
        (grant.plan_cores, grant.usable_cores, grant.ceiling_bytes),
        (3, 8, ROUTE_CEILING)
    );
    assert!(
        !grant.forced && grant.estimate_secs <= grant.limit_secs,
        "{grant:?}"
    );
    assert!((grant.estimate_secs - 807.3).abs() < 0.1, "{grant:?}");
    assert_eq!(grant.estimate_model, "route", "{grant:?}");
    let cfg = og.config(true, &report, &tracker, &ledger);
    assert_eq!(cfg.unit_concurrency, 1);
    assert_eq!(cfg.merge_resident_ceiling_bytes, Some(ROUTE_CEILING));
    assert_eq!(S1cGeometry::run_core_share(&cfg), 3);
    assert_eq!(cfg.level2_workers, None);
    assert!(!cfg.rlog_scatter_route);
    assert_eq!(cfg.rlog_memory_target_bytes(), WRITER_ON_TARGET);
    assert_eq!(cfg.rlog_stored_target_bytes(), WRITER_ON_TARGET);
    assert_eq!(og.w2_source(), "derived_from_server_grant");
    assert_eq!(og.w2_warning(), None);

    let first_hour = priced_as(route, 3, 1_000, 100_000);
    let og = g.for_output(&first_hour).expect("grant");
    let grant = og.grant.clone().expect("grant");
    assert_eq!(grant.reason, "share", "{grant:?}");
    assert_eq!(
        (grant.core_share, grant.unit_concurrency),
        (1, 3),
        "{grant:?}"
    );
    assert_eq!(grant.estimate_model, "two_level", "{grant:?}");
    let cfg = og.config(true, &report, &tracker, &ledger);
    assert_eq!(cfg.unit_concurrency, 3);
    assert_eq!(cfg.merge_resident_ceiling_bytes, Some(ROUTE_CEILING / 3));
    assert_eq!(S1cGeometry::run_core_share(&cfg), 1);
}

/// A two-level output whose stored target is its memory target: every
/// published part closed on the memory target or at its range's end, and
/// the part-closing row is GO. The merge's tracker counts more
/// memory-target closes than there are published parts, because level 1's
/// scratch runs close at their run target too, so a band on the tracker's
/// count would read STOP on these parts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_level_published_parts_close_on_the_memory_target() {
    let mut g = two_level_geometry("closing-two-level", None);
    g.stored_target_bytes = g.memory_target_bytes;
    let seeded = seed_interleaved(&g).await;
    let out = run_output(&seeded, &g, &tokens(), 1).await.expect("run");
    let _ = std::fs::remove_dir_all(&g.scratch_dir);
    assert_eq!(out.route, S1cRoute::TwoLevel, "{}", out.line());
    assert_eq!(out.probes_run, 0, "{}", out.line());
    assert_eq!(out.probe_closed_parts, 0, "{}", out.line());
    assert!(out.memory_closed_parts > 0, "{}", out.line());
    assert_eq!(
        out.memory_closed_parts + out.end_closed_parts,
        out.parts,
        "{}",
        out.line()
    );
    assert!(
        out.tracker_memory_target_flushes > out.parts,
        "{}",
        out.line()
    );
    let cell = S1cCell {
        geometry: g.clone(),
        live_bytes: 1,
        outputs: vec![out],
    };
    let (line, d) = part_closing_row(&cell.part_closings());
    assert_eq!(d, Decision::Go, "{line}");
}

/// A single-level output large enough for several ranges at a range quantum
/// of 1,000 records: each range's last part closes at its end, so it has
/// more than one end-closed part, and no part closed on a probe, so the
/// part-closing row is GO. The same output with a stored target under its
/// parts' size closes parts on probes, and the row is STOP.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn single_level_output_of_several_ranges_through_the_band() {
    let mut g = geometry("closing-ranges", 32 << 10, 160 << 20);
    g.memory_target_bytes = 32 << 10;
    g.overrides.rlog_range_records = Some(1_000);
    let (out, _) = run(0, &g, &tokens(), 1).await;
    assert_eq!(out.route, S1cRoute::Single, "{}", out.line());
    assert!(out.ranges > 1, "{}", out.line());
    assert!(out.end_closed_parts > 1, "{}", out.line());
    assert!(out.memory_closed_parts > 0, "{}", out.line());
    assert_eq!(out.probe_closed_parts, 0, "{}", out.line());
    assert_eq!(
        out.tracker_memory_target_flushes,
        out.memory_closed_parts,
        "{}",
        out.line()
    );
    let (line, d) = part_closing_row(&[S1cCell {
        geometry: g.clone(),
        live_bytes: 1,
        outputs: vec![out],
    }
    .part_closings()
    .remove(0)]);
    assert_eq!(d, Decision::Go, "{line}");

    let mut probe = geometry("closing-probe", STORED_TARGET, 160 << 20);
    probe.overrides.rlog_range_records = Some(1_000);
    let (out, _) = run(0, &probe, &tokens(), 1).await;
    assert!(out.probe_closed_parts > 0, "{}", out.line());
    let cell = S1cCell {
        geometry: probe,
        live_bytes: 1,
        outputs: vec![out],
    };
    let (line, d) = part_closing_row(&cell.part_closings());
    assert_eq!(d, Decision::Stop, "{line}");
}

/// Rows of the padded fixture, each carrying a 1 MiB byte attribute, so an
/// output's decoded rows pass the server's smallest derived memory target
/// (its 256 MiB floor) twice.
const PADDED_ROWS: u64 = 600;
const PAD_BYTES: usize = 1 << 20;

fn padded_objects() -> Vec<(S1cSource, Bytes)> {
    let row = |n: u64| {
        let mut r = row(n, HOUR, 4);
        r.attrs
            .push(("pad".to_string(), AttrValue::Bytes(vec![0; PAD_BYTES])));
        r
    };
    sources(
        "padded",
        (0..3u64)
            .map(|k| {
                let rows = (k * PADDED_ROWS / 3..(k + 1) * PADDED_ROWS / 3).map(row);
                object_of(rows.collect(), k + 1, |w| {
                    w.with_bloom_scope(BloomScope::Text)
                })
            })
            .collect(),
    )
}

async fn padded_run(g: &S1cGeometry) -> S1cCell {
    let key = OutputKey {
        shard: 0,
        ingest_hour_bucket: HOUR,
    };
    let objects = padded_objects();
    let live = objects.iter().map(|(_, b)| b.len() as u64).sum();
    let seeded = seed_output(tenant(), key, g, &objects).await.expect("seed");
    drop(objects);
    let out = run_output(&seeded, g, &tokens(), 1)
        .await
        .expect("run output");
    S1cCell {
        geometry: g.clone(),
        live_bytes: live,
        outputs: vec![out],
    }
}

fn padded_geometry(mut g: S1cGeometry) -> S1cGeometry {
    g.seed_input_rows = 200;
    g.seed_spill_rows = 64;
    g
}

/// A census run at `--default-server-parts` on the calibration host, where
/// the writer-on memory target is the 256 MiB floor: the padded output's
/// parts close on the memory target, every one but the last, and no
/// stored-target probe runs, so the part-closing row is GO. The output runs
/// on the grant of a 600-row unit, `k = 3` on the share, and the stamp
/// carries both server targets and that grant. The same output at
/// `--server-parts` closes parts on probes, and the row is STOP there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_server_parts_close_on_the_memory_target() {
    let dir = |name: &str| {
        std::env::temp_dir().join(format!("ravel-s1c-test-{}-{name}", std::process::id()))
    };
    let g = padded_geometry(
        S1cGeometry::default_server(calibration_host(), dir("default-server"), None)
            .expect("derives"),
    );
    assert_eq!(g.memory_target_bytes, WRITER_ON_TARGET);
    let cell = padded_run(&g).await;
    let o = &cell.outputs[0];
    assert_eq!(o.rows, PADDED_ROWS, "{}", o.line());
    assert_eq!(o.mismatches, 0, "{}", o.line());
    assert!(o.parts >= 3, "{}", o.line());
    assert_eq!(o.probes_run, 0, "{}", o.line());
    assert_eq!(o.probe_closed_parts, 0, "{}", o.line());
    assert_eq!(o.memory_closed_parts, o.parts - 1, "{}", o.line());
    assert_eq!(o.end_closed_parts, 1, "{}", o.line());
    let closings = cell.part_closings();
    let (line, d) = part_closing_row(&closings);
    assert_eq!(d, Decision::Go, "{line}");
    assert!(
        line.starts_with(&format!(
            "ci_decide s1c.part_closing GO probe_closed_parts=0 memory_closed_parts={} \
             end_closed_parts=1 parts={} outputs=1 probes_run=0 ",
            o.parts - 1,
            o.parts
        )),
        "{line}"
    );
    let stamp = cell.stamp_line(1, ExpectRoute::Any);
    for field in [
        " geometry=default_server_parts ".to_string(),
        format!(" memory_target_bytes={WRITER_ON_TARGET} "),
        format!(" stored_target_bytes={WRITER_ON_TARGET} "),
        " scatter_route=off_divergent_from_server ".to_string(),
        " unit_concurrency=3 ".to_string(),
        " w2_source=derived_from_server_grant ".to_string(),
        format!(" server_memory_target_writer_off_bytes={LOGGED_WRITER_OFF_TARGET} "),
        format!(" server_memory_target_writer_on_bytes={WRITER_ON_TARGET} "),
        " grant_reason=share grant_plan_cores=3 grant_usable_cores=8 \
         grant_unit_concurrency=3 "
            .to_string(),
        " probe_closed_parts=0 ".to_string(),
    ] {
        assert!(stamp.contains(&field), "{field}: {stamp}");
    }
    let _ = std::fs::remove_dir_all(dir("default-server"));
}

/// The calibration host as `--server-host-*` flags.
fn calibration_flags() -> Vec<String> {
    host_flags(8)
}

/// [`calibration_flags`] with `cores` for its core count.
fn host_flags(cores: usize) -> Vec<String> {
    [
        "--server-host-cores",
        &cores.to_string(),
        "--server-host-mem-total-bytes",
        "33658269696",
        "--server-host-mem-available-bytes",
        "32392822784",
        "--server-host-rss-bytes",
        "20791296",
        "--server-host-cgroup-limit-bytes",
        "none",
    ]
    .map(String::from)
    .to_vec()
}

/// On a census host with fewer than 3 cores, the calibration grant plans
/// more cores than the host has, and a default-server run is refused before
/// any output runs. Asserts that refusal and returns true, so the caller
/// stops; returns false on a host with 3 or more cores.
fn census_cores_below_grant(out: &std::process::Output) -> bool {
    let census_cores = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
    if census_cores >= 3 {
        return false;
    }
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_ne!(
        out.status.code(),
        Some(0),
        "a {census_cores}-core host ran the grant"
    );
    assert!(
        stderr.contains("W1 and W2 would derive on other cores"),
        "{stderr}"
    );
    true
}

/// The binary at `--default-server-parts` with the calibration host's
/// flags: the stamp names the geometry, the host it was given, the server's
/// budget and both memory targets, the divergent scatter route and each
/// output's grant; the band and the part-closing row are printed once, GO
/// on the fixture tenant, whose outputs are one part each. The flag
/// conflicts with `--server-parts` and with a cell, and a host flag without
/// the geometry is refused.
#[test]
fn default_server_parts_flag_stamps_the_server_derivation() {
    let out_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("token_census_s1c_ds_{}.json", std::process::id()));
    let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
        .args([
            "--fixture",
            "--s1c",
            "--repeat",
            "1",
            "--default-server-parts",
        ])
        .args(calibration_flags())
        .arg("--out")
        .arg(&out_path)
        .output()
        .expect("run token_census");
    if census_cores_below_grant(&out) {
        return;
    }
    let stdout = String::from_utf8(out.stdout).expect("utf-8 stdout");
    assert_eq!(
        out.status.code(),
        Some(0),
        "{stdout}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let lines: Vec<&str> = stdout.lines().collect();
    let count = |prefix: &str| lines.iter().filter(|l| l.starts_with(prefix)).count();
    let target = WRITER_ON_TARGET;
    let stamp = lines
        .iter()
        .find(|l| l.starts_with("s1c_stamp "))
        .expect("s1c_stamp");
    assert_eq!(
        count("s1c_stamp geometry=default_server_parts "),
        1,
        "{stdout}"
    );
    for field in [
        format!(" memory_target_bytes={target} memory_target_source=derived "),
        format!(" stored_target_bytes={target} scatter_route=off_divergent_from_server "),
        " unit_concurrency=3 level2_workers=derived w2_source=derived_from_server_grant "
            .to_string(),
        " server_host_cores=8 server_host_mem_total_bytes=33658269696 \
         server_host_mem_available_bytes=32392822784 server_host_rss_bytes=20791296 \
         server_host_cgroup_limit_bytes=none \
         server_host_flags=cores,mem_total,mem_available,rss,cgroup_limit "
            .to_string(),
        format!(
            " server_memory_budget_bytes={LOGGED_MEMORY_BUDGET} \
             server_memory_budget_source=derived-available server_unit_concurrency=4 \
             server_merge_memory_budget_bytes={LOGGED_MERGE_BUDGET} \
             server_memory_target_writer_off_bytes={LOGGED_WRITER_OFF_TARGET} \
             server_memory_target_writer_off_bound=memory_share \
             server_count_index_deduction_bytes=671088640 \
             server_memory_target_writer_on_bytes={target} \
             server_memory_target_writer_on_bound=floor "
        ),
        " server_plan_reason=share server_plan_cores=3 server_usable_cores=8 ".to_string(),
        format!(
            " grant_reason=share grant_plan_cores=3 grant_usable_cores=8 \
             grant_unit_concurrency=3 grant_ceiling_bytes={} grant_core_share=1 \
             grant_forced=false",
            ROUTE_CEILING / 3
        ),
    ] {
        assert!(stamp.contains(&field), "{field}: {stamp}");
    }
    assert_eq!(count("s1c_warning"), 0, "{stdout}");
    assert_eq!(
        count("ci_decide s1c.w2 GO w2_source=derived_from_server_grant "),
        1,
        "{stdout}"
    );
    assert_eq!(count("s1c_band part_closing GO "), 1, "{stdout}");
    assert_eq!(
        count(
            "ci_decide s1c.part_closing GO probe_closed_parts=0 memory_closed_parts=0 \
             end_closed_parts=3 parts=3 outputs=3 probes_run=0 "
        ),
        1,
        "{stdout}"
    );
    assert_eq!(
        lines
            .iter()
            .filter(|l| l.starts_with("s1c_output ")
                && l.contains(" grant_reason=share grant_plan_cores=3 "))
            .count(),
        3,
        "{stdout}"
    );
    assert_eq!(count("s1c_output "), 3, "{stdout}");
    assert_eq!(
        lines
            .iter()
            .filter(|l| l.starts_with("s1c_output ")
                && l.split_whitespace()
                    .any(|f| f == "grant_estimate_model=two_level"))
            .count(),
        3,
        "{stdout}"
    );
    assert_eq!(
        count("s1c_band s1c_abandoned_outputs GO 0 STOP any with --server-parts or"),
        1,
        "{stdout}"
    );

    // No part-closing row on the other geometries.
    let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
        .args(["--fixture", "--s1c", "--repeat", "1", "--server-parts"])
        .arg("--out")
        .arg(&out_path)
        .output()
        .expect("run token_census");
    let stdout = String::from_utf8(out.stdout).expect("utf-8 stdout");
    assert_eq!(out.status.code(), Some(0), "{stdout}");
    assert!(!stdout.contains("part_closing GO"), "{stdout}");
    assert!(!stdout.contains("s1c.part_closing"), "{stdout}");

    for (args, want) in [
        (
            &["--default-server-parts", "--server-parts"][..],
            "cannot be used with",
        ),
        (
            &["--cell", "A3", "--default-server-parts"][..],
            "cannot be used with",
        ),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
            .args(["--fixture", "--s1c"])
            .args(args)
            .output()
            .expect("run token_census");
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains(want), "{args:?}: {stderr}");
    }
    let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
        .args(["--fixture", "--s1c", "--repeat", "1"])
        .args(["--server-host-cores", "8"])
        .arg("--out")
        .arg(&out_path)
        .output()
        .expect("run token_census");
    assert_ne!(out.status.code(), Some(0));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("--server-host-cores applies only to --default-server-parts"),
        "{stderr}"
    );
}

/// `--cell A3` runs A2's expectations at the default-server geometry: the
/// stamp names it and the cell, and the part-closing row is gated.
#[test]
fn cell_a3_runs_at_the_default_server_geometry() {
    let out_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("token_census_s1c_a3_{}.json", std::process::id()));
    let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
        .args(["--fixture", "--s1c", "--repeat", "1", "--cell", "A3"])
        .args(calibration_flags())
        .arg("--out")
        .arg(&out_path)
        .output()
        .expect("run token_census");
    if census_cores_below_grant(&out) {
        return;
    }
    let stdout = String::from_utf8(out.stdout).expect("utf-8 stdout");
    assert_eq!(
        out.status.code(),
        Some(0),
        "{stdout}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let lines: Vec<&str> = stdout.lines().collect();
    let count = |prefix: &str| lines.iter().filter(|l| l.starts_with(prefix)).count();
    let stamp = lines
        .iter()
        .find(|l| l.starts_with("s1c_stamp "))
        .expect("s1c_stamp");
    assert!(stamp.contains(" geometry=default_server_parts "), "{stamp}");
    assert!(stamp.ends_with(" cell=A3"), "{stamp}");
    for prefix in [
        "ci_decide s1c.expect_rows.error STOP s1c_expect_rows.error=4 (GO = 93638388,",
        "ci_decide s1c.abandoned GO s1c_abandoned_outputs=0 (GO 0, STOP any (server parts))",
        "ci_decide s1c.part_closing GO ",
        "ci_decide s1c.cell GO cell=A3 ",
    ] {
        assert_eq!(count(prefix), 1, "{prefix}: {stdout}");
    }
}

/// Range workers of the scatter fixture: the calibration grant's core share
/// of a full-hour unit.
const SCATTER_WORKERS: u64 = 3;
/// The scatter fixture's builder budget, one byte past a multiple of 3, so a
/// worker's share is rounded down.
const SCATTER_BUDGET: u64 = (6 << 20) + 1;

/// Row `n` of the scatter fixture: `error` in every third row and `payment`
/// in every seventh, in a body of few distinct tokens, beside a string
/// attribute no other row holds, which gives the objects their bytes.
fn scatter_row(n: u64) -> LogRecord {
    let mut r = row(n, HOUR, STREAMS);
    let mut b = format!("request code{}", n % 5);
    if n.is_multiple_of(3) {
        b.push_str(" error");
    }
    if n.is_multiple_of(7) {
        b.push_str(" payment");
    }
    r.body = b;
    let noise: String = (0..12)
        .map(|k| format!("{:016x}", mix(n * 12 + k)))
        .collect();
    r.attrs.push(("noise".to_string(), AttrValue::Str(noise)));
    r
}

/// The ingest-shaped output of [`interleaved_parts`] over [`scatter_row`].
fn scatter_parts() -> Vec<(S1cSource, Bytes)> {
    let (low, high): (Vec<u64>, Vec<u64>) =
        (0..INTERLEAVED_ROWS).partition(|n| n % STREAMS < STREAMS / 2);
    sources(
        "scatter",
        vec![
            object_of(low.into_iter().map(scatter_row).collect(), 1, |w| w),
            object_of(high.into_iter().map(scatter_row).collect(), 2, |w| w),
        ],
    )
}

/// Cell S1's geometry on the calibration host, with the part targets, the
/// builder budget and the compactor settings lowered so that a 32,000-row
/// output fails the geometry check as a full-hour unit does.
fn scatter_geometry(name: &str) -> S1cGeometry {
    scatter_geometry_on(8, name)
}

/// [`scatter_geometry`] with `cores` for the calibration host's core count.
fn scatter_geometry_on(cores: usize, name: &str) -> S1cGeometry {
    let dir = std::env::temp_dir().join(format!("ravel-s1c-test-{}-{name}", std::process::id()));
    let host = ServerHost {
        cores,
        ..calibration_host()
    };
    let mut g = S1cGeometry::default_server(host, dir, None)
        .expect("derives")
        .with_scatter_route()
        .expect("the default-server geometry has the route");
    g.budget_bytes = SCATTER_BUDGET;
    g.memory_target_bytes = 512 << 10;
    g.stored_target_bytes = g.memory_target_bytes;
    g.seed_input_rows = 1_000;
    g.overrides = two_level_geometry(name, None).overrides;
    g
}

/// The scatter fixture's output seeded, priced as a full-hour unit so that
/// its grant is a lone unit's: `k = 1` on a core share of 3. Also its live
/// bytes.
async fn seed_scatter(g: &S1cGeometry) -> (SeededOutput, u64) {
    let key = OutputKey {
        shard: 0,
        ingest_hour_bucket: HOUR,
    };
    let objects = scatter_parts();
    let live = objects.iter().map(|(_, b)| b.len() as u64).sum();
    let seeded = seed_output(tenant(), key, g, &objects).await.expect("seed");
    (priced_as(seeded, 117, 1_000_000, 60_000_000), live)
}

/// One pair of compactions of the scatter fixture under `g`, as a cell whose
/// CPU pairs are pinned equal, so the decision does not depend on this box.
async fn scatter_cell(g: &S1cGeometry) -> S1cCell {
    let (seeded, live_bytes) = seed_scatter(g).await;
    let mut out = run_output(&seeded, g, &tokens(), 1).await.expect("run");
    let _ = std::fs::remove_dir_all(&g.scratch_dir);
    out.cpu_on_s = vec![1.0];
    out.cpu_off_s = vec![1.0];
    S1cCell {
        geometry: g.clone(),
        live_bytes,
        outputs: vec![out],
    }
}

/// The registered totals of `rows` rows of either fixture's `error` and
/// `payment`.
fn totals(rows: u64) -> Vec<ExpectRows> {
    vec![
        ExpectRows {
            token: "error".into(),
            rows: rows_holding(0..rows, 3),
        },
        ExpectRows {
            token: "payment".into(),
            rows: rows_holding(0..rows, 7),
        },
    ]
}

/// `cell` decided as `--cell S1 --repeat 5` would, with `expects` its
/// `--expect-rows`: every gate read from the cell itself.
fn decide_s1(cell: &S1cCell, expects: &[ExpectRows]) -> (Vec<String>, Option<Decision>) {
    let toks = tokens();
    let figs = s1c_figures(cell, &toks, expects);
    assert!(s1c_complete(&figs, &toks, expects, true), "{figs:?}");
    s1c_decide(
        &figs,
        &S1cGates {
            expect_rows: expects,
            expect_indexed: &[],
            budget_bytes: cell.geometry.budget_bytes,
            parts: S1cPartsKind::DefaultServer,
            part_closings: cell.part_closings(),
            repeat: 5,
            cell: Some(S1cCellName::S1),
            expect_route: ExpectRoute::Any,
            route_mismatches: cell.route_mismatches(ExpectRoute::Any),
            level2_workers: None,
            range_workers: cell.geometry.range_worker_pin().expect("the pin"),
            order_offenders: cell.order_offenders(),
            not_built: cell.not_built(),
            scatter_route: cell.geometry.scatter_route,
            mixed_route_pairs: cell.mixed_route_pairs(),
            mixed_worker_pairs: cell.mixed_worker_pairs(),
        },
    )
}

/// The cores of the host the test runs on.
fn host_cores() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZero::get)
}

/// The simulated server cores an unloaded run is tested at: 8, or 4 on a host
/// with fewer than 8, since a run is refused on a host with fewer cores than
/// its plan. `None`, and the test skips, under 4.
fn unloaded_cores() -> Option<usize> {
    match host_cores() {
        8.. => Some(8),
        4.. => Some(4),
        n => {
            eprintln!("skipped: an unloaded run needs 4 cores, this host has {n}");
            None
        }
    }
}

/// Three range workers need a grant of three cores, which a server takes
/// from the host.
fn too_few_cores() -> bool {
    let cores = host_cores();
    if cores < 3 {
        eprintln!("skipped: the scatter geometry needs 3 cores, this host has {cores}");
    }
    cores < 3
}

/// The `field=` value of a stamp or output line.
fn field<'a>(line: &'a str, name: &str) -> &'a str {
    line.split_whitespace()
        .find_map(|f| f.strip_prefix(name)?.strip_prefix('='))
        .unwrap_or_else(|| panic!("no {name}: {line}"))
}

/// Cell S1 on a unit the geometry sends to the scatter route: the route
/// builds it on the grant's three range workers, each with a third of one
/// builder budget, the merged index equals the unbounded census of the
/// published parts, and the cell reads GO. Without the operator's
/// `--expect-rows` the same run is between.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scatter_output_is_exact_and_the_s1_cell_goes() {
    if too_few_cores() {
        return;
    }
    let g = scatter_geometry("scatter");
    let cell = scatter_cell(&g).await;
    let o = &cell.outputs[0];
    let line = o.line();
    assert_eq!(o.route, S1cRoute::Scatter, "{line}");
    assert_eq!(field(&line, "route"), "scatter");
    assert_eq!(field(&line, "scatter_refused"), "none");
    let (report, tracker, ledger) = (
        CountIndexReport::new(),
        MergeMemoryTracker::new(),
        RequestLedger::new(),
    );
    let on = g.config(true, &report, &tracker, &ledger);
    assert!(on.rlog_scatter_route && on.count_index_build && on.count_index_scatter_build);
    let off = g.config(false, &report, &tracker, &ledger);
    assert!(off.rlog_scatter_route && !off.count_index_build && !off.count_index_scatter_build);
    assert_eq!(field(&line, "off_route_runs"), "0");
    assert_eq!(field(&line, "index_on_encode_tasks"), "3", "{line}");
    assert_eq!(field(&line, "index_off_encode_tasks"), "3", "{line}");
    assert_eq!(field(&line, "abandoned_runs"), "0");
    assert_eq!(field(&line, "not_built_runs"), "0");
    assert_eq!((o.level1_groups, o.rows), (0, INTERLEAVED_ROWS), "{line}");

    // The shares are one budget split over the workers, not one each.
    assert_eq!(field(&line, "range_workers"), SCATTER_WORKERS.to_string());
    let shares: Vec<u64> = field(&line, "worker_budget_share_derived")
        .split(',')
        .map(|s| s.parse().expect("a share"))
        .collect();
    assert_eq!(shares, vec![SCATTER_BUDGET / SCATTER_WORKERS; 3], "{line}");
    assert_eq!(shares.iter().sum::<u64>(), SCATTER_BUDGET - 1, "{line}");
    assert_eq!(o.share_bytes, SCATTER_BUDGET - 1, "{line}");
    assert_eq!(o.restage_share_bytes, SCATTER_BUDGET / SCATTER_WORKERS);

    assert_eq!(o.result, S1cResult::Indexed, "{line}");
    assert_eq!(o.mismatches, 0, "{line}");
    let index = o.index.as_ref().expect("indexed");
    assert_eq!(index.total_blocks, o.blocks);
    assert!(o.blocks > 16 && !index.terms.is_empty(), "{line}");
    assert_eq!(
        exactness_mismatches(index, &o.census_passing, o.blocks).unwrap(),
        0
    );
    assert!(o.index_bytes > 0, "{line}");

    let stamp = cell.stamp_line(5, ExpectRoute::Any);
    for (name, want) in [
        ("geometry", "default_server_parts"),
        ("scatter_route", "on"),
        ("count_index_scatter_build", "on"),
        ("single_outputs", "0"),
        ("two_level_outputs", "0"),
        ("scatter_outputs", "1"),
        ("builders_per_output", "3"),
        ("grant_unit_concurrency", "1"),
        ("grant_core_share", "3"),
        ("scatter_lifetime_check", "not_run"),
        ("index_off_range_workers_source", "index_on_run"),
    ] {
        assert_eq!(field(&stamp, name), want, "{name}: {stamp}");
    }

    let expects = totals(INTERLEAVED_ROWS);
    let figs = s1c_figures(&cell, &tokens(), &expects);
    for (name, want) in [
        ("s1c_scatter_outputs", 1),
        ("s1c_single_outputs", 0),
        ("s1c_two_level_outputs", 0),
        ("s1c_scatter_rows", INTERLEAVED_ROWS),
        ("s1c_two_level_rows", 0),
        ("s1c_single_rows", 0),
    ] {
        assert_eq!(value(&figs, name), want as f64, "{name}");
    }
    let (lines, decision) = decide_s1(&cell, &expects);
    assert_eq!(decision, Some(Decision::Go), "{line}\n{lines:#?}");
    for want in [
        "ci_decide s1c.scatter_outputs GO s1c_scatter_outputs=1 (GO >= 1, 0 is between: no \
         output took the scatter route, no STOP)",
        "ci_decide s1c.cell GO cell=S1 (the operator's registered --expect-rows totals applied)",
        "s1c_decide GO",
    ] {
        assert!(lines.contains(&want.to_string()), "{want}: {lines:#?}");
    }
    assert!(!lines.iter().any(|l| l.starts_with("ci_decide s1c.route")));

    let (lines, decision) = decide_s1(&cell, &[]);
    assert_eq!(decision, Some(Decision::Experimental), "{lines:#?}");
    assert!(
        lines.contains(
            &"ci_decide s1c.cell EXPERIMENTAL cell=S1 (no --expect-rows: the operator's \
              registered totals were not given)"
                .to_string()
        ),
        "{lines:#?}"
    );
}

/// One count changed in a scatter output's merged index is a mismatch
/// against the census of its published parts, and cell S1 is STOP on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scatter_output_mismatch_stops_the_s1_cell() {
    if too_few_cores() {
        return;
    }
    let mut cell = scatter_cell(&scatter_geometry("scatter-mismatch")).await;
    let expects = totals(INTERLEAVED_ROWS);
    assert_eq!(decide_s1(&cell, &expects).1, Some(Decision::Go));
    let o = &mut cell.outputs[0];
    assert_eq!(o.route, S1cRoute::Scatter, "{}", o.line());
    let t = &mut o.index.as_mut().expect("indexed").terms[0];
    let mut pairs: Vec<(u64, u64)> = t.counts.iter().map(|p| p.unwrap()).collect();
    pairs[0].1 += 1;
    t.rows_total += 1;
    t.counts = CountStream::from_counts(pairs).unwrap();
    o.recheck().unwrap();
    let (lines, decision) = decide_s1(&cell, &expects);
    assert_eq!(decision, Some(Decision::Stop), "{lines:#?}");
    assert!(
        lines.contains(
            &"ci_decide s1c.exactness STOP s1c_exactness_mismatches=1 (GO 0, STOP any)".to_string()
        ),
        "{lines:#?}"
    );
}

/// Cell S1 over an output the geometry keeps single-level: the route is on
/// and nothing took it, so the scatter row and the two rows read off scatter
/// outputs, and with them the cell, are between although every other row is
/// GO.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_s1_cell_with_no_scatter_output_is_between() {
    if too_few_cores() {
        return;
    }
    let mut g = scatter_geometry("no-scatter");
    g.memory_target_bytes = 32 << 10;
    g.stored_target_bytes = g.memory_target_bytes;
    // Room for the small tenant's 32,000 distinct tokens.
    g.budget_bytes = 160 << 20;
    g.overrides = S1cOverrides::default();
    let (mut out, live_bytes) = run(0, &g, &tokens(), 1).await;
    out.cpu_on_s = vec![1.0];
    out.cpu_off_s = vec![1.0];
    let line = out.line();
    assert_eq!(field(&line, "route"), "single");
    assert_eq!(field(&line, "range_workers"), "none");
    assert_eq!(field(&line, "worker_budget_share_derived"), "none");
    let cell = S1cCell {
        geometry: g,
        live_bytes,
        outputs: vec![out],
    };
    let stamp = cell.stamp_line(5, ExpectRoute::Any);
    assert_eq!(field(&stamp, "scatter_route"), "on");
    assert_eq!(field(&stamp, "scatter_outputs"), "0");
    let (lines, decision) = decide_s1(&cell, &totals(ROWS_PER_OUTPUT));
    assert_eq!(decision, Some(Decision::Experimental), "{line}\n{lines:#?}");
    assert_eq!(
        not_go(&lines),
        [
            "ci_decide s1c.ci_share EXPERIMENTAL s1c_scatter_ci_share=none (no output to take it \
             over; GO <= 0.02, STOP > 0.04)",
            "ci_decide s1c.cpu EXPERIMENTAL s1c_scatter_build_cpu_us_per_row=none (no output to \
             take it over; GO <= 2.5, STOP > 4)",
            "ci_decide s1c.scatter_outputs EXPERIMENTAL s1c_scatter_outputs=0 (GO >= 1, 0 is \
             between: no output took the scatter route, no STOP)"
        ],
        "{lines:#?}"
    );
}

/// A builder budget that leaves no room for a range worker refuses the route
/// on the index-on run only: that run is two-level, its index-off pair is
/// not, the line says so, and the CPU row is reported, not decided.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pair_on_two_routes_does_not_decide_the_cpu_row() {
    if too_few_cores() {
        return;
    }
    let mut g = scatter_geometry("scatter-refused");
    g.budget_bytes = g.overrides.merge_resident_ceiling_bytes.expect("set");
    let cell = scatter_cell(&g).await;
    let line = cell.outputs[0].line();
    assert_eq!(field(&line, "route"), "two-level");
    assert_eq!(field(&line, "scatter_refused"), "worker_memory");
    assert_eq!(field(&line, "off_route_runs"), "1");
    assert_eq!(cell.mixed_route_pairs(), [format!("0/{HOUR}=1")]);
    let (lines, decision) = decide_s1(&cell, &totals(INTERLEAVED_ROWS));
    assert_eq!(decision, Some(Decision::Experimental), "{line}\n{lines:#?}");
    let cpu = format!(
        "ci_decide s1c.cpu EXPERIMENTAL s1c_scatter_build_cpu_us_per_row=none (no output to take \
         it over; reported, not decided: runs off their output's route in 0/{HOUR}=1; "
    );
    assert!(lines.iter().any(|l| l.starts_with(&cpu)), "{lines:#?}");
    let figs = s1c_figures(&cell, &tokens(), &[]);
    assert_eq!(value(&figs, "s1c_two_level_cpu_outputs"), 0.0);
    assert_eq!(value(&figs, "s1c_cpu_excluded_outputs"), 1.0);
}

/// A mixed S1 cell: `scatter` as it ran, beside two single-level outputs of
/// the same rows and live bytes in later hours. Every output's build CPU is
/// 1 µs per row and its index 1 % of its live bytes. Also the cell's totals.
fn mixed_cell(g: &S1cGeometry, mut scatter: S1cOutput) -> (S1cCell, Vec<ExpectRows>) {
    assert_eq!(scatter.route, S1cRoute::Scatter, "{}", scatter.line());
    scatter.index_bytes = scatter.live_bytes / 100;
    set_cpu_us_per_row(&mut scatter, 1.0);
    let mut outputs = vec![scatter.clone()];
    for i in 1..3 {
        let mut o = scatter.clone();
        o.output.ingest_hour_bucket += i;
        o.route = S1cRoute::Single;
        o.scatter = None;
        o.range_workers_on = vec![0];
        o.range_workers_off = vec![0];
        o.range_workers_off_pin = None;
        outputs.push(o);
    }
    let mut expects = totals(INTERLEAVED_ROWS);
    for e in &mut expects {
        e.rows *= 3;
    }
    let cell = S1cCell {
        geometry: g.clone(),
        live_bytes: outputs.iter().map(|o| o.live_bytes).sum(),
        outputs,
    };
    (cell, expects)
}

/// One repeat whose index-on run took `us` µs per row more than its
/// index-off run.
fn set_cpu_us_per_row(o: &mut S1cOutput, us: f64) {
    o.cpu_off_s = vec![1.0];
    o.cpu_on_s = vec![1.0 + us * o.rows as f64 / 1e6];
}

/// The `ci_decide` lines that are not GO.
fn not_go(lines: &[String]) -> Vec<&str> {
    lines
        .iter()
        .map(String::as_str)
        .filter(|l| l.starts_with("ci_decide ") && l.split_whitespace().nth(2) != Some("GO"))
        .collect()
}

/// In a cell of one scatter and two single-level outputs, the cpu and
/// ci_share rows read the scatter output alone: past STOP there and inside GO
/// over the pool, each row, and with it the cell, is STOP; past STOP on the
/// single-level outputs and inside GO on the scatter one, the cell is GO.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mixed_s1_cell_decides_on_its_scatter_outputs() {
    if too_few_cores() {
        return;
    }
    let g = scatter_geometry("mixed");
    let scatter = scatter_cell(&g).await.outputs.remove(0);
    let (base, expects) = mixed_cell(&g, scatter);
    let (lines, decision) = decide_s1(&base, &expects);
    assert_eq!(decision, Some(Decision::Go), "{lines:#?}");
    let near = |figs: &[Figure], name: &str, want: f64| {
        let got = value(figs, name);
        assert!((got - want).abs() < 1e-3, "{name}: {got}, want {want}");
    };

    // CPU: 5 µs per row on the scatter output, 0.5 on the others: 2 pooled.
    let mut cell = base.clone();
    set_cpu_us_per_row(&mut cell.outputs[0], 5.0);
    set_cpu_us_per_row(&mut cell.outputs[1], 0.5);
    set_cpu_us_per_row(&mut cell.outputs[2], 0.5);
    let figs = s1c_figures(&cell, &tokens(), &expects);
    near(&figs, "s1c_build_cpu_us_per_row", 2.0);
    near(&figs, "s1c_scatter_build_cpu_us_per_row", 5.0);
    near(&figs, "s1c_single_build_cpu_us_per_row", 0.5);
    assert_eq!(value(&figs, "s1c_scatter_cpu_outputs"), 1.0);
    assert_eq!(value(&figs, "s1c_single_cpu_outputs"), 2.0);
    let (lines, decision) = decide_s1(&cell, &expects);
    assert_eq!(decision, Some(Decision::Stop), "{lines:#?}");
    let bad = not_go(&lines);
    assert_eq!(bad.len(), 1, "{lines:#?}");
    assert!(
        bad[0].starts_with("ci_decide s1c.cpu STOP s1c_scatter_build_cpu_us_per_row="),
        "{lines:#?}"
    );

    // Index share: 5 % on the scatter output, 0.2 % on the others: 1.8 %
    // pooled.
    let mut cell = base.clone();
    let live = cell.outputs[0].live_bytes;
    cell.outputs[0].index_bytes = live / 20;
    cell.outputs[1].index_bytes = live / 500;
    cell.outputs[2].index_bytes = live / 500;
    let figs = s1c_figures(&cell, &tokens(), &expects);
    near(&figs, "s1c_ci_share", 0.018);
    near(&figs, "s1c_scatter_ci_share", 0.05);
    near(&figs, "s1c_single_ci_share", 0.002);
    assert_eq!(value(&figs, "s1c_scatter_live_bytes"), live as f64);
    assert_eq!(value(&figs, "s1c_single_live_bytes"), 2.0 * live as f64);
    let (lines, decision) = decide_s1(&cell, &expects);
    assert_eq!(decision, Some(Decision::Stop), "{lines:#?}");
    let bad = not_go(&lines);
    assert_eq!(bad.len(), 1, "{lines:#?}");
    assert!(
        bad[0].starts_with("ci_decide s1c.ci_share STOP s1c_scatter_ci_share=0.0"),
        "{lines:#?}"
    );

    // The other way round: only the single-level outputs are past STOP.
    let mut cell = base;
    for o in &mut cell.outputs[1..] {
        set_cpu_us_per_row(o, 50.0);
        o.index_bytes = o.live_bytes / 4;
    }
    let figs = s1c_figures(&cell, &tokens(), &expects);
    assert!(value(&figs, "s1c_build_cpu_us_per_row") > 4.0);
    assert!(value(&figs, "s1c_ci_share") > 0.04);
    let (lines, decision) = decide_s1(&cell, &expects);
    assert_eq!(decision, Some(Decision::Go), "{lines:#?}");
}

/// The route sizes its range workers with the builder budget taken out only
/// when it builds an index. At a budget that leaves the index-on run memory
/// for two workers, an index-off run left alone plans three; the census runs
/// it on two, in both run orders, and the line says so, with the encode tasks
/// each run took.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_index_off_run_takes_the_index_on_runs_range_workers() {
    if too_few_cores() {
        return;
    }
    let mut g = scatter_geometry("pinned-off");
    // 3 MiB of the 16 MiB ceiling is left for the build: two workers of
    // 8/3 x 512 KiB fit it, three do not.
    g.budget_bytes = 13 << 20;
    let (seeded, live_bytes) = seed_scatter(&g).await;
    let run_g = g.for_output(&seeded).expect("grant");
    let planned = |build: bool| {
        let config = run_g.config(
            build,
            &CountIndexReport::new(),
            &MergeMemoryTracker::new(),
            &RequestLedger::new(),
        );
        let grant = UnitGrant {
            units: 1,
            ceiling: config.merge_resident_ceiling(),
            core_share: S1cGeometry::run_core_share(&config),
        };
        route_unit_estimate(&config, 0, seeded.rows, &grant)
            .expect("the route fits")
            .range_workers
    };
    assert_eq!((planned(true), planned(false)), (2, 3));

    let mut o = run_output(&seeded, &g, &tokens(), 2).await.expect("run");
    let _ = std::fs::remove_dir_all(&g.scratch_dir);
    let line = o.line();
    assert_eq!(o.route, S1cRoute::Scatter, "{line}");
    assert_eq!(field(&line, "off_route_runs"), "0");
    assert_eq!(field(&line, "index_on_range_workers"), "2,2", "{line}");
    assert_eq!(field(&line, "index_off_range_workers"), "2,2", "{line}");
    assert_eq!(field(&line, "index_off_range_workers_pin"), "2");
    // The index-on workers split the 3 MiB the budget leaves, room for two
    // part targets each; the index-off ones split all 16 MiB, room for one
    // per core of the share.
    assert_eq!(field(&line, "index_on_encode_tasks"), "2,2", "{line}");
    assert_eq!(field(&line, "index_off_encode_tasks"), "3,3", "{line}");
    assert_eq!(field(&line, "exactness_runs"), "2");
    assert_eq!(field(&line, "mismatches"), "0");
    assert_eq!(o.range_worker_mismatches(), 0);
    set_cpu_us_per_row(&mut o, 1.0);

    // A second scatter output, whose index-off run ran three workers all the
    // same and whose pair reads far past STOP: it is out of the figure,
    // counted and named, and the row is not decided.
    let mut off = o.clone();
    off.output.ingest_hour_bucket += 1;
    off.range_workers_off = vec![2, 3];
    set_cpu_us_per_row(&mut off, 100.0);
    let cell = S1cCell {
        geometry: g,
        live_bytes: 2 * live_bytes,
        outputs: vec![o, off],
    };
    let mut expects = totals(INTERLEAVED_ROWS);
    for e in &mut expects {
        e.rows *= 2;
    }
    let figs = s1c_figures(&cell, &tokens(), &expects);
    let cpu = value(&figs, "s1c_scatter_build_cpu_us_per_row");
    assert!((cpu - 1.0).abs() < 1e-3, "{cpu}");
    assert_eq!(value(&figs, "s1c_scatter_cpu_outputs"), 1.0);
    assert_eq!(value(&figs, "s1c_cpu_excluded_outputs"), 1.0);
    assert_eq!(cell.mixed_worker_pairs(), [format!("0/{}=1", HOUR + 1)]);
    let (lines, _) = decide_s1(&cell, &expects);
    let want = format!(
        "(reported, not decided: index-on and index-off runs on different range worker counts \
         in 0/{}=1; ",
        HOUR + 1
    );
    assert!(
        lines.iter().any(|l| l
            .starts_with("ci_decide s1c.cpu EXPERIMENTAL s1c_scatter_build_cpu_us_per_row=")
            && l.contains(&want)),
        "{lines:#?}"
    );
}

/// Builder shares are one budget split equally: a summed share past the
/// budget (each worker given the whole of it) or one that does not divide is
/// refused.
#[test]
fn worker_budget_shares_split_one_budget() {
    assert_eq!(derived_worker_budget_shares(9, 3, 10).unwrap(), [3, 3, 3]);
    let e = derived_worker_budget_shares(30, 3, 10).unwrap_err();
    assert!(e.contains("summed share of 30 bytes"), "{e}");
    assert!(derived_worker_budget_shares(10, 3, 10).is_err());
    assert!(derived_worker_budget_shares(10, 0, 10).is_err());
    let e = geometry("no-route", STORED_TARGET, 160 << 20)
        .with_scatter_route()
        .unwrap_err();
    assert!(e.contains("not cli_parts"), "{e}");
}

/// `--cell S1` on the fixture tenant, whose outputs are all single-level:
/// the default-server geometry with the route and its builders stamped on,
/// each route's figure printed once, the operator's totals gated, and the
/// scatter row between. The part-geometry flags still conflict with it, and
/// a route no output can take is refused before anything runs.
#[test]
fn cell_s1_runs_the_scatter_route_and_takes_the_operators_totals() {
    let out_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("token_census_s1c_s1_{}.json", std::process::id()));
    let census = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_token_census"))
            .args(["--fixture", "--s1c", "--repeat", "1"])
            .args(args)
            .arg("--out")
            .arg(&out_path)
            .output()
            .expect("run token_census")
    };
    let host = calibration_flags();
    let mut args = vec!["--cell", "S1", "--expect-rows", "error=4"];
    args.extend(host.iter().map(String::as_str));
    let out = census(&args);
    if census_cores_below_grant(&out) {
        return;
    }
    let stdout = String::from_utf8(out.stdout).expect("utf-8 stdout");
    assert_eq!(
        out.status.code(),
        Some(0),
        "{stdout}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let lines: Vec<&str> = stdout.lines().collect();
    let count = |prefix: &str| lines.iter().filter(|l| l.starts_with(prefix)).count();
    let stamp = lines
        .iter()
        .find(|l| l.starts_with("s1c_stamp "))
        .expect("s1c_stamp");
    for (name, want) in [
        ("geometry", "default_server_parts"),
        ("scatter_route", "on"),
        ("count_index_scatter_build", "on"),
        ("scatter_outputs", "0"),
        ("single_outputs", "3"),
        ("scatter_lifetime_check", "not_run"),
        ("index_off_range_workers_source", "index_on_run"),
        ("server_count_index_deduction_bytes", "671088640"),
        ("cell", "S1"),
    ] {
        assert_eq!(field(stamp, name), want, "{name}: {stamp}");
    }
    let expects = vec![ExpectRows {
        token: "error".into(),
        rows: 4,
    }];
    for name in s1c_figure_names(&["error".to_string()], &expects, true) {
        assert_eq!(count(&format!("figure {name} ")), 1, "{name}: {stdout}");
    }
    for prefix in [
        "figure s1c_scatter_outputs 0",
        "figure s1c_single_outputs 3",
        "figure s1c_scatter_ci_share none",
        "figure s1c_scatter_build_cpu_us_per_row none",
        "figure s1c_two_level_ci_share none",
        "figure s1c_cpu_excluded_outputs 0",
        "s1c_band s1c_scatter_ci_share GO <= 0.02 STOP > 0.04",
        "s1c_band s1c_scatter_build_cpu_us_per_row GO <= 2.5 STOP > 4, ",
        "s1c_band s1c_ci_share s1c_build_cpu_us_per_row (pooled over every route) ",
        "ci_decide s1c.ci_share EXPERIMENTAL s1c_scatter_ci_share=none ",
        "ci_decide s1c.cpu EXPERIMENTAL s1c_scatter_build_cpu_us_per_row=none ",
        "s1c_band s1c_scatter_outputs GO >= 1, 0 is between ",
        "s1c_band s1c_abandoned_outputs GO 0 STOP any with --server-parts or \
         --default-server-parts, else any is between; an output abandoned in any index-on run ",
        "s1c_band s1c_not_built_outputs GO 0, any is between, no STOP; an output not built in ",
        "s1c_band route GO every output on --expect-route single, two-level or scatter, ",
        "s1c_band cell GO with --cell S1 and --expect-rows, ",
        "ci_decide s1c.expect_rows.error GO s1c_expect_rows.error=4 ",
        "ci_decide s1c.scatter_outputs EXPERIMENTAL s1c_scatter_outputs=0 ",
        "ci_decide s1c.part_closing GO ",
        "ci_decide s1c.cell GO cell=S1 ",
    ] {
        assert_eq!(count(prefix), 1, "{prefix}: {stdout}");
    }
    assert_eq!(count("ci_decide s1c.route"), 0, "{stdout}");
    let outputs: Vec<&&str> = lines
        .iter()
        .filter(|l| l.starts_with("s1c_output "))
        .collect();
    assert_eq!(outputs.len(), 3, "{stdout}");
    for o in outputs {
        assert_eq!(field(o, "route"), "single", "{o}");
        assert_eq!(field(o, "range_workers"), "none", "{o}");
        assert_eq!(field(o, "index_on_encode_tasks"), "0", "{o}");
        assert_eq!(field(o, "index_off_encode_tasks"), "0", "{o}");
        assert_eq!(field(o, "abandoned_runs"), "0", "{o}");
        assert_eq!(field(o, "not_built_runs"), "0", "{o}");
    }
    let cpu_band = lines
        .iter()
        .find(|l| l.starts_with("s1c_band s1c_scatter_build_cpu_us_per_row "))
        .expect("the cpu band");
    assert!(
        cpu_band.contains(
            "each of its workers' share of the ceiling is larger than its index-on run's, and \
             its encode tasks can differ (index_on_encode_tasks and index_off_encode_tasks on \
             each s1c_output line)"
        ),
        "{cpu_band}"
    );

    for (args, code, want) in [
        (
            &["--cell", "S1", "--default-server-parts"][..],
            2,
            "cannot be used with",
        ),
        (
            &["--cell", "S1", "--default-server-parts", "--scatter-route"][..],
            2,
            "cannot be used with",
        ),
        (
            &["--server-parts", "--scatter-route"][..],
            2,
            "cannot be used with",
        ),
        (&["--scatter-route"][..], 2, "--default-server-parts"),
        (
            &["--cell", "A3", "--expect-route", "scatter"][..],
            1,
            "--expect-route scatter needs --scatter-route or --cell S1",
        ),
    ] {
        let out = census(args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(code), "{args:?}: {stderr}");
        assert!(stderr.contains(want), "{args:?}: {stderr}");
    }
}

/// `--s1c --output` compacts the named output only: one `s1c_output` line and
/// one report row, the stamp's counts that output's and marked so, and
/// `--expect-rows` and `--expect-indexed` read against it. The fixture's
/// output 1/1 is one object of 2 rows, 1 of them holding `error`.
#[test]
fn s1c_output_runs_the_named_output_only() {
    let out_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "token_census_s1c_output_{}.json",
        std::process::id()
    ));
    let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
        .args(["--fixture", "--s1c", "--repeat", "1", "--output", "1/1"])
        .args(["--expect-rows", "error=1", "--expect-indexed", "error=1"])
        .arg("--out")
        .arg(&out_path)
        .output()
        .expect("run token_census");
    let stdout = String::from_utf8(out.stdout).expect("utf-8 stdout");
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert_eq!(out.status.code(), Some(0), "{stdout}{stderr}");
    let lines: Vec<&str> = stdout.lines().collect();
    let count = |prefix: &str| lines.iter().filter(|l| l.starts_with(prefix)).count();
    assert_eq!(count("s1c_output "), 1, "{stdout}");
    for prefix in [
        "s1c_output shard=1 hour=1 source_objects=1 ",
        "figure s1c_outputs 1",
        "figure s1c_rows 2",
        "ci_decide s1c.expect_rows.error GO ",
        "ci_decide s1c.outputs_indexed.error GO ",
    ] {
        assert_eq!(count(prefix), 1, "{prefix}: {stdout}");
    }
    let stamp = lines[0];
    assert!(
        stamp.contains(" objects=1 objects_l0=1 objects_l1=0 live_bytes=568 groups=1 "),
        "{stamp}"
    );
    assert!(
        stamp.ends_with(
            " store=memory outputs_selected=1/1 counts_cover=selected_outputs_only rows=2"
        ),
        "{stamp}"
    );
    let report: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&out_path).expect("report")).expect("json");
    assert_eq!(report["cell"]["outputs"].as_array().map(Vec::len), Some(1));
    assert_eq!(report["store"], "memory");
    assert_eq!(report["outputs_selected"], "1/1");
    assert_eq!(report["counts_cover"], "selected_outputs_only");
    let _ = std::fs::remove_file(&out_path);
}

/// A, A2 and A3 register the whole tenant's totals, so they refuse
/// `--output`; a cell that registers none runs the named output.
#[test]
fn cells_with_registered_totals_refuse_output() {
    let out_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "token_census_s1c_cell_output_{}.json",
        std::process::id()
    ));
    for (cell, code) in [("A", 2), ("A2", 2), ("A3", 2), ("C1", 0), ("S1", 0)] {
        let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
            .args(["--fixture", "--s1c", "--repeat", "1", "--cell", cell])
            .args(["--output", "1/1"])
            .arg("--out")
            .arg(&out_path)
            .output()
            .expect("run token_census");
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(code), "{cell}: {stderr}");
        let refusal =
            format!("the argument '--cell {cell}' cannot be used with '--output <SHARD/HOUR>'");
        assert_eq!(stderr.contains(&refusal), code == 2, "{cell}: {stderr}");
        assert_eq!(stdout.is_empty(), code == 2, "{cell}: {stdout}");
    }
    let _ = std::fs::remove_file(&out_path);
}

/// The one line of `cell`'s builder lines starting with `prefix`.
fn one_line(cell: &S1cCell, prefix: &str) -> String {
    let lines = cell.builder_lines();
    let mut hits = lines.iter().filter(|l| l.starts_with(prefix));
    match (hits.next(), hits.next()) {
        (Some(line), None) => line.clone(),
        _ => panic!("expected one {prefix}: {lines:#?}"),
    }
}

/// `outputs` through the census entry point the binary calls, `run_cell`.
async fn census(
    g: &S1cGeometry,
    outputs: Vec<(u32, Vec<(S1cSource, Bytes)>)>,
    repeat: usize,
) -> S1cCell {
    let mut objects = std::collections::BTreeMap::new();
    let mut keyed = Vec::new();
    for (ingest_hour_bucket, sources) in outputs {
        let key = OutputKey {
            shard: 0,
            ingest_hour_bucket,
        };
        keyed.push((key, sources.iter().map(|(s, _)| s.clone()).collect()));
        objects.extend(sources.into_iter().map(|(s, b)| (s.key, b)));
    }
    let live = objects.values().map(|b| b.len() as u64).sum();
    let cell = run_cell(tenant(), &keyed, live, g, &tokens(), repeat, |key| {
        let got = objects.get(&key).cloned().ok_or(format!("no {key}"));
        async move { got }
    })
    .await
    .expect("census");
    let _ = std::fs::remove_dir_all(&g.scratch_dir);
    cell
}

/// [`scatter_geometry_on`] with memory for eight range workers: part targets
/// of 256 KiB, so 8 shares of 683 KiB and a 9 MiB builder budget fit its
/// 16 MiB ceiling.
fn pinned_geometry(
    cores: usize,
    name: &str,
    budget_bytes: u64,
    workers: Option<RangeWorkers>,
) -> S1cGeometry {
    let mut g = scatter_geometry_on(cores, name);
    g.budget_bytes = budget_bytes;
    g.memory_target_bytes = 256 << 10;
    g.stored_target_bytes = g.memory_target_bytes;
    match workers {
        Some(w) => g.with_range_workers(w).expect("pin"),
        None => g,
    }
}

/// `--range-workers` sets the builders a run starts, not only the count it
/// prints. The budget leaves another remainder over 3 workers than over 8 or
/// 4, so the summed share the builders themselves report tells the counts
/// apart, and the merge tracker keeps one peak per worker that ran. The
/// unpinned run keeps the loaded grant; a pinned one takes the idle server's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_worker_pin_sets_the_builders_started_and_their_shares() {
    let Some(cores) = unloaded_cores() else {
        return;
    };
    const BUDGET: u64 = (9 << 20) + 7;
    assert_ne!(BUDGET / 3 * 3, BUDGET / 8 * 8);
    assert_ne!(BUDGET / 3 * 3, BUDGET / 4 * 4);
    let run = async |name: &str, pin| {
        let g = pinned_geometry(cores, name, BUDGET, pin);
        census(&g, vec![(HOUR, scatter_parts())], 1).await
    };
    let unpinned = run("unpinned", None).await;
    let grant = unpinned.outputs[0].grant.clone().expect("a grant");
    assert_eq!(grant.reason, "share");
    assert!(grant.core_share < 3, "{grant:?}");
    let line = one_line(&unpinned, "s1c_builder_run ");
    assert_eq!(field(&line, "workers"), grant.core_share.to_string());
    assert_eq!(field(&line, "core_share"), grant.core_share.to_string());
    let line = one_line(&unpinned, "s1c_builders ");
    assert_eq!(field(&line, "range_workers_pin"), "none", "{line}");
    assert_eq!(field(&line, "unloaded_core_share"), "none", "{line}");

    for pin in [3usize, cores] {
        let cell = run(&format!("pin-{pin}"), Some(RangeWorkers::Count(pin))).await;
        let o = &cell.outputs[0];
        let workers = pin as u64;
        let share = BUDGET / workers;
        assert_eq!(o.route, S1cRoute::Scatter, "{}", o.line());
        // Reported by the builders that ran.
        assert_eq!(o.share_bytes, share * workers, "{}", o.line());
        assert_eq!(o.range_workers_on, [workers], "{}", o.line());
        assert_eq!(o.range_workers_off, [workers], "{}", o.line());
        assert_eq!(o.mismatches, 0, "{}", o.line());
        let unloaded = o.grant.as_ref().expect("a grant");
        assert_eq!(
            (
                unloaded.reason,
                unloaded.plan_cores,
                unloaded.unit_concurrency,
                unloaded.core_share,
                unloaded.ceiling_bytes,
            ),
            ("idle_widening", cores, 1, cores, ROUTE_CEILING)
        );

        let line = one_line(&cell, "s1c_builder_run ");
        for (name, want) in [
            ("run", "1".to_string()),
            ("route", "scatter".to_string()),
            ("workers", pin.to_string()),
            ("core_share", cores.to_string()),
            ("builders_started", pin.to_string()),
            ("share_too_small", "0".to_string()),
            ("index_abandoned", "0".to_string()),
            (
                "builder_share_bytes",
                vec![share.to_string(); pin].join(","),
            ),
            ("result", "indexed".to_string()),
        ] {
            assert_eq!(field(&line, name), want, "{name}: {line}");
        }
        let line = one_line(&cell, "s1c_builders ");
        for (name, want) in [
            ("range_workers_pin", pin.to_string()),
            ("range_workers_source", "range_workers_flag".to_string()),
            ("unloaded_core_share", cores.to_string()),
            ("index_on_runs", "1".to_string()),
            ("workers", pin.to_string()),
            ("builders_started", pin.to_string()),
            ("share_too_small", "0".to_string()),
            ("abandoned_outputs", "0".to_string()),
        ] {
            assert_eq!(field(&line, name), want, "{name}: {line}");
        }
        let stamp = cell.stamp_line(1, ExpectRoute::Any);
        assert_eq!(field(&stamp, "builders_per_output"), pin.to_string());
        assert_eq!(field(&stamp, "w2_source"), "range_workers_flag");
        assert_eq!(
            field(&stamp, "index_off_range_workers_source"),
            "range_workers_flag"
        );
    }
}

/// [`pinned_geometry`] with part targets of 90 KiB. The 7 MiB its ceiling
/// leaves beside the 9 MiB builder budget give each of 8 workers 896 KiB,
/// whose three quarters hold 7 part targets, as each of the calibration
/// host's 8 workers holds 7 of 256 MiB: `(20 GiB - 160 MiB) / 8 x 3 / 4` is
/// 7.4 of them.
fn seven_part_geometry(cores: usize, name: &str, workers: Option<RangeWorkers>) -> S1cGeometry {
    let mut g = pinned_geometry(cores, name, 9 << 20, None);
    g.memory_target_bytes = 90 << 10;
    g.stored_target_bytes = g.memory_target_bytes;
    match workers {
        Some(w) => g.with_range_workers(w).expect("pin"),
        None => g,
    }
}

/// The `workers`, `encode_tasks` and `core_share` of a one-run cell's
/// `s1c_builder_run` line, beside the encode tasks each index-on and
/// index-off build logged.
async fn builder_run_sizes(g: &S1cGeometry) -> ([u64; 3], Vec<u64>) {
    let cell = scatter_cell(g).await;
    let o = &cell.outputs[0];
    assert_eq!(o.route, S1cRoute::Scatter, "{}", o.line());
    assert_eq!(o.mismatches, 0, "{}", o.line());
    let line = one_line(&cell, "s1c_builder_run ");
    let sizes = ["workers", "encode_tasks", "core_share"]
        .map(|name| field(&line, name).parse().expect("a count"));
    let built = [&o.encode_tasks_on[..], &o.encode_tasks_off[..]].concat();
    (sizes, built)
}

/// A pinned unit runs with the encode tasks of an unloaded server: on 8
/// cores with room for 7 parts per worker, 7, at a core share of 8. The same
/// unit unpinned keeps the loaded grant's 3 workers, 3 encode tasks and core
/// share of 3. On 4 cores every worker's memory holds more parts than the
/// share, so the pinned unit runs 4 encode tasks and the unpinned one 2.
/// Pinned at 3, below the share, a worker has room for more parts than the
/// share and runs one encode task per core of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pinned_unit_runs_the_unloaded_servers_encode_tasks() {
    let Some(cores) = unloaded_cores() else {
        return;
    };
    let (loaded, full, encode) = if cores == 8 { (3, 8, 7) } else { (2, 4, 4) };
    let run =
        async |name: &str, pin| builder_run_sizes(&seven_part_geometry(cores, name, pin)).await;
    let (sizes, built) = run("encode-unpinned", None).await;
    assert_eq!((sizes, built), ([loaded; 3], vec![loaded; 2]));
    let (sizes, built) = run("encode-full", Some(RangeWorkers::Count(cores))).await;
    assert_eq!(sizes, [full, encode, full]);
    // The index-off workers divide the builder budget's 9 MiB too.
    assert_eq!(built, [encode, full]);
    let (sizes, _) = run("encode-3", Some(RangeWorkers::Count(3))).await;
    assert_eq!(sizes, [3, full, full]);
}

/// `max` is the simulated server's unloaded core share, one range worker per
/// logical core, whatever the host the census runs on: 8 on the calibration
/// host's 8 vCPUs, where the spill cap of its 4 physical cores plus one is 5.
/// Memory lowers it as it lowers the route's own count: 16 MiB less the
/// budget leaves 7 MiB, which holds 5 workers of two 512 KiB parts in three
/// quarters of their share, and 6 do not fit.
#[test]
fn range_workers_max_is_the_simulated_servers_unloaded_share() {
    let max = |g: S1cGeometry| {
        let g = g.with_range_workers(RangeWorkers::Max).expect("max");
        assert_eq!(g.pinned_workers(), None, "the route sizes max itself");
        let pin = g.range_worker_pin().expect("resolves").expect("a pin");
        assert_eq!(pin.source, "range_workers_max");
        (pin.workers, pin.unloaded_core_share)
    };
    let census = host_cores();
    for cores in [1, 2, 6, 8, census + 3] {
        let host = ServerHost {
            cores,
            ..calibration_host()
        };
        let d = derive_default_server_parts(host.clone()).expect("derives");
        assert_eq!(d.unloaded_core_share(), cores);
        let g = S1cGeometry::default_server(host, std::env::temp_dir(), None)
            .and_then(S1cGeometry::with_scatter_route)
            .expect("geometry");
        // 20 GiB less 160 MiB holds 29 workers of two 256 MiB parts.
        assert_eq!(max(g), (cores.min(29), cores), "{cores} cores");
    }
    let mut g = scatter_geometry("max-memory");
    g.budget_bytes = 9 << 20;
    assert_eq!(max(g.clone()), (5, 8));
    g.budget_bytes = 16 << 20;
    let e = g.with_range_workers(RangeWorkers::Max).unwrap_err();
    assert!(e.contains("holds no range worker"), "{e}");
}

/// A `max` run starts the count the route derives at the unloaded share, and
/// its index-off run takes the same count: every core where memory allows,
/// fewer under a ceiling that holds fewer, and one per range of a unit with
/// fewer ranges, where the pin prints the count before the ranges.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_max_run_starts_the_route_derived_workers() {
    let Some(cores) = unloaded_cores() else {
        return;
    };
    let full = cores as u64;
    let ample = seven_part_geometry(cores, "max-ample", Some(RangeWorkers::Max));
    let mut tight = scatter_geometry_on(cores, "max-tight");
    // 5 MiB beside the budget: 3 workers of 8/3 x 512 KiB fit, 4 do not.
    tight.budget_bytes = 11 << 20;
    let tight = tight.with_range_workers(RangeWorkers::Max).expect("max");
    let mut two_ranges = seven_part_geometry(cores, "max-ranges", Some(RangeWorkers::Max));
    two_ranges.overrides.rlog_range_records = Some(INTERLEAVED_ROWS / 2);
    for (g, pinned, started) in [(ample, full, full), (tight, 3, 3), (two_ranges, full, 2)] {
        let cell = scatter_cell(&g).await;
        let o = &cell.outputs[0];
        assert_eq!(o.route, S1cRoute::Scatter, "{}", o.line());
        assert_eq!(o.range_workers_on, [started], "{}", o.line());
        assert_eq!(o.range_workers_off, [started], "{}", o.line());
        let line = one_line(&cell, "s1c_builder_run ");
        assert_eq!(field(&line, "workers"), started.to_string(), "{line}");
        assert_eq!(field(&line, "core_share"), full.to_string(), "{line}");
        let line = one_line(&cell, "s1c_builders ");
        assert_eq!(field(&line, "range_workers_pin"), pinned.to_string());
        assert_eq!(field(&line, "range_workers_source"), "range_workers_max");
        let stamp = cell.stamp_line(1, ExpectRoute::Any);
        assert_eq!(field(&stamp, "w2_source"), "range_workers_max");
        assert_eq!(field(&stamp, "level2_workers"), "derived");
        assert_eq!(
            field(&stamp, "index_off_range_workers_source"),
            "index_on_run"
        );
    }
}

/// A count above the unloaded core share is one no unit of that server
/// derives: it is refused with the share named, and the share itself taken.
#[test]
fn a_range_worker_count_above_the_unloaded_share_is_refused() {
    for cores in [4, 8] {
        let g = scatter_geometry_on(cores, "over-share");
        let e = g
            .clone()
            .with_range_workers(RangeWorkers::Count(cores + 1))
            .unwrap_err();
        let want = format!(
            "--range-workers {} is above the unloaded core share {cores} ",
            cores + 1
        );
        assert!(e.contains(&want), "{e}");
        g.with_range_workers(RangeWorkers::Count(cores))
            .expect("the share itself");
    }
}

/// A budget under one builder's minimum starts none, and `share_too_small`
/// counts every worker of every index-on run, not the output once. The
/// output is not built, which is not an abandonment.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_budget_under_one_builder_counts_every_worker_as_share_too_small() {
    let Some(cores) = unloaded_cores() else {
        return;
    };
    let budget = MIN_SHARE_BYTES - 1;
    let g = pinned_geometry(cores, "too-small", budget, Some(RangeWorkers::Count(cores)));
    let cell = census(&g, vec![(HOUR, scatter_parts())], 2).await;
    assert_eq!(cell.outputs[0].route, S1cRoute::Scatter);
    let lines = cell.builder_lines();
    let runs: Vec<&String> = lines
        .iter()
        .filter(|l| l.starts_with("s1c_builder_run "))
        .collect();
    assert_eq!(runs.len(), 2, "{lines:#?}");
    for (n, line) in runs.into_iter().enumerate() {
        for (name, want) in [
            ("run", (n + 1).to_string()),
            ("workers", cores.to_string()),
            ("builders_started", "0".to_string()),
            ("share_too_small", cores.to_string()),
            ("index_abandoned", "0".to_string()),
            (
                "builder_share_bytes",
                vec![(budget / cores as u64).to_string(); cores].join(","),
            ),
            ("result", "not_built(share_too_small)".to_string()),
        ] {
            assert_eq!(field(line, name), want, "{name}: {line}");
        }
    }
    let line = one_line(&cell, "s1c_builders ");
    let both = (2 * cores).to_string();
    assert_eq!(field(&line, "workers"), both, "{line}");
    assert_eq!(field(&line, "builders_started"), "0", "{line}");
    assert_eq!(field(&line, "share_too_small"), both, "{line}");
    assert_eq!(field(&line, "abandoned_outputs"), "0", "{line}");
}

/// The binary takes `--range-workers N` and `max`, prints the pin with the
/// builder lines once each, and refuses the flag where it would set nothing,
/// something else sets the count, or no unit of the server host derives it.
/// `max` is the simulated host's core count, not this host's. The `w2` row
/// names the pin and never a production W2. The fixture's outputs run
/// single-level, so each has one builder on the whole budget whatever the
/// pin, and no encode task.
#[test]
fn range_workers_flag_reaches_the_census_report() {
    let out_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("token_census_s1c_rw_{}.json", std::process::id()));
    let census = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_token_census"))
            .args(["--fixture", "--s1c", "--repeat", "1"])
            .args(args)
            .arg("--out")
            .arg(&out_path)
            .output()
            .expect("run token_census")
    };
    let mut runs = Vec::new();
    for cores in [4usize, 8] {
        if host_cores() >= cores {
            runs.push((cores, "3", 3, "range_workers_flag", "3"));
            runs.push((cores, "max", cores, "range_workers_max", "derived"));
        }
    }
    for (cores, flag, pin, source, level2) in runs {
        let host = host_flags(cores);
        let mut args = vec!["--cell", "S1", "--range-workers", flag];
        args.extend(host.iter().map(String::as_str));
        let out = census(&args);
        let stdout = String::from_utf8(out.stdout).expect("utf-8 stdout");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(0), "{stdout}{stderr}");
        let of = |prefix: &str| -> Vec<&str> {
            stdout.lines().filter(|l| l.starts_with(prefix)).collect()
        };
        let [builders] = of("s1c_builders ")[..] else {
            panic!("one s1c_builders line: {stdout}");
        };
        for (name, want) in [
            ("range_workers_pin", pin.to_string()),
            ("range_workers_source", source.to_string()),
            ("unloaded_core_share", cores.to_string()),
            ("index_on_runs", "3".to_string()),
            ("share_too_small", "0".to_string()),
            ("abandoned_outputs", "0".to_string()),
        ] {
            assert_eq!(field(builders, name), want, "{name}: {builders}");
        }
        let stamp = of("s1c_stamp ")[0];
        for (name, want) in [
            ("level2_workers", level2.to_string()),
            ("w2_source", source.to_string()),
            ("grant_reason", "idle_widening".to_string()),
            ("grant_core_share", cores.to_string()),
        ] {
            assert_eq!(field(stamp, name), want, "{name}: {stamp}");
        }
        let runs = of("s1c_builder_run ");
        assert_eq!(runs.len(), 3, "{stdout}");
        for r in runs {
            assert_eq!(field(r, "workers"), "1", "{r}");
            assert_eq!(field(r, "encode_tasks"), "0", "{r}");
            assert_eq!(field(r, "core_share"), cores.to_string(), "{r}");
            assert_eq!(field(r, "builder_share_bytes"), "167772160", "{r}");
        }
        let [w2] = of("ci_decide s1c.w2 ")[..] else {
            panic!("one w2 row: {stdout}");
        };
        let want = format!("ci_decide s1c.w2 GO range_workers={pin} w2_source={source} (");
        assert!(w2.starts_with(&want), "{w2}");
        assert!(!w2.contains("level2_workers="), "{w2}");
        assert_eq!(of("s1c_index_on_cpu ").len(), 3, "{stdout}");
    }
    for (args, code, want) in [
        (&["--cell", "S1", "--range-workers", "0"][..], 2, "above 0"),
        (
            &[
                "--cell",
                "S1",
                "--range-workers",
                "3",
                "--level2-workers",
                "3",
            ][..],
            2,
            "cannot be used with",
        ),
        (
            &["--cell", "A3", "--range-workers", "3"][..],
            1,
            "--range-workers needs --scatter-route or --cell S1",
        ),
        (
            &[
                "--cell",
                "S1",
                "--range-workers",
                "9",
                "--server-host-cores",
                "8",
            ][..],
            1,
            "--range-workers 9 is above the unloaded core share 8 ",
        ),
    ] {
        let out = census(args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(code), "{args:?}: {stderr}");
        assert!(stderr.contains(want), "{args:?}: {stderr}");
    }
}

/// The process's CPU so far, read apart from the census's own reads.
#[cfg(feature = "stage-timing")]
fn process_cpu_ns() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

/// One output of `rows` rows with `body_of(n)` as row `n`'s body, beside a
/// string attribute no other row holds, which gives the parts their bytes.
#[cfg(feature = "stage-timing")]
fn body_objects(rows: u64, body_of: impl Fn(u64) -> String) -> Vec<(S1cSource, Bytes)> {
    let rows = (0..rows)
        .map(|n| {
            let noise: String = (0..100)
                .map(|k| format!("{:016x}", mix(n * 100 + k)))
                .collect();
            LogRecord {
                body: body_of(n),
                attrs: vec![("noise".to_string(), AttrValue::Str(noise))],
                ..row(n, HOUR, 4)
            }
        })
        .collect();
    sources("bodies", vec![object_of(rows, 1, |w| w)])
}

/// With `stage-timing`, each index-on run's CPU line holds the read-back,
/// the tokenization and the rest once each. The rest is the total less the
/// other two, so their sum says nothing; what is checked is each measured
/// figure against one taken apart from it:
///
/// - the total against the compaction's and the index encode's own clocks,
///   and the runs' totals against the process CPU this test reads around the
///   census;
/// - the two laps against the compaction's CPU, which they are part of;
/// - the probe-closed count against the published parts, every one of which
///   closed on the probe but the last;
/// - a run whose parts all close elsewhere, which has no part to read back,
///   against zero for the count and both laps.
#[cfg(feature = "stage-timing")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_on_cpu_splits_out_the_read_back_of_probe_closed_parts() {
    let outputs = || {
        (0..2)
            .map(|i| {
                let objects = sources(&format!("source-{i}"), output_objects(i));
                (HOUR + i as u32, objects)
            })
            .collect::<Vec<_>>()
    };
    for (name, target, probes) in [
        ("split-probe", STORED_TARGET, true),
        ("split-end", 128 << 20, false),
    ] {
        let before = process_cpu_ns();
        let cell = census(&geometry(name, target, 160 << 20), outputs(), 2).await;
        let spent = process_cpu_ns() - before;
        let lines = cell.builder_lines();
        let mut totals = 0;
        for o in &cell.outputs {
            let closed = if probes { o.parts - 1 } else { 0 };
            assert_eq!(o.end_closed_parts, 1, "{}", o.line());
            assert_eq!(o.parts > 16, probes, "{}", o.line());
            let prefix = format!(
                "s1c_index_on_cpu shard=0 hour={} ",
                o.output.ingest_hour_bucket
            );
            let runs: Vec<&String> = lines.iter().filter(|l| l.starts_with(&prefix)).collect();
            assert_eq!(runs.len(), 2, "{lines:#?}");
            for (n, line) in runs.into_iter().enumerate() {
                let ns = |name: &str| -> u64 {
                    let named = format!(" {name}=");
                    assert_eq!(line.matches(&named).count(), 1, "{name}: {line}");
                    field(line, name).parse().expect("a count")
                };
                assert_eq!(ns("run"), n as u64 + 1, "{line}");
                assert_eq!(ns("rows"), ROWS_PER_OUTPUT, "{line}");
                assert_eq!(ns("probe_closed_parts"), closed, "{line}");
                let (read, tokenize) = (ns("read_back_cpu_ns"), ns("tokenize_cpu_ns"));
                assert_eq!((read > 0, tokenize > 0), (probes, probes), "{line}");
                let compaction = o.compaction_cpu_on_s[n] * 1e9;
                assert!(((read + tokenize) as f64) < compaction, "{line}");
                let total = ns("index_on_cpu_ns");
                let clocked = compaction + o.encode_cpu_s[n] * 1e9;
                assert!((total as f64 - clocked).abs() <= 2.0, "{clocked}: {line}");
                ns("other_cpu_ns");
                totals += total;
            }
        }
        assert!(totals > 0 && totals <= spent, "{totals} of {spent}");
    }
}

/// Each lap is charged to its own phase. Bodies of 200 words cost more to
/// tokenize and stage than to decode, and rows with no body give the
/// tokenizer nothing while their parts are still opened and decoded. The
/// two ratios measured 3.9 and 7.6 in a debug build on 2026-12-28, so
/// swapped laps fail both ways round.
#[cfg(feature = "stage-timing")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_on_cpu_laps_are_charged_to_their_phase() {
    let laps = async |name: &str, objects| {
        let g = geometry(name, STORED_TARGET, 160 << 20);
        let cell = census(&g, vec![(HOUR, objects)], 1).await;
        let line = one_line(&cell, "s1c_index_on_cpu ");
        assert_ne!(field(&line, "probe_closed_parts"), "0", "{line}");
        ["read_back_cpu_ns", "tokenize_cpu_ns"]
            .map(|name| field(&line, name).parse::<u64>().expect("a count"))
    };
    let words = |n: u64| -> String {
        (0..200)
            .map(|k| format!("w{:x} ", mix(n * 200 + k) % 5_000))
            .collect()
    };
    let [read, tokenize] = laps("laps-words", body_objects(1_000, words)).await;
    eprintln!("words: read-back {read} ns, tokenize {tokenize} ns");
    assert!(tokenize > read, "tokenize {tokenize}, read-back {read}");
    let [read, tokenize] = laps("laps-none", body_objects(1_000, |_| String::new())).await;
    eprintln!("no body: read-back {read} ns, tokenize {tokenize} ns");
    assert!(read > tokenize, "tokenize {tokenize}, read-back {read}");
}

/// Without `stage-timing` the report says the split was not measured, once
/// per output, and prints no figure.
#[cfg(not(feature = "stage-timing"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_on_cpu_split_is_marked_unmeasured_without_stage_timing() {
    let g = geometry("no-split", STORED_TARGET, 160 << 20);
    let objects = sources("source-0", output_objects(0));
    let cell = census(&g, vec![(HOUR, objects)], 1).await;
    let line = one_line(&cell, "s1c_index_on_cpu ");
    assert_eq!(field(&line, "split"), "not_measured", "{line}");
    assert!(!line.contains("cpu_ns="), "{line}");
}
