//! S1c (issue #5263, ADR-5255 decision 11) on MemoryStore fixtures: the
//! shipping count-index builder runs inside a real compaction of each
//! output's rows, and its counts are compared with the unbounded census of
//! the parts that compaction published.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Command;

use ravel_bench::token_census::count_index::ExpectRows;
use ravel_bench::token_census::s1c::{
    ExpectIndexed, S1cCell, S1cGeometry, S1cOutput, S1cResult, S1cSeed, exactness_mismatches,
    run_output, s1c_complete, s1c_decide, s1c_figure_names, s1c_figures,
};
use ravel_bench::token_census::{Decision, Figure, OutputKey, figure};
use ravel_codec::bloom::VALUE_MEMO_BYTES;
use ravel_codec::count_index::{CountStream, merge_scratch_bytes};
use ravel_logseg::{AttrValue, LogRecord, ObjectIdentity, RlogConfig, RlogWriter};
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

/// One RLOG object of rows `rows` over four streams, 64 rows to a block, so
/// its blocks are not the blocks compaction writes.
fn object(rows: std::ops::Range<u64>, hour: u32, seq: u64) -> Vec<u8> {
    use ravel_types::logstream::log_stream_id;
    let cfg = RlogConfig {
        block_target_records: 64,
        ..RlogConfig::default()
    };
    let mut w = RlogWriter::new(
        cfg,
        ObjectIdentity {
            tenant_hash: tenant().0,
            shard: 0,
            writer_id: [0x51; 16],
            writer_epoch: 1,
            writer_seq: seq,
        },
    );
    let base = i64::from(hour) * NS_PER_HOUR;
    for n in rows {
        let resource = vec![(
            "service.name".to_string(),
            AttrValue::Str(format!("svc{}", n % 4)),
        )];
        w.push(LogRecord {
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
            attrs: Vec::new(),
        })
        .expect("push");
    }
    w.finish().expect("finish")
}

fn geometry(name: &str, stored_target_bytes: u64, budget_bytes: u64) -> S1cGeometry {
    let dir = std::env::temp_dir().join(format!("ravel-s1c-test-{}-{name}", std::process::id()));
    S1cGeometry {
        server_parts: false,
        budget_bytes,
        memory_target_bytes: 256 << 20,
        memory_target_source: "test",
        stored_target_bytes,
        scratch_dir: dir,
        seed_writers: 4,
        seed_input_rows: 1_000,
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
    let mut seed = S1cSeed::new(tenant(), key, g);
    let mut live = 0;
    for (n, obj) in output_objects(i).iter().enumerate() {
        seed.add_object(&format!("source-{i}-{n}"), obj)
            .await
            .expect("seed");
        live += obj.len() as u64;
    }
    let seeded = seed.finish().await.expect("seed finish");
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
    assert!(s1c_complete(&figs, &toks, &expects), "{figs:?}");
    assert_eq!(figs.len(), s1c_figure_names(&toks, &expects).len());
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
    let (lines, decision) = s1c_decide(&figs, &expects, &indexed, g.budget_bytes, false);
    assert_eq!(decision, Some(Decision::Go), "{lines:#?}");
    assert_eq!(lines.last().map(String::as_str), Some("s1c_decide GO"));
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
    assert!(s1c_complete(&figs, &toks, &expects));
    assert_eq!(value(&figs, "s1c_abandoned_outputs"), 1.0);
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
    let (lines, _) = s1c_decide(&figs, &expects, &indexed, g.budget_bytes, false);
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
    let (lines, decision) = s1c_decide(&figs, &expects, &indexed, g.budget_bytes, true);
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
    let (lines, decision) = s1c_decide(&figs, &expects, &[], g.budget_bytes, false);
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
    let names = s1c_figure_names(&toks, &expects);
    let full: Vec<Figure> = names
        .iter()
        .map(|n| Figure {
            name: n.clone(),
            value: Some(0.0),
            noisy: false,
        })
        .collect();
    assert!(s1c_complete(&full, &toks, &expects));
    for gated in [
        "s1c_ci_share",
        "s1c_exactness_mismatches",
        "s1c_expect_rows.error",
    ] {
        let missing: Vec<Figure> = full.iter().filter(|f| f.name != gated).cloned().collect();
        assert!(!s1c_complete(&missing, &toks, &expects), "{gated}");
        let (lines, decision) = s1c_decide(&missing, &expects, &[], 160 << 20, false);
        assert_eq!(decision, None, "{gated}: {lines:#?}");
        let mut twice = full.clone();
        twice.push(full.iter().find(|f| f.name == gated).unwrap().clone());
        assert!(!s1c_complete(&twice, &toks, &expects), "{gated}");
        let (_, decision) = s1c_decide(&twice, &expects, &[], 160 << 20, false);
        assert_eq!(decision, None, "{gated}");
    }
    // A reported-only figure missing still fails the run.
    let missing: Vec<Figure> = full
        .iter()
        .filter(|f| f.name != "s1c_peak_staged_bytes")
        .cloned()
        .collect();
    assert!(!s1c_complete(&missing, &toks, &expects));
    let mut valueless = full.clone();
    valueless[0].value = None;
    assert!(!s1c_complete(&valueless, &toks, &expects));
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
    assert_eq!(
        out.status.code(),
        Some(0),
        "{stdout}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let lines: Vec<&str> = stdout.lines().collect();
    let count = |prefix: &str| lines.iter().filter(|l| l.starts_with(prefix)).count();
    assert_eq!(count("stamp "), 1, "{stdout}");
    assert_eq!(count("s1c_stamp geometry=server_parts "), 1, "{stdout}");
    assert_eq!(count("s1c_output "), 3, "{stdout}");
    let expects = vec![ExpectRows {
        token: "error".into(),
        rows: 4,
    }];
    let toks = vec!["error".to_string()];
    for name in s1c_figure_names(&toks, &expects) {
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
