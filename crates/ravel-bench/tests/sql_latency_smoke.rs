//! Smoke tests for the `sql_latency_bench` harness (ADR-0100 decision 4),
//! behind the `sql-latency` feature. They drive the `--generate` lane end to
//! end against a `MemoryStore` and pin the three properties the report
//! contract rests on:
//!
//! - the generated lane reports per-statement min/median/max, a cold number,
//!   non-zero scan block counters, and the dataset object count;
//! - an entry whose `required_declarations` are not satisfied is *skipped*
//!   (never run) with the missing key named, and is absent from the measured
//!   set;
//! - `--runs 1` still reports a cold number, with min == median == max.
//!
//! The `--tenant` lane cannot be exercised here: it needs a tenant already
//! loaded into durable storage by `ravel-cli load --parquet`, which CI does not
//! provide. Its code path is deliberately thin over `measure_corpus`/
//! `dataset_info`, both of which the generated lane exercises fully.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use ravel_query::DEFAULT_FETCH_CONCURRENCY;

use ravel_bench::sql_corpus::{
    CorpusEntry, Modification, RequiredDeclaration, RequiredDeclaredType, checked_default_corpus,
};
use ravel_bench::sql_latency::{GenerateConfig, measure_corpus, run_generated};
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::memory::MemoryStore;
use ravel_sql::DEFAULT_MAX_QUERY_BYTES;
use ravel_types::cost_profile::StoreCostProfile;
use ravel_types::{TenantId, TimeRange};

/// The frozen query clock the generated lane uses (`4h` in ns); the generated
/// data lands in ingest-hour bucket 0 near the epoch, so a resolve over
/// `[0, NOW_NS]` stays bounded.
const NOW_NS: i64 = 4 * 3_600_000_000_000;

fn small_generate_config(store: Arc<dyn ObjectStoreBackend>, runs: usize) -> GenerateConfig {
    GenerateConfig {
        store,
        store_backend: "memory".to_string(),
        region: "n/a".to_string(),
        endpoint: "n/a".to_string(),
        entries: checked_default_corpus().expect("checked-in corpus gates"),
        runs,
        // Small enough for CI, but split across several objects so the object
        // count and the block counters are meaningfully non-trivial.
        records: 60,
        records_per_object: 20,
        extra_attrs: 4,
        max_query_bytes: DEFAULT_MAX_QUERY_BYTES,
        cache_bytes: 0,
        deadline: Duration::from_secs(30),
        continue_on_error: false,
        fetch_concurrency: DEFAULT_FETCH_CONCURRENCY,
        sql_partition_count: None,
        store_get_concurrency: None,
        progress_jsonl: None,
        tenant_max_bytes: ravel_bench::sql_latency::DEFAULT_TENANT_MAX_BYTES,
        parallel_final_aggregation: false,
        max_segments: ravel_query::DEFAULT_MAX_SEGMENTS,
        explain_dir: None,
        warm_catalog: false,
        logs_suffix_len: None,
        // The byte-leaning policy keeps the routing these tests were written
        // against: the compiled-in request cost and the 512 KiB threshold.
        logs_request_cost_bytes: None,
        logs_fetch_policy: ravel_query::LogsFetchPolicy::ByteMinimal,
        logs_block_range_threshold: None,
        store_cost_profile: StoreCostProfile::reference(),
    }
}

#[tokio::test]
async fn generated_lane_reports_per_query_min_median_max_and_scan_diagnostics() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let report = run_generated(&small_generate_config(Arc::clone(&store), 3))
        .await
        .expect("generated lane runs");

    // Dataset-level: the object count is a first-class figure and must be
    // populated. 60 records at 20 per object is 3 objects.
    assert!(
        report.dataset.object_count > 0,
        "dataset object count must be reported and non-zero"
    );
    assert_eq!(report.dataset.object_count, 3, "60 records / 20 per object");
    // Pinned to the exact count, not `> 0`. A harness whose whole job is to
    // report magnitudes has to be checked against magnitudes: `> 0` holds just
    // as well when a figure is a fraction of the truth, which is how an
    // accounting bug survives a green suite. Every record generated must be
    // counted once.
    assert_eq!(
        report.dataset.rows, 60,
        "every generated record is counted exactly once"
    );
    // Bytes cannot be pinned exactly (encoding and compression move with the
    // format), so bound them PER OBJECT rather than in absolute terms. An
    // absolute floor is the trap: this fixture stores about 1300 bytes per
    // object, so any floor low enough to be safe for one object is also passed
    // by a figure that counts only one object out of three. Verified by
    // mutation -- summing `.take(1)` of the segments passed a flat 1 KiB floor
    // and fails this. The per-object band is what makes an under-count visible.
    let per_object = report.dataset.stored_bytes / report.dataset.object_count as u64;
    assert!(
        (512..1024 * 1024).contains(&per_object),
        "stored bytes {} over {} objects is {} per object, outside the \
         plausible band: the figure is being under- or over-counted",
        report.dataset.stored_bytes,
        report.dataset.object_count,
        per_object
    );
    assert_eq!(report.dataset.layout, "pre-compaction");
    assert_eq!(report.provenance.runs, 3);

    // Every checked-in entry is satisfied by the installed declaration union,
    // so nothing is skipped and every entry is measured.
    assert!(
        report.skipped.is_empty(),
        "generated lane installs the union of required declarations: {:?}",
        report.skipped
    );
    let corpus_len = checked_default_corpus().expect("corpus").len();
    assert_eq!(
        report.entries.len(),
        corpus_len,
        "every corpus entry is measured"
    );

    // Per-entry: min <= median <= max, a positive cold number, and the two
    // typed-duration entries carry their declared dependency (so they ran, not
    // skipped).
    for e in &report.entries {
        assert!(
            e.min_ms <= e.median_ms && e.median_ms <= e.max_ms,
            "entry `{}` violates min<=median<=max: {} {} {}",
            e.id,
            e.min_ms,
            e.median_ms,
            e.max_ms
        );
        assert!(e.cold_ms > 0.0, "entry `{}` cold time must be > 0", e.id);
    }
    for id in ["typed_duration_threshold_count", "typed_duration_sum"] {
        assert!(
            report.entries.iter().any(|e| e.id == id),
            "typed entry `{id}` must be measured, not skipped"
        );
    }

    // Scan diagnostics: at least one statement scans blocks over the durable
    // objects, proving the block counters are wired rather than always zero.
    // Every in-process entry carries them; only the Flight lane reports `None`.
    for e in &report.entries {
        assert!(
            e.scan.is_some(),
            "the in-process lane reports scan diagnostics for `{}`",
            e.id
        );
    }
    let scans: Vec<&ravel_bench::sql_latency::ScanDiagnostics> = report
        .entries
        .iter()
        .filter_map(|e| e.scan.as_ref())
        .collect();
    assert!(
        scans.iter().any(|s| s.blocks_total > 0),
        "at least one entry must report a non-zero blocks_total"
    );
    assert!(
        scans
            .iter()
            .any(|s| s.segments == report.dataset.object_count),
        "a full-window statement sees every dataset segment"
    );

    // A scanning statement must charge object-store reads proportional to the
    // dataset, not merely non-zero ones. `> 0` cannot distinguish a counter
    // wired to one object from a counter wired to all three, and this harness
    // exists to attribute per-object cost -- a systematically low figure here
    // would point other epics at the wrong bottleneck. Each of the three
    // objects needs at least one GET, and its bytes must reach the same
    // plausible floor the dataset does.
    let scanning = report
        .entries
        .iter()
        .filter_map(|e| e.scan.as_ref().map(|s| (e, s)))
        .filter(|(_, s)| s.blocks_total > 0)
        .max_by_key(|(_, s)| s.object_store_get_requests)
        .expect("at least one entry scans blocks");
    assert!(
        scanning.1.object_store_get_requests >= report.dataset.object_count as u64,
        "entry `{}` charged {} GETs for a {}-object dataset: fewer GETs than \
         objects means the accounting is under-counting reads",
        scanning.0.id,
        scanning.1.object_store_get_requests,
        report.dataset.object_count
    );
    assert!(
        scanning.1.object_store_bytes >= 1_024,
        "entry `{}` charged only {} object-store bytes across {} objects",
        scanning.0.id,
        scanning.1.object_store_bytes,
        report.dataset.object_count
    );

    // The report serializes to JSON (the machine-readable half of the
    // contract).
    serde_json::to_string(&report).expect("report serializes");
}

#[tokio::test]
async fn an_entry_with_an_unsatisfied_required_declaration_is_skipped_with_the_key_named() {
    // Publish a real dataset so the statement below is genuinely executable.
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let report = run_generated(&small_generate_config(Arc::clone(&store), 1))
        .await
        .expect("generated lane runs");
    let tenant = TenantId::new(report.provenance.dataset_id.clone());

    // The statement reads only fixed columns, so it runs fine against the base
    // schema -- but it *requires* the `duration_ms` declared column. Measure it
    // with an EMPTY declared set, the way the tenant lane would against a tenant
    // that never declared duration_ms.
    let entry = CorpusEntry {
        id: "needs_duration".to_string(),
        sql: "SELECT count(*) FROM logs".to_string(),
        constructs: vec!["count".to_string()],
        expected_rows: Some(1),
        upstream_id: None,
        modified: Modification::Verbatim,
        required_declarations: vec![RequiredDeclaration::new(
            "duration_ms",
            RequiredDeclaredType::I64,
        )],
        class: None,
    };
    let window = TimeRange {
        start_ns: 0,
        end_ns: NOW_NS,
    };
    let (measured, skipped, failed) = measure_corpus(
        &store,
        tenant.hash(),
        std::slice::from_ref(&entry),
        &[], // no declared columns: duration_ms is unsatisfied
        1,
        window,
        NOW_NS,
        0,
        Duration::from_secs(30),
        false,
        None,
        ravel_bench::sql_latency::ExecutorSettings::default(),
        false,
        None,
    )
    .await
    .expect("measure_corpus runs");
    assert!(failed.is_empty(), "a skip is not a failure");

    // The entry is skipped, with the missing key named, and is absent from the
    // measurement set.
    //
    // Prove-the-test: this assertion is what fires when the skip is defeated.
    // Deleting the `continue;` at the end of the `if let Some(..) =
    // first_unsatisfied(..)` block in `measure_corpus` (src/sql_latency.rs) lets
    // the entry run -- `SELECT count(*) FROM logs` executes against the base
    // schema and produces a latency number -- so `measured` becomes length 1
    // and `skipped` empty, failing both assertions below.
    assert!(
        measured.is_empty(),
        "an unsatisfied entry must not be measured: {measured:?}"
    );
    assert_eq!(skipped.len(), 1, "the entry must be skipped");
    assert_eq!(skipped[0].id, "needs_duration");
    assert_eq!(
        skipped[0].missing_key, "duration_ms",
        "the skip reason must name the missing declared column"
    );
    assert!(
        skipped[0].reason.contains("duration_ms"),
        "the human reason names the key: {}",
        skipped[0].reason
    );
}

#[tokio::test]
async fn runs_1_reports_a_cold_number_and_equal_min_median_max() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let report = run_generated(&small_generate_config(Arc::clone(&store), 1))
        .await
        .expect("generated lane runs");

    assert_eq!(report.provenance.runs, 1);
    assert!(!report.entries.is_empty());
    for e in &report.entries {
        assert!(
            e.cold_ms > 0.0,
            "entry `{}` still reports a cold number",
            e.id
        );
        assert_eq!(
            e.min_ms, e.cold_ms,
            "with one run the min is the cold run for `{}`",
            e.id
        );
        assert_eq!(
            e.min_ms, e.median_ms,
            "one run: min == median for `{}`",
            e.id
        );
        assert_eq!(
            e.median_ms, e.max_ms,
            "one run: median == max for `{}`",
            e.id
        );
    }
}

/// The stdout artifact parses as exactly one complete JSON document with no
/// trailing bytes (issue #936). The bin used to write the JSON report to stdout
/// and then append the human summary to the same stream, so `jq -e '.'` failed
/// at the first summary line and nothing could assert on the artifact. This
/// drives the shipping `sql_latency_bench` binary and proves stdout is the JSON
/// alone: `serde_json::from_slice` refuses trailing non-whitespace, so a summary
/// line leaking back onto stdout fails this test.
#[test]
fn the_stdout_artifact_is_one_complete_json_document_with_no_trailing_bytes() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_sql_latency_bench"))
        .args([
            "--generate",
            "--store",
            "memory",
            "--runs",
            "1",
            "--records",
            "60",
            "--records-per-object",
            "20",
            "--extra-attrs",
            "4",
        ])
        .output()
        .expect("spawn sql_latency_bench");
    assert!(
        out.status.success(),
        "sql_latency_bench exited non-zero: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // `from_slice` consumes the WHOLE slice as one value and errors on trailing
    // non-whitespace, so this is the single-document-with-no-trailing-bytes
    // assertion in one call: an appended human line makes it fail with "trailing
    // characters".
    let doc: serde_json::Value = serde_json::from_slice(&out.stdout)
        .expect("stdout must be exactly one complete JSON document with no trailing bytes");

    // And it is the report, not some other JSON value.
    assert!(
        doc.get("provenance").is_some(),
        "artifact carries provenance"
    );
    assert!(doc.get("entries").is_some(), "artifact carries entries");
    assert!(
        doc.get("dataset").is_some(),
        "artifact carries the dataset block"
    );

    // The human summary went somewhere: it is on stderr, not stdout.
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("sql_latency_bench report"),
        "the human summary must be on stderr: {stderr}"
    );
}

/// The generated (in-process) lane stamps the active cost profile and models
/// the pass's cost (ADR-0996 decision 1 and 3). The stamp is present exactly
/// once with `effective` populated (this lane prices in process); the modeled
/// REQUEST cost is ABSENT, because this harness has no attempt source and a
/// request cost is never modeled from calls; and the reference profile's zero
/// byte prices leave the transfer/retrieval terms absent too. Absence is by
/// omission, so the report still carries no null.
#[tokio::test]
async fn generated_lane_stamps_the_cost_profile_and_models_absent_request_cost() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let report = run_generated(&small_generate_config(Arc::clone(&store), 2))
        .await
        .expect("generated lane runs");

    assert_eq!(
        report.provenance.store_cost_profile_requested,
        StoreCostProfile::reference()
    );
    assert_eq!(
        report.provenance.store_cost_profile_effective,
        Some(StoreCostProfile::reference()),
        "in-process lane: the requested profile is also the effective one"
    );
    assert_eq!(
        report.modeled_cost.modeled_request_cost_nanodollars, None,
        "no attempt source: the modeled request cost is absent, never a zero from calls"
    );
    assert_eq!(report.modeled_cost.modeled_transfer_cost_nanodollars, None);
    assert_eq!(report.modeled_cost.modeled_retrieval_cost_nanodollars, None);

    // Present exactly once, and no null anywhere: the absent modeled figures
    // are skipped, not serialized as zero or null.
    let json = serde_json::to_value(&report).expect("serialize report");
    assert_eq!(
        count_keys(&json, "store_cost_profile_requested"),
        1,
        "the requested profile stamp appears exactly once"
    );
    assert_eq!(count_keys(&json, "store_cost_profile_effective"), 1);
    // The modeled cost object carries no request-cost key: an absent figure is
    // skipped, not serialized as a zero. (The report as a whole does carry
    // nulls in unrelated optional fields such as `logs_suffix_len`, so a
    // report-wide no-null assertion does not belong here; the modeled-cost and
    // stamp fields keep the contract by omission, checked above.)
    assert_eq!(
        count_keys(&json, "modeled_request_cost_nanodollars"),
        0,
        "an absent modeled request cost is skipped entirely"
    );
    assert_eq!(
        count_keys(&json, "modeled_transfer_cost_nanodollars"),
        0,
        "a zero transfer price omits the transfer term entirely"
    );
    assert_eq!(count_keys(&json, "modeled_retrieval_cost_nanodollars"), 0);
}

/// The serialized report carries `get_latency` exactly once, with every read
/// phase by name and every size bucket under each (issue #2976), and the GETs
/// the measured statements issued through the fetchers land under named
/// phases, one timed GET per GET the fetcher counted.
///
/// FLIP: handing `measure_corpus` the unwrapped `&cfg.store` in
/// `run_generated` leaves every phase at zero against the fetcher's 36 scan
/// GETs.
#[tokio::test]
async fn generated_lane_reports_get_latency_per_phase_per_bucket() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let report = run_generated(&small_generate_config(Arc::clone(&store), 1))
        .await
        .expect("generated lane runs");
    let json = serde_json::to_value(&report).expect("serialize report");
    assert_eq!(count_keys(&json, "get_latency"), 1);

    let phases = json["get_latency"]["phases"]
        .as_array()
        .expect("get_latency.phases is an array");
    let names: Vec<&str> = phases
        .iter()
        .map(|p| p["phase"].as_str().expect("phase name"))
        .collect();
    assert_eq!(names, ["resolve", "plan", "probe", "scan", "unattributed"]);
    let count_of = |phase: &serde_json::Value| -> u64 {
        phase["buckets"]
            .as_array()
            .expect("buckets array")
            .iter()
            .map(|bucket| {
                for field in ["first_byte_ms", "total_ms"] {
                    let q = &bucket[field];
                    if bucket["count"] == 0 {
                        assert!(q.is_null(), "{bucket}");
                    } else {
                        for key in ["p50", "p90", "p99", "max"] {
                            assert!(q[key].is_f64(), "{field}.{key} in {bucket}");
                        }
                    }
                }
                bucket["count"].as_u64().expect("count")
            })
            .sum()
    };
    for phase in phases {
        assert_eq!(phase["buckets"].as_array().expect("buckets").len(), 16);
    }
    // The logs fetcher's own per-run, per-phase GET counts, summed over every
    // run of every measured statement: each of those GETs is timed under the
    // same phase. That fetcher issues no `resolve` GET: the catalog does, and
    // its reads are pinned below.
    let mut wire_requests = [0u64; 4];
    for entry in json["entries"].as_array().expect("entries") {
        for run in entry["per_run_accounting"].as_array().expect("runs") {
            for phase in run["wire_bytes_by_phase"].as_array().into_iter().flatten() {
                // KEY_IDX reads are timed under the probe GET phase; late
                // materialization's phase-2 fetch is a data read, timed under
                // scan (issue #797), as a rollup read is.
                let timed_as = match phase["phase"].as_str().expect("phase name") {
                    "keyIndex" => "probe",
                    "fetch" | "rollup" => "scan",
                    other => other,
                };
                let at = names
                    .iter()
                    .position(|name| *name == timed_as)
                    .expect("a known phase");
                wire_requests[at] += phase["get_requests"].as_u64().expect("get_requests");
            }
        }
    }
    let timed: Vec<u64> = phases.iter().map(count_of).collect();
    assert!(
        wire_requests[3] > 0,
        "the statements read data: {wire_requests:?}"
    );
    assert_eq!(
        timed[1..4],
        wire_requests[1..4],
        "plan, probe, scan: timed GETs against the fetcher's counts"
    );

    // `runs` is 1 and `warm_catalog` is off, so each of the 12 statements
    // resolves once through a catalog of its own, and reads the commit record
    // of each object: 60 records at 20 per object are 3 objects, 12 x 3 = 36.
    let statements = json["entries"].as_array().expect("entries").len() as u64;
    assert_eq!(statements, 12);
    let objects = 60 / 20;
    assert_eq!(
        timed[0],
        statements * objects,
        "the commit-record reads of the catalog's resolves: {timed:?}"
    );
    assert_eq!(
        timed[4], 0,
        "no GET of a measured statement is outside a read phase: {timed:?}"
    );
    // Nothing is folded, so each resolve's GET of the catalog HEAD finds no
    // object. `typed_duration_threshold_count` asks for column statistics too,
    // and that second GET of the HEAD is a plan read.
    let failed: Vec<u64> = phases
        .iter()
        .map(|p| p["failed"]["count"].as_u64().expect("failed count"))
        .collect();
    assert_eq!(failed, [statements, 1, 0, 0, 0], "GETs of an absent HEAD");
}

/// Count how many times `key` appears as an object key anywhere in `v`.
fn count_keys(v: &serde_json::Value, key: &str) -> usize {
    match v {
        serde_json::Value::Array(a) => a.iter().map(|e| count_keys(e, key)).sum(),
        serde_json::Value::Object(o) => {
            let here = o.contains_key(key) as usize;
            here + o.values().map(|e| count_keys(e, key)).sum::<usize>()
        }
        _ => 0,
    }
}
