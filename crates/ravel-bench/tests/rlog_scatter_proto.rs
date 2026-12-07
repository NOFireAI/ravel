//! `rlog_scatter_proto` (issue #4944) over a fixture bucket of 42 L0 objects
//! from two writers and 40 streams: each stream's emitted order, the row
//! count checks, the refusal of a sort descriptor, and parity with the L1
//! parts the real one-level and two-level merges publish from the same
//! inputs.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use ravel_bench::rlog_scatter_proto::{self as proto, EmittedRow, Options, RunReport};
use ravel_commit::keys;
use ravel_commit::record::{self, NewCommitRecord};
use ravel_logseg::footer;
use ravel_logseg::{
    AttrValue, LogRecord, LogStreamId, ObjectIdentity, RlogConfig, RlogWriter, SortBucketWidth,
    SortDescriptor, SortKeyColumn, SortKeyType, stream_attrs_bytes,
};
use ravel_maintain::{
    Bucket, CompactionOutcome, CompactorConfig, FixedClock, RequestLedger, compact_bucket,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions};
use ravel_types::logstream::log_stream_id;
use ravel_types::{Signal, TenantId};
use uuid::Uuid;

const TENANT: &str = "rlog-scatter-proto";
const SHARD: u32 = 0;
const HOUR: u32 = 495_000;
const NS_PER_HOUR: i64 = 3_600_000_000_000;
const T0: i64 = HOUR as i64 * NS_PER_HOUR + 60_000_000_000;
/// A timestamp every input's hot stream holds, so ties across all 42
/// inputs are broken by input order alone.
const T_SHARED: i64 = T0 + 777_000;
/// The hot stream, 11 streams in two inputs of three, the solo stream, then
/// 27 streams of one row in every input. The one-row streams put about 37
/// streams in a block of default size, enough decode amplification that the
/// real merge takes its two-level route.
const STREAMS: usize = 40;
const HOT: usize = 0;
const SOLO: usize = 12;
/// The one input the solo stream appears in.
const SOLO_INPUT: usize = 20;
const INPUTS: usize = 42;

/// One fixture input at its canonical ordinal `k`, its records in stored
/// order.
struct FixtureInput {
    writer: Uuid,
    epoch: u64,
    seq: u64,
    records: Vec<LogRecord>,
    bytes: Vec<u8>,
}

fn writer_a() -> Uuid {
    Uuid::from_u128(0x0a)
}

fn writer_b() -> Uuid {
    Uuid::from_u128(0x0b)
}

/// `(writer, epoch, seq)` of canonical input `k`: writer A at epoch 9, then
/// writer A at epoch 10, then writer B. The epoch is not zero-padded in an
/// L0 key, so a name sort lists epoch 10 before epoch 9.
fn identity(k: usize) -> (Uuid, u64, u64) {
    let seq = (k % 14) as u64 + 1;
    match k / 14 {
        0 => (writer_a(), 9, seq),
        1 => (writer_a(), 10, seq),
        _ => (writer_b(), 1, seq),
    }
}

fn streams() -> Vec<(LogStreamId, Vec<u8>)> {
    (0..STREAMS)
        .map(|s| {
            let res = vec![("svc".to_string(), AttrValue::Str(format!("svc-{s:02}")))];
            (
                log_stream_id(&res, "", "", &[]),
                stream_attrs_bytes(&res, "", "", &[]),
            )
        })
        .collect()
}

fn attrs(k: usize, s: usize, j: usize) -> Vec<(String, AttrValue)> {
    let mut a = Vec::new();
    if j % 4 != 3 {
        a.push((
            "user".to_string(),
            AttrValue::Str(format!("u{}", (k + j) % 7)),
        ));
    }
    if j % 3 != 2 {
        a.push((
            "n".to_string(),
            AttrValue::I64((k * 100 + s * 10 + j) as i64),
        ));
    }
    // A field whose type differs between rows.
    if (k + j).is_multiple_of(2) {
        a.push(("code".to_string(), AttrValue::I64(200 + (j % 5) as i64)));
    } else if !j.is_multiple_of(5) {
        a.push(("code".to_string(), AttrValue::Str(format!("E{}", j % 5))));
    }
    if j.is_multiple_of(11) {
        a.push((
            "tags".to_string(),
            AttrValue::List(vec![AttrValue::Str("x".into()), AttrValue::I64(k as i64)]),
        ));
    }
    a
}

fn row((id, blob): &(LogStreamId, Vec<u8>), k: usize, s: usize, j: usize, ts: i64) -> LogRecord {
    LogRecord {
        stream_id: *id,
        stream_attrs: blob.clone(),
        ts_ns: ts,
        observed_ts_ns: ts + 1_000 + j as i64,
        severity_num: (9 + j % 4) as u8,
        severity_text: ["INFO", "WARN", "ERROR", "DEBUG"][j % 4].to_string(),
        body: format!("in{k}-s{s}-r{j}"),
        trace_id: j.is_multiple_of(2).then_some([k as u8 ^ j as u8; 16]),
        span_id: j.is_multiple_of(3).then_some([s as u8; 8]),
        flags: (j % 2) as u32,
        attrs: attrs(k, s, j),
    }
}

/// Input `k`'s records in the order the writer stores them: by stream id,
/// then timestamp, ties in push order.
fn records(k: usize) -> Vec<LogRecord> {
    let streams = streams();
    let mut out = Vec::new();
    // The hot stream: every input, windows moving earlier as k grows and
    // overlapping their neighbours', one row at T_SHARED, and in every fifth
    // input a second row at T_SHARED.
    let start = T0 + (INPUTS - 1 - k) as i64 * 50_000;
    for j in 0..30 {
        out.push(row(&streams[HOT], k, HOT, j, start + j as i64 * 7_000));
    }
    out.push(row(&streams[HOT], k, HOT, 30, T_SHARED));
    if k.is_multiple_of(5) {
        out.push(row(&streams[HOT], k, HOT, 31, T_SHARED));
    }
    for (s, stream) in streams.iter().enumerate().take(SOLO).skip(1) {
        if (k + s).is_multiple_of(3) {
            continue;
        }
        for j in 0..8 {
            let ts = T0 + ((k * 13 + j * 17 + s * 5) % 400) as i64 * 1_000;
            out.push(row(stream, k, s, j, ts));
        }
    }
    if k == SOLO_INPUT {
        for j in 0..5 {
            out.push(row(&streams[SOLO], k, SOLO, j, T0 + j as i64));
        }
    }
    for (s, stream) in streams.iter().enumerate().skip(SOLO + 1) {
        let ts = T0 + ((k * 31 + s * 7) % 900) as i64 * 1_000;
        out.push(row(stream, k, s, 0, ts));
    }
    out.sort_by_key(|r| (r.stream_id, r.ts_ns));
    out
}

/// The 42 inputs, written with `block_target_records` records per block;
/// input 0 carries `sort` when it is given.
fn fixture_inputs_with(
    sort: Option<SortDescriptor>,
    block_target_records: usize,
) -> Vec<FixtureInput> {
    let th = TenantId::new(TENANT).hash();
    (0..INPUTS)
        .map(|k| {
            let (writer, epoch, seq) = identity(k);
            let records = records(k);
            let mut w = RlogWriter::new(
                RlogConfig {
                    block_target_records,
                    ..RlogConfig::default()
                },
                ObjectIdentity {
                    tenant_hash: th.0,
                    shard: SHARD,
                    writer_id: writer.into_bytes(),
                    writer_epoch: epoch,
                    writer_seq: seq,
                },
            );
            if k == 0 && sort.is_some() {
                w = w.with_sort_descriptor(sort.clone(), 1);
            }
            for r in &records {
                w.push(r.clone()).expect("L0 push");
            }
            let bytes = w.finish().expect("L0 finish");
            FixtureInput {
                writer,
                epoch,
                seq,
                records,
                bytes,
            }
        })
        .collect()
}

fn fixture_inputs(sort: Option<SortDescriptor>) -> Vec<FixtureInput> {
    fixture_inputs_with(sort, 16)
}

fn data_key(input: &FixtureInput) -> String {
    let th = TenantId::new(TENANT).hash();
    let hash: [u8; 32] = *blake3::hash(&input.bytes).as_bytes();
    keys::data_key(
        &th,
        Signal::Logs,
        SHARD,
        input.writer,
        input.epoch,
        input.seq,
        &hash,
    )
    .expect("data key")
}

/// Writes every input under its L0 key's basename.
fn write_l0_dir(inputs: &[FixtureInput], dir: &Path) {
    for input in inputs {
        let key = data_key(input);
        let name = key.rsplit('/').next().expect("basename");
        std::fs::write(dir.join(name), &input.bytes).expect("write L0");
    }
}

/// Each stream's expected order: every row's `(ts, canonical input, row
/// ordinal)`, stably sorted by that triple.
fn expected(inputs: &[FixtureInput]) -> BTreeMap<LogStreamId, Vec<(i64, usize, u64)>> {
    let mut out: BTreeMap<LogStreamId, Vec<(i64, usize, u64)>> = BTreeMap::new();
    for (k, input) in inputs.iter().enumerate() {
        for (j, r) in input.records.iter().enumerate() {
            out.entry(r.stream_id)
                .or_default()
                .push((r.ts_ns, k, j as u64));
        }
    }
    for rows in out.values_mut() {
        rows.sort();
    }
    out
}

/// The report's emitted rows with each input ordinal mapped back to the
/// fixture's canonical ordinal through the identity the report names.
fn emitted(
    report: &RunReport,
    inputs: &[FixtureInput],
) -> BTreeMap<LogStreamId, Vec<(i64, usize, u64)>> {
    let by_identity: HashMap<(Uuid, u64, u64), usize> = inputs
        .iter()
        .enumerate()
        .map(|(k, i)| ((i.writer, i.epoch, i.seq), k))
        .collect();
    report
        .emitted
        .iter()
        .map(|(id, rows)| {
            let mapped = rows
                .iter()
                .map(|&EmittedRow { ts_ns, input, row }| {
                    let i = &report.inputs[input as usize];
                    (
                        ts_ns,
                        by_identity[&(i.writer_id, i.writer_epoch, i.writer_seq)],
                        row,
                    )
                })
                .collect();
            (*id, mapped)
        })
        .collect()
}

struct Dirs {
    _root: tempfile::TempDir,
    l0: PathBuf,
    scratch: PathBuf,
    l1: PathBuf,
}

fn dirs() -> Dirs {
    let root = tempfile::tempdir().expect("tempdir");
    let d = Dirs {
        l0: root.path().join("l0"),
        scratch: root.path().join("scratch"),
        l1: root.path().join("l1"),
        _root: root,
    };
    for p in [&d.l0, &d.scratch, &d.l1] {
        std::fs::create_dir_all(p).expect("mkdir");
    }
    d
}

/// Small enough knobs that the fixture splits into several ranges,
/// fragments per stream and input, ordered batches and parts.
fn small_options(d: &Dirs, threads: usize) -> Options {
    let mut o = Options::new(d.l0.clone(), d.scratch.clone());
    o.threads = threads;
    o.range_rows = 300;
    o.fragment_rows = 7;
    o.batch_rows = 50;
    o.part_target_bytes = 64 << 10;
    o.record_emitted = true;
    o
}

fn assert_order(threads: usize, scatter_in_reverse: bool) {
    let inputs = fixture_inputs(None);
    let d = dirs();
    write_l0_dir(&inputs, &d.l0);
    let mut opts = small_options(&d, threads);
    opts.hooks.scatter_in_reverse_input_order = scatter_in_reverse;
    let rebuilt = ravel_logseg::records_rebuilt_on_this_thread();
    let report = proto::run(&opts).expect("run");
    if threads == 1 {
        assert_eq!(
            ravel_logseg::records_rebuilt_on_this_thread(),
            rebuilt,
            "the pipeline rebuilt a LogRecord"
        );
    }

    let want = expected(&inputs);
    let got = emitted(&report, &inputs);
    assert_eq!(got.len(), STREAMS);
    for (id, rows) in &want {
        assert_eq!(
            got.get(id),
            Some(rows),
            "stream {id:?}: emitted order is not (ts, canonical input, row)"
        );
    }
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert_eq!(proto::exit_code(&Ok(report_clone_failures(&report))), 0);

    let doc = &report.doc;
    let rows: u64 = inputs.iter().map(|i| i.records.len() as u64).sum();
    assert_eq!(doc["rows"], rows);
    assert_eq!(doc["inputs"], INPUTS);
    assert_eq!(doc["input_names_checked"], INPUTS);
    assert_eq!(doc["streams"], STREAMS);
    assert!(doc["ranges"].as_u64().unwrap() > 1, "{}", doc["ranges"]);
    assert!(doc["encoded"]["parts"].as_u64().unwrap() > 1);
    let order = &doc["order"];
    assert_eq!(order["rows_emitted"], rows);
    assert!(order["merge_path_rows"].as_u64().unwrap() > 0);
    assert_eq!(
        order["fast_path_rows"].as_u64().unwrap() + order["merge_path_rows"].as_u64().unwrap(),
        rows
    );
    // Every input's hot stream holds T_SHARED, so 42 fragments overlap there.
    assert!(order["max_overlap_depth"].as_u64().unwrap() >= INPUTS as u64);
    assert!(proto::stage_figure_failures(doc).is_empty());
    for (k, v) in doc["counts"].as_object().unwrap() {
        assert_eq!(v.as_u64(), Some(rows), "{k}");
    }
    assert_eq!(doc["parity"]["ran"], false);
    assert!(
        doc["writer_settings"]["source"]
            .as_str()
            .unwrap()
            .starts_with("RlogConfig defaults")
    );
}

/// A report with only the failures, for `exit_code`.
fn report_clone_failures(r: &RunReport) -> RunReport {
    RunReport {
        doc: serde_json::Value::Null,
        failures: r.failures.clone(),
        inputs: Vec::new(),
        emitted: BTreeMap::new(),
    }
}

#[test]
fn emits_each_stream_in_ts_input_row_order_on_one_thread() {
    assert_order(1, false);
}

#[test]
fn emits_each_stream_in_ts_input_row_order_on_three_threads() {
    assert_order(3, false);
}

/// Fragments reach scratch in reverse canonical input order; equal
/// timestamps still break by canonical input, not by arrival.
#[test]
fn emits_the_same_order_when_inputs_reach_scratch_in_reverse() {
    assert_order(1, true);
}

#[test]
fn names_inputs_in_canonical_order_not_listing_order() {
    let inputs = fixture_inputs(None);
    let d = dirs();
    write_l0_dir(&inputs, &d.l0);
    let report = proto::run(&small_options(&d, 1)).expect("run");
    let got: Vec<(Uuid, u64, u64)> = report
        .inputs
        .iter()
        .map(|i| (i.writer_id, i.writer_epoch, i.writer_seq))
        .collect();
    let want: Vec<(Uuid, u64, u64)> = (0..INPUTS).map(identity).collect();
    assert_eq!(got, want);
    let mut listing: Vec<String> = report.inputs.iter().map(|i| i.name.clone()).collect();
    listing.sort();
    assert_ne!(
        listing,
        report
            .inputs
            .iter()
            .map(|i| i.name.clone())
            .collect::<Vec<_>>(),
        "the fixture's listing order must differ from its canonical order"
    );
}

#[test]
fn a_truncated_scratch_read_fails_the_count_check() {
    let inputs = fixture_inputs(None);
    let d = dirs();
    write_l0_dir(&inputs, &d.l0);
    let mut opts = small_options(&d, 1);
    opts.hooks.truncate_first_read_fragment = true;
    let result = proto::run(&opts);
    assert_eq!(proto::exit_code(&result), 1);
    let report = result.expect("a failed check is a report");
    assert!(
        report
            .failures
            .iter()
            .any(|f| f.starts_with("row count read_back")),
        "{:?}",
        report.failures
    );
    assert!(
        report.failures.iter().any(|f| f.starts_with("stream 0 ")),
        "{:?}",
        report.failures
    );
    assert_eq!(
        report.doc["failures"].as_array().unwrap().len(),
        report.failures.len()
    );
}

#[test]
fn refuses_an_input_with_a_sort_descriptor() {
    let sort = SortDescriptor {
        bucket_width: SortBucketWidth::OneHour,
        key_columns: vec![SortKeyColumn {
            name: "user".into(),
            ty: SortKeyType::Str,
        }],
    };
    let inputs = fixture_inputs(Some(sort));
    let d = dirs();
    write_l0_dir(&inputs, &d.l0);
    let result = proto::run(&small_options(&d, 1));
    assert_eq!(proto::exit_code(&result), 2);
    let err = result.expect_err("refused");
    assert!(err.contains("sort descriptor"), "{err}");
}

#[test]
fn a_missing_stage_figure_is_a_failure() {
    let doc = serde_json::json!({"stages": {
        "census": {"cpu_us_per_row": 1.0, "wall_us_per_row": 1.0},
        "decode_gather": {"cpu_us_per_row": 1.0},
        "scatter_write": {"cpu_us_per_row": 1.0, "wall_us_per_row": 1.0},
        "order_read": {"cpu_us_per_row": 1.0, "wall_us_per_row": 1.0},
    }, "other": {"census": 1}});
    let f = proto::stage_figure_failures(&doc);
    assert_eq!(
        f,
        vec![
            "stage census appears 2 times in the report".to_string(),
            "stage decode_gather has no wall_us_per_row".to_string(),
            "stage encode appears 0 times in the report".to_string(),
            "stage encode has no cpu_us_per_row".to_string(),
            "stage encode has no wall_us_per_row".to_string(),
        ]
    );
}

// ---------------------------------------------------------------------------
// Parity with the real merge.

async fn seed(store: &MemoryStore, inputs: &[FixtureInput]) -> Bucket {
    let th = TenantId::new(TENANT).hash();
    for (k, input) in inputs.iter().enumerate() {
        let bytes = Bytes::from(input.bytes.clone());
        let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();
        let created = i64::from(HOUR) * NS_PER_HOUR + k as i64 * 1_000;
        let streams = input
            .records
            .iter()
            .map(|r| r.stream_id)
            .collect::<std::collections::HashSet<_>>()
            .len() as u64;
        let rec = record::build(NewCommitRecord {
            tenant_hash: th,
            signal: Signal::Logs,
            shard: SHARD,
            writer_id: input.writer,
            writer_epoch: input.epoch,
            writer_seq: input.seq,
            object_size: bytes.len() as u64,
            content_hash,
            sample_count: input.records.len() as u64,
            series_count: streams,
            min_event_ts_ns: input.records.iter().map(|r| r.ts_ns).min().unwrap(),
            max_event_ts_ns: input.records.iter().map(|r| r.ts_ns).max().unwrap(),
            min_ingest_ts_ns: created,
            max_ingest_ts_ns: created,
            segment_format_version: u32::from(footer::VERSION),
            created_unix_ns: created,
            ingest_hour_bucket: HOUR,
        })
        .expect("commit record");
        store
            .put(&data_key(input), bytes, PutOptions::default())
            .await
            .expect("put L0");
        let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
        store
            .put(&commit_key, record::encode(&rec), PutOptions::default())
            .await
            .expect("put commit");
    }
    Bucket::new(th, Signal::Logs, SHARD, HOUR)
}

fn clock() -> FixedClock {
    FixedClock::new((i64::from(HOUR) + 4) * NS_PER_HOUR)
}

/// Writes the bucket's published L1 parts to `dir`; returns how many.
async fn export_parts(store: &MemoryStore, bucket: &Bucket, dir: &Path) -> usize {
    let listing = ravel_maintain::read::list_bucket(store, bucket)
        .await
        .expect("list bucket");
    let rec_key = listing
        .compaction_record_keys
        .first()
        .expect("compaction record");
    let got = store
        .get(rec_key, GetRange::Full)
        .await
        .expect("get record");
    let crec = record::decode_compaction(got.data.as_ref()).expect("decode record");
    for p in &crec.parts {
        let key = keys::reconstruct_l1_part_key(&crec, p).expect("part key");
        let data = store
            .get(&key, GetRange::Full)
            .await
            .expect("get part")
            .data;
        std::fs::write(dir.join(format!("l1-{:05}.rseg", p.part_index)), &data)
            .expect("write part");
    }
    crec.parts.len()
}

fn assert_parity(report: &RunReport, inputs: &[FixtureInput]) {
    let rows: u64 = inputs.iter().map(|i| i.records.len() as u64).sum();
    let p = &report.doc["parity"];
    assert_eq!(p["ran"], true);
    assert_eq!(p["sequence_match"], true, "{p}");
    assert_eq!(p["multiset_match"], true, "{p}");
    assert_eq!(p["rows_compared"], rows);
    assert_eq!(p["streams_compared"], STREAMS);
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert!(
        report.doc["writer_settings"]["source"]
            .as_str()
            .unwrap()
            .starts_with("recovered from L1 part l1-00000.rseg")
    );
}

#[test]
fn matches_a_one_level_merge_row_for_row() {
    let inputs = fixture_inputs(None);
    let d = dirs();
    write_l0_dir(&inputs, &d.l0);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let parts = rt.block_on(async {
        let store = MemoryStore::new();
        let bucket = seed(&store, &inputs).await;
        let config = CompactorConfig {
            rlog_l1_part_memory_target_bytes: Some(64 << 10),
            ..CompactorConfig::default()
        };
        match compact_bucket(&store, &clock(), &config, &bucket)
            .await
            .expect("compact")
        {
            CompactionOutcome::Compacted { .. } => {}
            other => panic!("did not compact: {other:?}"),
        }
        export_parts(&store, &bucket, &d.l1).await
    });
    assert!(parts > 1, "{parts} parts");
    let mut opts = small_options(&d, 2);
    opts.l1_dir = Some(d.l1.clone());
    let report = proto::run(&opts).expect("run");
    assert_parity(&report, &inputs);
}

#[test]
fn matches_a_two_level_merge_row_for_row() {
    let inputs = fixture_inputs_with(None, RlogConfig::default().block_target_records);
    let d = dirs();
    write_l0_dir(&inputs, &d.l0);
    let merge_scratch = d.scratch.join("merge");
    std::fs::create_dir_all(&merge_scratch).expect("mkdir");
    let two_level = |ceiling: u64, run_target: u64, workers: usize| CompactorConfig {
        rlog_l1_part_memory_target_bytes: Some(4096),
        merge_resident_ceiling_bytes: Some(ceiling),
        rlog_run_memory_target_bytes: run_target,
        scratch_dir: Some(merge_scratch.clone()),
        level1_workers: Some(workers),
        geometry_floor_decoded_rows: 0,
        ..CompactorConfig::default()
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let ledger = RequestLedger::new();
    rt.block_on(async {
        let probe = MemoryStore::new();
        let bucket = seed(&probe, &inputs).await;
        let per_input = match compact_bucket(
            &probe,
            &clock(),
            &two_level(8 << 10, (8 << 10) - 1, 1),
            &bucket,
        )
        .await
        .expect("a refusal is an outcome")
        {
            CompactionOutcome::TwoLevelUnsupported {
                check:
                    ravel_maintain::error::TwoLevelCheck::GroupSize {
                        per_input_bytes, ..
                    },
                ..
            } => per_input_bytes,
            other => panic!("expected a group-size refusal, got {other:?}"),
        };
        let store = MemoryStore::new();
        let bucket = seed(&store, &inputs).await;
        // Small run blocks keep the hot stream's level-2 estimate to its own
        // rows rather than every run block it shares.
        let config = CompactorConfig {
            request_ledger: Some(ledger.clone()),
            rlog_run_block_target_records: 16,
            ..two_level(24 * per_input, per_input, 4)
        };
        match compact_bucket(&store, &clock(), &config, &bucket)
            .await
            .expect("compact")
        {
            CompactionOutcome::Compacted { .. } => {}
            other => panic!("did not compact: {other:?}"),
        }
        export_parts(&store, &bucket, &d.l1).await
    });
    let merge = ledger.report();
    assert!(merge.scratch_write_bytes > 0, "{merge:?}");
    assert!(merge.level2_passes > 0, "{merge:?}");
    let mut opts = small_options(&d, 1);
    opts.l1_dir = Some(d.l1.clone());
    let report = proto::run(&opts).expect("run");
    assert_parity(&report, &inputs);
}

#[test]
fn the_binary_prints_one_json_report_last() {
    let inputs = fixture_inputs(None);
    let d = dirs();
    write_l0_dir(&inputs, &d.l0);
    let out_dir = d.scratch.join("out");
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_rlog_scatter_proto"))
        .args(["--l0-dir", d.l0.to_str().unwrap()])
        .args(["--scratch-dir", d.scratch.to_str().unwrap()])
        .args(["--out-dir", out_dir.to_str().unwrap()])
        .args([
            "--threads",
            "2",
            "--range-rows",
            "300",
            "--fragment-rows",
            "7",
        ])
        .args(["--part-target-bytes", "65536"])
        .output()
        .expect("run binary");
    let stdout = String::from_utf8(out.stdout).expect("utf-8");
    assert_eq!(
        out.status.code(),
        Some(0),
        "{stdout}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let last = stdout.lines().last().expect("a line");
    let doc: serde_json::Value = serde_json::from_str(last).expect("JSON last");
    assert!(proto::stage_figure_failures(&doc).is_empty());
    assert_eq!(doc["failures"].as_array().map(Vec::len), Some(0));
    let parts = std::fs::read_dir(&out_dir).expect("out dir").count() as u64;
    assert_eq!(doc["encoded"]["parts"], parts);
    assert!(parts > 1);
    assert_eq!(stdout.lines().filter(|l| l.starts_with('{')).count(), 1);
}
