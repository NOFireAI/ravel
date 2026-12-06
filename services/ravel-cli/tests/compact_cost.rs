//! The cost lines `maintain compact-bucket` and `maintain compact-tenant`
//! print after `wall_time_ms` (issue #4905): process CPU, CPU per input
//! record, peak RSS and the two-level merge's per-level split, read from the
//! commands' real output over seeded RLOG buckets.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};

use bytes::Bytes;
use ravel_cli::maintain::{ClaimOptions, ScratchOptions, SignalArg, compact_tenant_to, compact_to};
use ravel_cli::store::{StoreKind, StoreSelection};
use ravel_commit::keys;
use ravel_commit::record::{self, NewCommitRecord};
use ravel_logseg::{AttrValue, LogRecord, ObjectIdentity, RlogConfig, RlogWriter};
use ravel_maintain::FixedClock;
use ravel_maintain::config::DEFAULT_MERGE_CURSOR_BUDGET_BYTES;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_types::{Signal, TenantId};
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
const TENANT: &str = "costbench";
const HOUR: u32 = 500_000;
const EPOCH: u64 = 1;
const MEMORY: StoreSelection = StoreSelection::explicit(StoreKind::Memory);

/// The two-level fixture of tests/compact_tenant.rs: 60 inputs of 2000 records
/// over 20 streams and 200 attribute keys, which the single-level merge
/// refuses under a resident ceiling of the default cursor budget over 60.
const TWO_LEVEL_INPUTS: u32 = 60;
const TWO_LEVEL_RECORDS_PER_INPUT: u32 = 2_000;
const STREAMS: u32 = 20;
const ATTR_KEYS: u32 = 200;
const ATTRS_PER_RECORD: u32 = 3;
const UNITS: u64 = 60;
const PART_TARGET: u64 = 16 * 1024 * 1024;
const HOST_MEMORY: u64 = 32 << 30;

const SINGLE_LEVEL_INPUTS: u32 = 3;
const SINGLE_LEVEL_RECORDS_PER_INPUT: u32 = 500;

/// On the two-level fixture the two levels hold most of the call's process
/// CPU (measured near 0.98).
const MIN_LEVELS_SHARE_OF_PROCESS_CPU: f64 = 0.5;

/// The share of the test's own process CPU reading around the call that the
/// reported `process_cpu_s` must reach. The call runs its merge on worker
/// threads, so a figure read from one thread's CPU clock falls far below it
/// (measured near 0.1).
const MIN_SHARE_OF_MEASURED_PROCESS_CPU: f64 = 0.8;

/// This process's CPU seconds, every thread, read independently of the code
/// under test.
fn test_process_cpu_s() -> f64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
    t.tv_sec as f64 + t.tv_nsec as f64 * 1e-9
}

/// The report reads peak RSS from /proc/self/status, so it has a value on
/// Linux and is `null` elsewhere.
fn assert_peak_rss(f: &BTreeMap<String, String>, text: &str) {
    if cfg!(target_os = "linux") {
        assert!(number(f, "peak_rss_bytes") > 0.0, "{text}");
    } else {
        assert_eq!(f["peak_rss_bytes"], "null", "{text}");
    }
}

/// Every figure the two-level report carries, each with a value.
const TWO_LEVEL_FIGURES: [&str; 13] = [
    "process_cpu_s",
    "cpu_us_per_input_record",
    "plan_wall_s",
    "plan_cpu_s",
    "level1_wall_s",
    "level1_cpu_s",
    "level1_cpu_us_per_record",
    "level2_wall_s",
    "level2_cpu_s",
    "level2_cpu_us_per_record",
    "publish_wall_s",
    "publish_cpu_s",
    "input_records",
];

/// The per-level figures, null unless one merge ran two-level.
const LEVEL_FIGURES: [&str; 10] = [
    "plan_wall_s",
    "plan_cpu_s",
    "level1_wall_s",
    "level1_cpu_s",
    "level1_cpu_us_per_record",
    "level2_wall_s",
    "level2_cpu_s",
    "level2_cpu_us_per_record",
    "publish_wall_s",
    "publish_cpu_s",
];

/// Process CPU counts every thread of the test binary, so the tests that
/// read it run one at a time.
static SERIAL: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(|| tokio::sync::Mutex::new(()));

fn now_ns() -> i64 {
    (i64::from(HOUR) + 2) * NS_PER_HOUR + 10 * 60 * 1_000_000_000
}

/// Seeds `inputs` L0 RLOG objects of `records_per_input` records each, with
/// their commit records, into `(shard, HOUR)`.
async fn seed_bucket(
    store: &dyn ObjectStoreBackend,
    shard: u32,
    inputs: u32,
    records_per_input: u32,
) {
    let th = TenantId::new(TENANT).hash();
    let base_ns = i64::from(HOUR) * NS_PER_HOUR + 1_000_000_000;
    let created = i64::from(HOUR) * NS_PER_HOUR + 2_000_000_000;
    for input in 0..inputs {
        let records: Vec<LogRecord> = (0..records_per_input)
            .map(|j| {
                let stream = j % STREAMS;
                let resource = vec![(
                    "service.name".to_string(),
                    AttrValue::Str(format!("svc{stream}")),
                )];
                let ts = base_ns + i64::from(j) * 1_000 + i64::from(input);
                LogRecord {
                    stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1", &[]),
                    stream_attrs: ravel_logseg::stream_attrs_bytes(&resource, "scope", "1", &[]),
                    ts_ns: ts,
                    observed_ts_ns: ts,
                    severity_num: 9,
                    severity_text: "INFO".into(),
                    body: format!("in{input} r{j}"),
                    trace_id: None,
                    span_id: None,
                    flags: 0,
                    attrs: (0..ATTRS_PER_RECORD)
                        .map(|t| {
                            let key = (j * ATTRS_PER_RECORD + t) % ATTR_KEYS;
                            (format!("a{key}"), AttrValue::I64(i64::from(j)))
                        })
                        .collect(),
                }
            })
            .collect();
        let writer_id = Uuid::from_u128((u128::from(shard) << 32) + u128::from(input) + 1);
        let identity = ObjectIdentity {
            tenant_hash: th.0,
            shard,
            writer_id: writer_id.into_bytes(),
            writer_epoch: EPOCH,
            writer_seq: 1,
        };
        let mut writer = RlogWriter::new(RlogConfig::default(), identity);
        for r in &records {
            writer.push(r.clone()).expect("push");
        }
        let bytes = Bytes::from(writer.finish().expect("finish L0"));
        let rec = record::build(NewCommitRecord {
            tenant_hash: th,
            signal: Signal::Logs,
            shard,
            writer_id,
            writer_epoch: EPOCH,
            writer_seq: 1,
            object_size: bytes.len() as u64,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            sample_count: records.len() as u64,
            series_count: u64::from(STREAMS),
            min_event_ts_ns: records.first().expect("records").ts_ns,
            max_event_ts_ns: records.last().expect("records").ts_ns,
            min_ingest_ts_ns: created,
            max_ingest_ts_ns: created,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            created_unix_ns: created,
            ingest_hour_bucket: HOUR,
        })
        .expect("build commit record");
        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        store
            .put(&data_key, bytes, PutOptions::default())
            .await
            .expect("put data object");
        let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
        store
            .put(&commit_key, record::encode(&rec), PutOptions::default())
            .await
            .expect("put commit record");
    }
}

fn two_level_scratch(dir: &std::path::Path) -> ScratchOptions {
    ScratchOptions {
        scratch_dir: Some(dir.to_path_buf()),
        level1_workers: Some(1),
        merge_resident_ceiling_bytes: Some(DEFAULT_MERGE_CURSOR_BUDGET_BYTES / UNITS),
        geometry_floor_decoded_rows: Some(0),
        ..ScratchOptions::default()
    }
}

async fn compact_bucket_text(
    store: Arc<dyn ObjectStoreBackend>,
    scratch: &ScratchOptions,
) -> String {
    let mut out: Vec<u8> = Vec::new();
    compact_to(
        &mut out,
        store,
        MEMORY,
        TENANT,
        SignalArg::Logs,
        0,
        HOUR,
        false,
        None,
        Some(PART_TARGET),
        None,
        None,
        Some(HOST_MEMORY),
        FixedClock::new(now_ns()),
        &ClaimOptions::fresh(),
        scratch,
    )
    .await
    .expect("compact-bucket exits zero");
    String::from_utf8(out).expect("utf-8")
}

async fn compact_tenant_text(
    store: Arc<dyn ObjectStoreBackend>,
    shards: u32,
    bucket_concurrency: usize,
    scratch: &ScratchOptions,
) -> String {
    let mut out: Vec<u8> = Vec::new();
    compact_tenant_to(
        &mut out,
        store,
        MEMORY,
        TENANT,
        SignalArg::Logs,
        Some(shards),
        Some(HOUR),
        Some(HOUR),
        false,
        None,
        Some(PART_TARGET),
        None,
        None,
        bucket_concurrency,
        None,
        Some(HOST_MEMORY),
        now_ns(),
        &ClaimOptions::fresh(),
        scratch,
    )
    .await
    .expect("compact-tenant exits zero");
    String::from_utf8(out).expect("utf-8")
}

/// Every `name: value` line of `text`, refusing a name printed twice.
fn figures(text: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for line in text.lines() {
        if let Some((name, value)) = line.split_once(": ") {
            let prior = map.insert(name.to_string(), value.to_string());
            assert!(prior.is_none(), "{name} printed twice: {text}");
        }
    }
    map
}

fn number(figures: &BTreeMap<String, String>, name: &str) -> f64 {
    let value = figures
        .get(name)
        .unwrap_or_else(|| panic!("{name} is printed: {figures:?}"));
    value
        .parse()
        .unwrap_or_else(|_| panic!("{name} has a value, got {value:?}"))
}

/// The two-level report's figures: every one present with a value, process
/// CPU inside the test's own reading around the call (`measured_cpu_s`) and
/// at least the stated share of it, the levels inside process CPU and holding
/// at least the stated share of it, and the per-record figures divided by the
/// fixture's input records exactly.
fn assert_two_level_figures(text: &str, measured_cpu_s: f64) {
    let f = figures(text);
    for name in TWO_LEVEL_FIGURES {
        let v = number(&f, name);
        assert!(v.is_finite() && v >= 0.0, "{name}: {v}: {text}");
    }
    assert!(!f.contains_key("level_split"), "{text}");
    assert_peak_rss(&f, text);
    let records = u64::from(TWO_LEVEL_INPUTS * TWO_LEVEL_RECORDS_PER_INPUT);
    assert_eq!(f["input_records"], records.to_string(), "{text}");
    let process = number(&f, "process_cpu_s");
    let level1 = number(&f, "level1_cpu_s");
    let level2 = number(&f, "level2_cpu_s");
    assert!(
        process <= measured_cpu_s,
        "{process} > {measured_cpu_s}: {text}"
    );
    assert!(
        process >= MIN_SHARE_OF_MEASURED_PROCESS_CPU * measured_cpu_s,
        "process_cpu_s {process} is below the share of the {measured_cpu_s} s the test \
         measured around the call: {text}"
    );
    assert!(level1 > 0.0 && level2 > 0.0, "{text}");
    assert!(level1 + level2 <= process, "{text}");
    assert!(
        level1 + level2 >= MIN_LEVELS_SHARE_OF_PROCESS_CPU * process,
        "the levels hold {} of {process} process CPU s: {text}",
        level1 + level2
    );
    assert!(
        number(&f, "plan_cpu_s") + level1 + level2 + number(&f, "publish_cpu_s") <= process,
        "{text}"
    );
    assert_peak_rss(&f, text);
    let per_record = |cpu: f64| (cpu * 1e6 / records as f64).to_bits();
    assert_eq!(
        number(&f, "cpu_us_per_input_record").to_bits(),
        per_record(process)
    );
    assert_eq!(
        number(&f, "level1_cpu_us_per_record").to_bits(),
        per_record(level1)
    );
    assert_eq!(
        number(&f, "level2_cpu_us_per_record").to_bits(),
        per_record(level2)
    );
    eprintln!(
        "two-level cost: process_cpu_s={process} level1_cpu_s={level1} level2_cpu_s={level2} \
         plan_cpu_s={} publish_cpu_s={} cpu_us_per_input_record={}",
        f["plan_cpu_s"], f["publish_cpu_s"], f["cpu_us_per_input_record"]
    );
}

/// compact-bucket over a bucket that routes two-level prints every cost line
/// with a value, after `wall_time_ms`.
///
/// Distinguishing: with `process_cpu_s` in src/compact_cost.rs reading
/// `ClockId::ThreadCPUTime`, the figure covers one thread while the merge runs
/// on worker threads, and the measured-share assertion fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compact_bucket_prints_the_two_level_split() {
    let _serial = SERIAL.lock().await;
    let mem = Arc::new(MemoryStore::new());
    seed_bucket(
        mem.as_ref(),
        0,
        TWO_LEVEL_INPUTS,
        TWO_LEVEL_RECORDS_PER_INPUT,
    )
    .await;
    let scratch = tempfile::tempdir().expect("scratch dir");
    let cpu0 = test_process_cpu_s();
    let text = compact_bucket_text(mem, &two_level_scratch(scratch.path())).await;
    let measured = test_process_cpu_s() - cpu0;
    assert!(text.contains("\noutcome: Compacted\ntwo_level: "), "{text}");
    let tail = text
        .split_once("\nwall_time_ms: ")
        .map(|(_, tail)| tail)
        .expect("wall_time_ms is printed");
    assert!(
        tail.contains("\nprocess_cpu_s: "),
        "cost lines follow wall_time_ms: {text}"
    );
    assert_two_level_figures(&text, measured);
}

/// compact-tenant over one two-level bucket prints the same split.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compact_tenant_prints_the_two_level_split_for_one_bucket() {
    let _serial = SERIAL.lock().await;
    let mem = Arc::new(MemoryStore::new());
    seed_bucket(
        mem.as_ref(),
        0,
        TWO_LEVEL_INPUTS,
        TWO_LEVEL_RECORDS_PER_INPUT,
    )
    .await;
    let scratch = tempfile::tempdir().expect("scratch dir");
    let cpu0 = test_process_cpu_s();
    let text =
        compact_tenant_text(mem, 1, UNITS as usize, &two_level_scratch(scratch.path())).await;
    let measured = test_process_cpu_s() - cpu0;
    assert!(text.contains("\ncompacted: 1\n"), "{text}");
    assert!(
        text.contains("\nwall_time_ms: ") && text.contains("\nprocess_cpu_s: "),
        "{text}"
    );
    assert_two_level_figures(&text, measured);
}

/// A single-level compaction prints process CPU and CPU per input record with
/// values and every per-level figure null, with the reason.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_single_level_compaction_prints_null_levels() {
    let _serial = SERIAL.lock().await;
    let mem = Arc::new(MemoryStore::new());
    seed_bucket(
        mem.as_ref(),
        0,
        SINGLE_LEVEL_INPUTS,
        SINGLE_LEVEL_RECORDS_PER_INPUT,
    )
    .await;
    let text = compact_bucket_text(mem, &ScratchOptions::default()).await;
    assert!(text.contains("\noutcome: Compacted\n"), "{text}");
    assert!(!text.contains("\ntwo_level: "), "{text}");
    let f = figures(&text);
    let records = u64::from(SINGLE_LEVEL_INPUTS * SINGLE_LEVEL_RECORDS_PER_INPUT);
    assert_eq!(f["input_records"], records.to_string(), "{text}");
    let process = number(&f, "process_cpu_s");
    assert!(process > 0.0, "{text}");
    assert_eq!(
        number(&f, "cpu_us_per_input_record").to_bits(),
        (process * 1e6 / records as f64).to_bits()
    );
    assert_peak_rss(&f, &text);
    for name in LEVEL_FIGURES {
        assert_eq!(f[name], "null", "{name}: {text}");
    }
    assert_eq!(
        f["level_split"], "null (the merge ran single-level)",
        "{text}"
    );
}

/// Two buckets in one compact-tenant call leave the split null and say why;
/// the process figures still print.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_merges_in_one_call_leave_the_split_null() {
    let _serial = SERIAL.lock().await;
    let mem = Arc::new(MemoryStore::new());
    for shard in 0..2 {
        seed_bucket(
            mem.as_ref(),
            shard,
            SINGLE_LEVEL_INPUTS,
            SINGLE_LEVEL_RECORDS_PER_INPUT,
        )
        .await;
    }
    let text = compact_tenant_text(mem, 2, 2, &ScratchOptions::default()).await;
    assert!(text.contains("\ncompacted: 2\n"), "{text}");
    let f = figures(&text);
    assert_eq!(
        f["input_records"],
        (2 * SINGLE_LEVEL_INPUTS * SINGLE_LEVEL_RECORDS_PER_INPUT).to_string()
    );
    assert!(number(&f, "process_cpu_s") > 0.0, "{text}");
    for name in LEVEL_FIGURES {
        assert_eq!(f[name], "null", "{name}: {text}");
    }
    assert!(
        f["level_split"].starts_with("null (2 bucket merges ran"),
        "{text}"
    );
}
