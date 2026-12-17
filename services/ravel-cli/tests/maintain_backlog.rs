//! `maintain backlog` (issue #4903): row-level compaction backlog per
//! (shard, hour) from commit and compaction records.
//!
//! The counting tests drive `ravel_cli::backlog::backlog`, the function the
//! subcommand calls, on a `MemoryStore`. The last test runs the real binary
//! against the fake GCS endpoint and checks every field of the `--json`
//! output.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Command;
use std::sync::Arc;

use bytes::Bytes;
use ravel_cli::backlog::{BacklogOptions, BacklogReport, BucketBacklog, backlog};
use ravel_cli::maintain::SignalArg;
use ravel_commit::erasure::{
    compute_compaction_input_set_hash, compute_superseding_compaction_input_set_hash,
};
use ravel_commit::{keys, record};
use ravel_maintain::Bucket;
use ravel_maintain::config::{CompactorConfig, LATE_COMMIT_SETTLE_NS, NS_PER_HOUR};
use ravel_object_store::gcs::fake::FakeGcs;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_proto::commit::v1::{CompactionInputIdentity, CompactionRecord};
use ravel_types::{Signal, TenantHash, TenantId};
use serde_json::Value;
use uuid::Uuid;

const TENANT: &str = "backlog-tenant";
const HOUR: u32 = 490_000;
const WRITER: &str = "6f1c1f9e-0d2a-4c55-9a43-1b6f2d1e7a10";

fn tenant_hash() -> TenantHash {
    TenantId::new(TENANT).hash()
}

/// When `hour` becomes plannable under the default compactor config.
fn plannable_at(hour: u32) -> i64 {
    Bucket::new(tenant_hash(), Signal::Logs, 0, hour)
        .late_commit_cutoff_ns(&CompactorConfig::default())
        + LATE_COMMIT_SETTLE_NS
}

/// The late-commit cutoff of `hour`, in unix milliseconds.
fn cutoff_ms(hour: u32) -> u64 {
    let ns = Bucket::new(tenant_hash(), Signal::Logs, 0, hour)
        .late_commit_cutoff_ns(&CompactorConfig::default());
    u64::try_from(ns / 1_000_000).unwrap()
}

/// A stamp inside `hour`, in unix milliseconds: on time.
fn on_time_ms(hour: u32) -> u64 {
    u64::from(hour) * 3_600_000 + 1_000
}

fn commit_bytes(shard: u32, hour: u32, seq: u64, rows: u64) -> (String, Bytes) {
    let rec = record::build(record::NewCommitRecord {
        tenant_hash: tenant_hash(),
        signal: Signal::Logs,
        shard,
        writer_id: Uuid::parse_str(WRITER).unwrap(),
        writer_epoch: 1,
        writer_seq: seq,
        object_size: 100,
        content_hash: [seq as u8; 32],
        sample_count: rows,
        series_count: 1,
        min_event_ts_ns: 0,
        max_event_ts_ns: 0,
        min_ingest_ts_ns: 0,
        max_ingest_ts_ns: 0,
        segment_format_version: 1,
        created_unix_ns: i64::from(hour) * NS_PER_HOUR + 1,
        ingest_hour_bucket: hour,
    })
    .unwrap();
    (
        keys::commit_key_for_record(&rec).unwrap(),
        record::encode(&rec),
    )
}

fn input(seq: u64) -> CompactionInputIdentity {
    CompactionInputIdentity {
        writer_id: WRITER.to_string(),
        writer_epoch: 1,
        writer_seq: seq,
    }
}

/// A compaction record naming `seqs`; version 2 when `supersedes` is set.
fn compaction_bytes(
    shard: u32,
    hour: u32,
    seqs: &[u64],
    supersedes: Option<&str>,
) -> (String, Bytes) {
    let inputs: Vec<_> = seqs.iter().copied().map(input).collect();
    let (format_version, hash) = match supersedes {
        Some(prev) => (
            2,
            compute_superseding_compaction_input_set_hash(&inputs, prev),
        ),
        None => (1, compute_compaction_input_set_hash(&inputs)),
    };
    let key = keys::compaction_record_key(
        &tenant_hash(),
        Signal::Logs,
        shard,
        hour,
        &hex::encode(&hash[..8]),
    )
    .unwrap();
    let rec = CompactionRecord {
        format_version,
        tenant_hash: tenant_hash().0.to_vec(),
        signal: ravel_commit::signal::to_proto(Signal::Logs) as i32,
        shard,
        ingest_hour_bucket: hour,
        level: 1,
        inputs,
        input_set_hash: hash.to_vec(),
        parts: Vec::new(),
        created_unix_ns: 0,
        superseded_record_key: supersedes.unwrap_or_default().to_string(),
        count_index: None,
    };
    (key, record::encode_compaction(&rec))
}

struct Fixture {
    store: Arc<MemoryStore>,
    bytes_written: u64,
}

impl Fixture {
    fn new(store: MemoryStore) -> Self {
        Fixture {
            store: Arc::new(store),
            bytes_written: 0,
        }
    }

    async fn put(&mut self, (key, data): (String, Bytes), stamp_ms: u64) -> String {
        self.store.set_clock_ms(stamp_ms);
        self.bytes_written += data.len() as u64;
        self.store
            .put(&key, data, PutOptions::default())
            .await
            .unwrap();
        key
    }

    async fn commit(&mut self, shard: u32, hour: u32, seq: u64, rows: u64) -> String {
        self.put(commit_bytes(shard, hour, seq, rows), on_time_ms(hour))
            .await
    }

    async fn compaction(
        &mut self,
        shard: u32,
        hour: u32,
        seqs: &[u64],
        supersedes: Option<&str>,
    ) -> String {
        self.put(
            compaction_bytes(shard, hour, seqs, supersedes),
            on_time_ms(hour) + 7_200_000,
        )
        .await
    }

    async fn run(&self, now_ns: i64) -> BacklogReport {
        self.run_with(options(now_ns)).await
    }

    async fn run_with(&self, opts: BacklogOptions) -> BacklogReport {
        let store: Arc<dyn ObjectStoreBackend> = self.store.clone();
        backlog(store, &opts).await.unwrap()
    }
}

fn options(now_ns: i64) -> BacklogOptions {
    BacklogOptions {
        tenant: TENANT.to_string(),
        signal: SignalArg::Logs,
        signal_defaulted: true,
        from_hour: None,
        to_hour: None,
        now_ns,
        cache_file: None,
        get_concurrency: 4,
    }
}

/// Three commit records of 5, 7 and 11 rows; a winning compaction record
/// names the first two.
async fn partial_hour(fixture: &mut Fixture) {
    fixture.commit(0, HOUR, 1, 5).await;
    fixture.commit(0, HOUR, 2, 7).await;
    fixture.commit(0, HOUR, 3, 11).await;
    fixture.compaction(0, HOUR, &[1, 2], None).await;
}

fn only_bucket(report: &BacklogReport) -> &BucketBacklog {
    assert_eq!(report.buckets.len(), 1, "{report:#?}");
    &report.buckets[0]
}

/// The split identity, for every untombstoned bucket: on-time committed rows
/// are on-time superseded + eligible outstanding + unsealed + stranded. No
/// fixture here has a compaction record name a late record, so every
/// superseded row is on time.
fn assert_split(report: &BacklogReport) {
    for b in report.buckets.iter().filter(|b| !b.tombstoned) {
        assert_eq!(
            b.committed_rows,
            b.superseded_rows + b.eligible_outstanding_rows + b.unsealed_rows + b.stranded_rows,
            "split identity: {b:#?}"
        );
    }
}

/// A rewrite record key in `hour`; the report lists it and never reads it.
fn rewrite_key(shard: u32, hour: u32) -> String {
    keys::rewrite_record_key(
        &tenant_hash(),
        Signal::Logs,
        shard,
        hour,
        "00000000000000aa",
    )
    .unwrap()
}

/// A sealed hour whose winner names two of three inputs: committed 23,
/// superseded 12, and the third record's 11 rows stranded, because the
/// compactor's listing gate refuses an hour that holds a compaction record.
/// The cold run's requests are pinned too.
#[tokio::test]
async fn sealed_hour_counts_rows_the_winner_names() {
    let mut fixture = Fixture::new(MemoryStore::new());
    partial_hour(&mut fixture).await;
    let since = plannable_at(HOUR);
    let report = fixture.run(since + 90 * 1_000_000_000).await;
    assert_split(&report);

    let expected = BucketBacklog {
        shard: 0,
        hour: HOUR,
        commit_records: 3,
        committed_rows: 23,
        late_commit_records: 0,
        late_rows: 0,
        compaction_records: 1,
        winning_compaction_records: 1,
        superseded_rows: 12,
        superseded_inputs_unlisted: 0,
        eligible_outstanding_rows: 0,
        unsealed_rows: 0,
        stranded_rows: 11,
        sealed: true,
        plannable_since_ns: Some(since),
        oldest_eligible_age_s: None,
        rewrite_records: 0,
        tombstoned: false,
    };
    assert_eq!(only_bucket(&report), &expected);
    assert_eq!(report.totals.committed_rows, 23);
    assert_eq!(report.totals.superseded_rows, 12);
    assert_eq!(report.totals.eligible_outstanding_rows, 0);
    assert_eq!(report.totals.stranded_rows, 11);
    assert_eq!(report.totals.oldest_eligible_age_s, None);
    // A shard whose only outstanding rows are stranded has no eligible hour.
    assert_eq!(report.shards.len(), 1);
    assert_eq!(report.shards[0].eligible_outstanding_rows, 0);
    assert_eq!(report.shards[0].stranded_rows, 11);
    assert_eq!(report.shards[0].oldest_eligible_hour, None);
    assert_eq!(report.shards[0].oldest_eligible_age_s, None);
    assert_eq!(report.requests.list_pages, 1);
    assert_eq!(report.requests.get, 4);
    assert_eq!(report.requests.cache_hits, 0);
    assert_eq!(report.requests.bytes_read, fixture.bytes_written);
    assert_eq!(report.notice, None);
}

/// The same bucket listed two keys per page gives the same counts over three
/// LIST pages (two full pages, then the empty one that ends the listing).
#[tokio::test]
async fn paginated_listing_gives_the_same_counts() {
    let mut fixture = Fixture::new(MemoryStore::with_page_size(2));
    partial_hour(&mut fixture).await;
    let report = fixture.run(plannable_at(HOUR)).await;
    assert_split(&report);
    let bucket = only_bucket(&report);
    assert_eq!(bucket.committed_rows, 23);
    assert_eq!(bucket.superseded_rows, 12);
    assert_eq!(bucket.eligible_outstanding_rows, 0);
    assert_eq!(bucket.stranded_rows, 11);
    assert_eq!(bucket.oldest_eligible_age_s, None);
    assert_eq!(report.requests.list_pages, 3);
    assert_eq!(report.requests.get, 4);
}

/// A version 2 record copies its predecessor's inputs; the chain supersedes
/// those rows once, and only the head of the chain wins.
#[tokio::test]
async fn superseding_chain_counts_rows_once() {
    let mut fixture = Fixture::new(MemoryStore::new());
    partial_hour(&mut fixture).await;
    let (v1_key, _) = compaction_bytes(0, HOUR, &[1, 2], None);
    fixture.compaction(0, HOUR, &[1, 2], Some(&v1_key)).await;
    let report = fixture.run(plannable_at(HOUR)).await;
    assert_split(&report);
    let bucket = only_bucket(&report);
    assert_eq!(bucket.compaction_records, 2);
    assert_eq!(bucket.winning_compaction_records, 1);
    assert_eq!(bucket.committed_rows, 23);
    assert_eq!(bucket.superseded_rows, 12);
    assert_eq!(bucket.eligible_outstanding_rows, 0);
    assert_eq!(bucket.stranded_rows, 11);
}

/// A sealed hour with commit records and no compaction or rewrite record:
/// every on-time row is eligible and none is stranded.
#[tokio::test]
async fn sealed_hour_without_records_is_all_eligible() {
    let mut fixture = Fixture::new(MemoryStore::new());
    fixture.commit(0, HOUR, 1, 5).await;
    fixture.commit(0, HOUR, 2, 7).await;
    fixture.commit(0, HOUR, 3, 11).await;
    let since = plannable_at(HOUR);
    let report = fixture.run(since + 30 * 1_000_000_000).await;
    assert_split(&report);
    let bucket = only_bucket(&report);
    assert_eq!(bucket.committed_rows, 23);
    assert_eq!(bucket.superseded_rows, 0);
    assert_eq!(bucket.eligible_outstanding_rows, 23);
    assert_eq!(bucket.stranded_rows, 0);
    assert_eq!(bucket.oldest_eligible_age_s, Some(30));
    assert_eq!(report.shards[0].oldest_eligible_hour, Some(HOUR));
    assert_eq!(report.totals.stranded_rows, 0);
}

/// A sealed hour holding only a rewrite record: the compactor's listing gate
/// returns RewritePresent, so its unnamed on-time rows are stranded, and the
/// shard has no eligible hour.
#[tokio::test]
async fn rewrite_record_strands_unnamed_rows() {
    let mut fixture = Fixture::new(MemoryStore::new());
    fixture.commit(0, HOUR, 1, 5).await;
    fixture.commit(0, HOUR, 2, 7).await;
    fixture
        .put(
            (rewrite_key(0, HOUR), Bytes::from_static(b"unread")),
            on_time_ms(HOUR) + 7_200_000,
        )
        .await;
    let report = fixture.run(plannable_at(HOUR)).await;
    assert_split(&report);
    let bucket = only_bucket(&report);
    assert_eq!(bucket.rewrite_records, 1);
    assert_eq!(bucket.compaction_records, 0);
    assert_eq!(bucket.committed_rows, 12);
    assert_eq!(bucket.superseded_rows, 0);
    assert_eq!(bucket.eligible_outstanding_rows, 0);
    assert_eq!(bucket.stranded_rows, 12);
    assert_eq!(bucket.oldest_eligible_age_s, None);
    assert_eq!(report.shards[0].oldest_eligible_hour, None);
    assert_eq!(report.totals.stranded_rows, 12);
    assert_eq!(report.requests.get, 2);
}

/// Two overlapping compaction records: the winner rule keeps one, and a row
/// only the loser names is stranded, not superseded and not eligible.
#[tokio::test]
async fn row_named_only_by_a_losing_record_is_stranded() {
    let mut fixture = Fixture::new(MemoryStore::new());
    fixture.commit(0, HOUR, 1, 5).await;
    fixture.commit(0, HOUR, 2, 7).await;
    fixture.commit(0, HOUR, 3, 11).await;
    fixture.commit(0, HOUR, 4, 13).await;
    fixture.compaction(0, HOUR, &[1, 2, 3], None).await;
    fixture.compaction(0, HOUR, &[3, 4], None).await;
    let report = fixture.run(plannable_at(HOUR)).await;
    assert_split(&report);
    let bucket = only_bucket(&report);
    assert_eq!(bucket.compaction_records, 2);
    assert_eq!(bucket.winning_compaction_records, 1);
    assert_eq!(bucket.committed_rows, 36);
    assert_eq!(bucket.superseded_rows, 23);
    assert_eq!(bucket.eligible_outstanding_rows, 0);
    assert_eq!(bucket.stranded_rows, 13);
}

/// A version 2 record whose inputs differ from its predecessor's is refused
/// by the winner rule, so the report fails rather than guessing.
#[tokio::test]
async fn superseding_record_with_different_inputs_fails() {
    let mut fixture = Fixture::new(MemoryStore::new());
    partial_hour(&mut fixture).await;
    let (v1_key, _) = compaction_bytes(0, HOUR, &[1, 2], None);
    fixture.compaction(0, HOUR, &[1, 2, 3], Some(&v1_key)).await;
    let store: Arc<dyn ObjectStoreBackend> = fixture.store.clone();
    let err = backlog(store, &options(plannable_at(HOUR)))
        .await
        .expect_err("an input mismatch down a chain is refused");
    assert!(
        err.to_string().contains(&format!(
            "resolving compaction records of shard 0 hour {HOUR}"
        )),
        "{err:#}"
    );
}

/// A commit record stamped at the late-commit cutoff counts in late_rows and
/// not in committed or eligible rows.
#[tokio::test]
async fn late_record_is_not_eligible() {
    let mut fixture = Fixture::new(MemoryStore::new());
    fixture.commit(0, HOUR, 1, 5).await;
    fixture
        .put(commit_bytes(0, HOUR, 2, 7), cutoff_ms(HOUR))
        .await;
    let report = fixture.run(plannable_at(HOUR)).await;
    assert_split(&report);
    let bucket = only_bucket(&report);
    assert_eq!(bucket.commit_records, 2);
    assert_eq!(bucket.committed_rows, 5);
    assert_eq!(bucket.late_commit_records, 1);
    assert_eq!(bucket.late_rows, 7);
    assert_eq!(bucket.eligible_outstanding_rows, 5);
    assert_eq!(report.totals.late_rows, 7);
    assert_eq!(report.totals.eligible_outstanding_rows, 5);
}

/// One nanosecond before the hour is plannable its rows are unsealed; at
/// that instant they become eligible.
#[tokio::test]
async fn unsealed_hour_is_not_eligible() {
    let mut fixture = Fixture::new(MemoryStore::new());
    fixture.commit(0, HOUR, 1, 5).await;
    fixture.commit(0, HOUR, 2, 7).await;
    let since = plannable_at(HOUR);

    let report = fixture.run(since - 1).await;
    assert_split(&report);
    let bucket = only_bucket(&report);
    assert!(!bucket.sealed);
    assert_eq!(bucket.plannable_since_ns, None);
    assert_eq!(bucket.committed_rows, 12);
    assert_eq!(bucket.unsealed_rows, 12);
    assert_eq!(bucket.eligible_outstanding_rows, 0);
    assert_eq!(bucket.oldest_eligible_age_s, None);
    assert_eq!(report.shards[0].oldest_eligible_hour, None);
    assert_eq!(report.totals.oldest_eligible_age_s, None);

    let report = fixture.run(since).await;
    assert_split(&report);
    let bucket = only_bucket(&report);
    assert!(bucket.sealed);
    assert_eq!(bucket.plannable_since_ns, Some(since));
    assert_eq!(bucket.unsealed_rows, 0);
    assert_eq!(bucket.eligible_outstanding_rows, 12);
}

/// Each shard reports its own oldest eligible hour. Shard 1's older hour is
/// fully compacted, so its oldest eligible hour is the later one.
#[tokio::test]
async fn shards_report_their_own_oldest_eligible_hour() {
    let mut fixture = Fixture::new(MemoryStore::new());
    fixture.commit(0, HOUR, 1, 5).await;
    fixture.commit(0, HOUR + 1, 2, 7).await;
    fixture.commit(1, HOUR, 3, 11).await;
    fixture.compaction(1, HOUR, &[3], None).await;
    fixture.commit(1, HOUR + 1, 4, 13).await;
    let now = plannable_at(HOUR + 1) + 10 * 1_000_000_000;
    let report = fixture.run(now).await;
    assert_split(&report);

    assert_eq!(report.buckets.len(), 4);
    assert_eq!(report.shards.len(), 2);
    let shard0 = &report.shards[0];
    assert_eq!(shard0.shard, 0);
    assert_eq!(shard0.eligible_outstanding_rows, 12);
    assert_eq!(shard0.oldest_eligible_hour, Some(HOUR));
    assert_eq!(shard0.oldest_eligible_age_s, Some(3_610));
    let shard1 = &report.shards[1];
    assert_eq!(shard1.shard, 1);
    assert_eq!(shard1.eligible_outstanding_rows, 13);
    assert_eq!(shard1.oldest_eligible_hour, Some(HOUR + 1));
    assert_eq!(shard1.oldest_eligible_age_s, Some(10));
    assert_eq!(report.totals.oldest_eligible_age_s, Some(3_610));
    assert_eq!(report.totals.committed_rows, 36);
    assert_eq!(report.totals.superseded_rows, 11);
    assert_eq!(report.totals.eligible_outstanding_rows, 25);
}

/// Without an hour range only hours with a commit record are reported; with
/// one, an hour holding only a compaction record is reported too.
#[tokio::test]
async fn hour_range_selects_buckets() {
    let mut fixture = Fixture::new(MemoryStore::new());
    fixture.commit(0, HOUR, 1, 5).await;
    fixture.compaction(0, HOUR + 1, &[9], None).await;
    fixture.commit(0, HOUR + 2, 2, 7).await;
    let now = plannable_at(HOUR + 2);

    let report = fixture.run(now).await;
    assert_split(&report);
    let hours: Vec<u32> = report.buckets.iter().map(|b| b.hour).collect();
    assert_eq!(hours, vec![HOUR, HOUR + 2]);

    let mut opts = options(now);
    opts.from_hour = Some(HOUR + 1);
    opts.to_hour = Some(HOUR + 1);
    let report = fixture.run_with(opts).await;
    assert_split(&report);
    let bucket = only_bucket(&report);
    assert_eq!(bucket.hour, HOUR + 1);
    assert_eq!(bucket.compaction_records, 1);
    assert_eq!(bucket.superseded_inputs_unlisted, 1);
    assert_eq!(bucket.committed_rows, 0);
}

/// An empty report names the default signal it looked at.
#[tokio::test]
async fn empty_default_signal_says_what_it_chose() {
    let fixture = Fixture::new(MemoryStore::new());
    let report = fixture.run(plannable_at(HOUR)).await;
    assert_split(&report);
    assert!(report.buckets.is_empty());
    assert_eq!(report.signal, "logs");
    assert_eq!(report.signal_source, "default");
    let notice = report.notice.expect("an empty report carries a notice");
    assert!(notice.contains("signal logs (the default"), "{notice}");
    assert!(notice.contains("no logs buckets"), "{notice}");
}

/// With `--cache-file`, an unchanged bucket costs one LIST and no GET; one
/// new commit record costs exactly one GET; a record no longer listed drops
/// out of the file.
#[tokio::test]
async fn cache_file_gets_only_new_records() {
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("backlog-cache.json");
    let mut fixture = Fixture::new(MemoryStore::new());
    partial_hour(&mut fixture).await;
    let now = plannable_at(HOUR);
    let mut opts = options(now);
    opts.cache_file = Some(cache.clone());

    let cold = fixture.run_with(opts.clone()).await;
    assert_split(&cold);
    assert_eq!(cold.requests.list_pages, 1);
    assert_eq!(cold.requests.get, 4);
    assert_eq!(cold.requests.cache_hits, 0);
    assert_eq!(cold.requests.bytes_read, fixture.bytes_written);

    let warm = fixture.run_with(opts.clone()).await;
    assert_split(&warm);
    assert_eq!(warm.requests.list_pages, 1);
    assert_eq!(warm.requests.get, 0);
    assert_eq!(warm.requests.bytes_read, 0);
    assert_eq!(warm.requests.cache_hits, 4);
    assert_eq!(warm.buckets, cold.buckets);

    let (new_key, new_bytes) = commit_bytes(0, HOUR, 4, 13);
    let new_len = new_bytes.len() as u64;
    fixture.put((new_key, new_bytes), on_time_ms(HOUR)).await;
    let grown = fixture.run_with(opts.clone()).await;
    assert_split(&grown);
    assert_eq!(grown.requests.list_pages, 1);
    assert_eq!(grown.requests.get, 1);
    assert_eq!(grown.requests.bytes_read, new_len);
    assert_eq!(grown.requests.cache_hits, 4);
    assert_eq!(only_bucket(&grown).committed_rows, 36);
    assert_eq!(only_bucket(&grown).eligible_outstanding_rows, 0);
    assert_eq!(only_bucket(&grown).stranded_rows, 24);
    assert_split(&grown);

    let (swept, _) = commit_bytes(0, HOUR, 1, 5);
    fixture.store.delete(&swept).await.unwrap();
    let after_sweep = fixture.run_with(opts).await;
    assert_split(&after_sweep);
    assert_eq!(after_sweep.requests.get, 0);
    assert_eq!(after_sweep.requests.cache_hits, 4);
    assert_eq!(only_bucket(&after_sweep).superseded_inputs_unlisted, 1);
    let file: Value = serde_json::from_slice(&std::fs::read(&cache).unwrap()).unwrap();
    let entries = file["entries"].as_object().unwrap();
    assert_eq!(entries.len(), 4);
    assert!(!entries.contains_key(&swept));
}

fn require_fields(value: &Value, what: &str, fields: &[&str]) {
    let object = value
        .as_object()
        .unwrap_or_else(|| panic!("{what} is not an object: {value}"));
    for field in fields {
        assert!(object.contains_key(*field), "{what} lacks {field}: {value}");
    }
}

/// The real binary's `--json` output carries every bucket, shard, totals and
/// requests field, against a GCS endpoint as the benchmark runs it.
#[tokio::test(flavor = "multi_thread")]
async fn binary_json_carries_every_field() {
    let fake = FakeGcs::start("b").await.expect("fake GCS starts");
    fake.set_date_unix_secs(i64::try_from(on_time_ms(HOUR) / 1_000).unwrap());
    for (key, data) in [
        commit_bytes(0, HOUR, 1, 5),
        commit_bytes(0, HOUR, 2, 7),
        commit_bytes(0, HOUR, 3, 11),
        compaction_bytes(0, HOUR, &[1, 2], None),
    ] {
        fake.insert_object(&key, data);
    }
    let now = plannable_at(HOUR) + 90 * 1_000_000_000;
    let mut command = Command::new(env!("CARGO_BIN_EXE_ravel-cli"));
    command
        .args([
            "--store",
            "gcs",
            "--gcs-bucket",
            "b",
            "--gcs-endpoint",
            fake.endpoint(),
            "maintain",
            "backlog",
            "--tenant",
            TENANT,
            "--now-ns",
            &now.to_string(),
            "--json",
        ])
        .env("RAVEL_GCS_TEST_SKIP_SIGNATURE", "1")
        .env_remove("RAVEL_GCS_BUCKET");
    let output = tokio::task::spawn_blocking(move || command.output().expect("ravel-cli runs"))
        .await
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "stdout:\n{stdout}\nstderr:\n{stderr}"
    );
    let report: Value = serde_json::from_str(&stdout)
        .unwrap_or_else(|err| panic!("stdout is one JSON object ({err}):\n{stdout}"));

    require_fields(
        &report,
        "report",
        &[
            "tenant",
            "signal",
            "signal_source",
            "now_ns",
            "buckets",
            "shards",
            "totals",
            "requests",
        ],
    );
    let bucket = &report["buckets"][0];
    require_fields(
        bucket,
        "bucket",
        &[
            "shard",
            "hour",
            "committed_rows",
            "late_rows",
            "compaction_records",
            "superseded_rows",
            "eligible_outstanding_rows",
            "sealed",
            "plannable_since_ns",
            "oldest_eligible_age_s",
            "unsealed_rows",
            "stranded_rows",
        ],
    );
    require_fields(
        &report["shards"][0],
        "shard",
        &[
            "shard",
            "eligible_outstanding_rows",
            "stranded_rows",
            "oldest_eligible_hour",
            "oldest_eligible_age_s",
        ],
    );
    require_fields(
        &report["totals"],
        "totals",
        &[
            "committed_rows",
            "late_rows",
            "compaction_records",
            "superseded_rows",
            "eligible_outstanding_rows",
            "unsealed_rows",
            "stranded_rows",
            "oldest_eligible_age_s",
        ],
    );
    require_fields(
        &report["requests"],
        "requests",
        &["list_pages", "get", "bytes_read", "cache_hits"],
    );
    assert_eq!(bucket["committed_rows"], 23);
    assert_eq!(bucket["superseded_rows"], 12);
    assert_eq!(bucket["eligible_outstanding_rows"], 0);
    assert_eq!(bucket["stranded_rows"], 11);
    assert_eq!(bucket["oldest_eligible_age_s"], Value::Null);
    assert_eq!(report["totals"]["stranded_rows"], 11);
    assert_eq!(report["shards"][0]["stranded_rows"], 11);
    assert_eq!(report["requests"]["get"], 4);
    assert!(
        report["requests"].get("head").is_none(),
        "the command issues no HEAD, so requests carries no head field"
    );
}
