//! `ravel-cli erase verify` through the binary: the subcommand parses, prints
//! its report, and exits with the documented code. Against `--store memory`
//! a subprocess gets its own empty store, so the request has no records and
//! the answer is unknown (exit 3). The verified (exit 0) and failed (exit 4)
//! answers run against the fake S3 endpoint this crate's tests use, seeded
//! record by record. The verdict logic itself is tested on MemoryStore
//! fixtures in `ravel_cli::erase::verify_tests`.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[allow(clippy::expect_used, dead_code)]
#[path = "../src/fake_s3.rs"]
mod fake_s3;

use std::process::Command;

use bytes::Bytes;
use clap::Parser;
use ravel_cli::store;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_commit::{erasure, keys};
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_proto::catalog::v1::{SnapshotEntry, SnapshotHead, SnapshotPartRef};
use ravel_proto::commit::v1::{
    CommitRecord, CompactionInputIdentity, CompactionPart, ErasureBucketDrop, ErasureCompletion,
    ErasurePredicateMatcher, ErasureRequest, RewriteDrop, RewriteRecord,
};
use ravel_types::{Signal, TenantHash, TenantId};
use uuid::Uuid;

const REQUEST_ID: &str = "00000000-0000-0000-0000-000000005069";
const REQUEST: Uuid = Uuid::from_u128(0x5069);
const TENANT: &str = "acme";
const NS: i64 = 3_600_000_000_000;
/// 2020-10-21T07:00Z, the hour the fake endpoint stamps every object in.
const H_OLD: u32 = 445_351;
const ACK_NS: i64 = (H_OLD as i64 + 5) * NS;

fn tenant_hash() -> TenantHash {
    TenantId::new(TENANT).hash()
}

fn hour_ns(hour: u32) -> i64 {
    i64::from(hour) * NS
}

fn metrics() -> i32 {
    ravel_commit::signal::to_proto(Signal::Metrics) as i32
}

fn s3_flags(endpoint: &str) -> Vec<String> {
    [
        "--store",
        "s3",
        "--s3-bucket",
        "ravel-test",
        "--s3-endpoint",
        endpoint,
        "--s3-access-key",
        "test",
        "--s3-secret-key",
        "test",
    ]
    .map(str::to_string)
    .to_vec()
}

fn s3_store(endpoint: &str) -> std::sync::Arc<dyn ObjectStoreBackend> {
    let mut argv = vec!["ravel-cli".to_string()];
    argv.extend(s3_flags(endpoint));
    let args = store::StoreArgs::try_parse_from(argv).expect("store flags parse");
    store::build_store(&args).expect("s3 store").harness()
}

/// Publish one L0 metrics object in shard 0 of ingest hour `hour` with events
/// inside the request's window.
async fn put_l0(store: &dyn ObjectStoreBackend, hour: u32) -> (CommitRecord, String) {
    let payload = b"l0-a".to_vec();
    let created = hour_ns(hour) + 1_000;
    let record = record::build(NewCommitRecord {
        tenant_hash: tenant_hash(),
        signal: Signal::Metrics,
        shard: 0,
        writer_id: Uuid::from_u128(0xA1),
        writer_epoch: 1,
        writer_seq: 1,
        object_size: payload.len() as u64,
        content_hash: *blake3::hash(&payload).as_bytes(),
        sample_count: 1,
        series_count: 1,
        min_event_ts_ns: hour_ns(H_OLD) + 10,
        max_event_ts_ns: hour_ns(H_OLD) + 20,
        min_ingest_ts_ns: created,
        max_ingest_ts_ns: created,
        segment_format_version: 1,
        created_unix_ns: created,
        ingest_hour_bucket: hour,
    })
    .expect("valid commit record");
    let data_key = keys::reconstruct_data_key(&record).expect("data key");
    publish::put_data_object(store, &data_key, Bytes::from(payload))
        .await
        .expect("put data object");
    publish::publish(store, &record, &RetryPolicy::default())
        .await
        .expect("publish");
    (record, data_key)
}

/// A rewrite record that superseded `input` and applied the request, with
/// its one output part.
async fn put_rewrite(store: &dyn ObjectStoreBackend, input: &CommitRecord) {
    let identities = vec![CompactionInputIdentity {
        writer_id: input.writer_id.clone(),
        writer_epoch: input.writer_epoch,
        writer_seq: input.writer_seq,
    }];
    put_rewrite_over(store, identities, None).await;
}

/// A rewrite record that applied the request over raw `identities`, or over
/// the whole record at `superseded_record_key`, with its one output part.
/// Returns the record.
async fn put_rewrite_over(
    store: &dyn ObjectStoreBackend,
    identities: Vec<CompactionInputIdentity>,
    superseded_record_key: Option<&str>,
) -> RewriteRecord {
    let applied = vec![REQUEST.to_string()];
    let input_set_hash =
        erasure::compute_rewrite_input_set_hash(&identities, superseded_record_key, &applied);
    let payload = b"rw-output".to_vec();
    let part = CompactionPart {
        part_index: 0,
        first_series_id: vec![0u8; 16],
        last_series_id: vec![0u8; 16],
        content_hash: blake3::hash(&payload).as_bytes().to_vec(),
        object_size: payload.len() as u64,
        sample_count: 1,
        series_count: 1,
        run_count: 1,
        min_event_ts_ns: hour_ns(H_OLD) + 100,
        max_event_ts_ns: hour_ns(H_OLD) + 200,
        segment_format_version: u32::from(ravel_segment::VERSION_V7),
        declared_column_stats: Vec::new(),
    };
    let record = RewriteRecord {
        format_version: 1,
        tenant_hash: tenant_hash().0.to_vec(),
        signal: metrics(),
        shard: 0,
        ingest_hour_bucket: H_OLD,
        inputs: identities,
        input_set_hash: input_set_hash.to_vec(),
        parts: vec![part.clone()],
        drops: vec![RewriteDrop {
            request_id: REQUEST.to_string(),
            dropped_count: 1,
        }],
        created_unix_ns: ACK_NS + NS,
        superseded_record_key: superseded_record_key.unwrap_or_default().to_string(),
        count_index: None,
    };
    let part_key = keys::reconstruct_rewrite_part_key(&record, &part).expect("part key");
    store
        .put(&part_key, Bytes::from(payload), PutOptions::default())
        .await
        .expect("put part");
    let key = keys::rewrite_record_key_for(&record).expect("rewrite key");
    store
        .put(
            &key,
            erasure::encode_rewrite(&record),
            PutOptions::default(),
        )
        .await
        .expect("put rewrite record");
    record
}

/// The request's `.dreq` (window `H_OLD`) and its `.done` naming `H_OLD`.
async fn put_request_records(store: &dyn ObjectStoreBackend) {
    let request = ErasureRequest {
        format_version: erasure::FORMAT_VERSION,
        tenant_hash: tenant_hash().0.to_vec(),
        signal: metrics(),
        request_id: REQUEST.to_string(),
        created_unix_ns: ACK_NS,
        predicate: vec![ErasurePredicateMatcher {
            key: "user_id".to_string(),
            value: "u123".to_string(),
        }],
        window_start_ns: hour_ns(H_OLD),
        window_end_ns: hour_ns(H_OLD + 1),
        reason: String::new(),
    };
    let key = keys::erasure_request_key(&tenant_hash(), Signal::Metrics, REQUEST).unwrap();
    store
        .put(
            &key,
            erasure::encode_request(&request),
            PutOptions::default(),
        )
        .await
        .expect("put dreq");
    let done = ErasureCompletion {
        format_version: 1,
        tenant_hash: tenant_hash().0.to_vec(),
        signal: metrics(),
        request_id: REQUEST.to_string(),
        predicate_hash: vec![9u8; 32],
        bucket_drops: vec![ErasureBucketDrop {
            signal: metrics(),
            shard: 0,
            ingest_hour_bucket: H_OLD,
            dropped_count: 1,
        }],
        requested_unix_ns: ACK_NS,
        completed_unix_ns: ACK_NS + 2 * NS,
        deferral_cause: 0,
    };
    let key = keys::erasure_completion_key(&tenant_hash(), Signal::Metrics, REQUEST).unwrap();
    store
        .put(
            &key,
            erasure::encode_completion(&done),
            PutOptions::default(),
        )
        .await
        .expect("put done");
}

/// A HEAD over `[0, H_OLD]` whose one part still names `l0`, an input the
/// rewrite superseded.
async fn put_stale_head(store: &dyn ObjectStoreBackend, l0: &CommitRecord) {
    let entry = SnapshotEntry {
        level: 0,
        shard: l0.shard,
        ingest_hour_bucket: l0.ingest_hour_bucket,
        writer_id: Uuid::parse_str(&l0.writer_id).unwrap().as_bytes().to_vec(),
        writer_epoch: l0.writer_epoch,
        writer_seq: l0.writer_seq,
        content_hash: l0.content_hash.clone(),
        object_size: l0.object_size,
        min_event_ts_ns: l0.min_event_ts_ns,
        max_event_ts_ns: l0.max_event_ts_ns,
        sample_count: l0.sample_count,
        series_count: l0.series_count,
        segment_format_version: l0.segment_format_version,
        created_unix_ns: l0.created_unix_ns,
        declared_column_stats: Vec::new(),
    };
    put_head(store, vec![entry]).await;
}

/// A HEAD over `[0, H_OLD]` whose one part names `entries`, sorted.
async fn put_head(store: &dyn ObjectStoreBackend, entries: Vec<SnapshotEntry>) {
    let signal_code = metrics() as u32;
    let part = ravel_catalog::encode_part(tenant_hash().0, signal_code, 1, H_OLD, &entries)
        .expect("encode part");
    let digest = blake3::hash(&part);
    let catalog = format!(
        "t/{}/catalog/{}",
        tenant_hash().to_hex(),
        Signal::Metrics.key_prefix()
    );
    let part_key = format!(
        "{catalog}/snap/{}.{}.csnap",
        keys::ingest_hour_string(H_OLD),
        hex::encode(&digest.as_bytes()[..8])
    );
    store
        .put(&part_key, Bytes::from(part.clone()), PutOptions::default())
        .await
        .expect("put part");
    let mut head = SnapshotHead {
        format_version: 1,
        tenant_hash: tenant_hash().0.to_vec(),
        signal: signal_code,
        shard_count: 1,
        watermark_hour: H_OLD,
        parts: vec![SnapshotPartRef {
            key: part_key,
            blake3: digest.as_bytes().to_vec(),
            size: part.len() as u64,
            entry_count: entries.len() as u64,
            watermark_hour: H_OLD,
            min_hour: 0,
            column_stats: None,
            key_index: Vec::new(),
            retired_hours: Vec::new(),
        }],
        folder_id: vec![1u8; 16],
        created_unix_ns: ACK_NS + 3 * NS,
        postings: None,
        shard_generation_count: 1,
        rollups: None,
    };
    head.format_version = ravel_catalog::head_format_version_for(&head);
    let bytes = ravel_catalog::encode_head(&head).expect("encode head");
    store
        .put(
            &format!("{catalog}/HEAD"),
            Bytes::from(bytes),
            PutOptions::default(),
        )
        .await
        .expect("put head");
}

/// Run `erase verify --shards 1` through the binary against `endpoint`.
async fn run_s3(endpoint: &str) -> std::process::Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ravel-cli"));
    cmd.args(s3_flags(endpoint))
        .arg("--tenant-hash-unkeyed")
        .args([
            "erase",
            "verify",
            "--tenant",
            TENANT,
            "--signal",
            "metrics",
            "--request-id",
            REQUEST_ID,
            "--shards",
            "1",
        ])
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env_remove("RUST_LOG");
    tokio::task::spawn_blocking(move || cmd.output())
        .await
        .expect("join")
        .expect("run ravel-cli")
}

/// A request whose rewrite superseded its one in-scope object, with no HEAD,
/// verifies through the binary and exits 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erase_verify_of_a_rewritten_request_is_verified_with_exit_0() {
    let (endpoint, _fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let s3 = s3_store(&endpoint);
    let (l0, _) = put_l0(s3.as_ref(), H_OLD).await;
    put_rewrite(s3.as_ref(), &l0).await;
    put_request_records(s3.as_ref()).await;

    let output = run_s3(&endpoint).await;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(0),
        "stdout: {stdout}\nstderr: {stderr}"
    );
    assert!(
        stdout.starts_with(&format!(
            "erase verify {REQUEST_ID} (tenant {TENANT} signal metrics): VERIFIED\n"
        )),
        "{stdout}"
    );
    assert!(
        stdout.contains(
            "  served set: verified (1 object(s) checked: 1 rewritten for the request, 0 \
             ingested after it, 0 outside its event window; shard count 1)"
        ),
        "{stdout}"
    );
}

/// The same request with a HEAD still naming the superseded object fails
/// through the binary, names the object's key, and exits 4.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erase_verify_of_a_served_superseded_object_is_failed_with_exit_4() {
    let (endpoint, _fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let s3 = s3_store(&endpoint);
    let (l0, data_key) = put_l0(s3.as_ref(), H_OLD).await;
    put_rewrite(s3.as_ref(), &l0).await;
    put_request_records(s3.as_ref()).await;
    put_stale_head(s3.as_ref(), &l0).await;

    let output = run_s3(&endpoint).await;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(4),
        "stdout: {stdout}\nstderr: {stderr}"
    );
    assert!(
        stdout.starts_with(&format!(
            "erase verify {REQUEST_ID} (tenant {TENANT} signal metrics): FAILED\n"
        )),
        "{stdout}"
    );
    assert!(stdout.contains("  served set: failed"), "{stdout}");
    assert!(stdout.contains("  head: failed"), "{stdout}");
    assert!(
        stdout.contains(&format!("    FAILED {data_key}: ")),
        "{stdout}"
    );
}

/// The completion names `H_OLD`, where no rewrite record applied the
/// request, so what its rewrites superseded there cannot be enumerated. The
/// only served object was ingested after the request and there is no HEAD:
/// the served set verifies, the HEAD check reads unknown naming the bucket,
/// and the binary exits 3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erase_verify_of_an_incomplete_bucket_with_no_head_is_unknown_with_exit_3() {
    let (endpoint, _fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let s3 = s3_store(&endpoint);
    put_l0(s3.as_ref(), H_OLD + 20).await;
    put_request_records(s3.as_ref()).await;

    let output = run_s3(&endpoint).await;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(3),
        "stdout: {stdout}\nstderr: {stderr}"
    );
    assert!(
        stdout.starts_with(&format!(
            "erase verify {REQUEST_ID} (tenant {TENANT} signal metrics): UNKNOWN\n"
        )),
        "{stdout}"
    );
    assert!(stdout.contains("  request: verified"), "{stdout}");
    assert!(
        stdout.contains(
            "  served set: verified (1 object(s) checked: 0 rewritten for the request, 1 \
             ingested after it, 0 outside its event window; shard count 1)"
        ),
        "{stdout}"
    );
    assert!(stdout.contains("  head: unknown (HEAD absent;"), "{stdout}");
    assert!(
        stdout.contains(&format!("    UNKNOWN: shard 0 hour {H_OLD}: ")),
        "{stdout}"
    );
}

/// Compaction P, then rewrite R applying the request with P as its
/// superseded record; the sweep has deleted P's record after the protection
/// horizon and HEAD names only R's output. The store is erased, and the
/// binary says so: every check verified, exit 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn swept_old_end_still_verifies() {
    let (endpoint, _fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let s3 = s3_store(&endpoint);
    let p_key = keys::compaction_record_key(
        &tenant_hash(),
        Signal::Metrics,
        0,
        H_OLD,
        "5e5e5e5e5e5e5e5e",
    )
    .expect("compaction record key");
    let r = put_rewrite_over(s3.as_ref(), Vec::new(), Some(&p_key)).await;
    put_request_records(s3.as_ref()).await;
    let part = &r.parts[0];
    put_head(
        s3.as_ref(),
        vec![SnapshotEntry {
            level: 1,
            shard: 0,
            ingest_hour_bucket: H_OLD,
            writer_id: r.input_set_hash.clone(),
            writer_epoch: u64::from(part.part_index),
            writer_seq: 0,
            content_hash: part.content_hash.clone(),
            object_size: part.object_size,
            min_event_ts_ns: part.min_event_ts_ns,
            max_event_ts_ns: part.max_event_ts_ns,
            sample_count: part.sample_count,
            series_count: part.series_count,
            segment_format_version: part.segment_format_version,
            created_unix_ns: r.created_unix_ns,
            declared_column_stats: Vec::new(),
        }],
    )
    .await;

    let output = run_s3(&endpoint).await;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(0),
        "stdout: {stdout}\nstderr: {stderr}"
    );
    assert!(
        stdout.starts_with(&format!(
            "erase verify {REQUEST_ID} (tenant {TENANT} signal metrics): VERIFIED\n"
        )),
        "{stdout}"
    );
    assert!(stdout.contains("  request: verified"), "{stdout}");
    assert!(
        stdout.contains(
            "  served set: verified (1 object(s) checked: 1 rewritten for the request, 0 \
             ingested after it, 0 outside its event window; shard count 1)"
        ),
        "{stdout}"
    );
    assert!(
        stdout.contains("  head: verified (HEAD present;"),
        "{stdout}"
    );
    assert!(!stdout.contains("UNKNOWN"), "{stdout}");
}

/// A clap argument error exits 2, the code clap gives every parse failure;
/// 1 is for errors after parsing, such as a request id that is not a UUID.
#[test]
fn erase_verify_argument_errors_exit_2_and_a_bad_request_id_exits_1() {
    let missing = Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
        .args(["--store", "memory", "erase", "verify", "--tenant", "acme"])
        .output()
        .expect("run ravel-cli");
    assert_eq!(missing.status.code(), Some(2));
    let bad_id = Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
        .args([
            "--store",
            "memory",
            "erase",
            "verify",
            "--tenant",
            "acme",
            "--signal",
            "metrics",
            "--request-id",
            "not-a-uuid",
        ])
        .output()
        .expect("run ravel-cli");
    assert_eq!(
        bad_id.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&bad_id.stderr)
    );
}

fn run(extra: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
        .args([
            "--store",
            "memory",
            "erase",
            "verify",
            "--tenant",
            "acme",
            "--signal",
            "metrics",
            "--request-id",
            REQUEST_ID,
        ])
        .args(extra)
        .output()
        .expect("run ravel-cli")
}

#[test]
fn erase_verify_without_records_is_unknown_with_exit_3() {
    let output = run(&[]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(3),
        "stdout: {stdout}\nstderr: {stderr}"
    );
    assert!(
        stdout.starts_with(&format!(
            "erase verify {REQUEST_ID} (tenant acme signal metrics): UNKNOWN\n"
        )),
        "{stdout}"
    );
    assert!(stdout.contains("  served set: not run"), "{stdout}");
    assert!(
        stdout.contains("there is no .dreq and no .done for this request id"),
        "{stdout}"
    );
}

#[test]
fn erase_verify_json_carries_the_same_fields() {
    let output = run(&["--json"]);
    assert_eq!(output.status.code(), Some(3));
    let value: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("stdout is one JSON document");
    assert_eq!(value["verdict"], "unknown");
    assert_eq!(value["exit_code"], 3);
    assert_eq!(value["request_id"], REQUEST_ID);
    assert_eq!(value["request"]["state"], "absent");
    assert_eq!(value["served_set"]["verdict"], "not_run");
    assert_eq!(value["head"]["verdict"], "not_run");
}

#[test]
fn erase_verify_help_documents_every_exit_code() {
    let output = Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
        .args(["erase", "verify", "--help"])
        .output()
        .expect("run ravel-cli");
    assert!(output.status.success());
    let help = String::from_utf8_lossy(&output.stdout);
    for code in [
        "0 verified",
        "3 unknown",
        "4 failed",
        "5 pending",
        "6 could-not-read",
        "2 for an argument error",
        "drops name the request id",
        "does not mean the bucket is clean",
        "still verifies",
        "other than not-found",
    ] {
        assert!(help.contains(code), "help lacks {code:?}: {help}");
    }
}
