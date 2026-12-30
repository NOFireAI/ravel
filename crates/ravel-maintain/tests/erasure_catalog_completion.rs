//! The catalog half of erasure completion (ADR-4747 decision (a), rule 1).
//!
//! A request is complete, and its `.done` may be written, only when the
//! served-set check blocks nothing for it AND the catalog HEAD of the tenant
//! and signal that the check read names no snapshot entry for an object the
//! request's rewrites superseded. A rewrite in an hour outside the fold's reconcile
//! window leaves HEAD naming the pre-rewrite inputs until a fold re-lists that
//! hour, so these tests rewrite an hour 100 hours behind the watermark, as
//! tests/superseded_head_gate.rs does, whose fixtures they reuse.
//!
//! Every figure is exact. Each test names the wrong implementations it rules
//! out.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use common::*;
use ravel_commit::keys::{self, BucketEntry};
use ravel_commit::{erasure, signal};
use ravel_maintain::erasure_rewrite::bucket_erasure_completion_with_reach;
use ravel_maintain::{
    Bucket, BucketErasureCompletion, CompactionOutcome, CompactorConfig, ErasureRewriteOutcome,
    FixedClock, LeaseCheck, MaintainMemo, NoLeases, PendingErasureRequest, SnapshotReachability,
    bucket_erasure_completion, compact_bucket, erasure_rewrite_bucket, sweep_superseded,
};
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::commit::v1::{ErasurePredicateMatcher, ErasureRequest};
use ravel_types::Signal;
use uuid::Uuid;

/// The rewritten hour: 100 hours behind the hour the fold watermark lands on,
/// so it is outside the default `fold_reconcile_window_hours` (26).
const OLD_HOUR: u32 = HOUR - 100;
/// A recent hour that keeps the fold watermark far ahead of [`OLD_HOUR`].
const RECENT_HOUR: u32 = HOUR;

const REQUEST_SEED: u128 = 0x4747;

/// The value of the logs victim request: log stream 1's `service.name`.
const LOGS_VICTIM: &str = "svc1";

/// The pinned-query window (ADR-1133) zeroed, as in
/// tests/superseded_head_gate.rs. Completion never consults it; the test that
/// runs with the default window on is [`done_does_not_wait_for_the_sweep`].
fn cfg() -> CompactorConfig {
    CompactorConfig {
        max_query_duration_ns: 0,
        head_cache_ttl_ns: 0,
        clock_skew_allowance_ns: 0,
        ..CompactorConfig::default()
    }
}

fn bucket_in(signal: Signal, shard: u32, hour: u32) -> Bucket {
    Bucket::new(tenant_hash(), signal, shard, hour)
}

fn old_bucket_for(signal: Signal) -> Bucket {
    bucket_in(signal, SHARD, OLD_HOUR)
}

fn request_id_n(n: u128) -> Uuid {
    Uuid::from_u128(REQUEST_SEED + n)
}

fn head_key_for(signal: Signal) -> String {
    format!(
        "t/{}/catalog/{}/HEAD",
        tenant_hash().to_hex(),
        signal.key_prefix()
    )
}

/// The catalog prefix of `signal`: HEAD, `snap/` and `idx/` live under it.
fn catalog_prefix(signal: Signal) -> String {
    format!(
        "t/{}/catalog/{}/",
        tenant_hash().to_hex(),
        signal.key_prefix()
    )
}

fn predicate_key(signal: Signal) -> &'static str {
    match signal {
        Signal::Logs => "service.name",
        _ => "__name__",
    }
}

/// An erasure request of `signal` under `id` matching [`predicate_key`] equal
/// to `value`, over `[window_start_ns, window_end_ns)` (both zero: windowless).
fn erasure_request(
    signal: Signal,
    id: Uuid,
    value: &str,
    window_start_ns: i64,
    window_end_ns: i64,
) -> ErasureRequest {
    ErasureRequest {
        format_version: 1,
        tenant_hash: tenant_hash().0.to_vec(),
        signal: signal::to_proto(signal) as i32,
        request_id: id.to_string(),
        created_unix_ns: 0,
        predicate: vec![ErasurePredicateMatcher {
            key: predicate_key(signal).to_string(),
            value: value.to_string(),
        }],
        window_start_ns,
        window_end_ns,
        reason: String::new(),
    }
}

fn pending_in(signal: Signal, id: Uuid, value: &str) -> PendingErasureRequest {
    pending_windowed(signal, id, value, 0, 0)
}

/// [`pending_in`] limited to the event times of ingest hour `hour`.
fn pending_in_hour(signal: Signal, id: Uuid, value: &str, hour: u32) -> PendingErasureRequest {
    let start = i64::from(hour) * NS_PER_HOUR;
    pending_windowed(signal, id, value, start, start + NS_PER_HOUR)
}

fn pending_windowed(
    signal: Signal,
    id: Uuid,
    value: &str,
    window_start_ns: i64,
    window_end_ns: i64,
) -> PendingErasureRequest {
    PendingErasureRequest {
        request_key: keys::erasure_request_key(&tenant_hash(), signal, id).expect("dreq key"),
        request: erasure_request(signal, id, value, window_start_ns, window_end_ns),
    }
}

/// The victim value of `signal`'s fixtures.
fn victim(signal: Signal) -> &'static str {
    match signal {
        Signal::Logs => LOGS_VICTIM,
        _ => "victim",
    }
}

/// One metrics L0 input in `hour` on `shard` carrying a `keep` and a `victim`
/// series, from writer `writer`. Returns its commit key.
async fn seed_metrics_input(
    store: &dyn ObjectStoreBackend,
    shard: u32,
    hour: u32,
    writer: u128,
    seq: u64,
) -> String {
    let ns = i64::from(hour) * NS_PER_HOUR;
    seed_input_on(
        store,
        shard,
        &InputSpec::new_at(
            hour,
            Uuid::from_u128(writer),
            1,
            seq,
            vec![
                raw_series("keep", &[("k", "a")], &[(ns + 1_000, 1.0)]),
                raw_series("victim", &[("k", "b")], &[(ns + 2_000 + seq as i64, 5.0)]),
            ],
        ),
    )
    .await
}

/// Two inputs in [`OLD_HOUR`] carrying the subject of `signal`'s victim
/// request and one in [`RECENT_HOUR`] holding the fold watermark far ahead, as
/// `seed_two_hours` and `seed_two_logs_hours` in tests/superseded_head_gate.rs
/// seed them. Returns the old hour's two commit keys.
async fn seed_two_hours(store: &dyn ObjectStoreBackend, signal: Signal) -> [String; 2] {
    match signal {
        Signal::Logs => {
            let version = u32::from(ravel_logseg::footer::VERSION);
            let old_ns = i64::from(OLD_HOUR) * NS_PER_HOUR;
            let first = seed_rlog_input_at_hour(
                store,
                Uuid::from_u128(0xA1),
                1,
                1,
                OLD_HOUR,
                &[
                    log_record(0, old_ns + 1_000, "keep"),
                    log_record(1, old_ns + 2_000, "victim"),
                ],
                false,
                version,
            )
            .await;
            let second = seed_rlog_input_at_hour(
                store,
                Uuid::from_u128(0xA2),
                1,
                2,
                OLD_HOUR,
                &[log_record(1, old_ns + 3_000, "victim")],
                false,
                version,
            )
            .await;
            let recent_ns = i64::from(RECENT_HOUR) * NS_PER_HOUR;
            seed_rlog_input_at_hour(
                store,
                Uuid::from_u128(0xB1),
                1,
                1,
                RECENT_HOUR,
                &[log_record(0, recent_ns + 1_000, "keep")],
                false,
                version,
            )
            .await;
            [first, second]
        }
        _ => {
            let first = seed_metrics_input(store, SHARD, OLD_HOUR, 0xA1, 1).await;
            let second = seed_metrics_input(store, SHARD, OLD_HOUR, 0xA2, 2).await;
            seed_metrics_input(store, SHARD, RECENT_HOUR, 0xB1, 1).await;
            [first, second]
        }
    }
}

/// Publish one rewrite into `bucket` applying `pending`.
async fn run_rewrite_in(
    store: &dyn ObjectStoreBackend,
    clock: &FixedClock,
    bucket: &Bucket,
    pending: &[PendingErasureRequest],
) {
    let mut memo = MaintainMemo::with_default_interval();
    let outcome =
        erasure_rewrite_bucket(store, clock, &cfg(), &NoLeases, bucket, pending, &mut memo)
            .await
            .expect("rewrite");
    assert!(
        matches!(outcome, ErasureRewriteOutcome::Rewritten { .. }),
        "the rewrite must publish a record, got {outcome:?}"
    );
}

fn catalog(
    store: &Arc<MemoryStore>,
    reconcile_window_hours: Option<u32>,
) -> ravel_catalog::Catalog {
    let dyn_store: Arc<dyn ObjectStoreBackend> = store.clone();
    let mut config = ravel_catalog::CatalogConfig {
        shard_count: SHARD + 1,
        ..Default::default()
    };
    if let Some(hours) = reconcile_window_hours {
        config.fold_reconcile_window_hours = hours;
    }
    ravel_catalog::Catalog::new(dyn_store, config).expect("catalog")
}

/// Fold a HEAD for `signal` at `now_ns`. The default reconcile window (26)
/// leaves [`OLD_HOUR`] unreconciled; `Some(200)` reaches it.
async fn fold_head(
    store: &Arc<MemoryStore>,
    signal: Signal,
    now_ns: i64,
    folder: u128,
    reconcile_window_hours: Option<u32>,
) -> ravel_catalog::FoldReport {
    catalog(store, reconcile_window_hours)
        .fold(
            &tenant_hash(),
            signal,
            Uuid::from_u128(folder),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("fold publishes a HEAD")
}

/// Fold with the default reconcile window plus a targeted re-fold of `hours`.
/// Only a fold that advances the watermark runs the targeted pass, so
/// `now_ns` must be in a later hour than the previous fold's.
async fn refold(
    store: &Arc<MemoryStore>,
    signal: Signal,
    now_ns: i64,
    folder: u128,
    hours: &[u32],
) -> ravel_catalog::FoldReport {
    catalog(store, None)
        .fold_with_refold_request(
            &tenant_hash(),
            signal,
            Uuid::from_u128(folder),
            now_ns,
            &[],
            None,
            &ravel_catalog::RefoldRequest::from_hours(hours.iter().copied()),
        )
        .await
        .expect("refold publishes a HEAD")
}

/// The decoded current HEAD of `signal`.
async fn read_head(
    store: &dyn ObjectStoreBackend,
    signal: Signal,
) -> ravel_proto::catalog::v1::SnapshotHead {
    let got = get_full(store, &head_key_for(signal)).await;
    ravel_catalog::decode_head(got.as_ref()).expect("HEAD decodes")
}

/// The part keys the current HEAD of `signal` names.
async fn head_part_keys(store: &dyn ObjectStoreBackend, signal: Signal) -> BTreeSet<String> {
    read_head(store, signal)
        .await
        .parts
        .iter()
        .map(|p| p.key.clone())
        .collect()
}

/// Every data-object key the current HEAD of `signal` names for `hour`,
/// reconstructed from the snapshot entries independently of the gate's own
/// mapping (`head_named_data_keys_for` in tests/superseded_head_gate.rs).
async fn head_named_data_keys(
    store: &dyn ObjectStoreBackend,
    signal: Signal,
    shard: u32,
    hour: u32,
) -> BTreeSet<String> {
    let head = read_head(store, signal).await;
    let limits = ravel_catalog::PartLimits {
        max_snapshot_part_bytes: ravel_catalog::DEFAULT_MAX_SNAPSHOT_PART_BYTES,
    };
    let mut out = BTreeSet::new();
    for part_ref in &head.parts {
        let bytes = get_full(store, &part_ref.key).await;
        let part = ravel_catalog::decode_part(bytes.as_ref(), &limits).expect("part decodes");
        for entry in &part.entries {
            if entry.ingest_hour_bucket != hour || entry.shard != shard {
                continue;
            }
            let content_hash: [u8; 32] = entry.content_hash.as_slice().try_into().unwrap();
            let key = if entry.level == 0 {
                let writer_id: [u8; 16] = entry.writer_id.as_slice().try_into().unwrap();
                keys::data_key(
                    &tenant_hash(),
                    signal,
                    entry.shard,
                    Uuid::from_bytes(writer_id),
                    entry.writer_epoch,
                    entry.writer_seq,
                    &content_hash,
                )
                .unwrap()
            } else {
                let input_set_hash: [u8; 32] = entry.writer_id.as_slice().try_into().unwrap();
                keys::l1_part_key(
                    &tenant_hash(),
                    signal,
                    entry.shard,
                    entry.ingest_hour_bucket,
                    &hex::encode(&input_set_hash[..8]),
                    u32::try_from(entry.writer_epoch).unwrap(),
                    &hex::encode(&content_hash[..8]),
                )
                .unwrap()
            };
            out.insert(key);
        }
    }
    out
}

/// The data-object key each commit record in `commit_keys` names.
async fn data_keys_of(store: &dyn ObjectStoreBackend, commit_keys: &[String]) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for key in commit_keys {
        let rec = ravel_commit::record::decode(&get_full(store, key).await).expect("commit record");
        out.insert(keys::reconstruct_data_key(&rec).expect("data key"));
    }
    out
}

/// The rewrite record keys in `bucket`, sorted.
async fn rewrite_record_keys(store: &dyn ObjectStoreBackend, b: &Bucket) -> Vec<String> {
    let prefix =
        keys::commit_shard_hour_prefix(&b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket)
            .unwrap();
    let mut out: Vec<String> = list_all(store, &prefix)
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.key)
        .filter(|k| {
            matches!(
                keys::partition_bucket_entry(k),
                Ok(BucketEntry::RewriteRecord(_))
            )
        })
        .collect();
    out.sort();
    out
}

/// The L1 part keys the rewrite record at `key` names.
async fn rewrite_part_keys(store: &dyn ObjectStoreBackend, key: &str) -> BTreeSet<String> {
    let record = erasure::decode_rewrite(&get_full(store, key).await).expect("rewrite record");
    record
        .parts
        .iter()
        .map(|part| keys::reconstruct_rewrite_part_key(&record, part).expect("part key"))
        .collect()
}

/// Write the `.dreq` of `pending` to the store.
async fn put_dreq(store: &dyn ObjectStoreBackend, pending: &PendingErasureRequest) {
    store
        .put(
            &pending.request_key,
            erasure::encode_request(&pending.request),
            PutOptions::default(),
        )
        .await
        .expect("put .dreq");
}

fn ids(list: &[&PendingErasureRequest]) -> HashSet<String> {
    list.iter().map(|p| p.request.request_id.clone()).collect()
}

/// Completion of `bucket` over `pending` through the per-call entry point.
async fn complete(
    store: &dyn ObjectStoreBackend,
    clock: &FixedClock,
    bucket: &Bucket,
    pending: &[PendingErasureRequest],
) -> BucketErasureCompletion {
    bucket_erasure_completion(store, clock, &cfg(), &NoLeases, bucket, pending)
        .await
        .expect("completion")
}

fn assert_clear(outcome: &BucketErasureCompletion, what: &str) {
    assert_eq!(
        outcome,
        &BucketErasureCompletion::default(),
        "{what}: nothing blocked, nothing to refold"
    );
}

// --- T1 ---------------------------------------------------------------------

/// A rewrite of an hour outside the reconcile window, then a fold of a newer
/// hour: HEAD was replaced after the rewrite, yet it still names both
/// pre-rewrite inputs. Completion blocks the request, reports exactly the
/// request in `blocked_by_head` and exactly the hour in `refold_hours`, and the
/// `.dreq` stays. A refold of that hour, at a later hour than the last fold,
/// clears it. A timed-out HEAD GET is an `Err`, with exactly one fault fired.
///
/// Rules out: today's served-set-only completion (it reports the request
/// clear at the first call), and a check that HEAD was replaced after the
/// rewrite record was created (the second fold replaced it and the first
/// completion must still block).
#[tokio::test]
async fn an_out_of_window_rewrite_completes_only_after_head_is_reissued() {
    out_of_window_case(Signal::Metrics).await;
}

/// [`an_out_of_window_rewrite_completes_only_after_head_is_reissued`] over
/// `.rlog` inputs on the logs signal.
#[tokio::test]
async fn logs_an_out_of_window_rewrite_completes_only_after_head_is_reissued() {
    out_of_window_case(Signal::Logs).await;
}

async fn out_of_window_case(signal: Signal) {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_hours(mem.as_ref(), signal).await;
    let input_data_keys = data_keys_of(mem.as_ref(), &commit_keys).await;
    let bucket = old_bucket_for(signal);
    let request = pending_in(signal, request_id_n(0), victim(signal));
    put_dreq(mem.as_ref(), &request).await;

    fold_head(&mem, signal, created, 1, None).await;
    run_rewrite_in(
        mem.as_ref(),
        &clock,
        &bucket,
        std::slice::from_ref(&request),
    )
    .await;
    let head_before = get_full(mem.as_ref(), &head_key_for(signal)).await;
    let report = fold_head(&mem, signal, created + 3 * NS_PER_HOUR, 2, None).await;
    assert!(!report.no_op, "the second fold advances the watermark");
    assert_ne!(
        get_full(mem.as_ref(), &head_key_for(signal)).await,
        head_before,
        "HEAD was replaced after the rewrite record was published"
    );
    assert_eq!(
        head_named_data_keys(mem.as_ref(), signal, SHARD, OLD_HOUR).await,
        input_data_keys,
        "the replaced HEAD still names exactly the two pre-rewrite inputs"
    );

    let blocked = complete(
        mem.as_ref(),
        &clock,
        &bucket,
        std::slice::from_ref(&request),
    )
    .await;
    assert_eq!(blocked.blocked, ids(&[&request]));
    assert_eq!(blocked.blocked_by_head, ids(&[&request]));
    assert_eq!(blocked.refold_hours, BTreeSet::from([OLD_HOUR]));
    assert!(!blocked.unresolved);
    assert!(
        mem.head(&request.request_key).await.is_ok(),
        "the pending .dreq stays"
    );

    // A HEAD GET that times out is an error for the bucket, never an empty
    // HEAD.
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Get, ScriptedFault::Timeout).with_key_contains(head_key_for(signal)),
    );
    let faulted = FaultStore::new(mem.clone(), plan);
    let err = bucket_erasure_completion(
        &faulted,
        &clock,
        &cfg(),
        &NoLeases,
        &bucket,
        std::slice::from_ref(&request),
    )
    .await;
    assert!(err.is_err(), "a failed HEAD GET is an Err, got {err:?}");
    assert_eq!(faulted.fault_count(Op::Get, FaultKind::Timeout), 1);

    let report = refold(&mem, signal, created + 6 * NS_PER_HOUR, 3, &[OLD_HOUR]).await;
    assert_eq!(report.refold_hours_reconciled, 1, "{report:?}");
    assert_eq!(
        head_named_data_keys(mem.as_ref(), signal, SHARD, OLD_HOUR)
            .await
            .intersection(&input_data_keys)
            .count(),
        0,
        "the refold drops both pre-rewrite inputs from HEAD"
    );
    let clear = complete(
        mem.as_ref(),
        &clock,
        &bucket,
        std::slice::from_ref(&request),
    )
    .await;
    assert_clear(&clear, "after the refold");
}

// --- T6 ---------------------------------------------------------------------

/// An unreadable HEAD, then a HEAD-named part that is missing: each blocks the
/// request fail-closed with `refold_hours` empty, since no refold clears
/// either. A timed-out GET of the HEAD-named part, with HEAD readable and the
/// part present, is an `Err`, with exactly one fault fired. An absent HEAD
/// names nothing and blocks nothing.
///
/// Rules out treating an unreadable HEAD, or an unreadable part, as clear, and
/// treating a failed part GET as an unreadable part (a fail-closed block) or
/// as clear.
#[tokio::test]
async fn an_unreadable_head_or_part_blocks_fail_closed() {
    let signal = Signal::Metrics;
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    seed_two_hours(mem.as_ref(), signal).await;
    let bucket = old_bucket_for(signal);
    let request = pending_in(signal, request_id_n(0), victim(signal));
    fold_head(&mem, signal, created, 1, None).await;
    run_rewrite_in(
        mem.as_ref(),
        &clock,
        &bucket,
        std::slice::from_ref(&request),
    )
    .await;
    let report = refold(&mem, signal, created + 3 * NS_PER_HOUR, 2, &[OLD_HOUR]).await;
    assert_eq!(report.refold_hours_reconciled, 1, "{report:?}");
    assert_clear(
        &complete(
            mem.as_ref(),
            &clock,
            &bucket,
            std::slice::from_ref(&request),
        )
        .await,
        "the readable reconciled HEAD",
    );

    let head_key = head_key_for(signal);
    let head_bytes = get_full(mem.as_ref(), &head_key).await;

    // Corrupt HEAD bytes.
    let mut corrupt = head_bytes.to_vec();
    let mid = corrupt.len() / 2;
    corrupt[mid] ^= 0xFF;
    corrupt.truncate(corrupt.len() - 3);
    mem.put(&head_key, corrupt.into(), PutOptions::default())
        .await
        .unwrap();
    assert!(ravel_catalog::decode_head(&get_full(mem.as_ref(), &head_key).await).is_err());
    let unreadable = complete(
        mem.as_ref(),
        &clock,
        &bucket,
        std::slice::from_ref(&request),
    )
    .await;
    assert_eq!(unreadable.blocked, ids(&[&request]));
    assert_eq!(unreadable.blocked_by_head, ids(&[&request]));
    assert_eq!(unreadable.refold_hours, BTreeSet::new());

    // A readable HEAD naming a part that is missing.
    mem.put(&head_key, head_bytes.clone(), PutOptions::default())
        .await
        .unwrap();
    let parts = head_part_keys(mem.as_ref(), signal).await;
    assert_eq!(parts.len(), 1, "single-part HEAD on this fixture");
    let part_key = parts.into_iter().next().unwrap();
    let part_bytes = get_full(mem.as_ref(), &part_key).await;
    mem.delete(&part_key).await.unwrap();
    let missing = complete(
        mem.as_ref(),
        &clock,
        &bucket,
        std::slice::from_ref(&request),
    )
    .await;
    assert_eq!(missing.blocked, ids(&[&request]));
    assert_eq!(missing.blocked_by_head, ids(&[&request]));
    assert_eq!(missing.refold_hours, BTreeSet::new());

    // The part back: clear again, so the block above was the missing part's.
    mem.put(&part_key, part_bytes, PutOptions::default())
        .await
        .unwrap();
    assert_clear(
        &complete(
            mem.as_ref(),
            &clock,
            &bucket,
            std::slice::from_ref(&request),
        )
        .await,
        "the part restored",
    );

    // A GET of the HEAD-named part that times out is an error for the bucket,
    // never a block and never a clear.
    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Get, ScriptedFault::Timeout).with_key_contains(part_key.clone()));
    let faulted = FaultStore::new(mem.clone(), plan);
    let err = bucket_erasure_completion(
        &faulted,
        &clock,
        &cfg(),
        &NoLeases,
        &bucket,
        std::slice::from_ref(&request),
    )
    .await;
    assert!(err.is_err(), "a failed part GET is an Err, got {err:?}");
    assert_eq!(faulted.fault_count(Op::Get, FaultKind::Timeout), 1);

    // No HEAD at all: nothing names a superseded object.
    mem.delete(&head_key).await.unwrap();
    assert_clear(
        &complete(
            mem.as_ref(),
            &clock,
            &bucket,
            std::slice::from_ref(&request),
        )
        .await,
        "an absent HEAD",
    );
}

/// A HEAD that names no superseded entry but names a rollup manifest blocks
/// the request, with no hour to refold: a rollup row holds sample values and
/// this build does not read the manifest. The same HEAD without the manifest
/// is clear.
///
/// Rules out a check that reads the snapshot entries alone.
#[tokio::test]
async fn a_head_that_names_a_rollup_manifest_blocks_completion() {
    let signal = Signal::Metrics;
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    seed_two_hours(mem.as_ref(), signal).await;
    let bucket = old_bucket_for(signal);
    let request = pending_in(signal, request_id_n(0), victim(signal));
    let pending = std::slice::from_ref(&request);
    fold_head(&mem, signal, created, 1, None).await;
    run_rewrite_in(mem.as_ref(), &clock, &bucket, pending).await;
    refold(&mem, signal, created + 3 * NS_PER_HOUR, 2, &[OLD_HOUR]).await;
    let clear = complete(mem.as_ref(), &clock, &bucket, pending).await;
    assert_clear(&clear, "a HEAD that names no manifest");

    let mut head = read_head(mem.as_ref(), signal).await;
    head.rollups = Some(ravel_proto::catalog::v1::SnapshotRollupRef {
        key: "manifest".to_string(),
        blake3: vec![7; 32],
        size: 1,
    });
    head.format_version = ravel_catalog::head_format_version_for(&head);
    let bytes = ravel_catalog::encode_head(&head).expect("a version 3 HEAD");
    mem.put(&head_key_for(signal), bytes.into(), PutOptions::default())
        .await
        .expect("put HEAD 3");
    let blocked = complete(mem.as_ref(), &clock, &bucket, pending).await;
    assert_eq!(blocked.blocked, ids(&[&request]));
    assert_eq!(blocked.blocked_by_head, ids(&[&request]));
    assert_eq!(blocked.refold_hours, BTreeSet::new());
}

// --- T2 ---------------------------------------------------------------------

/// The single snapshot part covers both the rewritten hour and another old
/// hour. A compaction changes the other hour, and a refold of that hour alone
/// re-encodes the part under a new key while the rewritten hour's stale
/// entries are carried over unchanged. Completion stays blocked.
///
/// Rules out: a check that the part key changed since the rewrite (it did, and
/// the new part still holds the superseded entries), and a check limited to
/// hours inside `fold_reconcile_window_hours` (the rewritten hour is 100 hours
/// behind the watermark).
#[tokio::test]
async fn the_catalog_check_reads_entries_not_part_keys() {
    let signal = Signal::Metrics;
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_hours(mem.as_ref(), signal).await;
    let input_data_keys = data_keys_of(mem.as_ref(), &commit_keys).await;
    let other_hour = OLD_HOUR - 1;
    seed_metrics_input(mem.as_ref(), SHARD, other_hour, 0xC1, 1).await;
    seed_metrics_input(mem.as_ref(), SHARD, other_hour, 0xC2, 2).await;
    let bucket = old_bucket_for(signal);
    let request = pending_in(signal, request_id_n(0), victim(signal));

    fold_head(&mem, signal, created, 1, None).await;
    run_rewrite_in(
        mem.as_ref(),
        &clock,
        &bucket,
        std::slice::from_ref(&request),
    )
    .await;
    fold_head(&mem, signal, created + 3 * NS_PER_HOUR, 2, None).await;
    let parts_before = head_part_keys(mem.as_ref(), signal).await;
    assert_eq!(parts_before.len(), 1, "one part covers both old hours");

    let outcome = compact_bucket(
        mem.as_ref(),
        &clock,
        &cfg(),
        &bucket_in(signal, SHARD, other_hour),
    )
    .await
    .expect("compaction");
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
    let report = refold(&mem, signal, created + 6 * NS_PER_HOUR, 3, &[other_hour]).await;
    assert_eq!(report.refold_hours_reconciled, 1, "{report:?}");
    let parts_after = head_part_keys(mem.as_ref(), signal).await;
    assert_eq!(parts_after.len(), 1);
    assert_ne!(parts_after, parts_before, "the refold re-encoded the part");
    assert_eq!(
        head_named_data_keys(mem.as_ref(), signal, SHARD, OLD_HOUR).await,
        input_data_keys,
        "the re-encoded part still names both pre-rewrite inputs"
    );

    let blocked = complete(
        mem.as_ref(),
        &clock,
        &bucket,
        std::slice::from_ref(&request),
    )
    .await;
    assert_eq!(blocked.blocked, ids(&[&request]));
    assert_eq!(blocked.blocked_by_head, ids(&[&request]));
    assert_eq!(blocked.refold_hours, BTreeSet::from([OLD_HOUR]));
}

// --- T3 ---------------------------------------------------------------------

/// GETs of catalog objects (HEAD, `.csnap`, `.cstat`, `.kidx`), by key.
fn catalog_gets(store: &CountingStore<Arc<MemoryStore>>) -> u64 {
    CountingStore::<Arc<MemoryStore>>::total(&store.gets_matching("/catalog/"))
}

/// GETs of every key outside the catalog (commit, compaction and rewrite
/// records, data objects, `.dreq`s).
fn non_catalog_gets(store: &CountingStore<Arc<MemoryStore>>) -> u64 {
    CountingStore::<Arc<MemoryStore>>::total(&store.gets_matching("")) - catalog_gets(store)
}

/// One request over 3 hours x 2 shards, judged through one cache: exactly one
/// HEAD GET for the six buckets, each part HEAD names read exactly once, no
/// LIST of `maint/unn/`, no PUT and no DELETE. Judging a bucket a second time
/// through the same cache (the shape of a capture build's second call) adds no
/// catalog GET. A bucket with no rewrite record, or whose request the served
/// set already blocks, issues no catalog request at all. The per-call entry
/// point over the same six buckets reads HEAD six times.
///
/// Also pins what the chain gather adds per bucket: one LIST of the bucket's
/// commit prefix, one GET of its rewrite record and one GET of the commit
/// record of each input the rewrite superseded, each on top of the served-set
/// check's own, and no other GET outside the catalog (4 for the one-input
/// bucket; [`a_second_superseded_input_adds_two_record_gets`] pins how that
/// figure scales with the inputs).
///
/// Rules out: a check that reads HEAD per bucket through the shared cache (6
/// HEAD GETs), and a check built on the marker step (a LIST of `maint/unn/`).
#[tokio::test]
async fn the_completion_check_reads_head_once_per_tenant_and_signal() {
    let signal = Signal::Metrics;
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let shards = [SHARD - 1, SHARD];
    let hours = [OLD_HOUR, OLD_HOUR + 1, OLD_HOUR + 2];
    let mut buckets = Vec::new();
    let mut writer = 0xD0u128;
    for &shard in &shards {
        for &hour in &hours {
            writer += 1;
            seed_metrics_input(mem.as_ref(), shard, hour, writer, 1).await;
            buckets.push(bucket_in(signal, shard, hour));
        }
    }
    seed_metrics_input(mem.as_ref(), SHARD, RECENT_HOUR, 0xB1, 1).await;
    let request = pending_in(signal, request_id_n(0), victim(signal));
    let pending = std::slice::from_ref(&request);

    fold_head(&mem, signal, created, 1, None).await;
    for b in &buckets {
        run_rewrite_in(mem.as_ref(), &clock, b, pending).await;
    }
    let report = refold(&mem, signal, created + 3 * NS_PER_HOUR, 2, &hours).await;
    assert_eq!(report.refold_hours_reconciled, 3, "{report:?}");
    let parts = head_part_keys(mem.as_ref(), signal).await;
    assert!(!parts.is_empty());

    // One cache, six buckets.
    let store = CountingStore::new(mem.clone());
    let mut reach = SnapshotReachability::new();
    for b in &buckets {
        let out = bucket_erasure_completion_with_reach(
            &mut reach,
            &store,
            &clock,
            &cfg(),
            &NoLeases,
            b,
            pending,
        )
        .await
        .expect("completion");
        assert_clear(&out, "every bucket refolded");
    }
    assert_eq!(store.gets(&head_key_for(signal)), 1, "one HEAD GET in all");
    for part in &parts {
        assert_eq!(store.gets(part), 1, "part {part} read exactly once");
    }
    assert_eq!(
        catalog_gets(&store),
        1 + parts.len() as u64,
        "HEAD and the parts it names, nothing else under catalog/: {:?}",
        store.gets_matching("/catalog/")
    );
    assert_eq!(store.lists_matching("maint/unn").len(), 0, "no marker LIST");
    assert_eq!(
        store.lists_matching("/catalog/").len(),
        0,
        "no catalog LIST"
    );
    assert_eq!(store.puts_matching("").len(), 0, "no PUT");
    assert_eq!(store.deletes_matching("").len(), 0, "no DELETE");

    // The capture build's second call for a bucket shares the cache.
    let first = &buckets[0];
    let before = catalog_gets(&store);
    let prefix = keys::commit_shard_hour_prefix(
        &first.tenant_hash,
        first.signal,
        first.shard,
        first.ingest_hour_bucket,
    )
    .unwrap();
    let rewrite_key = rewrite_record_keys(mem.as_ref(), first).await.remove(0);
    let superseded_commit = list_all(mem.as_ref(), &prefix)
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.key)
        .find(|k| {
            matches!(
                keys::partition_bucket_entry(k),
                Ok(BucketEntry::CommitRecord(_))
            )
        })
        .expect("the bucket's one input commit record");
    let lists_before = store
        .lists_matching(&prefix)
        .get(&prefix)
        .copied()
        .unwrap_or(0);
    let rewrite_gets_before = store.gets(&rewrite_key);
    let commit_gets_before = store.gets(&superseded_commit);
    let non_catalog_before = non_catalog_gets(&store);
    let out = bucket_erasure_completion_with_reach(
        &mut reach,
        &store,
        &clock,
        &cfg(),
        &NoLeases,
        first,
        pending,
    )
    .await
    .expect("completion");
    assert_clear(&out, "the same bucket again");
    assert_eq!(
        catalog_gets(&store),
        before,
        "no catalog GET the second time"
    );
    // The data-key requests of one bucket's call: the served-set check lists
    // the bucket and reads the rewrite record and the input's commit record
    // once each, and the chain gather does each once more.
    assert_eq!(
        store
            .lists_matching(&prefix)
            .get(&prefix)
            .copied()
            .unwrap_or(0)
            - lists_before,
        2,
        "bucket LISTs: served set 1, gather 1"
    );
    assert_eq!(
        store.gets(&rewrite_key) - rewrite_gets_before,
        2,
        "rewrite record GETs: served set 1, gather 1"
    );
    assert_eq!(
        store.gets(&superseded_commit) - commit_gets_before,
        2,
        "superseded input commit record GETs: served set 1, gather 1"
    );
    assert_eq!(
        non_catalog_gets(&store) - non_catalog_before,
        4,
        "every GET outside the catalog: the two above twice each, nothing else"
    );

    // No rewrite record: no catalog request, with a fresh cache.
    let store = CountingStore::new(mem.clone());
    let mut fresh = SnapshotReachability::new();
    let recent = bucket_in(signal, SHARD, RECENT_HOUR);
    let out = bucket_erasure_completion_with_reach(
        &mut fresh,
        &store,
        &clock,
        &cfg(),
        &NoLeases,
        &recent,
        pending,
    )
    .await
    .expect("completion");
    assert_eq!(catalog_gets(&store), 0, "{out:?}");

    // A request the served set already blocks: every bucket's live rewrite
    // omits it, so the check is skipped.
    let other = pending_in(signal, request_id_n(9), victim(signal));
    let out = bucket_erasure_completion_with_reach(
        &mut fresh,
        &store,
        &clock,
        &cfg(),
        &NoLeases,
        first,
        std::slice::from_ref(&other),
    )
    .await
    .expect("completion");
    assert_eq!(out.blocked, ids(&[&other]), "the served set blocks it");
    assert_eq!(out.blocked_by_head, HashSet::new());
    assert_eq!(catalog_gets(&store), 0, "and the check reads nothing");

    // The per-call entry point: one HEAD GET per bucket.
    let store = CountingStore::new(mem.clone());
    for b in &buckets {
        assert_clear(&complete(&store, &clock, b, pending).await, "per call");
    }
    assert_eq!(
        store.gets(&head_key_for(signal)),
        6,
        "one HEAD GET per bucket"
    );
}

/// How the completion check's GETs outside the catalog scale with the inputs a
/// rewrite superseded: a one-input and a two-input bucket on one shard, each
/// rewritten for the same request and refolded, each judged a second time
/// through a warm cache. The served set reads the rewrite record and each
/// listed commit record once, and the chain gather reads the rewrite record and
/// each superseded input's commit record once more: 4 GETs for one input, 6
/// for two, and no catalog GET either time.
///
/// Rules out a count that ignores how many inputs the rewrite superseded (6
/// would equal 4), and a doubled read (8 and 12). Flipped line: the loop in
/// `gather_l0_inputs` reading only the first input's commit record, which
/// gives 5 for the two-input bucket.
#[tokio::test]
async fn a_second_superseded_input_adds_two_record_gets() {
    let signal = Signal::Metrics;
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let (one_hour, two_hour) = (OLD_HOUR, OLD_HOUR + 1);
    seed_metrics_input(mem.as_ref(), SHARD, one_hour, 0xF1, 1).await;
    seed_metrics_input(mem.as_ref(), SHARD, two_hour, 0xF2, 1).await;
    seed_metrics_input(mem.as_ref(), SHARD, two_hour, 0xF3, 2).await;
    seed_metrics_input(mem.as_ref(), SHARD, RECENT_HOUR, 0xB1, 1).await;
    let one = bucket_in(signal, SHARD, one_hour);
    let two = bucket_in(signal, SHARD, two_hour);
    let request = pending_in(signal, request_id_n(0), victim(signal));
    let pending = std::slice::from_ref(&request);

    fold_head(&mem, signal, created, 1, None).await;
    for b in [&one, &two] {
        run_rewrite_in(mem.as_ref(), &clock, b, pending).await;
    }
    let report = refold(
        &mem,
        signal,
        created + 3 * NS_PER_HOUR,
        2,
        &[one_hour, two_hour],
    )
    .await;
    assert_eq!(report.refold_hours_reconciled, 2, "{report:?}");
    let two_rewrite = rewrite_record_keys(mem.as_ref(), &two).await;
    assert_eq!(two_rewrite.len(), 1);
    let record =
        erasure::decode_rewrite(&get_full(mem.as_ref(), &two_rewrite[0]).await).expect("rewrite");
    assert_eq!(record.inputs.len(), 2, "one rewrite superseded both inputs");

    let store = CountingStore::new(mem.clone());
    let mut reach = SnapshotReachability::new();
    for b in [&one, &two] {
        let out = bucket_erasure_completion_with_reach(
            &mut reach,
            &store,
            &clock,
            &cfg(),
            &NoLeases,
            b,
            pending,
        )
        .await
        .expect("completion");
        assert_clear(&out, "the first call");
    }
    let mut deltas = Vec::new();
    for b in [&one, &two] {
        let catalog_before = catalog_gets(&store);
        let before = non_catalog_gets(&store);
        let out = bucket_erasure_completion_with_reach(
            &mut reach,
            &store,
            &clock,
            &cfg(),
            &NoLeases,
            b,
            pending,
        )
        .await
        .expect("completion");
        assert_clear(&out, "the second call");
        assert_eq!(catalog_gets(&store), catalog_before, "no catalog GET");
        deltas.push(non_catalog_gets(&store) - before);
    }
    assert_eq!(
        deltas,
        [4, 6],
        "GETs outside the catalog: rewrite record and each input's commit record, \
         once in the served set and once in the gather"
    );
}

// --- T4 ---------------------------------------------------------------------

/// Three old hours on one shard: hour A rewritten for windowed request P, hour
/// B compacted (no rewrite, so no subject row was touched), hour C rewritten
/// for windowed request Q. A fold of a newer hour leaves HEAD naming every
/// superseded input in all three. Completion blocks P only in A and Q only in
/// C, and B blocks neither. A refold of A alone clears P while B's compacted
/// inputs are still named.
///
/// Rules out: a bucket-wide test that blocks on any superseded input HEAD
/// still names (B would block both, and A would block Q), and a test that
/// ignores the request id (C would block P, and A would block Q).
#[tokio::test]
async fn a_late_compaction_that_touched_no_subject_row_does_not_block() {
    let signal = Signal::Metrics;
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let (hour_a, hour_b, hour_c) = (OLD_HOUR, OLD_HOUR + 1, OLD_HOUR + 2);
    let mut b_commits = Vec::new();
    for (n, &hour) in [hour_a, hour_b, hour_c].iter().enumerate() {
        for seq in 1..=2u64 {
            let key = seed_metrics_input(
                mem.as_ref(),
                SHARD,
                hour,
                0xE0 + n as u128 * 16 + u128::from(seq),
                seq,
            )
            .await;
            if hour == hour_b {
                b_commits.push(key);
            }
        }
    }
    seed_metrics_input(mem.as_ref(), SHARD, RECENT_HOUR, 0xB1, 1).await;
    let b_inputs = data_keys_of(mem.as_ref(), &b_commits).await;
    let p = pending_in_hour(signal, request_id_n(1), victim(signal), hour_a);
    let q = pending_in_hour(signal, request_id_n(2), victim(signal), hour_c);
    let pending = [p.clone(), q.clone()];
    let (a, b, c) = (
        bucket_in(signal, SHARD, hour_a),
        bucket_in(signal, SHARD, hour_b),
        bucket_in(signal, SHARD, hour_c),
    );

    fold_head(&mem, signal, created, 1, None).await;
    run_rewrite_in(mem.as_ref(), &clock, &a, std::slice::from_ref(&p)).await;
    let outcome = compact_bucket(mem.as_ref(), &clock, &cfg(), &b)
        .await
        .expect("compaction");
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
    run_rewrite_in(mem.as_ref(), &clock, &c, std::slice::from_ref(&q)).await;
    fold_head(&mem, signal, created + 3 * NS_PER_HOUR, 2, None).await;
    assert_eq!(
        head_named_data_keys(mem.as_ref(), signal, SHARD, hour_b).await,
        b_inputs,
        "HEAD still names the inputs the late compaction superseded"
    );

    let in_a = complete(mem.as_ref(), &clock, &a, &pending).await;
    assert_eq!(in_a.blocked, ids(&[&p]));
    assert_eq!(in_a.blocked_by_head, ids(&[&p]));
    assert_eq!(in_a.refold_hours, BTreeSet::from([hour_a]));
    assert_clear(
        &complete(mem.as_ref(), &clock, &b, &pending).await,
        "the compacted hour",
    );
    let in_c = complete(mem.as_ref(), &clock, &c, &pending).await;
    assert_eq!(in_c.blocked, ids(&[&q]));
    assert_eq!(in_c.blocked_by_head, ids(&[&q]));
    assert_eq!(in_c.refold_hours, BTreeSet::from([hour_c]));

    let report = refold(&mem, signal, created + 6 * NS_PER_HOUR, 3, &[hour_a]).await;
    assert_eq!(report.refold_hours_reconciled, 1, "{report:?}");
    assert_eq!(
        head_named_data_keys(mem.as_ref(), signal, SHARD, hour_b).await,
        b_inputs,
        "the compacted hour was not refolded"
    );
    assert_clear(
        &complete(mem.as_ref(), &clock, &a, &pending).await,
        "hour A after its refold",
    );
    assert_clear(
        &complete(mem.as_ref(), &clock, &b, &pending).await,
        "the compacted hour",
    );
    assert_eq!(
        complete(mem.as_ref(), &clock, &c, &pending).await,
        in_c,
        "hour C waits for its own refold"
    );
}

// --- T5 ---------------------------------------------------------------------

/// R1 rewrites the raw inputs and a fold reconciles the hour; R2 supersedes R1
/// and a fold reconciles again; a sweep past R2's horizon deletes R1's record,
/// its parts and the raw inputs; R3 supersedes R2 and no fold reaches the
/// hour. The walk from R3 is cut at R1's missing record, and its group holds
/// R2's record and parts, which HEAD names. Completion then blocks every
/// pending request: R3's own and Q, which no record names and whose window
/// holds no row of the hour. After a refold the same cut chain blocks nothing.
///
/// Rules out: ignoring truncation (Q would complete while HEAD names R2's
/// parts), and blocking on every truncated chain (the chain stays cut after
/// the refold).
#[tokio::test]
async fn a_cut_chain_blocks_every_pending_request() {
    let signal = Signal::Metrics;
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_hours(mem.as_ref(), signal).await;
    let bucket = old_bucket_for(signal);
    let x = pending_in(signal, request_id_n(0), victim(signal));
    let y = pending_in(signal, request_id_n(1), "absent1");
    let z = pending_in(signal, request_id_n(2), "absent2");
    let q = pending_in_hour(signal, request_id_n(3), victim(signal), RECENT_HOUR);

    fold_head(&mem, signal, created, 1, None).await;
    run_rewrite_in(mem.as_ref(), &clock, &bucket, std::slice::from_ref(&x)).await;
    let r1 = rewrite_record_keys(mem.as_ref(), &bucket).await.remove(0);
    fold_head(&mem, signal, created + 3 * NS_PER_HOUR, 2, Some(200)).await;
    clock.set(created + 4 * NS_PER_HOUR);
    run_rewrite_in(mem.as_ref(), &clock, &bucket, std::slice::from_ref(&y)).await;
    let r2 = rewrite_record_keys(mem.as_ref(), &bucket)
        .await
        .into_iter()
        .find(|k| *k != r1)
        .unwrap();
    let r2_parts = rewrite_part_keys(mem.as_ref(), &r2).await;
    fold_head(&mem, signal, created + 6 * NS_PER_HOUR, 3, Some(200)).await;
    assert_eq!(
        head_named_data_keys(mem.as_ref(), signal, SHARD, OLD_HOUR).await,
        r2_parts,
        "the reconciled HEAD names R2's parts alone"
    );

    let swept_at = created + 4 * NS_PER_HOUR + cfg().protection_horizon_ns + NS_PER_HOUR;
    clock.set(swept_at);
    let swept = sweep_superseded(
        mem.as_ref(),
        &clock,
        &cfg(),
        &NoLeases,
        &tenant_hash(),
        signal,
        SHARD,
    )
    .await
    .expect("sweep");
    assert!(swept.records_deleted > 0, "{swept:?}");
    assert!(mem.head(&r1).await.is_err(), "R1's record is gone");
    for key in &commit_keys {
        assert!(mem.head(key).await.is_err(), "the raw input {key} is gone");
    }
    assert!(mem.head(&r2).await.is_ok(), "R2's record survives");

    run_rewrite_in(mem.as_ref(), &clock, &bucket, std::slice::from_ref(&z)).await;
    let report = fold_head(&mem, signal, swept_at + NS_PER_HOUR, 4, None).await;
    assert!(!report.no_op);
    assert_eq!(
        head_named_data_keys(mem.as_ref(), signal, SHARD, OLD_HOUR).await,
        r2_parts,
        "no fold reached the hour after R3"
    );

    let pending = [z.clone(), q.clone()];
    let blocked = complete(mem.as_ref(), &clock, &bucket, &pending).await;
    assert_eq!(blocked.blocked, ids(&[&z, &q]));
    assert_eq!(blocked.blocked_by_head, ids(&[&z, &q]));
    assert_eq!(blocked.refold_hours, BTreeSet::from([OLD_HOUR]));

    let report = refold(&mem, signal, swept_at + 3 * NS_PER_HOUR, 5, &[OLD_HOUR]).await;
    assert_eq!(report.refold_hours_reconciled, 1, "{report:?}");
    assert!(
        mem.head(&r2).await.is_ok(),
        "the chain from R3 is still cut at R1"
    );
    assert_clear(
        &complete(mem.as_ref(), &clock, &bucket, &pending).await,
        "the cut chain HEAD no longer names",
    );
}

// --- T7 ---------------------------------------------------------------------

/// A [`LeaseCheck`] protecting one key prefix.
struct HoldPrefix(String);

impl LeaseCheck for HoldPrefix {
    fn is_protected(&self, key: &str) -> bool {
        key.starts_with(&self.0)
    }
}

/// With the default config (the pinned-query window on), completion is clear
/// as soon as the refold lands: the pre-rewrite `.csnap` part and the other
/// catalog objects the earlier folds wrote are all still listed, no
/// `maint/unn/` marker is listed or written, and a hold over the chain's
/// `l0/` data prefix changes nothing.
///
/// Rules out: a check that waits for the catalog sweep (the stale objects are
/// still there), and a check that reuses the observing pass's holds (the
/// pinned-query window would hold the chain for want of a marker, and the
/// legal hold would hold it for the protected data key).
#[tokio::test]
async fn done_does_not_wait_for_the_sweep() {
    let signal = Signal::Logs;
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    // A declared typed column makes every fold of a logs part write a `.cstat`
    // beside its `.csnap`.
    let tenant_config = ravel_catalog::TenantConfig {
        typed_attr_columns: Some(vec![ravel_catalog::DeclaredTypedColumn {
            key: "status".to_string(),
            ty: ravel_catalog::DeclaredColumnType::I64,
        }]),
        ..ravel_catalog::TenantConfig::new(ravel_catalog::TenantLifecycleState::Active)
    };
    ravel_catalog::set_tenant_config(mem.as_ref(), &tenant_hash(), &tenant_config, 1)
        .await
        .expect("write tenant config");
    let commit_keys = seed_two_hours(mem.as_ref(), signal).await;
    let bucket = old_bucket_for(signal);
    let request = pending_in(signal, request_id_n(0), victim(signal));
    fold_head(&mem, signal, created, 1, None).await;
    run_rewrite_in(
        mem.as_ref(),
        &clock,
        &bucket,
        std::slice::from_ref(&request),
    )
    .await;
    fold_head(&mem, signal, created + 3 * NS_PER_HOUR, 2, None).await;
    let stale_parts = head_part_keys(mem.as_ref(), signal).await;
    let catalog_before: BTreeSet<String> = list_all(mem.as_ref(), &catalog_prefix(signal))
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.key)
        .filter(|k| !k.ends_with("/HEAD"))
        .collect();
    assert!(stale_parts.iter().all(|k| k.ends_with(".csnap")));
    assert!(
        catalog_before.iter().any(|k| k.ends_with(".cstat")),
        "the folds wrote a column-statistics object: {catalog_before:?}"
    );

    let report = refold(&mem, signal, created + 6 * NS_PER_HOUR, 3, &[OLD_HOUR]).await;
    assert_eq!(report.refold_hours_reconciled, 1, "{report:?}");
    assert!(
        head_part_keys(mem.as_ref(), signal)
            .await
            .is_disjoint(&stale_parts),
        "HEAD no longer names the pre-rewrite part"
    );

    let data_key = data_keys_of(mem.as_ref(), &commit_keys)
        .await
        .into_iter()
        .next()
        .unwrap();
    let l0_prefix = data_key[..data_key.rfind('/').unwrap() + 1].to_string();
    assert!(l0_prefix.contains("/l0/"), "{l0_prefix}");
    let hold = HoldPrefix(l0_prefix);
    assert!(hold.is_protected(&data_key));

    let defaults = CompactorConfig::default();
    assert!(
        defaults.max_query_duration_ns > 0,
        "the pinned window is on"
    );
    for (what, lease) in [
        ("no hold", &NoLeases as &dyn LeaseCheck),
        ("a hold on the chain's l0/ prefix", &hold),
    ] {
        let store = CountingStore::new(mem.clone());
        let out = bucket_erasure_completion(
            &store,
            &clock,
            &defaults,
            lease,
            &bucket,
            std::slice::from_ref(&request),
        )
        .await
        .expect("completion");
        assert_clear(&out, &format!("right after the refold, {what}"));
        assert_eq!(store.lists_matching("maint/unn").len(), 0);
        assert_eq!(store.gets_matching("maint/unn").len(), 0);
        assert_eq!(store.gets_matching(".cstat").len(), 0, "no .cstat read");
        assert_eq!(store.gets_matching(".kidx").len(), 0, "no .kidx read");
        assert_eq!(store.puts_matching("").len(), 0);
    }
    for key in &catalog_before {
        assert!(
            mem.head(key).await.is_ok(),
            "{key} is still in the store: completion did not wait for its sweep"
        );
    }
}

// --- T8 ---------------------------------------------------------------------

/// The hours `list_erasure_scan_hours` would list for `shard`.
async fn scan_hours(store: &dyn ObjectStoreBackend, shard: u32) -> Vec<u32> {
    let prefix =
        keys::commit_shard_prefix(&tenant_hash(), Signal::Metrics, shard).expect("shard prefix");
    let listed = store.list_delimited(&prefix).await.expect("list delimited");
    let mut hours: Vec<u32> = listed
        .common_prefixes
        .iter()
        .map(|common| {
            let rest = common
                .strip_prefix(&prefix)
                .and_then(|r| r.strip_suffix('/'))
                .unwrap_or("");
            keys::parse_ingest_hour_string(rest).expect("hour segment")
        })
        .collect();
    hours.sort_unstable();
    hours
}

/// One `(tenant, metrics)` erasure pass at `now_ns` in the shape of
/// `erasure_tick` in tests/erasure_sweep.rs, which mirrors the server's
/// `run_erasure_pass`: rewrite every discovered bucket, run completion over
/// every bucket, then write a `.done` for each request no bucket blocked, and
/// only when nothing deferred. Returns the number of `.done` written.
async fn erasure_tick(store: &dyn ObjectStoreBackend, now_ns: i64) -> usize {
    let clock = FixedClock::new(now_ns);
    let config = CompactorConfig::default();
    let mut memo = MaintainMemo::with_default_interval();
    let pending = ravel_maintain::pending_erasure_requests(store, &tenant_hash(), Signal::Metrics)
        .await
        .expect("list pending requests");
    let mut hours: BTreeSet<u32> = scan_hours(store, SHARD).await.into_iter().collect();
    hours.extend(ravel_maintain::erasure_rewrite::ack_open_ingest_hours(
        &pending,
    ));
    let mut blocked = HashSet::new();
    let mut deferred = false;
    for hour in hours {
        let b = bucket_at(hour);
        match erasure_rewrite_bucket(store, &clock, &config, &NoLeases, &b, &pending, &mut memo)
            .await
            .expect("rewrite bucket")
        {
            ErasureRewriteOutcome::Held
            | ErasureRewriteOutcome::Rewritten {
                publish: ravel_maintain::PublishOutcome::Abandoned,
                ..
            } => deferred = true,
            _ => {}
        }
        let completion = bucket_erasure_completion(store, &clock, &config, &NoLeases, &b, &pending)
            .await
            .expect("completion gate");
        deferred |= completion.unresolved;
        blocked.extend(completion.blocked);
    }
    if deferred {
        return 0;
    }
    let mut written = 0;
    for entry in &pending {
        if blocked.contains(&entry.request.request_id) {
            continue;
        }
        let completion = ravel_proto::commit::v1::ErasureCompletion {
            format_version: erasure::FORMAT_VERSION,
            tenant_hash: entry.request.tenant_hash.clone(),
            signal: entry.request.signal,
            request_id: entry.request.request_id.clone(),
            predicate_hash: vec![0x11; 32],
            bucket_drops: vec![],
            requested_unix_ns: entry.request.created_unix_ns,
            completed_unix_ns: now_ns.max(entry.request.created_unix_ns),
            deferral_cause: 0,
        };
        let key = keys::erasure_completion_key_for(&completion).expect("done key");
        match store
            .put(
                &key,
                erasure::encode_completion(&completion),
                PutOptions::create_if_absent(),
            )
            .await
        {
            Ok(_) => written += 1,
            Err(ravel_object_store::StoreError::AlreadyExists) => {}
            Err(err) => panic!("put .done: {err}"),
        }
    }
    written
}

/// No fold reaches the rewritten hour: three ticks past the protection horizon
/// write no `.done`. After the refold the next tick writes exactly one.
///
/// Rules out a completion that writes `.done` while nothing will refold the
/// hour (today's code writes it on the first tick that may judge the buckets).
#[tokio::test]
async fn no_refold_no_done() {
    let signal = Signal::Metrics;
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    seed_two_hours(mem.as_ref(), signal).await;
    let mut request = pending_in(signal, request_id_n(0), victim(signal));
    request.request.created_unix_ns = created;
    put_dreq(mem.as_ref(), &request).await;
    fold_head(&mem, signal, created, 1, None).await;

    assert_eq!(
        erasure_tick(mem.as_ref(), created).await,
        0,
        "the ack hour is open"
    );
    assert_eq!(
        rewrite_record_keys(mem.as_ref(), &old_bucket_for(signal))
            .await
            .len(),
        1,
        "the first tick rewrote the old hour"
    );
    let past = created + CompactorConfig::default().protection_horizon_ns + NS_PER_HOUR;
    for n in 0..3 {
        let now = past + n * NS_PER_HOUR;
        assert_eq!(
            erasure_tick(mem.as_ref(), now).await,
            0,
            "tick {n} at {now}"
        );
    }
    let done_key = keys::erasure_completion_key(&tenant_hash(), signal, request_id_n(0)).unwrap();
    assert!(mem.head(&done_key).await.is_err());

    let report = refold(&mem, signal, past + 3 * NS_PER_HOUR, 2, &[OLD_HOUR]).await;
    assert_eq!(report.refold_hours_reconciled, 1, "{report:?}");
    assert_eq!(erasure_tick(mem.as_ref(), past + 4 * NS_PER_HOUR).await, 1);
    assert!(mem.head(&done_key).await.is_ok());
}

// --- ADR-5255 decision 8: the count index as a carrier -----------------------

/// The compaction record of [`OLD_HOUR`]'s bucket and its key, after
/// [`compact_bucket`] published it.
async fn old_hour_compaction_record(
    store: &dyn ObjectStoreBackend,
) -> (String, ravel_proto::commit::v1::CompactionRecord) {
    let b = old_bucket_for(Signal::Metrics);
    let prefix =
        keys::commit_shard_hour_prefix(&b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket)
            .unwrap();
    let mut found = Vec::new();
    for meta in list_all(store, &prefix).await.unwrap() {
        if matches!(
            keys::partition_bucket_entry(&meta.key),
            Ok(BucketEntry::CompactionRecord(_))
        ) {
            let record = ravel_commit::record::decode_compaction(&get_full(store, &meta.key).await)
                .expect("compaction record");
            found.push((meta.key, record));
        }
    }
    assert_eq!(found.len(), 1, "one compaction record in the old hour");
    found.remove(0)
}

/// Compact [`OLD_HOUR`], then give its record field 12, as a build with the
/// count-index writer on would have published it, and PUT the index it names.
/// Field 12 is outside the `input_set_hash` preimage, so the record keeps its
/// key. Returns the record's `input_set_hash` and the index key.
async fn compact_old_hour_with_index(
    store: &dyn ObjectStoreBackend,
    clock: &FixedClock,
) -> (Vec<u8>, String) {
    let outcome = compact_bucket(store, clock, &cfg(), &old_bucket_for(Signal::Metrics))
        .await
        .expect("compaction");
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
    let (key, mut record) = old_hour_compaction_record(store).await;
    record.count_index = Some(ravel_proto::commit::v1::CountIndexRef {
        kind: 1,
        container_version: 1,
        blake3: vec![0x5A; 32],
        size: 64,
    });
    ravel_commit::record::stamp_compaction_format_version(&mut record);
    assert_eq!(
        record.format_version,
        ravel_commit::record::COMPACTION_COUNT_INDEX_FORMAT_VERSION
    );
    assert_eq!(keys::compaction_record_key_for(&record).unwrap(), key);
    store
        .put(
            &key,
            ravel_commit::record::encode_compaction(&record),
            PutOptions::default(),
        )
        .await
        .expect("republish the record with field 12");
    let index_key = ravel_codec::didx::cidx_key(
        &tenant_hash().0,
        Signal::Metrics.key_prefix(),
        SHARD,
        OLD_HOUR,
        record.input_set_hash.as_slice().try_into().unwrap(),
        &[0x5A; 32],
    )
    .unwrap();
    store
        .put(&index_key, vec![0u8; 64].into(), PutOptions::default())
        .await
        .expect("put the index");
    (record.input_set_hash, index_key)
}

/// The `input_set_hash` of every count-index reference the current metrics
/// HEAD's part headers carry.
async fn head_index_refs(store: &dyn ObjectStoreBackend) -> Vec<Vec<u8>> {
    let head = read_head(store, Signal::Metrics).await;
    let limits = ravel_catalog::PartLimits {
        max_snapshot_part_bytes: ravel_catalog::DEFAULT_MAX_SNAPSHOT_PART_BYTES,
    };
    let mut out = Vec::new();
    for part_ref in &head.parts {
        let bytes = get_full(store, &part_ref.key).await;
        let part = ravel_catalog::decode_part(bytes.as_ref(), &limits).expect("part decodes");
        out.extend(
            part.header
                .count_indexes
                .iter()
                .map(|r| r.input_set_hash.clone()),
        );
    }
    out
}

/// A fold names the compaction record's index in the part header. A rewrite
/// supersedes the record, and a fold of a newer hour leaves the old hour
/// unreconciled, so the header still names the index. The refold of the hour
/// drops the superseded record's entries and the reference with them, while
/// the index object itself is still in the store.
///
/// Rules out a fold that carries a header reference past the record's
/// supersession (the refold would keep it), which would leave rule 1's entry
/// check passing while HEAD still names a carrier of erased data.
#[tokio::test]
async fn refold_drops_superseded_index_ref() {
    let signal = Signal::Metrics;
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    seed_two_hours(mem.as_ref(), signal).await;
    let (input_set_hash, index_key) = compact_old_hour_with_index(mem.as_ref(), &clock).await;
    fold_head(&mem, signal, created, 1, None).await;
    assert_eq!(
        head_index_refs(mem.as_ref()).await,
        vec![input_set_hash.clone()]
    );

    let request = pending_in(signal, request_id_n(0), victim(signal));
    run_rewrite_in(
        mem.as_ref(),
        &clock,
        &old_bucket_for(signal),
        std::slice::from_ref(&request),
    )
    .await;
    fold_head(&mem, signal, created + 3 * NS_PER_HOUR, 2, None).await;
    assert_eq!(
        head_index_refs(mem.as_ref()).await,
        vec![input_set_hash.clone()],
        "a fold that does not re-list the hour carries the reference"
    );

    let report = refold(&mem, signal, created + 6 * NS_PER_HOUR, 3, &[OLD_HOUR]).await;
    assert_eq!(report.refold_hours_reconciled, 1, "{report:?}");
    assert_eq!(head_index_refs(mem.as_ref()).await, Vec::<Vec<u8>>::new());
    assert!(mem.head(&index_key).await.is_ok(), "the index object stays");
}

/// [`no_refold_no_done`] over a compacted hour whose record names a count
/// index: no `.done` until the refold, exactly one after it, and the old
/// index object is still in the store when it is written (ADR-4747 rule 2:
/// completion does not wait for physical deletion).
///
/// Rules out a completion that waits for the index delete (no `.done` while
/// the index object is present) and one that writes `.done` before the
/// refold drops the entries and the reference.
#[tokio::test]
async fn done_needs_refold_not_index_delete() {
    let signal = Signal::Metrics;
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    seed_two_hours(mem.as_ref(), signal).await;
    let (input_set_hash, index_key) = compact_old_hour_with_index(mem.as_ref(), &clock).await;
    let mut request = pending_in(signal, request_id_n(0), victim(signal));
    request.request.created_unix_ns = created;
    put_dreq(mem.as_ref(), &request).await;
    fold_head(&mem, signal, created, 1, None).await;
    assert_eq!(head_index_refs(mem.as_ref()).await, vec![input_set_hash]);

    assert_eq!(
        erasure_tick(mem.as_ref(), created).await,
        0,
        "the ack hour is open"
    );
    assert_eq!(
        rewrite_record_keys(mem.as_ref(), &old_bucket_for(signal))
            .await
            .len(),
        1,
        "the first tick rewrote the old hour"
    );
    let past = created + CompactorConfig::default().protection_horizon_ns + NS_PER_HOUR;
    assert_eq!(erasure_tick(mem.as_ref(), past).await, 0, "no refold yet");
    let done_key = keys::erasure_completion_key(&tenant_hash(), signal, request_id_n(0)).unwrap();
    assert!(mem.head(&done_key).await.is_err());

    let report = refold(&mem, signal, past + NS_PER_HOUR, 2, &[OLD_HOUR]).await;
    assert_eq!(report.refold_hours_reconciled, 1, "{report:?}");
    assert_eq!(head_index_refs(mem.as_ref()).await, Vec::<Vec<u8>>::new());
    assert_eq!(erasure_tick(mem.as_ref(), past + 2 * NS_PER_HOUR).await, 1);
    assert!(mem.head(&done_key).await.is_ok());
    assert!(
        mem.head(&index_key).await.is_ok(),
        "the superseded record's index is still in the store"
    );
}
