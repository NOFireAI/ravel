//! The superseded-input sweep's HEAD-reachability gate (ADR-0020 delete
//! blocker, applied to rule 2).
//!
//! A selective-erasure rewrite record can land in any sealed hour, including
//! one the fold's fixed reconcile window and its retention-frontier band both
//! miss. The snapshot part covering that hour then keeps naming the
//! pre-rewrite inputs. Deleting those inputs on the protection horizon alone
//! makes every query over that hour fail closed until the fold catches up, so
//! the sweep asks the same question retention asks before deleting: does the
//! live catalog HEAD still name this object?
//!
//! Every fixture here uses a rewrite in an hour 100 hours behind the fold
//! watermark, well outside the default 26-hour reconcile window and with no
//! retirement frontier configured, so the second fold provably does not
//! refresh it. Each test names the line whose flip breaks it, per the repo's
//! prove-the-test discipline.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;

use common::*;
use ravel_commit::keys::{self, BucketEntry};
use ravel_commit::{erasure, signal};
use ravel_maintain::{
    Bucket, CompactorConfig, ErasureRequestSweepOutcome, ErasureRewriteOutcome, FixedClock,
    LeaseCheck, LegalHoldCheck, MaintainMemo, NoLeases, PendingErasureRequest,
    SupersededSweepOutcome, SweepReport, erasure_rewrite_bucket, shard_hold_scopes,
    sweep_erasure_requests, sweep_shard, sweep_shard_zoned, sweep_superseded, write_hold_set,
};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::commit::v1::{
    ErasureBucketDrop, ErasureCompletion, ErasurePredicateMatcher, ErasureRequest, RewriteDrop,
};
use ravel_types::Signal;
use uuid::Uuid;

/// The rewritten hour: 100 hours behind the hour the fold watermark lands on,
/// so it is outside the default `fold_reconcile_window_hours` (26).
const OLD_HOUR: u32 = HOUR - 100;
/// A recent hour that keeps the fold watermark far ahead of [`OLD_HOUR`].
const RECENT_HOUR: u32 = HOUR;

const REQUEST_SEED: u128 = 0x0E45;

/// The pinned-query window (ADR-1133) zeroed, so a candidate's unnamed-since
/// marker is written and clears in the same pass and these tests see the
/// other delete rules alone. tests/pinned_window.rs pins the window.
fn cfg() -> CompactorConfig {
    CompactorConfig {
        max_query_duration_ns: 0,
        head_cache_ttl_ns: 0,
        clock_skew_allowance_ns: 0,
        ..CompactorConfig::default()
    }
}

fn old_bucket() -> Bucket {
    old_bucket_for(Signal::Metrics)
}

fn recent_bucket() -> Bucket {
    recent_bucket_for(Signal::Metrics)
}

/// [`OLD_HOUR`]'s bucket of `signal` on the shared shard.
fn old_bucket_for(signal: Signal) -> Bucket {
    Bucket::new(tenant_hash(), signal, SHARD, OLD_HOUR)
}

/// [`RECENT_HOUR`]'s bucket of `signal` on the shared shard.
fn recent_bucket_for(signal: Signal) -> Bucket {
    Bucket::new(tenant_hash(), signal, SHARD, RECENT_HOUR)
}

fn request_id() -> Uuid {
    Uuid::from_u128(REQUEST_SEED)
}

/// The `n`th distinct erasure request id; `request_id_n(0)` is
/// [`request_id`]. Each one becomes its own rewrite generation.
fn request_id_n(n: u128) -> Uuid {
    Uuid::from_u128(REQUEST_SEED + n)
}

fn head_key() -> String {
    head_key_for(Signal::Metrics)
}

fn head_key_for(signal: Signal) -> String {
    format!(
        "t/{}/catalog/{}/HEAD",
        tenant_hash().to_hex(),
        signal.key_prefix()
    )
}

/// Two L0 inputs in [`OLD_HOUR`] (both carrying the erasure subject) and one in
/// [`RECENT_HOUR`] that holds the fold watermark far ahead of them. Returns the
/// old hour's two commit keys, in seed order.
async fn seed_two_hours(store: &dyn ObjectStoreBackend) -> [String; 2] {
    let old_ns = i64::from(OLD_HOUR) * NS_PER_HOUR;
    let first = seed_input(
        store,
        &InputSpec::new_at(
            OLD_HOUR,
            Uuid::from_u128(0xA1),
            1,
            1,
            vec![
                raw_series("keep", &[("k", "a")], &[(old_ns + 1_000, 1.0)]),
                raw_series("victim", &[("k", "b")], &[(old_ns + 2_000, 5.0)]),
            ],
        ),
    )
    .await;
    let second = seed_input(
        store,
        &InputSpec::new_at(
            OLD_HOUR,
            Uuid::from_u128(0xA2),
            1,
            2,
            vec![raw_series(
                "victim",
                &[("k", "b")],
                &[(old_ns + 3_000, 3.0)],
            )],
        ),
    )
    .await;
    let recent_ns = i64::from(RECENT_HOUR) * NS_PER_HOUR;
    seed_input(
        store,
        &InputSpec::new_at(
            RECENT_HOUR,
            Uuid::from_u128(0xB1),
            1,
            1,
            vec![raw_series(
                "keep",
                &[("k", "c")],
                &[(recent_ns + 1_000, 2.0)],
            )],
        ),
    )
    .await;
    [first, second]
}

/// A windowless erasure request matching every series named `victim`.
fn pending_request() -> PendingErasureRequest {
    pending_request_for(request_id(), "victim")
}

/// A windowless erasure request under `id` matching every series named
/// `series`.
fn pending_request_for(id: Uuid, series: &str) -> PendingErasureRequest {
    pending_request_in(Signal::Metrics, id, series)
}

/// The predicate key a fixture request of `signal` matches on: the metric
/// name, or a log stream's `service.name` resource attribute (stream `n`
/// carries `svcN`).
fn predicate_key(signal: Signal) -> &'static str {
    match signal {
        Signal::Logs => "service.name",
        _ => "__name__",
    }
}

/// A windowless erasure request of `signal` under `id` whose single matcher is
/// [`predicate_key`] equal to `value`.
fn pending_request_in(signal: Signal, id: Uuid, value: &str) -> PendingErasureRequest {
    PendingErasureRequest {
        request_key: keys::erasure_request_key(&tenant_hash(), signal, id).expect("dreq key"),
        request: erasure_request_in(signal, id, value),
    }
}

fn erasure_request_in(signal: Signal, id: Uuid, value: &str) -> ErasureRequest {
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
        window_start_ns: 0,
        window_end_ns: 0,
        reason: String::new(),
    }
}

/// Publish a rewrite record into [`OLD_HOUR`], superseding both of its raw-L0
/// inputs.
async fn run_rewrite(store: &dyn ObjectStoreBackend, clock: &FixedClock) {
    run_rewrite_with(store, clock, &[pending_request()]).await
}

/// Publish one rewrite generation into [`OLD_HOUR`] applying `pending`. The
/// first call supersedes the bucket's raw L0 inputs; each later call with a
/// request id no live generation has applied yet supersedes the generation
/// before it, which is how these fixtures grow a supersession chain.
async fn run_rewrite_with(
    store: &dyn ObjectStoreBackend,
    clock: &FixedClock,
    pending: &[PendingErasureRequest],
) {
    run_rewrite_in(store, clock, &old_bucket(), pending).await
}

/// [`run_rewrite_with`] against an arbitrary bucket of the same shard.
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

/// Fold a HEAD for the metrics signal at `now_ns`. `reconcile_window_hours`
/// widens the fold's fixed reconcile window; the default (26) leaves
/// [`OLD_HOUR`] unreconciled forever, which is the defect this suite pins.
async fn fold_head(
    store: &Arc<MemoryStore>,
    now_ns: i64,
    folder: u128,
    reconcile_window_hours: Option<u32>,
) {
    fold_head_for(
        store,
        Signal::Metrics,
        now_ns,
        folder,
        reconcile_window_hours,
    )
    .await
}

/// [`fold_head`] for `signal`.
async fn fold_head_for(
    store: &Arc<MemoryStore>,
    signal: Signal,
    now_ns: i64,
    folder: u128,
    reconcile_window_hours: Option<u32>,
) {
    let dyn_store: Arc<dyn ObjectStoreBackend> = store.clone();
    let mut config = ravel_catalog::CatalogConfig {
        shard_count: SHARD + 1,
        ..Default::default()
    };
    if let Some(hours) = reconcile_window_hours {
        config.fold_reconcile_window_hours = hours;
    }
    let catalog = ravel_catalog::Catalog::new(dyn_store, config).expect("catalog");
    catalog
        .fold(
            &tenant_hash(),
            signal,
            Uuid::from_u128(folder),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("fold publishes a HEAD");
}

/// Every data-object key the current HEAD names for `hour`, reconstructed from
/// the snapshot entries independently of the sweep's own mapping: a level-0
/// entry carries a 16-byte `writer_id`, a level-1 entry carries its parent
/// record's 32-byte `input_set_hash` there and the `part_index` in
/// `writer_epoch`.
async fn head_named_data_keys(store: &dyn ObjectStoreBackend, hour: u32) -> BTreeSet<String> {
    head_named_data_keys_for(store, Signal::Metrics, hour).await
}

/// [`head_named_data_keys`] off `signal`'s HEAD.
async fn head_named_data_keys_for(
    store: &dyn ObjectStoreBackend,
    signal: Signal,
    hour: u32,
) -> BTreeSet<String> {
    let got = get_full(store, &head_key_for(signal)).await;
    let head = ravel_catalog::decode_head(got.as_ref()).expect("HEAD decodes");
    let limits = ravel_catalog::PartLimits {
        max_snapshot_part_bytes: ravel_catalog::DEFAULT_MAX_SNAPSHOT_PART_BYTES,
    };
    let mut out = BTreeSet::new();
    for part_ref in &head.parts {
        let bytes = get_full(store, &part_ref.key).await;
        let part = ravel_catalog::decode_part(bytes.as_ref(), &limits).expect("part decodes");
        for entry in &part.entries {
            if entry.ingest_hour_bucket != hour {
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

/// The L0 data-object keys physically present for `bucket`'s shard, restricted
/// to the ones `expected` names (L0 keys carry no hour component, so the other
/// hour's object is filtered out by membership, never by prefix).
async fn present_keys(
    store: &dyn ObjectStoreBackend,
    candidates: &BTreeSet<String>,
) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for key in candidates {
        if store.head(key).await.is_ok() {
            out.insert(key.clone());
        }
    }
    out
}

/// The data-object key the commit record at `key` names.
async fn data_key_of(store: &dyn ObjectStoreBackend, key: &str) -> String {
    let bytes = get_full(store, key).await;
    let record = ravel_commit::record::decode(&bytes).expect("commit record decodes");
    keys::reconstruct_data_key(&record).expect("data key")
}

/// The old hour's superseded input data keys, read off the commit records the
/// fixture seeded (so the expected set never restates the sweep's arithmetic).
async fn seeded_input_data_keys(
    store: &dyn ObjectStoreBackend,
    commit_keys: &[String; 2],
) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for key in commit_keys {
        out.insert(data_key_of(store, key).await);
    }
    out
}

async fn sweep(
    store: &dyn ObjectStoreBackend,
    clock: &FixedClock,
) -> ravel_maintain::Result<SupersededSweepOutcome> {
    sweep_for(store, clock, Signal::Metrics).await
}

/// [`sweep`] over `signal`'s shard.
async fn sweep_for(
    store: &dyn ObjectStoreBackend,
    clock: &FixedClock,
    signal: Signal,
) -> ravel_maintain::Result<SupersededSweepOutcome> {
    let b = old_bucket_for(signal);
    sweep_superseded(
        store,
        clock,
        &cfg(),
        &NoLeases,
        &b.tenant_hash,
        b.signal,
        b.shard,
    )
    .await
}

/// The rewrite record's own key in the old bucket.
async fn rewrite_record_key(store: &dyn ObjectStoreBackend) -> String {
    rewrite_record_key_in(store, &old_bucket()).await
}

/// [`rewrite_record_key`] for an arbitrary bucket.
async fn rewrite_record_key_in(store: &dyn ObjectStoreBackend, b: &Bucket) -> String {
    let prefix =
        keys::commit_shard_hour_prefix(&b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket)
            .unwrap();
    for meta in list_all(store, &prefix).await.unwrap() {
        if matches!(
            keys::partition_bucket_entry(&meta.key),
            Ok(BucketEntry::RewriteRecord(_))
        ) {
            return meta.key;
        }
    }
    panic!("no rewrite record in bucket {}", b.ingest_hour_bucket);
}

/// The old bucket's rewrite record keys ordered oldest generation first: the
/// one that superseded the raw L0 inputs, then each record that superseded the
/// one before it. Reconstructed from the `superseded_record_key` pointers, so
/// it never restates the sweep's own walk.
async fn rewrite_chain(store: &dyn ObjectStoreBackend) -> Vec<String> {
    rewrite_chain_for(store, Signal::Metrics).await
}

/// [`rewrite_chain`] over `signal`'s old bucket.
async fn rewrite_chain_for(store: &dyn ObjectStoreBackend, signal: Signal) -> Vec<String> {
    let b = old_bucket_for(signal);
    let prefix =
        keys::commit_shard_hour_prefix(&b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket)
            .unwrap();
    let mut records = Vec::new();
    for meta in list_all(store, &prefix).await.unwrap() {
        if matches!(
            keys::partition_bucket_entry(&meta.key),
            Ok(BucketEntry::RewriteRecord(_))
        ) {
            let bytes = get_full(store, &meta.key).await;
            let record = erasure::decode_rewrite(&bytes).expect("rewrite record decodes");
            records.push((meta.key, record));
        }
    }
    let mut current = records
        .iter()
        .find(|(_, r)| !r.inputs.is_empty())
        .expect("one generation supersedes the raw L0 inputs")
        .0
        .clone();
    let mut chain = Vec::new();
    loop {
        chain.push(current.clone());
        match records
            .iter()
            .find(|(_, r)| r.superseded_record_key == current)
        {
            Some((key, _)) => current = key.clone(),
            None => return chain,
        }
    }
}

/// The L1 part keys the rewrite record at `key` names.
async fn rewrite_part_keys(store: &dyn ObjectStoreBackend, key: &str) -> BTreeSet<String> {
    let bytes = get_full(store, key).await;
    let record = erasure::decode_rewrite(&bytes).expect("rewrite record decodes");
    record
        .parts
        .iter()
        .map(|part| keys::reconstruct_rewrite_part_key(&record, part).expect("part key"))
        .collect()
}

/// The `created_unix_ns` the rewrite record at `key` durably carries, which is
/// the instant its own protection horizon is anchored on.
async fn rewrite_created_ns(store: &dyn ObjectStoreBackend, key: &str) -> i64 {
    let bytes = get_full(store, key).await;
    erasure::decode_rewrite(&bytes)
        .expect("rewrite record decodes")
        .created_unix_ns
}

/// Whether a seeded `.done` carries per-bucket dropped counts.
///
/// [`Drops::Absent`] is the production shape: the server's completion writer
/// publishes `bucket_drops` empty, so no rule may depend on it being
/// populated. [`Drops::Present`] is the optional narrowing hint a completion
/// may carry. Every test that seeds the hint has a production-shape twin
/// asserting the same holds, so a rule that only works on the hint cannot
/// pass this suite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Drops {
    Present,
    Absent,
}

impl Drops {
    fn bucket_drops(self) -> Vec<ErasureBucketDrop> {
        self.bucket_drops_for(Signal::Metrics)
    }

    /// [`Drops::bucket_drops`] naming `signal`'s [`OLD_HOUR`] bucket.
    fn bucket_drops_for(self, signal: Signal) -> Vec<ErasureBucketDrop> {
        match self {
            Drops::Present => vec![ErasureBucketDrop {
                signal: signal::to_proto(signal) as i32,
                shard: SHARD,
                ingest_hour_bucket: OLD_HOUR,
                dropped_count: 2,
            }],
            Drops::Absent => Vec::new(),
        }
    }
}

/// Seed a `.dreq` for `id` over `series` and its `.done` completion, anchored
/// at `completed`, with `drops` deciding whether the completion names
/// [`OLD_HOUR`] as a bucket it touched.
async fn seed_dreq_and_done_for(
    store: &dyn ObjectStoreBackend,
    id: Uuid,
    series: &str,
    completed: i64,
    drops: Drops,
) -> (String, String) {
    seed_dreq_and_done_with_drops(store, id, series, completed, drops.bucket_drops()).await
}

/// [`seed_dreq_and_done_for`] with the completion's `bucket_drops` written out
/// in full, for the shapes [`Drops`] does not cover.
async fn seed_dreq_and_done_with_drops(
    store: &dyn ObjectStoreBackend,
    id: Uuid,
    series: &str,
    completed: i64,
    bucket_drops: Vec<ErasureBucketDrop>,
) -> (String, String) {
    seed_dreq_and_done_in(store, Signal::Metrics, id, series, completed, bucket_drops).await
}

/// [`seed_dreq_and_done_with_drops`] for a `signal` request whose matcher is
/// [`predicate_key`] equal to `value`.
async fn seed_dreq_and_done_in(
    store: &dyn ObjectStoreBackend,
    signal: Signal,
    id: Uuid,
    value: &str,
    completed: i64,
    bucket_drops: Vec<ErasureBucketDrop>,
) -> (String, String) {
    let dreq_key = keys::erasure_request_key(&tenant_hash(), signal, id).unwrap();
    store
        .put(
            &dreq_key,
            erasure::encode_request(&erasure_request_in(signal, id, value)),
            PutOptions::default(),
        )
        .await
        .unwrap();

    let completion = ErasureCompletion {
        format_version: 1,
        tenant_hash: tenant_hash().0.to_vec(),
        signal: signal::to_proto(signal) as i32,
        request_id: id.to_string(),
        predicate_hash: vec![0x11; 32],
        bucket_drops,
        requested_unix_ns: 0,
        completed_unix_ns: completed,
        deferral_cause: 0,
    };
    let done_key = keys::erasure_completion_key(&tenant_hash(), signal, id).unwrap();
    store
        .put(
            &done_key,
            erasure::encode_completion(&completion),
            PutOptions::default(),
        )
        .await
        .unwrap();
    (dreq_key, done_key)
}

async fn sweep_dreq(
    store: &dyn ObjectStoreBackend,
    clock: &FixedClock,
) -> ravel_maintain::Result<ErasureRequestSweepOutcome> {
    sweep_dreq_for(store, clock, Signal::Metrics).await
}

/// [`sweep_dreq`] over `signal`'s requests.
async fn sweep_dreq_for(
    store: &dyn ObjectStoreBackend,
    clock: &FixedClock,
    signal: Signal,
) -> ravel_maintain::Result<ErasureRequestSweepOutcome> {
    sweep_erasure_requests(store, clock, &cfg(), &NoLeases, &tenant_hash(), signal).await
}

fn past_horizon(created: i64) -> i64 {
    created + cfg().protection_horizon_ns + 1
}

// --- (a) the defect: a HEAD-named input is never deleted --------------------

/// A rewrite in an hour the fold's reconcile window never reaches leaves the
/// published snapshot naming the pre-rewrite inputs. Past the protection
/// horizon the sweep must delete none of them: the exact delete count is zero,
/// and the exact set of surviving input keys is the set the HEAD-named part
/// still references.
///
/// Also pins the gate's request shape: two catalog GETs for the whole pass
/// (one HEAD, one covering part), regardless of how many input groups it gates.
///
/// Flip-line proof: replace the `reach.object_gate(...)` match in
/// `sweep_superseded_impl` with `SnapshotGate::Clear` (or delete the match):
/// the pass then deletes the four inputs, the `Op::Delete` fault rule below
/// fires, and the `.expect` on the sweep panics.
#[tokio::test]
async fn head_named_superseded_inputs_are_held_not_deleted() {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_hours(mem.as_ref()).await;
    let input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;

    // 1. Fold: the snapshot names the old hour's two L0 inputs.
    fold_head(&mem, created, 1, None).await;
    // 2. Rewrite the old hour, superseding both inputs.
    run_rewrite(mem.as_ref(), &clock).await;
    // 3. Fold again three hours later. The watermark advances, but the old
    //    hour is 100 hours behind it and no retirement frontier is configured,
    //    so neither the fixed window nor the frontier band re-lists it: HEAD
    //    still names the pre-rewrite inputs.
    fold_head(&mem, created + 3 * NS_PER_HOUR, 2, None).await;

    let named = head_named_data_keys(mem.as_ref(), OLD_HOUR).await;
    assert_eq!(
        named, input_data_keys,
        "the stale snapshot still names exactly the two pre-rewrite inputs"
    );
    let head_bytes = get_full(mem.as_ref(), &head_key()).await;
    let head = ravel_catalog::decode_head(head_bytes.as_ref()).expect("HEAD decodes");
    assert_eq!(head.parts.len(), 1, "single-part HEAD on this fixture");

    // Any delete at all faults the pass, so "zero deletes" is proven by the
    // pass succeeding, not only by the returned counters. The third catalog
    // GET faults too: the gate reads HEAD once and the one covering part once
    // per pass, never per input.
    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Delete, ScriptedFault::Timeout))
        .with_rule(
            Rule::new(Op::Get, ScriptedFault::Timeout)
                .with_key_contains("/catalog/")
                .with_occurrence(Occurrence::Nth(3)),
        );
    let store = FaultStore::new(mem.clone(), plan);

    clock.set(past_horizon(created));
    let outcome = sweep(&store, &clock)
        .await
        .expect("the gate holds every input, so no delete and no third catalog GET happen");

    assert_eq!(outcome.records_deleted, 0, "no record deleted");
    assert_eq!(outcome.data_deleted, 0, "no data object deleted");
    assert_eq!(
        outcome.held_by_snapshot, 4,
        "two commit records and two data objects held, reported as Named"
    );
    assert_eq!(outcome.held_by_unreadable_head, 0);
    assert_eq!(
        store.fault_count(Op::Delete, FaultKind::Timeout),
        0,
        "the sweep issued exactly zero deletes"
    );
    assert_eq!(
        store.fault_count(Op::Get, FaultKind::Timeout),
        0,
        "exactly two catalog GETs per pass: one HEAD, one covering part"
    );

    // The exact surviving set: every key the HEAD-named part references, and
    // both commit records that resolve them.
    assert_eq!(
        present_keys(mem.as_ref(), &input_data_keys).await,
        named,
        "the objects left in the store are exactly the ones HEAD names"
    );
    for key in &commit_keys {
        assert!(
            mem.head(key).await.is_ok(),
            "the commit record resolving a held input survives with it"
        );
    }
}

// --- (b) the gate delays, never prevents ------------------------------------

/// Once the fold has reconciled the hour, the snapshot names the rewrite's
/// output part instead of the pre-rewrite inputs, and the very next sweep
/// deletes exactly those inputs: two records, two data objects, nothing held.
///
/// Flip-line proof: make `SnapshotReachability::object_gate` return
/// `SnapshotGate::Blocked(SnapshotBlock::Named)` unconditionally (or drop the
/// `objects.contains(&named)` test so every entry blocks): the inputs are then
/// held forever and the `records_deleted == 2` assertion fails.
#[tokio::test]
async fn reconciled_hour_lets_the_sweep_delete_exactly_the_superseded_inputs() {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_hours(mem.as_ref()).await;
    let input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;

    fold_head(&mem, created, 1, None).await;
    run_rewrite(mem.as_ref(), &clock).await;
    // A reconcile window wide enough to reach 100 hours back: the fold now
    // observes the late rewrite record and republishes the hour.
    fold_head(&mem, created + 3 * NS_PER_HOUR, 2, Some(200)).await;

    let named = head_named_data_keys(mem.as_ref(), OLD_HOUR).await;
    assert!(
        named.is_disjoint(&input_data_keys),
        "the reconciled snapshot names none of the pre-rewrite inputs"
    );
    assert_eq!(
        named.len(),
        1,
        "it names exactly the rewrite's single output part"
    );

    clock.set(past_horizon(created));
    let outcome = sweep(mem.as_ref(), &clock).await.expect("sweep");
    assert_eq!(outcome.records_deleted, 2, "both input commit records gone");
    assert_eq!(outcome.data_deleted, 2, "both input data objects gone");
    assert_eq!(outcome.held_by_snapshot, 0);
    assert_eq!(outcome.held_by_unreadable_head, 0);

    assert_eq!(
        present_keys(mem.as_ref(), &input_data_keys).await,
        BTreeSet::new(),
        "exactly the superseded input data objects were deleted"
    );
    for key in &commit_keys {
        assert!(
            mem.head(key).await.is_err(),
            "the superseded input's commit record is gone too"
        );
    }
    for key in &named {
        assert!(
            mem.head(key).await.is_ok(),
            "the live rewrite output part survives"
        );
    }
}

// --- (c) unreadable HEAD blocks the whole pass fail-closed ------------------

/// A HEAD that is present but unreadable blocks every group in the pass:
/// non-reachability cannot be proven from data that cannot be read. Nothing is
/// deleted and the hold is reported under the `Unreadable` reason, not the
/// ordinary `Named` one.
///
/// Flip-line proof: map the `decode_head` error in
/// `SnapshotReachability::ensure_head` to `HeadLoad::Absent` instead of
/// `HeadLoad::Unreadable`: the gate then clears, the four inputs are deleted,
/// the `Op::Delete` fault fires, and the `.expect` on the sweep panics.
#[tokio::test]
async fn unreadable_head_blocks_the_whole_pass_fail_closed() {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_hours(mem.as_ref()).await;
    let input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;

    fold_head(&mem, created, 1, None).await;
    run_rewrite(mem.as_ref(), &clock).await;

    // Every byte of the HEAD object is flipped on read: present, undecodable.
    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Get, ScriptedFault::CorruptRange).with_key_contains(head_key()))
        .with_rule(Rule::new(Op::Delete, ScriptedFault::Timeout));
    let store = FaultStore::new(mem.clone(), plan);

    clock.set(past_horizon(created));
    let outcome = sweep(&store, &clock)
        .await
        .expect("an unreadable HEAD holds, it does not error the pass");

    assert_eq!(
        store.fault_count(Op::Get, FaultKind::CorruptRange),
        1,
        "exactly one HEAD GET per pass, and it was corrupted"
    );
    assert_eq!(outcome.records_deleted, 0);
    assert_eq!(outcome.data_deleted, 0);
    assert_eq!(
        outcome.held_by_unreadable_head, 4,
        "all four objects held under the Unreadable reason"
    );
    assert_eq!(outcome.held_by_snapshot, 0);
    assert_eq!(
        store.fault_count(Op::Delete, FaultKind::Timeout),
        0,
        "the sweep issued exactly zero deletes"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &input_data_keys).await.len(),
        2,
        "both input data objects survive"
    );
}

// --- (d) absent HEAD clears the gate ---------------------------------------

/// With no HEAD at all there is no snapshot naming anything, so the gate
/// clears and the sweep deletes on the horizon exactly as it always did
/// (ADR-0020: the catalog index is a pure optimization).
///
/// Flip-line proof: map `StoreError::NotFound` in
/// `SnapshotReachability::ensure_head` to `HeadLoad::Unreadable` instead of
/// `HeadLoad::Absent`: nothing is deleted and the `records_deleted == 2`
/// assertion fails.
#[tokio::test]
async fn absent_head_clears_the_gate_and_the_pass_deletes_as_before() {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_hours(mem.as_ref()).await;
    let input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;

    // Deliberately no fold: HEAD is absent.
    run_rewrite(mem.as_ref(), &clock).await;
    assert!(mem.head(&head_key()).await.is_err(), "no HEAD was folded");

    clock.set(past_horizon(created));
    let outcome = sweep(mem.as_ref(), &clock).await.expect("sweep");
    assert_eq!(outcome.records_deleted, 2);
    assert_eq!(outcome.data_deleted, 2);
    assert_eq!(outcome.held_by_snapshot, 0);
    assert_eq!(outcome.held_by_unreadable_head, 0);
    assert_eq!(
        present_keys(mem.as_ref(), &input_data_keys).await,
        BTreeSet::new()
    );
}

// --- (e) the two horizons, cross-checked ------------------------------------

/// Seed the request object and its completion record. `completed` anchors the
/// `.dreq` removal horizon.
async fn seed_dreq_and_done(
    store: &dyn ObjectStoreBackend,
    completed: i64,
    drops: Drops,
) -> (String, String) {
    seed_dreq_and_done_for(store, request_id(), "victim", completed, drops).await
}

/// The two horizons are tied only by both being `protection_horizon_ns`; the
/// invariant they exist to provide is an ordering: the query-time exclusion
/// filter must outlive every pre-rewrite input a snapshot can still resolve.
/// This drives both sweeps in the maintenance tick's own order (superseded
/// inputs first, then `.dreq` removal) across a clock advance, and asserts
/// after every single sweep call that the `.dreq` is still present whenever any
/// superseded input is.
///
/// Flip-line proof, two lines, one per direction. Drop the
/// `holds.request_ids.contains(...)` arm of the `held` decision in
/// `sweep_erasure_requests` and the `.dreq` disappears at its horizon
/// while the held inputs are still resolvable from the stale snapshot, failing
/// the ordering assertion at step 3. Replace the `reach.object_gate(...)` match
/// in `sweep_superseded_impl` with `SnapshotGate::Clear` and the inputs are
/// deleted at step 3 while the snapshot still names them, failing the "inputs
/// still present" assertion there.
#[tokio::test]
async fn dreq_outlives_every_superseded_input_its_rewrite_left_resolvable() {
    dreq_outlives_every_superseded_input_case(Drops::Present).await;
}

/// The production-shape twin: the same holds must come out of a completion
/// that names no buckets at all, because that is the only shape the server
/// writes. On the pre-fix code the step-3 `dreq.deleted == 0` assertion fails
/// with `deleted: 1`.
#[tokio::test]
async fn dreq_outlives_every_superseded_input_its_rewrite_left_resolvable_in_production_shape() {
    dreq_outlives_every_superseded_input_case(Drops::Absent).await;
}

async fn dreq_outlives_every_superseded_input_case(drops: Drops) {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_hours(mem.as_ref()).await;
    let input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;

    fold_head(&mem, created, 1, None).await;
    run_rewrite(mem.as_ref(), &clock).await;
    fold_head(&mem, created + 3 * NS_PER_HOUR, 2, None).await;
    let rw_key = rewrite_record_key(mem.as_ref()).await;

    // The completion lands at the same instant the rewrite did, so the two
    // horizons coincide exactly: this is the tightest ordering the pair admits.
    let (dreq_key, done_key) = seed_dreq_and_done(mem.as_ref(), created, drops).await;

    // After every sweep call: if any superseded input is still in the store,
    // the request that excludes it must still be there too.
    async fn assert_ordering(
        store: &dyn ObjectStoreBackend,
        dreq_key: &str,
        inputs: &BTreeSet<String>,
        step: &str,
    ) {
        let remaining = present_keys(store, inputs).await.len();
        if remaining > 0 {
            assert!(
                store.head(dreq_key).await.is_ok(),
                "{step}: {remaining} superseded input(s) still resolvable, so the .dreq must \
                 still be excluding them"
            );
        }
    }

    let horizon = created + cfg().protection_horizon_ns;
    for (step, now) in [("pre-horizon", created), ("one ns early", horizon - 1)] {
        clock.set(now);
        let out = sweep(mem.as_ref(), &clock).await.expect("superseded sweep");
        assert_eq!(
            (out.records_deleted, out.data_deleted),
            (0, 0),
            "{step}: nothing collectable yet"
        );
        assert_ordering(mem.as_ref(), &dreq_key, &input_data_keys, step).await;

        let dreq = sweep_erasure_requests(
            mem.as_ref(),
            &clock,
            &cfg(),
            &NoLeases,
            &tenant_hash(),
            Signal::Metrics,
        )
        .await
        .expect("dreq sweep");
        assert_eq!(dreq.deleted, 0, "{step}: the .dreq horizon has not elapsed");
        assert_eq!(
            dreq.refold_hours,
            BTreeSet::new(),
            "{step}: no candidate, so no hour"
        );
        assert_ordering(mem.as_ref(), &dreq_key, &input_data_keys, step).await;
    }

    // Step 3: both horizons have elapsed, but the stale snapshot still names
    // the inputs. The sweep holds them, and the .dreq is held with them.
    clock.set(horizon);
    let out = sweep(mem.as_ref(), &clock).await.expect("superseded sweep");
    assert_eq!(out.held_by_snapshot, 4, "at the horizon: all four held");
    assert_eq!((out.records_deleted, out.data_deleted), (0, 0));
    assert_eq!(
        present_keys(mem.as_ref(), &input_data_keys).await.len(),
        2,
        "the inputs the stale snapshot names are still present"
    );
    assert_ordering(mem.as_ref(), &dreq_key, &input_data_keys, "at the horizon").await;

    let dreq = sweep_erasure_requests(
        mem.as_ref(),
        &clock,
        &cfg(),
        &NoLeases,
        &tenant_hash(),
        Signal::Metrics,
    )
    .await
    .expect("dreq sweep");
    assert_eq!(dreq.deleted, 0, "the .dreq outlives the held inputs");
    assert_eq!(dreq.kept, 1);
    assert_eq!(
        dreq.held_by_superseded_inputs, 1,
        "held for the stated reason, not merely by the horizon"
    );
    assert_eq!(
        dreq.refold_hours,
        BTreeSet::from([OLD_HOUR]),
        "the hour whose HEAD entries keep the .dreq is reported for a refold"
    );
    assert_ordering(mem.as_ref(), &dreq_key, &input_data_keys, "at the horizon").await;
    assert!(
        mem.head(&rw_key).await.is_ok(),
        "the rewrite record that supersedes them is untouched"
    );

    // Step 4: the fold reconciles the hour. The gate clears, the inputs go,
    // and only then does the .dreq become removable.
    fold_head(&mem, horizon + 3 * NS_PER_HOUR, 3, Some(200)).await;
    let out = sweep(mem.as_ref(), &clock).await.expect("superseded sweep");
    assert_eq!((out.records_deleted, out.data_deleted), (2, 2));
    assert_eq!(
        present_keys(mem.as_ref(), &input_data_keys).await,
        BTreeSet::new(),
        "every superseded input is physically gone"
    );
    assert_ordering(mem.as_ref(), &dreq_key, &input_data_keys, "after reconcile").await;

    let dreq = sweep_erasure_requests(
        mem.as_ref(),
        &clock,
        &cfg(),
        &NoLeases,
        &tenant_hash(),
        Signal::Metrics,
    )
    .await
    .expect("dreq sweep");
    assert_eq!(dreq.deleted, 1, "the .dreq is removed once, and only now");
    assert_eq!(dreq.held_by_superseded_inputs, 0);
    assert_eq!(dreq.refold_hours, BTreeSet::new(), "nothing left to refold");
    assert!(mem.head(&dreq_key).await.is_err(), ".dreq physically gone");
    assert!(
        mem.head(&done_key).await.is_ok(),
        ".done is permanent audit evidence, never swept"
    );
}

/// One L0 input in `hour` carrying `keep` and `victim`, written by its own
/// writer.
async fn seed_victim_input(store: &dyn ObjectStoreBackend, hour: u32, writer: u128) -> String {
    let hour_ns = i64::from(hour) * NS_PER_HOUR;
    seed_input(
        store,
        &InputSpec::new_at(
            hour,
            Uuid::from_u128(writer),
            1,
            1,
            vec![
                raw_series("keep", &[("k", "a")], &[(hour_ns + 1_000, 1.0)]),
                raw_series("victim", &[("k", "b")], &[(hour_ns + 2_000, 5.0)]),
            ],
        ),
    )
    .await
}

/// C2's fixture: requests P, Q and X each rewrote `victim` out of its own
/// hour, and HEAD still names every hour's pre-rewrite input. P and Q are
/// completed past their horizon; X is completed at the returned clock, inside
/// its horizon. Returns the clock, the hours and the `.dreq` keys, both in
/// P, Q, X order.
async fn three_requests_over_head_named_hours(
    mem: &Arc<MemoryStore>,
) -> (FixedClock, [u32; 3], [String; 3]) {
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let (hour_p, hour_q, hour_x) = (OLD_HOUR, OLD_HOUR - 1, OLD_HOUR - 2);
    let (id_p, id_q, id_x) = (request_id_n(1), request_id_n(2), request_id_n(3));
    seed_victim_input(mem.as_ref(), hour_p, 0xC1).await;
    seed_victim_input(mem.as_ref(), hour_q, 0xC2).await;
    seed_victim_input(mem.as_ref(), hour_x, 0xC3).await;
    let recent_ns = i64::from(RECENT_HOUR) * NS_PER_HOUR;
    seed_input(
        mem.as_ref(),
        &InputSpec::new_at(
            RECENT_HOUR,
            Uuid::from_u128(0xB1),
            1,
            1,
            vec![raw_series(
                "keep",
                &[("k", "c")],
                &[(recent_ns + 1_000, 2.0)],
            )],
        ),
    )
    .await;

    fold_head(&mem, created, 1, None).await;
    let bucket = |hour| Bucket::new(tenant_hash(), Signal::Metrics, SHARD, hour);
    for (hour, id) in [(hour_p, id_p), (hour_q, id_q), (hour_x, id_x)] {
        run_rewrite_in(
            mem.as_ref(),
            &clock,
            &bucket(hour),
            &[pending_request_for(id, "victim")],
        )
        .await;
    }
    fold_head(&mem, created + 3 * NS_PER_HOUR, 2, None).await;
    for hour in [hour_p, hour_q, hour_x] {
        assert_eq!(
            head_named_data_keys(mem.as_ref(), hour).await.len(),
            1,
            "HEAD still names hour {hour}'s pre-rewrite input"
        );
    }

    let now = past_horizon(created);
    clock.set(now);
    let (dreq_p, _) =
        seed_dreq_and_done_for(mem.as_ref(), id_p, "victim", created, Drops::Absent).await;
    let (dreq_q, _) =
        seed_dreq_and_done_for(mem.as_ref(), id_q, "victim", created, Drops::Absent).await;
    let (dreq_x, _) =
        seed_dreq_and_done_for(mem.as_ref(), id_x, "victim", now, Drops::Absent).await;
    (clock, [hour_p, hour_q, hour_x], [dreq_p, dreq_q, dreq_x])
}

/// Each candidate reports the hours of its own HEAD-named chain groups and
/// nothing else. P and Q are completed past their horizon over two distinct
/// hours; X is completed over a third hour but is still inside its horizon, so
/// it is no candidate although HEAD names its rewrite's inputs too.
///
/// Flipped lines: sending the observation's whole `blocked_named_hours` adds
/// X's hour; letting each candidate's hours replace the last leaves one hour.
#[tokio::test]
async fn a_held_dreq_reports_only_its_own_named_hours() {
    let mem = Arc::new(MemoryStore::new());
    let (clock, [hour_p, hour_q, _], [_, _, dreq_x]) =
        three_requests_over_head_named_hours(&mem).await;

    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    assert_eq!(
        dreq,
        ErasureRequestSweepOutcome {
            deleted: 0,
            kept: 3,
            held_by_superseded_inputs: 2,
            refold_hours: BTreeSet::from([hour_p, hour_q]),
        }
    );
    assert!(mem.head(&dreq_x).await.is_ok());
}

/// A `.dreq` a lease protects is kept before any hold is observed, so it
/// reports no hour although HEAD names its rewrite's input. C2's fixture with
/// Q's `.dreq` protected: P alone is a candidate.
///
/// Flipped line: dropping the lease check on a candidate adds Q's hour.
#[tokio::test]
async fn a_lease_protected_dreq_reports_no_hours() {
    let mem = Arc::new(MemoryStore::new());
    let (clock, [hour_p, _, _], [_, dreq_q, _]) = three_requests_over_head_named_hours(&mem).await;

    let dreq = sweep_erasure_requests(
        mem.as_ref(),
        &clock,
        &cfg(),
        &HoldKeys(BTreeSet::from([dreq_q.clone()])),
        &tenant_hash(),
        Signal::Metrics,
    )
    .await
    .expect("dreq sweep");
    assert_eq!(
        dreq,
        ErasureRequestSweepOutcome {
            deleted: 0,
            kept: 3,
            held_by_superseded_inputs: 1,
            refold_hours: BTreeSet::from([hour_p]),
        }
    );
    assert!(mem.head(&dreq_q).await.is_ok());
}

/// C1's fixture at its step-3 clock: a `.done` past its horizon while HEAD
/// names the rewrite's inputs. Returns the clock, the `.dreq` key and the
/// old hour's two input commit keys.
async fn completed_while_head_names_the_inputs(
    mem: &Arc<MemoryStore>,
) -> (FixedClock, String, [String; 2]) {
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_hours(mem.as_ref()).await;
    fold_head(mem, created, 1, None).await;
    run_rewrite(mem.as_ref(), &clock).await;
    fold_head(mem, created + 3 * NS_PER_HOUR, 2, None).await;
    let (dreq_key, _) = seed_dreq_and_done(mem.as_ref(), created, Drops::Absent).await;
    clock.set(created + cfg().protection_horizon_ns);
    (clock, dreq_key, commit_keys)
}

/// A `.dreq` kept for a reason no refold ends reports no hour, and a failed
/// HEAD read reports nothing at all. Each leg starts from its own store.
///
/// Flipped line: recording the hours for every held group (in `note_hold`)
/// fails legs (a) to (c).
#[tokio::test]
async fn a_dreq_kept_for_another_reason_reports_no_hours() {
    // (a) HEAD present but undecodable: the group is held Unreadable.
    let mem = Arc::new(MemoryStore::new());
    let (clock, dreq_key, _) = completed_while_head_names_the_inputs(&mem).await;
    mem.put(
        &head_key(),
        b"not a catalog head".to_vec().into(),
        PutOptions::default(),
    )
    .await
    .expect("overwrite HEAD");
    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    let unreadable = (dreq.held_by_superseded_inputs, dreq.refold_hours);
    assert!(mem.head(&dreq_key).await.is_ok());

    // (b) The hour is reconciled and no deleting sweep has written the
    // chain's unnamed-since marker: the group is held PinnedWindow.
    let mem = Arc::new(MemoryStore::new());
    let (clock, dreq_key, _) = completed_while_head_names_the_inputs(&mem).await;
    let horizon = sealed_now_ns() + cfg().protection_horizon_ns;
    fold_head(&mem, horizon + 3 * NS_PER_HOUR, 3, Some(200)).await;
    assert_eq!(
        head_named_data_keys(mem.as_ref(), OLD_HOUR).await,
        rewrite_part_keys(mem.as_ref(), &rewrite_record_key(mem.as_ref()).await).await,
        "(b) the reconcile fold names the rewrite's part, not its inputs"
    );
    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    let pinned = (dreq.held_by_superseded_inputs, dreq.refold_hours);
    assert!(mem.head(&dreq_key).await.is_ok());

    // (c) A legal hold over one key of a group skips the group before its HEAD
    // gate is matched. A raw L0 input is its own group, so the hold names one
    // key of each of the hour's two groups.
    let mem = Arc::new(MemoryStore::new());
    let (clock, dreq_key, commit_keys) = completed_while_head_names_the_inputs(&mem).await;
    let hold = HoldKeys(BTreeSet::from(commit_keys));
    let dreq = sweep_erasure_requests(
        mem.as_ref(),
        &clock,
        &cfg(),
        &hold,
        &tenant_hash(),
        Signal::Metrics,
    )
    .await
    .expect("dreq sweep");
    let legal_hold = (dreq.held_by_superseded_inputs, dreq.refold_hours);
    assert!(mem.head(&dreq_key).await.is_ok());

    // Each of (a), (b) and (c) keeps the `.dreq`, counted, with no hour.
    assert_eq!(
        vec![unreadable, pinned, legal_hold],
        vec![(1, BTreeSet::new()); 3],
        "(held, refold_hours) for the unreadable HEAD, the pinned-query window and the legal \
         hold"
    );

    // (d) The HEAD GET fails with a store error: the pass fails, deleting,
    // counting and reporting nothing. The next pass reports the hour.
    let mem = Arc::new(MemoryStore::new());
    let (clock, dreq_key, _) = completed_while_head_names_the_inputs(&mem).await;
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Get, ScriptedFault::Timeout)
            .with_key_contains(head_key())
            .with_occurrence(Occurrence::Nth(1)),
    );
    let store = FaultStore::new(mem.clone(), plan);
    assert!(
        sweep_dreq(&store, &clock).await.is_err(),
        "(d) a failed HEAD GET fails the pass"
    );
    assert_eq!(store.fault_count(Op::Get, FaultKind::Timeout), 1);
    assert!(mem.head(&dreq_key).await.is_ok());
    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    assert_eq!(dreq.refold_hours, BTreeSet::from([OLD_HOUR]));
}

/// A [`LeaseCheck`] protecting exact keys, standing in for a legal hold.
struct HoldKeys(BTreeSet<String>);

impl LeaseCheck for HoldKeys {
    fn is_protected(&self, key: &str) -> bool {
        self.0.contains(key)
    }
}

// --- (f) the erasure-invariant hole: supersession chains --------------------
//
// A rewrite record can itself be superseded by a later rewrite applying a
// different request. Gating the later generation on its predecessor's OUTPUT
// parts alone clears while a stale HEAD names the raw inputs at the end of the
// chain, so the predecessor's record disappears and the request it applied is
// no longer discoverable from any record. The `.dreq` guard then retires the
// query-time exclusion filter while the raw inputs it erased the subject out of
// are still present and HEAD-resolvable. Two rules close it: a rewrite record
// outlives every input it superseded, and a `.dreq` outlives every input any
// rewrite in its supersession chain superseded.

/// The pieces of a supersession-chain fixture the assertions need.
struct ChainFixture {
    commit_keys: [String; 2],
    input_data_keys: BTreeSet<String>,
    /// Rewrite record keys, oldest generation first.
    chain: Vec<String>,
}

/// Seed `generations` rewrite generations over [`OLD_HOUR`]'s two raw L0
/// inputs. The oldest applies [`request_id`] over `victim` (the only request
/// that erases anything here); each later one applies a fresh request id over a
/// series name no input carries, so it republishes its predecessor's surviving
/// rows and grows the chain without changing what is erased.
///
/// `reconcile` is the second fold's reconcile window: `None` leaves the hour
/// unreconciled, so HEAD still names the raw inputs.
async fn seed_chain(
    mem: &Arc<MemoryStore>,
    clock: &FixedClock,
    created: i64,
    generations: u128,
    reconcile: Option<u32>,
) -> ChainFixture {
    let commit_keys = seed_two_hours(mem.as_ref()).await;
    let input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;
    fold_head(mem, created, 1, None).await;
    run_rewrite_with(mem.as_ref(), clock, &[pending_request()]).await;
    for n in 1..generations {
        run_rewrite_with(
            mem.as_ref(),
            clock,
            &[pending_request_for(request_id_n(n), &format!("absent{n}"))],
        )
        .await;
    }
    fold_head(mem, created + 3 * NS_PER_HOUR, 2, reconcile).await;
    let chain = rewrite_chain(mem.as_ref()).await;
    assert_eq!(
        u128::try_from(chain.len()).unwrap(),
        generations,
        "one rewrite generation per applied request"
    );
    ChainFixture {
        commit_keys,
        input_data_keys,
        chain,
    }
}

/// The reviewer's scenario. R1 applies X and supersedes the two raw L0 inputs
/// carrying `victim`; R2 applies Y and supersedes R1; HEAD is never re-folded
/// within reach of the hour, so it still names the raw inputs.
///
/// Past the horizon the sweep must delete nothing: the chain is one group, and
/// a HEAD naming anything in it holds all of it, R1's own record included. The
/// `.dreq` guard must then find X by walking the chain from R2 back through R1,
/// and hold the filter.
///
/// Also pins the guard's request shape on this fixture, which is rule 2's own
/// shape plus the `del/` LIST and the `.done` GET: the guard performs no
/// listing or fetching of its own beyond observing that sweep.
///
/// Flip-line proof: in `sweep_superseded_impl`, drop the
/// `superseded_by_present.contains(key)` skip and gate each generation from its
/// own entry again (equivalently, replace `gather_superseded_chain` with a
/// gather of the predecessor's own record and parts). R1's record is then
/// deleted while its raw inputs are held, the `records_deleted == 0` assertion
/// fails, and the `.dreq` assertions fail with it.
#[tokio::test]
async fn superseded_predecessor_and_its_dreq_outlive_head_named_raw_inputs() {
    superseded_predecessor_outlives_raw_inputs_case(Drops::Present).await;
}

/// The production-shape twin: a completion naming no buckets holds the same
/// way, and by the same request shape, because the observation never reads the
/// field.
#[tokio::test]
async fn superseded_predecessor_and_its_dreq_outlive_head_named_raw_inputs_in_production_shape() {
    superseded_predecessor_outlives_raw_inputs_case(Drops::Absent).await;
}

async fn superseded_predecessor_outlives_raw_inputs_case(drops: Drops) {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let fixture = seed_chain(&mem, &clock, created, 2, None).await;
    let r1 = fixture.chain[0].clone();
    let r2 = fixture.chain[1].clone();
    let r1_parts = rewrite_part_keys(mem.as_ref(), &r1).await;
    assert_eq!(r1_parts.len(), 1, "R1 published exactly one part");

    assert_eq!(
        head_named_data_keys(mem.as_ref(), OLD_HOUR).await,
        fixture.input_data_keys,
        "the stale snapshot still names exactly the two pre-rewrite inputs"
    );

    let (dreq_x, _) =
        seed_dreq_and_done_for(mem.as_ref(), request_id(), "victim", created, drops).await;

    clock.set(past_horizon(created));
    let out = sweep(mem.as_ref(), &clock).await.expect("superseded sweep");
    assert_eq!(
        out.records_deleted, 0,
        "no record deleted: R1 is part of the held chain group, not its own gate"
    );
    assert_eq!(out.data_deleted, 0, "no data object deleted");
    assert_eq!(
        out.held_by_snapshot, 6,
        "one group of six: two input commit records, two input data objects, R1's single \
         part, and R1's own record"
    );
    assert_eq!(out.held_by_unreadable_head, 0);

    // Exact surviving key sets.
    assert_eq!(
        present_keys(mem.as_ref(), &fixture.input_data_keys).await,
        fixture.input_data_keys,
        "both victim inputs still present"
    );
    let mut records: BTreeSet<String> = fixture.commit_keys.iter().cloned().collect();
    records.insert(r1.clone());
    records.insert(r2.clone());
    assert_eq!(
        present_keys(mem.as_ref(), &records).await,
        records,
        "R1's record survives with the inputs it superseded, and so does R2"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &r1_parts).await,
        r1_parts,
        "R1's parts survive with its record"
    );

    // The guard's request shape is asserted, not printed: the first GET and the
    // first LIST past the expected count both fault, so the pass succeeding
    // proves the counts. Both completion shapes cost the same, because the
    // observation reads neither the field nor anything derived from it.
    //
    // Three LISTs: the `del/` prefix, the commit keyspace once to enumerate the
    // signal's shards, and that shard's whole commit prefix.
    //
    // Ten GETs: the `.done`; R1's and R2's records read once for the pass; the
    // two input commit records from R1's own entry; R1 again as the chain link
    // R2's walk follows, and the two input commit records again from that walk;
    // the catalog HEAD; and the one covering snapshot part. The observing pass
    // gathers R1 both ways on purpose (its own entry and its successor's chain),
    // which is what makes a predecessor visible whatever its successor's age.
    let (gets, lists) = (10, 3);
    let plan = FaultPlan::empty()
        .with_rule(
            Rule::new(Op::Get, ScriptedFault::Timeout).with_occurrence(Occurrence::Nth(gets + 1)),
        )
        .with_rule(
            Rule::new(Op::List, ScriptedFault::Timeout).with_occurrence(Occurrence::Nth(lists + 1)),
        );
    let store = FaultStore::new(mem.clone(), plan);
    let dreq = sweep_dreq(&store, &clock)
        .await
        .expect("the observed sweep reads each record once, so no GET or LIST past the count");
    assert_eq!(
        dreq.deleted, 0,
        ".dreq_X outlives the inputs R1 erased the subject out of"
    );
    assert_eq!(dreq.kept, 1);
    assert_eq!(
        dreq.held_by_superseded_inputs, 1,
        "held for the stated reason: X is found by walking R2 -> R1, whose inputs are present"
    );
    assert_eq!(
        store.fault_count(Op::Get, FaultKind::Timeout),
        0,
        "exactly {gets} GETs for the whole pass"
    );
    assert_eq!(
        store.fault_count(Op::List, FaultKind::Timeout),
        0,
        "exactly {lists} LISTs for the whole pass"
    );
    assert!(
        mem.head(&dreq_x).await.is_ok(),
        ".dreq_X physically present"
    );
}

/// The same chain, once the fold has reconciled the hour: the gate clears and
/// the whole chain is collected in the one order the invariant allows. The
/// superseded inputs go first and R1's record goes last, proven by faulting
/// exactly R1's record delete and observing what is already gone at that
/// instant. A second, clean pass finishes R1, and only then does the `.dreq`
/// sweep retire the filter.
///
/// Flip-line proof: move the `chain_record_keys` delete loop in
/// `sweep_superseded_impl` ahead of the `data_keys` loop. R1's record is then
/// deleted before the inputs it superseded, and the "already gone at the fault"
/// assertions fail.
#[tokio::test]
async fn reconciled_chain_deletes_the_superseded_inputs_before_the_record_that_erased_them() {
    reconciled_chain_delete_order_case(Drops::Present).await;
}

/// The production-shape twin: the delete order and the filter's retirement do
/// not depend on the completion naming its buckets.
#[tokio::test]
async fn reconciled_chain_deletes_the_superseded_inputs_first_in_production_shape() {
    reconciled_chain_delete_order_case(Drops::Absent).await;
}

async fn reconciled_chain_delete_order_case(drops: Drops) {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let fixture = seed_chain(&mem, &clock, created, 2, Some(200)).await;
    let r1 = fixture.chain[0].clone();
    let r2 = fixture.chain[1].clone();
    let r1_parts = rewrite_part_keys(mem.as_ref(), &r1).await;
    let r2_parts = rewrite_part_keys(mem.as_ref(), &r2).await;

    let named = head_named_data_keys(mem.as_ref(), OLD_HOUR).await;
    assert_eq!(
        named, r2_parts,
        "the reconciled snapshot names exactly the live generation's parts"
    );

    let (dreq_x, done_x) =
        seed_dreq_and_done_for(mem.as_ref(), request_id(), "victim", created, drops).await;

    // Step 1: fault exactly R1's record delete. Everything the invariant
    // requires to be gone before it must already be gone.
    clock.set(past_horizon(created));
    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Delete, ScriptedFault::Timeout).with_key_contains(r1.clone()));
    let store = FaultStore::new(mem.clone(), plan);
    let err = sweep(&store, &clock).await;
    assert!(
        err.is_err(),
        "the faulted delete of R1's record surfaces as a pass error"
    );
    assert_eq!(
        store.fault_count(Op::Delete, FaultKind::Timeout),
        1,
        "exactly one delete was aimed at R1's record"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &fixture.input_data_keys).await,
        BTreeSet::new(),
        "every input R1 superseded is already gone when its record's delete is issued"
    );
    for key in &fixture.commit_keys {
        assert!(
            mem.head(key).await.is_err(),
            "the superseded input's commit record went before R1's record too"
        );
    }
    assert_eq!(
        present_keys(mem.as_ref(), &r1_parts).await,
        BTreeSet::new(),
        "R1's own parts went before R1's record"
    );
    assert!(
        mem.head(&r1).await.is_ok(),
        "R1's record is still there: its delete is the one that faulted"
    );
    assert!(
        mem.head(&dreq_x).await.is_ok(),
        "the filter is still live while R1's record is"
    );

    // Step 2: a clean pass finishes the job. The group's inputs are already
    // gone, so it is R1's record and the parts it names, re-issued idempotently.
    let out = sweep(mem.as_ref(), &clock).await.expect("superseded sweep");
    assert_eq!(out.records_deleted, 1, "R1's record, and nothing else");
    assert_eq!(
        out.data_deleted, 1,
        "R1's single part, deleted again now that the pass reaches past the fault"
    );
    assert_eq!((out.held_by_snapshot, out.held_by_unreadable_head), (0, 0));
    assert!(mem.head(&r1).await.is_err(), "R1's record is gone");
    assert!(mem.head(&r2).await.is_ok(), "the live generation survives");
    assert_eq!(
        present_keys(mem.as_ref(), &r2_parts).await,
        r2_parts,
        "the live generation's parts survive"
    );

    // Step 3: only with every superseded input gone does the filter retire.
    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    assert_eq!(dreq.deleted, 1, ".dreq_X is removed once, and only now");
    assert_eq!(dreq.kept, 0);
    assert_eq!(dreq.held_by_superseded_inputs, 0);
    assert!(mem.head(&dreq_x).await.is_err(), ".dreq_X physically gone");
    assert!(
        mem.head(&done_x).await.is_ok(),
        ".done is permanent audit evidence, never swept"
    );
}

/// Three generations: R1 applies X, R2 applies Y and supersedes R1, R3 applies
/// Z and supersedes R2. Only R1's raw inputs are HEAD-named, and that holds
/// every record in the chain and every one of the three `.dreq` objects: each
/// superseded generation's parts still carry whatever the generation above it
/// erased, so the same rule covers Y and Z without a special case.
///
/// Flip-line proof: stop the walk in `gather_superseded_chain` after one
/// generation (`break` instead of following `superseded_record_key`). R1 and its
/// inputs then fall outside the group R3's entry gates, the chain is collected
/// from the top down, and the `records_deleted == 0` and
/// `held_by_superseded_inputs == 3` assertions both fail.
#[tokio::test]
async fn three_deep_chain_holds_every_generation_and_every_request() {
    three_deep_chain_holds_case(Drops::Present).await;
}

/// The production-shape twin: all three filters are held by the request ids
/// the held chain group carries, which is what the sweep observes rather than
/// anything the completions declare.
#[tokio::test]
async fn three_deep_chain_holds_every_generation_and_every_request_in_production_shape() {
    three_deep_chain_holds_case(Drops::Absent).await;
}

async fn three_deep_chain_holds_case(drops: Drops) {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let fixture = seed_chain(&mem, &clock, created, 3, None).await;
    let r1_parts = rewrite_part_keys(mem.as_ref(), &fixture.chain[0]).await;
    let r2_parts = rewrite_part_keys(mem.as_ref(), &fixture.chain[1]).await;
    assert_eq!(r1_parts.len(), 1);
    assert_eq!(r2_parts.len(), 1);

    assert_eq!(
        head_named_data_keys(mem.as_ref(), OLD_HOUR).await,
        fixture.input_data_keys,
        "only R1's raw inputs are HEAD-named"
    );

    let mut dreqs = BTreeSet::new();
    for n in 0..3u128 {
        let series = if n == 0 {
            "victim".to_string()
        } else {
            format!("absent{n}")
        };
        let (dreq, _) =
            seed_dreq_and_done_for(mem.as_ref(), request_id_n(n), &series, created, drops).await;
        dreqs.insert(dreq);
    }
    assert_eq!(dreqs.len(), 3, "three distinct requests");

    clock.set(past_horizon(created));
    let out = sweep(mem.as_ref(), &clock).await.expect("superseded sweep");
    assert_eq!(
        (out.records_deleted, out.data_deleted),
        (0, 0),
        "no record in the chain is deleted while R1's inputs are present"
    );
    assert_eq!(
        out.held_by_snapshot, 8,
        "one group of eight: two input commit records, two input data objects, R1's and R2's \
         one part each, and R1's and R2's own records"
    );
    assert_eq!(out.held_by_unreadable_head, 0);

    let mut survivors: BTreeSet<String> = fixture.chain.iter().cloned().collect();
    survivors.extend(fixture.commit_keys.iter().cloned());
    survivors.extend(fixture.input_data_keys.iter().cloned());
    survivors.extend(r1_parts.iter().cloned());
    survivors.extend(r2_parts.iter().cloned());
    assert_eq!(
        present_keys(mem.as_ref(), &survivors).await,
        survivors,
        "every generation, its parts, and the raw inputs all survive"
    );

    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    assert_eq!(dreq.deleted, 0, "no filter retires");
    assert_eq!(dreq.kept, 3);
    assert_eq!(
        dreq.held_by_superseded_inputs, 3,
        "X because R1's raw inputs are present, Y and Z because a generation each superseded \
         is still present"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &dreqs).await,
        dreqs,
        "all three .dreq objects physically present"
    );
}

/// A request no surviving record names, held on the bucket whose cut chain the
/// sweep held. R1 applies X, R2 applies Y and supersedes R1, R3 applies Z and
/// supersedes R2. A pass whose last delete fails leaves the chain cut at R1's
/// missing record, so nothing durable names X any more; the next pass, run
/// against an unreadable catalog HEAD, holds what the crash left of that chain
/// and reports the bucket, and the guard holds all three filters: Y and Z by
/// the request ids the held group still carries, X by that bucket.
///
/// The crash state is the one the delete order actually produces.
/// `chain_record_keys` is ordered oldest generation first, so faulting R2's
/// record delete leaves R1's record gone with every object below it already
/// deleted by the two earlier phases: this is a reachable state, not a
/// hand-built one.
///
/// The hold terminates, and for a reason this test walks all the way out: the
/// only thing holding it is a group of objects the sweep itself is trying to
/// delete. As soon as the gate clears, that group goes, the chain from R3
/// reaches nothing at all, no group is gathered, and the same guard retires
/// all three filters on the next pass.
///
/// Flip-line proof, one per half. Drop the truncated-bucket arm of the `held`
/// decision in `sweep_erasure_requests` (keep only
/// `holds.request_ids.contains(...)`): X is named by no record, so its filter
/// is deleted at step 3 and the `deleted == 0` assertion fails. For the
/// termination half, make `gather_superseded_chain` return a group for a chain
/// that reached nothing (replace the `let Some(ingest_hour_bucket) = ... else
/// return Ok(Vec::new())` guard with the predecessor's own bucket): the empty
/// group is then held by the unreadable HEAD forever and the step-5
/// `deleted == 3` assertion fails.
#[tokio::test]
async fn dreq_guard_holds_when_the_record_that_applied_the_request_is_already_gone() {
    cut_chain_holds_the_bucket_case(Drops::Present).await;
}

/// The production-shape twin: with no buckets named at all, the completion
/// takes the legacy branch of the bucket fallback and is held by the same
/// cut-chain observation.
#[tokio::test]
async fn dreq_guard_holds_when_no_record_names_the_request_in_production_shape() {
    cut_chain_holds_the_bucket_case(Drops::Absent).await;
}

async fn cut_chain_holds_the_bucket_case(drops: Drops) {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    // A reconciled hour, so the gate clears and the chain is collectable.
    let fixture = seed_chain(&mem, &clock, created, 3, Some(200)).await;
    let r1 = fixture.chain[0].clone();
    let r2 = fixture.chain[1].clone();
    let r3 = fixture.chain[2].clone();
    let r2_parts = rewrite_part_keys(mem.as_ref(), &r2).await;
    let r3_parts = rewrite_part_keys(mem.as_ref(), &r3).await;
    assert_eq!(r2_parts.len(), 1, "R2 published exactly one part");

    let mut dreqs = BTreeSet::new();
    for n in 0..3u128 {
        let series = if n == 0 {
            "victim".to_string()
        } else {
            format!("absent{n}")
        };
        let (dreq, _) =
            seed_dreq_and_done_for(mem.as_ref(), request_id_n(n), &series, created, drops).await;
        dreqs.insert(dreq);
    }

    // Step 1: a pass that dies on the last delete of the chain.
    clock.set(past_horizon(created));
    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Delete, ScriptedFault::Timeout).with_key_contains(r2.clone()));
    let store = FaultStore::new(mem.clone(), plan);
    assert!(
        sweep(&store, &clock).await.is_err(),
        "the faulted delete of R2's record surfaces as a pass error"
    );
    assert_eq!(
        store.fault_count(Op::Delete, FaultKind::Timeout),
        1,
        "exactly one delete was aimed at R2's record"
    );
    assert!(
        mem.head(&r1).await.is_err(),
        "R1's record went first: chain records are deleted oldest generation first"
    );
    assert!(
        mem.head(&r2).await.is_ok(),
        "R2's record is the delete that faulted"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &fixture.input_data_keys).await,
        BTreeSet::new(),
        "every raw input the chain superseded went in the earlier phases"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &r2_parts).await,
        BTreeSet::new(),
        "so did every superseded generation's parts"
    );

    // Step 2: the next pass gathers the chain from R3, finds it cut at R1's
    // missing record, and cannot prove non-reachability against an unreadable
    // HEAD. What it holds is exactly what the crash left: R2's record and the
    // part key that record still names.
    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Get, ScriptedFault::CorruptRange).with_key_contains(head_key()))
        .with_rule(Rule::new(Op::Delete, ScriptedFault::Timeout));
    let store = FaultStore::new(mem.clone(), plan);
    let out = sweep(&store, &clock)
        .await
        .expect("an unreadable HEAD holds, it does not error the pass");
    assert_eq!((out.records_deleted, out.data_deleted), (0, 0));
    assert_eq!(
        out.held_by_unreadable_head, 2,
        "the cut chain's residue: R2's record and the one part key it names"
    );
    assert_eq!(out.held_by_snapshot, 0);
    assert_eq!(out.chain_groups_held_by_legal_hold, 0);

    // Step 3: X is named by no surviving record, so it is held by the bucket
    // the cut chain was held in. Y and Z are held by the request ids that
    // group still carries. No delete is issued at all: one would fault.
    let dreq = sweep_erasure_requests(
        &store,
        &clock,
        &cfg(),
        &NoLeases,
        &tenant_hash(),
        Signal::Metrics,
    )
    .await
    .expect("dreq sweep");
    assert_eq!(dreq.deleted, 0, "no filter retires while the chain is cut");
    assert_eq!(dreq.kept, 3);
    assert_eq!(dreq.held_by_superseded_inputs, 3);
    assert_eq!(
        dreq.refold_hours,
        BTreeSet::new(),
        "a cut chain held for an unreadable HEAD queues no hour"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &dreqs).await,
        dreqs,
        "all three .dreq objects physically present"
    );

    // Step 4: the same pass with a readable HEAD. The reconciled snapshot
    // names R3's parts and nothing else, so the residue clears and goes.
    let out = sweep(mem.as_ref(), &clock).await.expect("superseded sweep");
    assert_eq!(
        out.records_deleted, 1,
        "R2's record: the delete the crash lost"
    );
    assert_eq!(
        out.data_deleted, 1,
        "the part key R2's record names, re-issued idempotently"
    );
    assert_eq!((out.held_by_snapshot, out.held_by_unreadable_head), (0, 0));
    assert!(mem.head(&r2).await.is_err(), "R2's record is gone");
    assert!(mem.head(&r3).await.is_ok(), "the live generation survives");
    assert_eq!(
        present_keys(mem.as_ref(), &r3_parts).await,
        r3_parts,
        "and so do its parts"
    );

    // Step 5: with the residue gone the chain from R3 reaches nothing, so no
    // group is gathered, nothing is held, and every filter retires.
    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    assert_eq!(dreq.deleted, 3, "the hold terminates on the next pass");
    assert_eq!(dreq.kept, 0);
    assert_eq!(dreq.held_by_superseded_inputs, 0);
    assert_eq!(
        present_keys(mem.as_ref(), &dreqs).await,
        BTreeSet::new(),
        "all three .dreq objects physically gone"
    );
}

/// A chain cut at R1's missing record whose surviving generation the live HEAD
/// names. R1 applies X over `victim` and R2 applies Y over `absent1`; a
/// reconciled fold names R2's part, and a deleting sweep past the horizon
/// collects R1's record and the raw inputs. R3 then supersedes R2 under the
/// same HEAD, so the walk from R3 reaches R2, ends at R1's missing record, and
/// its group (R2's record and part) is held because HEAD names R2's part.
/// Returns the clock, past the horizon of a `.done` completed at the returned
/// instant.
async fn named_chain_cut_at_its_oldest_record(mem: &Arc<MemoryStore>) -> (FixedClock, i64) {
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let fixture = seed_chain(mem, &clock, created, 2, Some(200)).await;
    let (r1, r2) = (fixture.chain[0].clone(), fixture.chain[1].clone());
    let r2_parts = rewrite_part_keys(mem.as_ref(), &r2).await;
    assert_eq!(
        head_named_data_keys(mem.as_ref(), OLD_HOUR).await,
        r2_parts,
        "HEAD names R2's part and nothing R2 superseded"
    );

    clock.set(past_horizon(created));
    sweep(mem.as_ref(), &clock).await.expect("superseded sweep");
    assert!(
        mem.head(&r1).await.is_err(),
        "the sweep deleted R1's record"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &fixture.input_data_keys).await,
        BTreeSet::new(),
        "and the raw inputs R1 superseded"
    );
    assert!(mem.head(&r2).await.is_ok(), "R2's record survives");

    run_rewrite_with(
        mem.as_ref(),
        &clock,
        &[pending_request_for(request_id_n(2), "absent2")],
    )
    .await;
    let b = old_bucket();
    let prefix =
        keys::commit_shard_hour_prefix(&b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket)
            .unwrap();
    let mut successors = Vec::new();
    for meta in list_all(mem.as_ref(), &prefix).await.unwrap() {
        if matches!(
            keys::partition_bucket_entry(&meta.key),
            Ok(BucketEntry::RewriteRecord(_))
        ) {
            let record = erasure::decode_rewrite(&get_full(mem.as_ref(), &meta.key).await)
                .expect("rewrite record decodes");
            if record.superseded_record_key == r2 {
                successors.push(meta.key);
            }
        }
    }
    assert_eq!(successors.len(), 1, "a third rewrite record supersedes R2");
    assert_eq!(
        head_named_data_keys(mem.as_ref(), OLD_HOUR).await,
        r2_parts,
        "no fold ran since: HEAD still names R2's part"
    );
    (clock, created)
}

/// A cut chain adds its hour under the requests its surviving records name
/// and under no other. Leg A: only X, the request of R1's missing record, is
/// past its horizon; it is held by the cut chain's bucket and reports no hour.
/// Leg B: Y, which R2 names, is a candidate too, and reports the hour. Each
/// leg starts from its own store.
///
/// Flipped lines: giving every candidate the truncated buckets' hours fails
/// leg A; skipping the Named arm's per-request hours for a truncated group
/// fails leg B.
#[tokio::test]
async fn a_cut_chain_hour_is_reported_only_for_a_surviving_candidate() {
    // Leg A: X alone.
    let mem = Arc::new(MemoryStore::new());
    let (clock, created) = named_chain_cut_at_its_oldest_record(&mem).await;
    seed_dreq_and_done_for(mem.as_ref(), request_id(), "victim", created, Drops::Absent).await;
    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    assert_eq!(
        dreq,
        ErasureRequestSweepOutcome {
            deleted: 0,
            kept: 1,
            held_by_superseded_inputs: 1,
            refold_hours: BTreeSet::new(),
        },
        "leg A: X is held by the cut chain's bucket and queues no hour"
    );

    // Leg B: X and Y.
    let mem = Arc::new(MemoryStore::new());
    let (clock, created) = named_chain_cut_at_its_oldest_record(&mem).await;
    seed_dreq_and_done_for(mem.as_ref(), request_id(), "victim", created, Drops::Absent).await;
    seed_dreq_and_done_for(
        mem.as_ref(),
        request_id_n(1),
        "absent1",
        created,
        Drops::Absent,
    )
    .await;
    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    assert_eq!(
        dreq,
        ErasureRequestSweepOutcome {
            deleted: 0,
            kept: 2,
            held_by_superseded_inputs: 2,
            refold_hours: BTreeSet::from([OLD_HOUR]),
        },
        "leg B: Y, named by R2's record, queues the cut chain's hour"
    );
}

// --- (g) the whole ordering, end to end, across a crash and a fold ----------

/// Two requests over two generations, in production completion shape. R1
/// applies X over `victim` and supersedes the two raw L0 inputs; R2 applies Y
/// over `keep` and supersedes R1, so R1's output part is the pre-image Y erased
/// from exactly as the raw inputs are the pre-image X erased from.
///
/// After every sweep call this asserts the ordering both horizons exist for: no
/// pre-rewrite object is resolvable without the filter that excludes what it
/// still holds. The raw inputs carry both subjects, so while either input is
/// present both filters must be; R1's part carries Y's subject, so while that
/// part is present `.dreq_Y` must be.
///
/// The crash comes after the reconciling fold, and it can only come there:
/// while the hour is unreconciled the gate holds the whole chain group and the
/// pass issues no delete at all, so there is nothing to crash on until the fold
/// clears it.
///
/// Flip-line proof: replace the `held` decision in
/// `sweep_erasure_requests` with `false`. Both filters are then deleted
/// at step 2 while the stale snapshot still names the inputs, and the ordering
/// assertion at that step fails on `.dreq_X`.
#[tokio::test]
async fn neither_filter_retires_while_any_pre_rewrite_object_survives() {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_hours(mem.as_ref()).await;
    let input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;

    // Step 1: two generations, X then Y, in an hour the fold's reconcile
    // window never reaches.
    fold_head(&mem, created, 1, None).await;
    run_rewrite_with(mem.as_ref(), &clock, &[pending_request()]).await;
    run_rewrite_with(
        mem.as_ref(),
        &clock,
        &[pending_request_for(request_id_n(1), "keep")],
    )
    .await;
    fold_head(&mem, created + 3 * NS_PER_HOUR, 2, None).await;
    let chain = rewrite_chain(mem.as_ref()).await;
    assert_eq!(chain.len(), 2, "R1 superseded by R2");
    let r1 = chain[0].clone();
    let r2 = chain[1].clone();
    let r1_parts = rewrite_part_keys(mem.as_ref(), &r1).await;
    assert_eq!(r1_parts.len(), 1, "R1 published exactly one part");
    assert_eq!(
        head_named_data_keys(mem.as_ref(), OLD_HOUR).await,
        input_data_keys,
        "the stale snapshot still names exactly the two pre-rewrite inputs"
    );

    let (dreq_x, done_x) =
        seed_dreq_and_done_for(mem.as_ref(), request_id(), "victim", created, Drops::Absent).await;
    let (dreq_y, done_y) = seed_dreq_and_done_for(
        mem.as_ref(),
        request_id_n(1),
        "keep",
        created,
        Drops::Absent,
    )
    .await;

    async fn assert_ordering(
        store: &dyn ObjectStoreBackend,
        dreq_x: &str,
        dreq_y: &str,
        inputs: &BTreeSet<String>,
        r1_parts: &BTreeSet<String>,
        step: &str,
    ) {
        let inputs_left = present_keys(store, inputs).await.len();
        if inputs_left > 0 {
            assert!(
                store.head(dreq_x).await.is_ok(),
                "{step}: {inputs_left} raw input(s) still resolvable, so .dreq_X must still be \
                 excluding X's subject"
            );
            assert!(
                store.head(dreq_y).await.is_ok(),
                "{step}: {inputs_left} raw input(s) still resolvable, and they carry Y's subject \
                 too, so .dreq_Y must still be excluding it"
            );
        }
        if !present_keys(store, r1_parts).await.is_empty() {
            assert!(
                store.head(dreq_y).await.is_ok(),
                "{step}: R1's part is the pre-image Y erased from, so .dreq_Y must outlive it"
            );
        }
    }

    // Step 2: past both horizons with the hour still unreconciled. The chain is
    // one group of six and the stale snapshot names two of them, so all six are
    // held and both filters are held with them.
    clock.set(past_horizon(created));
    let out = sweep(mem.as_ref(), &clock).await.expect("superseded sweep");
    assert_eq!((out.records_deleted, out.data_deleted), (0, 0));
    assert_eq!(
        out.held_by_snapshot, 6,
        "two input commit records, two input data objects, R1's part, R1's own record"
    );
    assert_eq!(out.chain_groups_held_by_legal_hold, 0);
    assert_ordering(
        mem.as_ref(),
        &dreq_x,
        &dreq_y,
        &input_data_keys,
        &r1_parts,
        "unreconciled",
    )
    .await;

    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    assert_eq!(dreq.deleted, 0, "unreconciled: neither filter retires");
    assert_eq!(dreq.kept, 2);
    assert_eq!(dreq.held_by_superseded_inputs, 2);
    assert_ordering(
        mem.as_ref(),
        &dreq_x,
        &dreq_y,
        &input_data_keys,
        &r1_parts,
        "unreconciled, after the dreq sweep",
    )
    .await;

    // Step 3: the fold reconciles the hour, and the very next pass dies on R1's
    // record delete. Everything the ordering requires to go before it is gone
    // at that instant, and both filters are still live.
    fold_head(&mem, past_horizon(created) + 3 * NS_PER_HOUR, 3, Some(200)).await;
    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Delete, ScriptedFault::Timeout).with_key_contains(r1.clone()));
    let store = FaultStore::new(mem.clone(), plan);
    assert!(
        sweep(&store, &clock).await.is_err(),
        "the faulted delete of R1's record surfaces as a pass error"
    );
    assert_eq!(store.fault_count(Op::Delete, FaultKind::Timeout), 1);
    assert_eq!(
        present_keys(mem.as_ref(), &input_data_keys).await,
        BTreeSet::new(),
        "both raw inputs went before R1's record"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &r1_parts).await,
        BTreeSet::new(),
        "and so did R1's part, the pre-image Y erased from"
    );
    assert!(mem.head(&r1).await.is_ok(), "R1's record is what faulted");
    assert_ordering(
        mem.as_ref(),
        &dreq_x,
        &dreq_y,
        &input_data_keys,
        &r1_parts,
        "after the crash",
    )
    .await;

    // Step 4: with no pre-rewrite object left there is nothing for either
    // filter to exclude, and both retire on the same pass.
    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    assert_eq!(dreq.deleted, 2, "both filters retire, once each");
    assert_eq!(dreq.kept, 0);
    assert_eq!(dreq.held_by_superseded_inputs, 0);
    for key in [&dreq_x, &dreq_y] {
        assert!(mem.head(key).await.is_err(), "the .dreq is physically gone");
    }
    for key in [&done_x, &done_y] {
        assert!(
            mem.head(key).await.is_ok(),
            ".done is permanent audit evidence, never swept"
        );
    }

    // Step 5: a clean pass finishes the delete the crash lost.
    let out = sweep(mem.as_ref(), &clock).await.expect("superseded sweep");
    assert_eq!(out.records_deleted, 1, "R1's record, and nothing else");
    assert_eq!(
        out.data_deleted, 1,
        "R1's single part, re-issued idempotently"
    );
    assert!(mem.head(&r1).await.is_err(), "R1's record is gone");
    assert!(mem.head(&r2).await.is_ok(), "the live generation survives");
}

// --- (h) termination: a late flush into a swept hour pins nothing -----------

/// Two generations swept clean, then one late L0 flush lands in the same sealed
/// hour. The stray object is an input of no record that has passed its horizon,
/// so it forms no group, holds nothing, and the filters retire on the very next
/// pass. The flush itself survives: rule 2 collects superseded inputs, and
/// nothing supersedes this one.
///
/// This is the termination argument's hard case. A rule that held a filter
/// whenever a swept bucket still listed raw L0 commit records would pin both
/// filters here forever, because ingest can drop a late segment into a sealed
/// hour at any time.
///
/// Flip-line proof: reintroduce a bucket-residue rule of the shape this pass
/// removed, holding whenever the chain from a live record is cut and the bucket
/// still lists any raw L0 commit record. R2's chain is cut (its predecessor is
/// gone) and the late flush is such a record, so both filters are pinned and
/// the `deleted == 2` assertion fails with `deleted: 0`.
#[tokio::test]
async fn a_late_l0_flush_into_a_swept_hour_never_pins_a_filter() {
    late_flush_pins_nothing_case(Drops::Present).await;
}

/// The production-shape twin: the same termination, out of completions that
/// name no bucket for the residue rule to have narrowed to in the first place.
#[tokio::test]
async fn a_late_l0_flush_into_a_swept_hour_never_pins_a_filter_in_production_shape() {
    late_flush_pins_nothing_case(Drops::Absent).await;
}

async fn late_flush_pins_nothing_case(drops: Drops) {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let fixture = seed_chain(&mem, &clock, created, 2, Some(200)).await;
    let r1 = fixture.chain[0].clone();
    let r2 = fixture.chain[1].clone();

    let mut dreqs = BTreeSet::new();
    for (n, series) in [(0u128, "victim"), (1, "absent1")] {
        let (dreq, _) =
            seed_dreq_and_done_for(mem.as_ref(), request_id_n(n), series, created, drops).await;
        dreqs.insert(dreq);
    }

    // Two generations collected: the raw inputs, their commit records, and R1.
    clock.set(past_horizon(created));
    let out = sweep(mem.as_ref(), &clock).await.expect("superseded sweep");
    assert_eq!((out.records_deleted, out.data_deleted), (3, 3));
    assert_eq!((out.held_by_snapshot, out.held_by_unreadable_head), (0, 0));
    assert!(mem.head(&r1).await.is_err(), "R1's record is gone");

    // One late segment for the sealed hour, published after the sweep passed
    // over it. This is ordinary ingest, not a fixture contrivance: the hour is
    // sealed against compaction, not against a straggling writer.
    let old_ns = i64::from(OLD_HOUR) * NS_PER_HOUR;
    let late_commit = seed_input(
        mem.as_ref(),
        &InputSpec::new_at(
            OLD_HOUR,
            Uuid::from_u128(0xC1),
            1,
            1,
            vec![raw_series("late", &[("k", "z")], &[(old_ns + 9_000, 7.0)])],
        ),
    )
    .await;
    let late_data = data_key_of(mem.as_ref(), &late_commit).await;

    let out = sweep(mem.as_ref(), &clock).await.expect("superseded sweep");
    assert_eq!(
        (out.records_deleted, out.data_deleted),
        (0, 0),
        "no live record names the late flush as an input, so it is in no group"
    );
    assert_eq!((out.held_by_snapshot, out.held_by_unreadable_head), (0, 0));
    assert_eq!(out.chain_groups_held_by_legal_hold, 0);

    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    assert_eq!(
        dreq.deleted, 2,
        "the late flush pins nothing: both filters retire"
    );
    assert_eq!(dreq.kept, 0);
    assert_eq!(dreq.held_by_superseded_inputs, 0);
    assert_eq!(present_keys(mem.as_ref(), &dreqs).await, BTreeSet::new());

    assert!(
        mem.head(&late_commit).await.is_ok(),
        "the stray commit record survives: rule 2 deletes superseded inputs, and nothing \
         supersedes this one"
    );
    assert!(mem.head(&late_data).await.is_ok(), "and so does its data");
    assert!(mem.head(&r2).await.is_ok(), "the live generation survives");
}

// --- (i) a prefix-scoped legal hold covers the group, not the key -----------

/// A legal hold over the L0 data prefix alone protects the two input data
/// objects and nothing else in the chain group: not the commit records that
/// resolve them, not the L1 part, not the rewrite record. Per-key filtering
/// inside each delete phase would therefore delete everything the hold does not
/// name and leave held bytes no record resolves. The group is the deletion
/// unit, so a hold on any one of its keys skips all of it, and the pass says so
/// in its own counter.
///
/// The control pass at the end proves the fixture was collectable: the same
/// clock, the same store, no hold, everything goes.
///
/// Flip-line proof: restore the per-key `lease.is_protected(k)` test inside the
/// three delete loops in `sweep_superseded_impl` in place of the group-level
/// `protected_key` skip. The two input commit records and R1's record are then
/// deleted while the held data objects stay, so both the `present == all`
/// assertion and `chain_groups_held_by_legal_hold == 1` fail.
#[tokio::test]
async fn a_hold_on_the_data_prefix_alone_skips_the_whole_chain_group() {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let fixture = seed_chain(&mem, &clock, created, 2, Some(200)).await;
    let r1 = fixture.chain[0].clone();
    let r1_parts = rewrite_part_keys(mem.as_ref(), &r1).await;
    let (dreq_x, _) =
        seed_dreq_and_done_for(mem.as_ref(), request_id(), "victim", created, Drops::Absent).await;

    let b = old_bucket();
    let scopes = shard_hold_scopes(&b.tenant_hash, b.signal, b.shard).expect("hold scopes");
    write_hold_set(
        mem.as_ref(),
        &b.tenant_hash,
        Uuid::from_u128(0x4001),
        created,
        &scopes[0],
        "litigation hold",
    )
    .await
    .expect("hold set");
    let lease = LegalHoldCheck::refresh(mem.as_ref(), &b.tenant_hash)
        .await
        .expect("hold snapshot");
    assert!(!lease.is_empty(), "the hold is active");

    // The hold's exact reach: the data objects, and nothing else the group
    // holds. This is the shape the group-level rule exists for.
    let mut unprotected: BTreeSet<String> = fixture.commit_keys.iter().cloned().collect();
    unprotected.insert(r1.clone());
    unprotected.extend(r1_parts.iter().cloned());
    unprotected.insert(dreq_x.clone());
    for key in &fixture.input_data_keys {
        assert!(lease.is_protected(key), "the hold covers the input data");
    }
    for key in &unprotected {
        assert!(
            !lease.is_protected(key),
            "the hold does not reach {key}: holding one prefix protects one prefix"
        );
    }

    clock.set(past_horizon(created));
    let out = sweep_superseded(
        mem.as_ref(),
        &clock,
        &cfg(),
        &lease,
        &b.tenant_hash,
        b.signal,
        b.shard,
    )
    .await
    .expect("superseded sweep");
    assert_eq!(
        (out.records_deleted, out.data_deleted),
        (0, 0),
        "one held key skips the whole group, so no phase deletes anything"
    );
    assert_eq!(
        out.chain_groups_held_by_legal_hold, 1,
        "exactly one group skipped, and reported as skipped for the hold"
    );
    assert_eq!((out.held_by_snapshot, out.held_by_unreadable_head), (0, 0));

    let mut all = unprotected.clone();
    all.extend(fixture.input_data_keys.iter().cloned());
    assert_eq!(
        present_keys(mem.as_ref(), &all).await,
        all,
        "every key in the group survives, held and unheld alike"
    );

    let dreq = sweep_erasure_requests(
        mem.as_ref(),
        &clock,
        &cfg(),
        &lease,
        &tenant_hash(),
        Signal::Metrics,
    )
    .await
    .expect("dreq sweep");
    assert_eq!(dreq.deleted, 0, "the filter is held with the group");
    assert_eq!(dreq.kept, 1);
    assert_eq!(dreq.held_by_superseded_inputs, 1);

    // Control: the same fixture, the same instant, no hold.
    let out = sweep(mem.as_ref(), &clock).await.expect("superseded sweep");
    assert_eq!(
        (out.records_deleted, out.data_deleted),
        (3, 3),
        "the group was collectable all along; the hold is the only thing that stopped it"
    );
    assert_eq!(out.chain_groups_held_by_legal_hold, 0);
    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    assert_eq!(dreq.deleted, 1);
    assert_eq!(dreq.held_by_superseded_inputs, 0);
}

// --- (j) two live rewrites over one predecessor -----------------------------

/// Publish a second live rewrite record over the same predecessor `sibling`
/// names, applying `request_id` instead of whatever `sibling` applied. This is
/// the racing-worker shape: two passes read the same live bucket and each
/// applies a different pending request to the same predecessor. Both records
/// survive `CreateIfAbsent`, because the input-set hash covers the applied
/// request ids, so the two land at different keys and each gathers the same
/// chain behind them.
async fn publish_sibling_rewrite(
    store: &dyn ObjectStoreBackend,
    sibling: &str,
    request_id: Uuid,
) -> String {
    let bytes = get_full(store, sibling).await;
    let mut record = erasure::decode_rewrite(&bytes).expect("rewrite record decodes");
    record.drops = vec![RewriteDrop {
        request_id: request_id.to_string(),
        dropped_count: 1,
    }];
    // This sibling dropped every surviving row, so it publishes no parts at all
    // (a permitted shape) and names no object of its own.
    record.parts = Vec::new();
    let hash = erasure::compute_rewrite_input_set_hash(
        &record.inputs,
        Some(record.superseded_record_key.as_str()),
        &[request_id.to_string()],
    );
    record.input_set_hash = hash.to_vec();
    let key = keys::rewrite_record_key_for(&record).expect("sibling rewrite key");
    assert_ne!(
        key, sibling,
        "the applied request ids are part of the key, so the sibling lands at its own"
    );
    store
        .put(
            &key,
            erasure::encode_rewrite(&record),
            PutOptions::default(),
        )
        .await
        .expect("publish the sibling");
    key
}

/// Two live rewrite records naming the same `superseded_record_key` gather the
/// identical chain group. The pass must count and delete each object once: the
/// reported figures are the distinct key counts, not the per-entry sums.
///
/// The figures are read off a dry-run pass first. That is where a duplicate
/// group is visible at all: a real pass deletes the shared predecessor's record
/// in the first entry's turn, so the second entry's walk finds the chain gone
/// and gathers nothing, and the double count hides behind its own delete. The
/// dry run deletes nothing, so the second gather still sees the whole chain and
/// reports it a second time.
///
/// Flip-line proof: drop the `by_identity` dedup in `sweep_superseded_impl`'s
/// gather phase (push every gathered group unconditionally). Each object is then
/// counted twice in the dry-run figures, so `records_deleted` comes back 6
/// against the 3 distinct records and the assertion fails.
#[tokio::test]
async fn two_live_rewrites_over_one_predecessor_count_each_object_once() {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let fixture = seed_chain(&mem, &clock, created, 2, Some(200)).await;
    let r1 = fixture.chain[0].clone();
    let r2 = fixture.chain[1].clone();
    let r1_parts = rewrite_part_keys(mem.as_ref(), &r1).await;
    let sibling = publish_sibling_rewrite(mem.as_ref(), &r2, request_id_n(9)).await;

    // The distinct objects the one shared group holds.
    let mut records: BTreeSet<String> = fixture.commit_keys.iter().cloned().collect();
    records.insert(r1.clone());
    let mut data = fixture.input_data_keys.clone();
    data.extend(r1_parts.iter().cloned());
    assert_eq!(records.len(), 3, "two input commit records and R1's own");
    assert_eq!(data.len(), 3, "two input data objects and R1's single part");

    clock.set(past_horizon(created));
    let b = old_bucket();
    let dry = CompactorConfig {
        dry_run: true,
        ..cfg()
    };
    let out = sweep_superseded(
        mem.as_ref(),
        &clock,
        &dry,
        &NoLeases,
        &b.tenant_hash,
        b.signal,
        b.shard,
    )
    .await
    .expect("dry-run superseded sweep");
    assert_eq!(
        out.records_deleted,
        records.len(),
        "the dry run reports each record once, though two live entries gathered it"
    );
    assert_eq!(
        out.data_deleted,
        data.len(),
        "and each data object once: the figures are distinct keys, not per-entry sums"
    );
    let mut all = records.clone();
    all.extend(data.iter().cloned());
    assert_eq!(
        present_keys(mem.as_ref(), &all).await,
        all,
        "the dry run deleted nothing"
    );

    let out = sweep(mem.as_ref(), &clock).await.expect("superseded sweep");
    assert_eq!(
        out.records_deleted,
        records.len(),
        "each record deleted and counted exactly once, though two live entries gathered it"
    );
    assert_eq!(
        out.data_deleted,
        data.len(),
        "each data object deleted and counted exactly once"
    );
    assert_eq!((out.held_by_snapshot, out.held_by_unreadable_head), (0, 0));
    assert_eq!(out.chain_groups_held_by_legal_hold, 0);

    assert_eq!(present_keys(mem.as_ref(), &records).await, BTreeSet::new());
    assert_eq!(present_keys(mem.as_ref(), &data).await, BTreeSet::new());
    assert!(mem.head(&r2).await.is_ok(), "both live records survive");
    assert!(mem.head(&sibling).await.is_ok());
}

// --- (k) a part reference that disagrees with the part it names -------------

/// The hour-range filter that decides which snapshot parts a gate must read
/// takes its bounds from the HEAD-level reference. A reference whose declared
/// range excludes the hour being gated makes the gate skip that part, so a
/// reference narrower than the part it names would clear a delete the snapshot
/// still reaches. The gate proves the skip instead: it opens each skipped part
/// on the clearing path and blocks fail-closed when the two disagree.
///
/// The fixture keeps the part bytes untouched, so its blake3 still matches and
/// only the mirrored bounds are wrong. A single-part HEAD leaves `min_hour`
/// unconstrained, so this is a HEAD the catalog itself accepts.
///
/// Flip-line proof: delete the bounds arm of the `decode_part` match in
/// `SnapshotReachability::ensure_part` (or drop the
/// `clear_or_block_on_skipped` call at the end of `object_gate`). The part is
/// then skipped unproven, the gate clears, all four objects the snapshot still
/// names are deleted, the `Op::Delete` fault fires, and the `.expect` on the
/// sweep panics.
#[tokio::test]
async fn a_part_reference_that_excludes_its_own_entries_blocks_fail_closed() {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_hours(mem.as_ref()).await;
    let input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;

    fold_head(&mem, created, 1, None).await;
    run_rewrite(mem.as_ref(), &clock).await;
    fold_head(&mem, created + 3 * NS_PER_HOUR, 2, None).await;
    assert_eq!(
        head_named_data_keys(mem.as_ref(), OLD_HOUR).await,
        input_data_keys,
        "the part names exactly the two pre-rewrite inputs"
    );

    let head_bytes = get_full(mem.as_ref(), &head_key()).await;
    let mut head = ravel_catalog::decode_head(head_bytes.as_ref()).expect("HEAD decodes");
    assert_eq!(head.parts.len(), 1, "single-part HEAD on this fixture");
    assert!(
        head.parts[0].min_hour <= OLD_HOUR && OLD_HOUR <= head.parts[0].watermark_hour,
        "the reference covers the rewritten hour before the edit"
    );
    head.parts[0].min_hour = OLD_HOUR + 1;
    let encoded = ravel_catalog::encode_head(&head).expect("the narrowed HEAD is still valid");
    mem.put(
        &head_key(),
        bytes::Bytes::from(encoded),
        PutOptions::default(),
    )
    .await
    .expect("republish HEAD");

    // Any delete faults the pass, so "zero deletes" is proven by the pass
    // succeeding. The third catalog GET faults too: HEAD once and the part
    // once, with the second group reusing the first group's verdict.
    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Delete, ScriptedFault::Timeout))
        .with_rule(
            Rule::new(Op::Get, ScriptedFault::Timeout)
                .with_key_contains("/catalog/")
                .with_occurrence(Occurrence::Nth(3)),
        );
    let store = FaultStore::new(mem.clone(), plan);

    clock.set(past_horizon(created));
    let out = sweep(&store, &clock)
        .await
        .expect("a bounds mismatch holds, it does not error the pass");
    assert_eq!((out.records_deleted, out.data_deleted), (0, 0));
    assert_eq!(
        out.held_by_unreadable_head, 4,
        "all four objects held under the Unreadable reason: the skip could not be proven sound"
    );
    assert_eq!(
        out.held_by_snapshot, 0,
        "not the Named reason: the gate never got to read the entries"
    );
    assert_eq!(
        store.fault_count(Op::Delete, FaultKind::Timeout),
        0,
        "the sweep issued exactly zero deletes"
    );
    assert_eq!(
        store.fault_count(Op::Get, FaultKind::Timeout),
        0,
        "exactly two catalog GETs per pass: one HEAD, one part"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &input_data_keys).await,
        input_data_keys,
        "both inputs the skipped part names survive"
    );
    for key in &commit_keys {
        assert!(mem.head(key).await.is_ok(), "and both their commit records");
    }
}

// --- (k2) a covering part that cannot be read back intact --------------------

/// DoSweepSuperseded covering-part guard (catalog traceability row 29): a
/// snapshot part HEAD names by an intact reference (matching hash, matching
/// bounds) but whose bytes come back corrupted blocks the sweep fail-closed,
/// distinct from both an unreadable HEAD and the bounds-mismatch reference
/// case above. There the HEAD-level reference itself was edited; here the
/// reference is untouched and only the part object's own bytes are corrupted
/// at read time, so this exercises `ensure_part`'s own decode/hash-mismatch
/// arm rather than its bounds-mismatch arm or `ensure_head`.
///
/// Flip-line proof: in `ensure_part`, change the blake3-mismatch and
/// decode-failure arms to fall through to `Ok(part)` as if the corrupted
/// bytes had decoded cleanly: the gate then clears on unproven data, all four
/// objects are deleted, the `Op::Delete` fault fires, and the sweep's
/// `.expect` panics.
#[tokio::test]
async fn an_unreadable_covering_part_blocks_the_superseded_sweep_fail_closed() {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_hours(mem.as_ref()).await;
    let input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;

    fold_head(&mem, created, 1, None).await;
    run_rewrite(mem.as_ref(), &clock).await;
    fold_head(&mem, created + 3 * NS_PER_HOUR, 2, None).await;
    assert_eq!(
        head_named_data_keys(mem.as_ref(), OLD_HOUR).await,
        input_data_keys,
        "the part names exactly the two pre-rewrite inputs"
    );

    let head_bytes = get_full(mem.as_ref(), &head_key()).await;
    let head = ravel_catalog::decode_head(head_bytes.as_ref()).expect("HEAD decodes");
    assert_eq!(head.parts.len(), 1, "single-part HEAD on this fixture");
    let part_key = head.parts[0].key.clone();

    // The HEAD-level reference is never touched: its hash and bounds still
    // match what is on disk. Only the GET of the part's own bytes is
    // corrupted, so `ensure_part` reads something present but unreadable.
    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Delete, ScriptedFault::Timeout))
        .with_rule(Rule::new(Op::Get, ScriptedFault::CorruptRange).with_key_contains(part_key));
    let store = FaultStore::new(mem.clone(), plan);

    clock.set(past_horizon(created));
    let out = sweep(&store, &clock)
        .await
        .expect("an unreadable covering part holds, it does not error the pass");
    assert_eq!((out.records_deleted, out.data_deleted), (0, 0));
    assert_eq!(
        out.held_by_unreadable_head, 4,
        "all four objects held under the Unreadable reason"
    );
    assert_eq!(
        out.held_by_snapshot, 0,
        "not the Named reason: the part could not be decoded to check names"
    );
    assert_eq!(
        store.fault_count(Op::Get, FaultKind::CorruptRange),
        1,
        "exactly one GET of the covering part, and it was corrupted"
    );
    assert_eq!(
        store.fault_count(Op::Delete, FaultKind::Timeout),
        0,
        "the sweep issued exactly zero deletes"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &input_data_keys).await,
        input_data_keys,
        "both inputs the unreadable part would have named survive"
    );
    for key in &commit_keys {
        assert!(mem.head(key).await.is_ok(), "and both their commit records");
    }
}

// --- (k3) a covering entry whose identity does not fit the shape a fold writes

/// DoSweepSuperseded entry-identity guard (catalog traceability row 30): a
/// covering part that decodes cleanly (right hash, right bounds) can still
/// carry one entry whose identity fields do not fit the shape a fold writes.
/// Here the reconciled hour's snapshot names only the rewrite's single level-1
/// output entry; that entry's `writer_epoch` slot (which the frozen
/// `SnapshotEntry` overloads for the level-1 `part_index`) is set past
/// `u32::MAX`, which `snapshot_object` cannot read back into a `part_index`.
/// The part and the HEAD-level reference around it are otherwise untouched
/// and mutually consistent, so this exercises `snapshot_object`'s own
/// fail-closed `None`, distinct from `ensure_part` finding the part itself
/// unreadable.
///
/// Flip-line proof: in `snapshot_object`, change the level-1 arm's
/// `u32::try_from(entry.writer_epoch).ok()?` to `entry.writer_epoch as u32`
/// (a silent truncating cast instead of a fail-closed `None`): the corrupted
/// entry then decodes to some arbitrary `part_index` instead of blocking, the
/// gate does not recognize it as unreadable, the two superseded inputs are
/// deleted, the `Op::Delete` fault fires, and the sweep's `.expect` panics.
#[tokio::test]
async fn an_undecodable_covering_entry_blocks_the_superseded_sweep_fail_closed() {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_hours(mem.as_ref()).await;
    let input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;

    fold_head(&mem, created, 1, None).await;
    run_rewrite(mem.as_ref(), &clock).await;
    // A reconcile window wide enough to reach 100 hours back: the fold now
    // observes the rewrite and republishes the hour naming only its output.
    fold_head(&mem, created + 3 * NS_PER_HOUR, 2, Some(200)).await;

    let named = head_named_data_keys(mem.as_ref(), OLD_HOUR).await;
    assert!(
        named.is_disjoint(&input_data_keys),
        "the reconciled snapshot names none of the pre-rewrite inputs"
    );

    let head_bytes = get_full(mem.as_ref(), &head_key()).await;
    let mut head = ravel_catalog::decode_head(head_bytes.as_ref()).expect("HEAD decodes");
    assert_eq!(head.parts.len(), 1, "single-part HEAD on this fixture");
    let part_key = head.parts[0].key.clone();
    let part_bytes = get_full(mem.as_ref(), &part_key).await;
    let limits = ravel_catalog::PartLimits {
        max_snapshot_part_bytes: ravel_catalog::DEFAULT_MAX_SNAPSHOT_PART_BYTES,
    };
    let part = ravel_catalog::decode_part(part_bytes.as_ref(), &limits).expect("part decodes");
    let mut entries = part.entries.clone();
    let old_hour_entry_idx = entries
        .iter()
        .position(|e| e.level == 1 && e.ingest_hour_bucket == OLD_HOUR)
        .expect("the rewrite's level-1 output entry covers the old hour");
    // Past u32::MAX: snapshot_object's `u32::try_from(entry.writer_epoch)`
    // on the level-1 arm cannot read this back as a part_index.
    entries[old_hour_entry_idx].writer_epoch = u64::from(u32::MAX) + 1;

    let tenant_hash_bytes: [u8; 16] = part
        .header
        .tenant_hash
        .as_slice()
        .try_into()
        .expect("16-byte tenant hash");
    let corrupted_part = ravel_catalog::encode_part(
        tenant_hash_bytes,
        part.header.signal,
        part.header.shard_count,
        part.header.watermark_hour,
        &entries,
    )
    .expect("validate_entries does not range-check writer_epoch, so this still encodes");
    // Re-decodes cleanly too: the corruption is in the identity's meaning,
    // not in the envelope, which is exactly why `ensure_part` alone cannot
    // catch it.
    ravel_catalog::decode_part(&corrupted_part, &limits).expect("the corrupted part still decodes");

    mem.put(
        &part_key,
        bytes::Bytes::from(corrupted_part.clone()),
        PutOptions::default(),
    )
    .await
    .expect("republish the part");
    head.parts[0].blake3 = blake3::hash(&corrupted_part).as_bytes().to_vec();
    head.parts[0].size = corrupted_part.len() as u64;
    let encoded_head = ravel_catalog::encode_head(&head).expect("HEAD still encodes");
    mem.put(
        &head_key(),
        bytes::Bytes::from(encoded_head),
        PutOptions::default(),
    )
    .await
    .expect("republish HEAD");

    let plan = FaultPlan::empty().with_rule(Rule::new(Op::Delete, ScriptedFault::Timeout));
    let store = FaultStore::new(mem.clone(), plan);

    clock.set(past_horizon(created));
    let out = sweep(&store, &clock)
        .await
        .expect("an undecodable covering entry holds, it does not error the pass");
    assert_eq!((out.records_deleted, out.data_deleted), (0, 0));
    assert_eq!(
        out.held_by_unreadable_head, 4,
        "all four objects held under the Unreadable reason"
    );
    assert_eq!(
        out.held_by_snapshot, 0,
        "not the Named reason: the entry's identity could not be read to compare"
    );
    assert_eq!(
        store.fault_count(Op::Delete, FaultKind::Timeout),
        0,
        "the sweep issued exactly zero deletes"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &input_data_keys).await,
        input_data_keys,
        "both inputs the undecodable entry would have named survive"
    );
    for key in &commit_keys {
        assert!(mem.head(key).await.is_ok(), "and both their commit records");
    }
}

// --- (l) observing the holds is never gated on age --------------------------
//
// Two filters decide whether a chain is collectable YET: the protection
// horizon, and the skip of a record another present rewrite supersedes. Neither
// says anything about whether a stale snapshot still resolves that chain's
// inputs, which is the only question the erasure filter's hold turns on. Apply
// them while merely OBSERVING and a whole chain disappears from rule 6: the
// predecessor is skipped because its successor supersedes it, the successor is
// skipped because it is still inside its own horizon, and the pass reports no
// hold while both raw inputs are present and HEAD-named. The same applies to
// the scope of the observation: narrowing it by a completion's `bucket_drops`
// trusts a non-empty list to be complete, and nothing on the wire makes it so.

/// A two-generation chain whose generations were published at different
/// instants: R1 applies [`request_id`] over `victim` at `created`, R2 applies
/// `request_id_n(1)` over a series no input carries at `second`. That stagger
/// is what lets R2 sit inside its own protection horizon while R1 is past its.
async fn seed_staggered_chain(
    mem: &Arc<MemoryStore>,
    clock: &FixedClock,
    created: i64,
    second: i64,
    reconcile: Option<u32>,
) -> ChainFixture {
    let commit_keys = seed_two_hours(mem.as_ref()).await;
    let input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;
    fold_head(mem, created, 1, None).await;
    clock.set(created);
    run_rewrite_with(mem.as_ref(), clock, &[pending_request()]).await;
    clock.set(second);
    run_rewrite_with(
        mem.as_ref(),
        clock,
        &[pending_request_for(request_id_n(1), "absent1")],
    )
    .await;
    fold_head(mem, created + 3 * NS_PER_HOUR, 2, reconcile).await;
    let chain = rewrite_chain(mem.as_ref()).await;
    assert_eq!(chain.len(), 2, "one rewrite generation per applied request");
    assert_eq!(
        rewrite_created_ns(mem.as_ref(), &chain[0]).await,
        created,
        "R1's horizon is anchored on the first instant"
    );
    assert_eq!(
        rewrite_created_ns(mem.as_ref(), &chain[1]).await,
        second,
        "R2's horizon is anchored on the second instant"
    );
    ChainFixture {
        commit_keys,
        input_data_keys,
        chain,
    }
}

/// The reviewer's scenario. R1 applies X over the two raw L0 inputs at t0. One
/// nanosecond short of a full protection horizon later, R2 applies Y and
/// supersedes R1. The hour is never reconciled, so HEAD still names R1's raw
/// inputs. At X's completion horizon the `.dreq` sweep must hold `.dreq_X`: R2
/// is younger than a horizon, which is a reason not to DELETE its chain, never
/// a reason to stop looking at it.
///
/// Flip-line proof, either direction. In `sweep_superseded_impl`, drop the
/// `deleting &&` from the `superseded_by_present.contains(key)` skip, or drop
/// it from the rewrite arm's `created_unix_ns + protection_horizon_ns` gate.
/// Either one leaves the observing pass with no group at all:
/// `held_by_superseded_inputs == 1` fails with `0` and `deleted == 0` fails
/// with `1`, while both of R1's inputs are still HEAD-named.
#[tokio::test]
async fn a_young_successor_does_not_hide_the_chain_it_supersedes() {
    young_successor_hides_nothing_case(Drops::Present).await;
}

/// The production-shape twin: a completion naming no bucket holds the same way.
#[tokio::test]
async fn a_young_successor_does_not_hide_the_chain_in_production_shape() {
    young_successor_hides_nothing_case(Drops::Absent).await;
}

async fn young_successor_hides_nothing_case(drops: Drops) {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let horizon = cfg().protection_horizon_ns;
    let r2_created = created + horizon - 1;
    let fixture = seed_staggered_chain(&mem, &clock, created, r2_created, None).await;

    assert_eq!(
        head_named_data_keys(mem.as_ref(), OLD_HOUR).await,
        fixture.input_data_keys,
        "the stale snapshot still names exactly the two pre-rewrite inputs"
    );

    let (dreq_x, _) =
        seed_dreq_and_done_for(mem.as_ref(), request_id(), "victim", created, drops).await;
    let (dreq_y, _) =
        seed_dreq_and_done_for(mem.as_ref(), request_id_n(1), "absent1", r2_created, drops).await;

    clock.set(past_horizon(created));
    assert!(
        past_horizon(created) < r2_created.saturating_add(horizon),
        "R2 is still inside its own protection horizon at X's completion horizon"
    );

    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    assert_eq!(
        dreq.deleted, 0,
        "no filter retires while R1's raw inputs are HEAD-resolvable"
    );
    assert_eq!(
        dreq.held_by_superseded_inputs, 1,
        "X is held: the observation walked R2 -> R1 regardless of R2's age"
    );
    assert_eq!(
        dreq.kept, 2,
        ".dreq_X held by the chain, .dreq_Y kept by its own horizon"
    );

    assert_eq!(
        present_keys(mem.as_ref(), &fixture.input_data_keys).await,
        fixture.input_data_keys,
        "both victim inputs are still present"
    );
    assert_eq!(
        head_named_data_keys(mem.as_ref(), OLD_HOUR).await,
        fixture.input_data_keys,
        "and are still exactly what the snapshot names"
    );
    let mut records: BTreeSet<String> = fixture.commit_keys.iter().cloned().collect();
    records.insert(fixture.chain[0].clone());
    records.insert(fixture.chain[1].clone());
    assert_eq!(
        present_keys(mem.as_ref(), &records).await,
        records,
        "both input commit records and both generations survive"
    );
    let filters = BTreeSet::from([dreq_x, dreq_y]);
    assert_eq!(
        present_keys(mem.as_ref(), &filters).await,
        filters,
        "both filters are physically present"
    );
}

/// The boundary partner of the case above: R2 lands exactly one full protection
/// horizon after R1, so R1 is past its horizon by one nanosecond at the sweep
/// clock and R2 has exactly its own horizon still to run. The holds are
/// identical, and rule 2 in deleting mode deletes nothing: R1 is skipped as a
/// record a present rewrite supersedes, R2 by its own horizon. That pair of
/// exact zeroes is how an observing pass tells "young, not deletable" from
/// "held": the deleting pass reports no hold and no delete, while the observing
/// pass the `.dreq` sweep runs reports the hold.
///
/// Flip-line proof: the same two lines as the case above, with the same two
/// failures. The `records_deleted`/`held_by_snapshot` zeroes below pin the other
/// direction: dropping either filter from the DELETING path would collect or
/// hold a chain this pass must leave entirely alone.
#[tokio::test]
async fn a_successor_exactly_at_its_horizon_holds_the_same_and_deletes_nothing() {
    successor_at_its_horizon_case(Drops::Present).await;
}

/// The production-shape twin.
#[tokio::test]
async fn a_successor_exactly_at_its_horizon_holds_the_same_in_production_shape() {
    successor_at_its_horizon_case(Drops::Absent).await;
}

async fn successor_at_its_horizon_case(drops: Drops) {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let horizon = cfg().protection_horizon_ns;
    let r2_created = created + horizon;
    let fixture = seed_staggered_chain(&mem, &clock, created, r2_created, None).await;

    let (dreq_x, _) =
        seed_dreq_and_done_for(mem.as_ref(), request_id(), "victim", created, drops).await;
    let (dreq_y, _) =
        seed_dreq_and_done_for(mem.as_ref(), request_id_n(1), "absent1", r2_created, drops).await;

    clock.set(past_horizon(created));

    // Rule 2 in deleting mode, in the maintenance tick's own order.
    let out = sweep(mem.as_ref(), &clock).await.expect("superseded sweep");
    assert_eq!(
        (out.records_deleted, out.data_deleted),
        (0, 0),
        "nothing is collectable: R2 has its whole horizon still to run"
    );
    assert_eq!(
        (out.held_by_snapshot, out.held_by_unreadable_head),
        (0, 0),
        "and nothing is even gathered, so the deleting pass reports no hold either"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &fixture.input_data_keys).await,
        fixture.input_data_keys,
        "both victim inputs are untouched"
    );

    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    assert_eq!(dreq.deleted, 0, "the filter is held, not retired");
    assert_eq!(
        dreq.held_by_superseded_inputs, 1,
        "the observing pass sees the chain the deleting pass could not touch"
    );
    assert_eq!(dreq.kept, 2);
    let filters = BTreeSet::from([dreq_x, dreq_y]);
    assert_eq!(
        present_keys(mem.as_ref(), &filters).await,
        filters,
        "both filters are physically present"
    );
}

/// Termination for the staggered chain: the hold lasts exactly until the fold
/// reconciles the hour and the chain's own horizons elapse, and not one pass
/// longer. The inputs go before the record that erased the subject out of them,
/// proven by faulting exactly R1's record delete, and only then do both filters
/// retire.
///
/// Flip-line proof: the same two lines as the two cases above fail the first
/// step's `held_by_superseded_inputs == 1` with `0`, and the release step then
/// fails too, with `deleted == 1` instead of `2`, because `.dreq_X` was already
/// gone. Moving the `chain_record_keys` delete loop in `sweep_superseded_impl`
/// ahead of the `data_keys` loop fails the "already gone at the fault"
/// assertions.
#[tokio::test]
async fn the_staggered_chain_releases_both_filters_once_the_fold_reconciles() {
    staggered_chain_release_case(Drops::Present).await;
}

/// The production-shape twin.
#[tokio::test]
async fn the_staggered_chain_releases_both_filters_in_production_shape() {
    staggered_chain_release_case(Drops::Absent).await;
}

async fn staggered_chain_release_case(drops: Drops) {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let horizon = cfg().protection_horizon_ns;
    let r2_created = created + horizon - 1;
    let fixture = seed_staggered_chain(&mem, &clock, created, r2_created, None).await;
    let r1 = fixture.chain[0].clone();
    let r2 = fixture.chain[1].clone();
    let r1_parts = rewrite_part_keys(mem.as_ref(), &r1).await;
    let r2_parts = rewrite_part_keys(mem.as_ref(), &r2).await;

    let (dreq_x, done_x) =
        seed_dreq_and_done_for(mem.as_ref(), request_id(), "victim", created, drops).await;
    let (dreq_y, done_y) =
        seed_dreq_and_done_for(mem.as_ref(), request_id_n(1), "absent1", r2_created, drops).await;

    // Step 1: at X's horizon the stale snapshot still names R1's inputs, so the
    // filter is held.
    clock.set(past_horizon(created));
    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    assert_eq!(
        dreq.deleted, 0,
        "no filter retires while R1's raw inputs are HEAD-resolvable"
    );
    assert_eq!(dreq.held_by_superseded_inputs, 1);

    // Step 2: the fold reconciles the hour, and the clock reaches past R2's own
    // horizon, which is the last thing the chain was waiting on.
    fold_head(&mem, r2_created + 3 * NS_PER_HOUR, 3, Some(200)).await;
    assert_eq!(
        head_named_data_keys(mem.as_ref(), OLD_HOUR).await,
        r2_parts,
        "the reconciled snapshot names exactly the live generation's parts"
    );
    clock.set(past_horizon(r2_created));

    // Step 3: fault exactly R1's record delete. Everything the invariant
    // requires to be gone before it must already be gone.
    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Delete, ScriptedFault::Timeout).with_key_contains(r1.clone()));
    let store = FaultStore::new(mem.clone(), plan);
    assert!(
        sweep(&store, &clock).await.is_err(),
        "the faulted delete of R1's record surfaces as a pass error"
    );
    assert_eq!(
        store.fault_count(Op::Delete, FaultKind::Timeout),
        1,
        "exactly one delete was aimed at R1's record"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &fixture.input_data_keys).await,
        BTreeSet::new(),
        "every input R1 superseded is already gone when its record's delete is issued"
    );
    let commit_records: BTreeSet<String> = fixture.commit_keys.iter().cloned().collect();
    assert_eq!(
        present_keys(mem.as_ref(), &commit_records).await,
        BTreeSet::new(),
        "and so are their commit records"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &r1_parts).await,
        BTreeSet::new(),
        "R1's own parts went before R1's record too"
    );
    assert!(
        mem.head(&r1).await.is_ok(),
        "R1's record is still there: its delete is the one that faulted"
    );
    let filters = BTreeSet::from([dreq_x.clone(), dreq_y.clone()]);
    assert_eq!(
        present_keys(mem.as_ref(), &filters).await,
        filters,
        "both filters are live while R1's record is"
    );

    // Step 4: a clean pass finishes the job, R1's record last.
    let out = sweep(mem.as_ref(), &clock).await.expect("superseded sweep");
    assert_eq!(out.records_deleted, 1, "R1's record, and nothing else");
    assert_eq!(
        out.data_deleted, 1,
        "R1's single part, re-issued idempotently"
    );
    assert_eq!((out.held_by_snapshot, out.held_by_unreadable_head), (0, 0));
    assert!(mem.head(&r1).await.is_err(), "R1's record is gone");
    assert!(mem.head(&r2).await.is_ok(), "the live generation survives");
    assert_eq!(
        present_keys(mem.as_ref(), &r2_parts).await,
        r2_parts,
        "with its parts"
    );

    // Step 5: with nothing left resolvable, both filters retire in one pass.
    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    assert_eq!(dreq.deleted, 2, ".dreq_X and .dreq_Y, each removed once");
    assert_eq!(dreq.kept, 0);
    assert_eq!(dreq.held_by_superseded_inputs, 0);
    assert_eq!(
        present_keys(mem.as_ref(), &filters).await,
        BTreeSet::new(),
        "both filters are physically gone"
    );
    let completions = BTreeSet::from([done_x, done_y]);
    assert_eq!(
        present_keys(mem.as_ref(), &completions).await,
        completions,
        "both .done records are permanent audit evidence, never swept"
    );
}

/// A completion that names one of the two buckets its request touched. The
/// bucket it omits is the one whose inputs are still HEAD-named, so narrowing
/// the observation by that list would release the filter over data the request
/// erased a subject out of. `bucket_drops` is informational only: the hold is
/// decided over every chain in the signal.
///
/// The two touched buckets are real, not asserted: X was applied in
/// [`OLD_HOUR`] and in [`RECENT_HOUR`], and the second fold reconciles only the
/// recent one, which is the bucket the completion names.
///
/// Flip-line proof: restore the narrowing in `observe_superseded_holds` by
/// passing the completion's buckets as the `hours` argument for their shard.
/// The observation then covers [`RECENT_HOUR`] alone, where the gate clears,
/// `held_by_superseded_inputs == 1` fails with `0`, and `deleted == 0` fails
/// with `1`.
#[tokio::test]
async fn a_partial_bucket_list_does_not_narrow_the_observation() {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_hours(mem.as_ref()).await;
    let old_input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;

    // A second victim-carrying input in the recent hour, so the same request
    // has something to erase in both buckets.
    let recent_ns = i64::from(RECENT_HOUR) * NS_PER_HOUR;
    seed_input(
        mem.as_ref(),
        &InputSpec::new_at(
            RECENT_HOUR,
            Uuid::from_u128(0xB2),
            1,
            2,
            vec![raw_series(
                "victim",
                &[("k", "d")],
                &[(recent_ns + 2_000, 7.0)],
            )],
        ),
    )
    .await;

    fold_head(&mem, created, 1, None).await;
    run_rewrite_with(mem.as_ref(), &clock, &[pending_request()]).await;
    run_rewrite_in(mem.as_ref(), &clock, &recent_bucket(), &[pending_request()]).await;
    // The default reconcile window reaches the recent hour and not the old one.
    fold_head(&mem, created + 3 * NS_PER_HOUR, 2, None).await;

    let recent_rw = rewrite_record_key_in(mem.as_ref(), &recent_bucket()).await;
    let recent_parts = rewrite_part_keys(mem.as_ref(), &recent_rw).await;
    assert_eq!(
        head_named_data_keys(mem.as_ref(), RECENT_HOUR).await,
        recent_parts,
        "the fold reconciled the bucket the completion names, so the gate clears there"
    );
    assert_eq!(
        head_named_data_keys(mem.as_ref(), OLD_HOUR).await,
        old_input_data_keys,
        "and left the omitted bucket naming its pre-rewrite inputs"
    );

    // The completion names the reconciled bucket only. Both counts are what the
    // rewrites actually dropped, so the list is partial, not wrong.
    let (dreq_x, _) = seed_dreq_and_done_with_drops(
        mem.as_ref(),
        request_id(),
        "victim",
        created,
        vec![ErasureBucketDrop {
            signal: signal::to_proto(Signal::Metrics) as i32,
            shard: SHARD,
            ingest_hour_bucket: RECENT_HOUR,
            dropped_count: 1,
        }],
    )
    .await;

    clock.set(past_horizon(created));
    let dreq = sweep_dreq(mem.as_ref(), &clock).await.expect("dreq sweep");
    assert_eq!(
        dreq.deleted, 0,
        "the omitted bucket still holds the request's own pre-rewrite inputs"
    );
    assert_eq!(
        dreq.held_by_superseded_inputs, 1,
        "held by the chain in the bucket the completion does not name"
    );
    assert_eq!(dreq.kept, 1);
    assert_eq!(
        present_keys(mem.as_ref(), &old_input_data_keys).await,
        old_input_data_keys,
        "both victim inputs in the omitted bucket are still present"
    );
    assert!(
        mem.head(&dreq_x).await.is_ok(),
        ".dreq_X physically present"
    );
}

/// The observing pass is an observation and nothing else: over a chain no
/// deleting pass could touch yet, it issues zero deletes and reads the catalog
/// exactly twice, HEAD once and the one covering part once, however many groups
/// it gates.
///
/// Flip-line proof: return `SweepMode::Delete` from the `mode` argument
/// `observe_superseded_holds` passes. The pass then reaches its delete phases
/// (the gate blocks here, so the visible failure is the request shape and the
/// hold, not a delete); replacing the `object_gate` match with
/// `SnapshotGate::Clear` on top of that fires the `Op::Delete` rule and the
/// `.expect` panics. Dropping the shared `SnapshotReachability` (a fresh one per
/// shard, or per group) fires the third-catalog-GET rule instead.
#[tokio::test]
async fn the_observing_pass_deletes_nothing_and_reads_the_catalog_twice() {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let horizon = cfg().protection_horizon_ns;
    let r2_created = created + horizon - 1;
    let fixture = seed_staggered_chain(&mem, &clock, created, r2_created, None).await;

    seed_dreq_and_done_for(mem.as_ref(), request_id(), "victim", created, Drops::Absent).await;

    // Any delete faults the pass, so "zero deletes" is proven by the pass
    // succeeding. The third catalog GET faults too: HEAD once and the covering
    // part once, with every later group reusing the first group's verdict.
    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Delete, ScriptedFault::Timeout))
        .with_rule(
            Rule::new(Op::Get, ScriptedFault::Timeout)
                .with_key_contains("/catalog/")
                .with_occurrence(Occurrence::Nth(3)),
        );
    let store = FaultStore::new(mem.clone(), plan);

    clock.set(past_horizon(created));
    let dreq = sweep_dreq(&store, &clock)
        .await
        .expect("an observing pass deletes nothing and re-reads no catalog object");
    assert_eq!(dreq.deleted, 0);
    assert_eq!(dreq.held_by_superseded_inputs, 1);
    assert_eq!(
        store.fault_count(Op::Delete, FaultKind::Timeout),
        0,
        "the observing pass issued exactly zero deletes"
    );
    assert_eq!(
        store.fault_count(Op::Get, FaultKind::Timeout),
        0,
        "exactly two catalog GETs for the whole pass: one HEAD, one part"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &fixture.input_data_keys).await,
        fixture.input_data_keys,
        "and nothing it observed was removed"
    );
}

// --- The combined passes carry rule 2's hold counts -------------------------

/// One combined pass over the old bucket's shard: [`sweep_shard`], or
/// [`sweep_shard_zoned`] scoped to [`OLD_HOUR`].
async fn combined_pass(
    store: &dyn ObjectStoreBackend,
    clock: &FixedClock,
    lease: &dyn LeaseCheck,
    zoned: bool,
) -> SweepReport {
    let b = old_bucket();
    if zoned {
        sweep_shard_zoned(
            store,
            clock,
            &cfg(),
            lease,
            &b.tenant_hash,
            b.signal,
            b.shard,
            &[OLD_HOUR],
        )
        .await
    } else {
        sweep_shard(
            store,
            clock,
            &cfg(),
            lease,
            &b.tenant_hash,
            b.signal,
            b.shard,
        )
        .await
    }
    .expect("a held pass does not fail")
}

/// The three hold counts rule 2 reports reach [`SweepReport`], the report the
/// server's maintain loop records into
/// `ravel_maintain_superseded_inputs_held_total` and
/// `ravel_maintain_superseded_groups_held_by_legal_hold_total`, with the exact
/// counts [`sweep_superseded`] reports on the same fixtures above: four
/// objects held for a HEAD that still names them, four for an unreadable
/// HEAD, and one chain group for a legal hold. Both entries that build a
/// report are covered, each on each fixture, and each count is asserted with
/// the other two so a field copied from the wrong outcome field fails too.
///
/// Flip-line proof: in either `SweepReport { .. }` literal in `sweep.rs`,
/// replace `superseded.held_by_snapshot`, `superseded.held_by_unreadable_head`
/// or `superseded.chain_groups_held_by_legal_hold` with `0`; that entry's
/// assertion on the matching fixture fails.
#[tokio::test]
async fn the_combined_pass_reports_every_superseded_hold() {
    for zoned in [false, true] {
        // A HEAD that still names the pre-rewrite inputs.
        let mem = Arc::new(MemoryStore::new());
        let created = sealed_now_ns();
        let clock = FixedClock::new(created);
        seed_two_hours(mem.as_ref()).await;
        fold_head(&mem, created, 1, None).await;
        run_rewrite(mem.as_ref(), &clock).await;
        fold_head(&mem, created + 3 * NS_PER_HOUR, 2, None).await;
        clock.set(past_horizon(created));
        let report = combined_pass(mem.as_ref(), &clock, &NoLeases, zoned).await;
        assert_eq!(
            (
                report.superseded_held_by_snapshot,
                report.superseded_held_by_unreadable_head,
                report.superseded_groups_held_by_legal_hold,
            ),
            (4, 0, 0),
            "two records and two data objects held as Named (zoned: {zoned}): {report:?}"
        );
        assert_eq!(
            (
                report.superseded_records_deleted,
                report.superseded_data_deleted
            ),
            (0, 0)
        );

        // A HEAD that is present and cannot be read.
        let mem = Arc::new(MemoryStore::new());
        let clock = FixedClock::new(created);
        seed_two_hours(mem.as_ref()).await;
        fold_head(&mem, created, 1, None).await;
        run_rewrite(mem.as_ref(), &clock).await;
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::CorruptRange).with_key_contains(head_key()),
        );
        let store = FaultStore::new(mem.clone(), plan);
        clock.set(past_horizon(created));
        let report = combined_pass(&store, &clock, &NoLeases, zoned).await;
        assert_eq!(
            store.fault_count(Op::Get, FaultKind::CorruptRange),
            1,
            "the HEAD read was corrupted (zoned: {zoned})"
        );
        assert_eq!(
            (
                report.superseded_held_by_snapshot,
                report.superseded_held_by_unreadable_head,
                report.superseded_groups_held_by_legal_hold,
            ),
            (0, 4, 0),
            "all four objects held as Unreadable (zoned: {zoned}): {report:?}"
        );

        // A legal hold on the data prefix of a chain the HEAD no longer names.
        let mem = Arc::new(MemoryStore::new());
        let clock = FixedClock::new(created);
        seed_chain(&mem, &clock, created, 2, Some(200)).await;
        let b = old_bucket();
        let scopes = shard_hold_scopes(&b.tenant_hash, b.signal, b.shard).expect("hold scopes");
        write_hold_set(
            mem.as_ref(),
            &b.tenant_hash,
            Uuid::from_u128(0x4001),
            created,
            &scopes[0],
            "litigation hold",
        )
        .await
        .expect("hold set");
        let lease = LegalHoldCheck::refresh(mem.as_ref(), &b.tenant_hash)
            .await
            .expect("hold snapshot");
        clock.set(past_horizon(created));
        let report = combined_pass(mem.as_ref(), &clock, &lease, zoned).await;
        assert_eq!(
            (
                report.superseded_held_by_snapshot,
                report.superseded_held_by_unreadable_head,
                report.superseded_groups_held_by_legal_hold,
            ),
            (0, 0, 1),
            "exactly one chain group skipped for the hold (zoned: {zoned}): {report:?}"
        );
        assert_eq!(
            (
                report.superseded_records_deleted,
                report.superseded_data_deleted
            ),
            (0, 0)
        );
    }
}

// --- The Named hours rule 2 hands to the fold ---------------------------------

/// An hour inside the fold's default 26-hour reconcile window, so the second
/// fold re-lists it and names its rewrite output, unlike [`OLD_HOUR`].
const RECONCILED_HOUR: u32 = HOUR - 5;

/// [`SweepReport::blocked_named_hours`] carries exactly the hours held because
/// the HEAD snapshot still names their superseded inputs, on both combined
/// passes. One fixture holds two hours for two reasons in the same pass:
/// [`OLD_HOUR`] is outside the fold's reconcile window, so HEAD still names its
/// pre-rewrite inputs (Named); [`RECONCILED_HOUR`] is inside it, so HEAD names
/// its rewrite output and its inputs wait out the pinned-query window
/// (PinnedWindow, under the default window this test keeps). Only the Named
/// hour is reported.
///
/// Flip-line proof: in `sweep_superseded_impl`, add
/// `outcome.blocked_named_hours.insert(group.ingest_hour_bucket);` to the
/// `SnapshotBlock::PinnedWindow` arm: the set becomes
/// `{OLD_HOUR, RECONCILED_HOUR}` and the first assertion fails.
#[tokio::test]
async fn sweep_reports_only_the_hours_a_named_snapshot_blocked() {
    for zoned in [false, true] {
        let mem = Arc::new(MemoryStore::new());
        let created = sealed_now_ns();
        let clock = FixedClock::new(created);
        seed_two_hours(mem.as_ref()).await;
        let reconciled_ns = i64::from(RECONCILED_HOUR) * NS_PER_HOUR;
        seed_input(
            mem.as_ref(),
            &InputSpec::new_at(
                RECONCILED_HOUR,
                Uuid::from_u128(0xC1),
                1,
                1,
                vec![
                    raw_series("keep", &[("k", "d")], &[(reconciled_ns + 1_000, 4.0)]),
                    raw_series("victim", &[("k", "e")], &[(reconciled_ns + 2_000, 6.0)]),
                ],
            ),
        )
        .await;
        fold_head(&mem, created, 1, None).await;
        run_rewrite(mem.as_ref(), &clock).await;
        run_rewrite_in(
            mem.as_ref(),
            &clock,
            &bucket_at(RECONCILED_HOUR),
            &[pending_request()],
        )
        .await;
        fold_head(&mem, created + 3 * NS_PER_HOUR, 2, None).await;
        assert_eq!(
            head_named_data_keys(mem.as_ref(), RECONCILED_HOUR)
                .await
                .len(),
            1,
            "the second fold reconciled the in-window hour to its rewrite output"
        );

        clock.set(past_horizon(created));
        // The default pinned-query window, unlike `cfg()`: the reconciled
        // hour's inputs are unnamed, and their marker is written this pass.
        let config = CompactorConfig::default();
        let b = old_bucket();
        let report = if zoned {
            sweep_shard_zoned(
                mem.as_ref(),
                &clock,
                &config,
                &NoLeases,
                &b.tenant_hash,
                b.signal,
                b.shard,
                &[RECONCILED_HOUR, OLD_HOUR],
            )
            .await
        } else {
            sweep_shard(
                mem.as_ref(),
                &clock,
                &config,
                &NoLeases,
                &b.tenant_hash,
                b.signal,
                b.shard,
            )
            .await
        }
        .expect("a held pass does not fail");

        assert_eq!(
            report.blocked_named_hours,
            BTreeSet::from([OLD_HOUR]),
            "only the hour HEAD still names is reported (zoned: {zoned}): {report:?}"
        );
        assert_eq!(
            (
                report.superseded_held_by_snapshot,
                report.superseded_held_by_pinned_window,
                report.superseded_held_by_unreadable_head,
            ),
            (4, 2, 0),
            "both hours are held this pass, for different reasons (zoned: {zoned})"
        );
    }
}

/// A group held because the HEAD snapshot could not be read is not a Named
/// hold, so its hour is not in [`SweepReport::blocked_named_hours`]: no re-fold
/// releases a HEAD nobody can decode. The same fixture with HEAD readable
/// reports the hour, so the hold is real and only its reason differs.
///
/// Flip-line proof: in `sweep_superseded_impl`, add
/// `outcome.blocked_named_hours.insert(group.ingest_hour_bucket);` to the
/// `SnapshotBlock::Unreadable` arm: the unreadable pass then reports
/// `{OLD_HOUR}` and the first `blocked_named_hours` assertion fails.
#[tokio::test]
async fn an_unreadable_snapshot_hold_is_not_a_named_hour() {
    for zoned in [false, true] {
        let mem = Arc::new(MemoryStore::new());
        let created = sealed_now_ns();
        let clock = FixedClock::new(created);
        seed_two_hours(mem.as_ref()).await;
        fold_head(&mem, created, 1, None).await;
        run_rewrite(mem.as_ref(), &clock).await;
        clock.set(past_horizon(created));

        let plan = FaultPlan::empty()
            .with_rule(
                Rule::new(Op::Get, ScriptedFault::CorruptRange).with_key_contains(head_key()),
            )
            .with_rule(Rule::new(Op::Delete, ScriptedFault::Timeout));
        let store = FaultStore::new(mem.clone(), plan);
        let report = combined_pass(&store, &clock, &NoLeases, zoned).await;
        assert_eq!(
            store.fault_count(Op::Get, FaultKind::CorruptRange),
            1,
            "exactly one HEAD GET this pass, and it was corrupted (zoned: {zoned})"
        );
        assert_eq!(
            report.blocked_named_hours,
            BTreeSet::new(),
            "an unreadable hold is not a Named hour (zoned: {zoned}): {report:?}"
        );
        assert_eq!(
            (
                report.superseded_held_by_snapshot,
                report.superseded_held_by_unreadable_head,
            ),
            (0, 4),
            "the group is held for the Unreadable reason (zoned: {zoned})"
        );
        assert_eq!(store.fault_count(Op::Delete, FaultKind::Timeout), 0);

        let report = combined_pass(mem.as_ref(), &clock, &NoLeases, zoned).await;
        assert_eq!(
            report.blocked_named_hours,
            BTreeSet::from([OLD_HOUR]),
            "readable, the same hold is Named (zoned: {zoned}): {report:?}"
        );
        assert_eq!(
            (
                report.superseded_held_by_snapshot,
                report.superseded_held_by_unreadable_head,
            ),
            (4, 0)
        );
    }
}

// --- ADR-1702: the reachability reads run on the read gate -------------------

/// The held-not-deleted fixture above, swept with a read gate whose inline
/// floor is 0: the gate decodes HEAD once and hashes and decodes the one
/// covering part once, so `reachability` counts exactly two jobs, nothing else
/// on the gate moves, and the verdict is the inline one (every input held, no
/// delete).
///
/// Fails with `SnapshotReachability::with_read_gate` dropped from
/// `sweep_superseded`'s construction (the count reads `(0, 0)`), or with either
/// of the two wraps in `ensure_head` and `ensure_part` removed (it reads 1).
#[tokio::test]
async fn snapshot_reachability_reads_run_through_the_read_gate() {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_hours(mem.as_ref()).await;
    let input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;
    fold_head(&mem, created, 1, None).await;
    run_rewrite(mem.as_ref(), &clock).await;
    fold_head(&mem, created + 3 * NS_PER_HOUR, 2, None).await;

    let gate = Arc::new(ravel_cpu_gate::ReadGate::new(
        ravel_cpu_gate::CpuGateConfig {
            inline_floor_bytes: 0,
            ..ravel_cpu_gate::CpuGateConfig::with_permits(1)
        },
        Arc::new(ravel_cpu_gate::InstantClock::new()),
    ));
    let config = CompactorConfig {
        read_gate: ravel_maintain::read_gate::MaintainReadGate::new(Arc::clone(&gate)),
        ..cfg()
    };
    clock.set(past_horizon(created));
    let b = old_bucket();
    let outcome = sweep_superseded(
        mem.as_ref(),
        &clock,
        &config,
        &NoLeases,
        &b.tenant_hash,
        b.signal,
        b.shard,
    )
    .await
    .expect("sweep");

    assert_eq!(outcome.records_deleted, 0);
    assert_eq!(outcome.data_deleted, 0);
    assert_eq!(outcome.held_by_snapshot, 4);
    assert_eq!(
        present_keys(mem.as_ref(), &input_data_keys).await,
        input_data_keys
    );
    for site in gate.snapshot().sites {
        let expected = if site.site == ravel_cpu_gate::ReadSite::Reachability {
            (2, 0)
        } else {
            (0, 0)
        };
        assert_eq!((site.jobs, site.inline), expected, "{:?}", site.site);
    }
}

// --- (g) logs: the held-input rule over RLOG inputs -------------------------
//
// The superseded sweep, its HEAD gate, the `.dreq` guard and the erasure
// rewrite are signal-generic, and ravel-server's maintain tick runs them for
// every signal. These are the logs twins of the metrics cases above: the same
// steps and figures over L0 `.rlog` inputs on the logs shard, with a request
// matching `service.name = svc1` (every record of log stream 1) in place of the
// `victim` series.

/// The value of the logs victim request: log stream 1's `service.name`.
const LOGS_VICTIM: &str = "svc1";

/// The logs twin of [`seed_two_hours`]. [`OLD_HOUR`] holds writer `0xA1` seq 1
/// (a stream 0 and a stream 1 record) and writer `0xA2` seq 2 (a stream 1
/// record), so both carry the erasure subject; [`RECENT_HOUR`] holds writer
/// `0xB1` seq 1 (a stream 0 record), which keeps the fold watermark far ahead.
/// Each record is timestamped inside its own hour. Returns the old hour's two
/// commit keys, in seed order.
async fn seed_two_logs_hours(store: &dyn ObjectStoreBackend) -> [String; 2] {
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

/// The value the `n`th logs request matches: [`LOGS_VICTIM`] for the first,
/// then `absentN`, which no seeded record carries.
fn logs_value(n: u128) -> String {
    if n == 0 {
        LOGS_VICTIM.to_string()
    } else {
        format!("absent{n}")
    }
}

/// The `n`th logs request, under [`request_id_n`].
fn logs_pending(n: u128) -> PendingErasureRequest {
    pending_request_in(Signal::Logs, request_id_n(n), &logs_value(n))
}

/// Publish one logs rewrite generation into [`OLD_HOUR`] applying the `n`th
/// logs request.
async fn run_logs_rewrite(store: &dyn ObjectStoreBackend, clock: &FixedClock, n: u128) {
    run_rewrite_in(
        store,
        clock,
        &old_bucket_for(Signal::Logs),
        &[logs_pending(n)],
    )
    .await
}

/// The logs twin of [`seed_chain`]: `generations` rewrite generations over
/// [`OLD_HOUR`]'s two raw `.rlog` inputs, the oldest applying the victim
/// request, each later one a request matching no record.
async fn seed_logs_chain(
    mem: &Arc<MemoryStore>,
    clock: &FixedClock,
    created: i64,
    generations: u128,
    reconcile: Option<u32>,
) -> ChainFixture {
    let commit_keys = seed_two_logs_hours(mem.as_ref()).await;
    let input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;
    fold_head_for(mem, Signal::Logs, created, 1, None).await;
    for n in 0..generations {
        run_logs_rewrite(mem.as_ref(), clock, n).await;
    }
    fold_head_for(mem, Signal::Logs, created + 3 * NS_PER_HOUR, 2, reconcile).await;
    let chain = rewrite_chain_for(mem.as_ref(), Signal::Logs).await;
    assert_eq!(
        u128::try_from(chain.len()).unwrap(),
        generations,
        "one rewrite generation per applied request"
    );
    ChainFixture {
        commit_keys,
        input_data_keys,
        chain,
    }
}

/// If any superseded input is still in the store, the request that excludes it
/// must still be there too.
async fn assert_dreq_ordering(
    store: &dyn ObjectStoreBackend,
    dreq_key: &str,
    inputs: &BTreeSet<String>,
    step: &str,
) {
    let remaining = present_keys(store, inputs).await.len();
    if remaining > 0 {
        assert!(
            store.head(dreq_key).await.is_ok(),
            "{step}: {remaining} superseded input(s) still resolvable, so the .dreq must still \
             be excluding them"
        );
    }
}

/// The logs twin of [`head_named_superseded_inputs_are_held_not_deleted`]: a
/// logs rewrite in an hour the fold never reconciles leaves the logs HEAD
/// naming the two pre-rewrite `.rlog` inputs, and past the protection horizon
/// the sweep deletes none of them, with one HEAD GET and one part GET per pass.
///
/// Flip-line proof: at the `reach.object_gate(...)` call in
/// `sweep_superseded_impl`, answer `SnapshotGate::Clear` whenever `signal` is
/// not `Signal::Metrics`. The logs pass then deletes the four inputs, the
/// `Op::Delete` fault rule fires and the `.expect` on the sweep panics, while
/// the metrics twin still passes.
#[tokio::test]
async fn logs_head_named_superseded_inputs_are_held_not_deleted() {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_logs_hours(mem.as_ref()).await;
    let input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;

    fold_head_for(&mem, Signal::Logs, created, 1, None).await;
    run_logs_rewrite(mem.as_ref(), &clock, 0).await;
    fold_head_for(&mem, Signal::Logs, created + 3 * NS_PER_HOUR, 2, None).await;

    let named = head_named_data_keys_for(mem.as_ref(), Signal::Logs, OLD_HOUR).await;
    assert_eq!(
        named, input_data_keys,
        "the stale logs snapshot still names exactly the two pre-rewrite inputs"
    );
    let head_bytes = get_full(mem.as_ref(), &head_key_for(Signal::Logs)).await;
    let head = ravel_catalog::decode_head(head_bytes.as_ref()).expect("HEAD decodes");
    assert_eq!(head.parts.len(), 1, "single-part HEAD on this fixture");

    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Delete, ScriptedFault::Timeout))
        .with_rule(
            Rule::new(Op::Get, ScriptedFault::Timeout)
                .with_key_contains("/catalog/")
                .with_occurrence(Occurrence::Nth(3)),
        );
    let store = FaultStore::new(mem.clone(), plan);

    clock.set(past_horizon(created));
    let outcome = sweep_for(&store, &clock, Signal::Logs)
        .await
        .expect("the gate holds every input, so no delete and no third catalog GET happen");

    assert_eq!(outcome.records_deleted, 0, "no record deleted");
    assert_eq!(outcome.data_deleted, 0, "no data object deleted");
    assert_eq!(
        outcome.held_by_snapshot, 4,
        "two commit records and two data objects held, reported as Named"
    );
    assert_eq!(outcome.held_by_unreadable_head, 0);
    assert_eq!(
        store.fault_count(Op::Delete, FaultKind::Timeout),
        0,
        "the sweep issued exactly zero deletes"
    );
    assert_eq!(
        store.fault_count(Op::Get, FaultKind::Timeout),
        0,
        "exactly two catalog GETs per pass: one HEAD, one covering part"
    );

    assert_eq!(
        present_keys(mem.as_ref(), &input_data_keys).await,
        named,
        "the objects left in the store are exactly the ones HEAD names"
    );
    for key in &commit_keys {
        assert!(
            mem.head(key).await.is_ok(),
            "the commit record resolving a held input survives with it"
        );
    }
}

/// The logs twin of
/// [`reconciled_hour_lets_the_sweep_delete_exactly_the_superseded_inputs`]:
/// once a fold with a 200-hour reconcile window republishes the hour, the logs
/// HEAD names exactly the rewrite's one output part and the sweep deletes
/// exactly the two input records and their two data objects.
///
/// Flip-line proof: make `SnapshotReachability::object_gate` return
/// `SnapshotGate::Blocked(SnapshotBlock::Named)` for `Signal::Logs`: the inputs
/// are held forever and the `records_deleted == 2` assertion fails.
#[tokio::test]
async fn logs_reconciled_hour_lets_the_sweep_delete_exactly_the_superseded_inputs() {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_logs_hours(mem.as_ref()).await;
    let input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;

    fold_head_for(&mem, Signal::Logs, created, 1, None).await;
    run_logs_rewrite(mem.as_ref(), &clock, 0).await;
    fold_head_for(&mem, Signal::Logs, created + 3 * NS_PER_HOUR, 2, Some(200)).await;

    let rw_key = rewrite_record_key_in(mem.as_ref(), &old_bucket_for(Signal::Logs)).await;
    let rw_parts = rewrite_part_keys(mem.as_ref(), &rw_key).await;
    let named = head_named_data_keys_for(mem.as_ref(), Signal::Logs, OLD_HOUR).await;
    assert!(
        named.is_disjoint(&input_data_keys),
        "the reconciled snapshot names none of the pre-rewrite inputs"
    );
    assert_eq!(
        named.len(),
        1,
        "it names exactly the rewrite's single output part"
    );
    assert_eq!(named, rw_parts, "and that part is the rewrite's own");

    clock.set(past_horizon(created));
    let outcome = sweep_for(mem.as_ref(), &clock, Signal::Logs)
        .await
        .expect("sweep");
    assert_eq!(outcome.records_deleted, 2, "both input commit records gone");
    assert_eq!(outcome.data_deleted, 2, "both input data objects gone");
    assert_eq!(outcome.held_by_snapshot, 0);
    assert_eq!(outcome.held_by_unreadable_head, 0);

    assert_eq!(
        present_keys(mem.as_ref(), &input_data_keys).await,
        BTreeSet::new(),
        "exactly the superseded input data objects were deleted"
    );
    for key in &commit_keys {
        assert!(
            mem.head(key).await.is_err(),
            "the superseded input's commit record is gone too"
        );
    }
    for key in &named {
        assert!(
            mem.head(key).await.is_ok(),
            "the live rewrite output part survives"
        );
    }
}

/// The logs twin of
/// [`dreq_outlives_every_superseded_input_its_rewrite_left_resolvable`]: both
/// sweeps in the maintenance tick's order across a clock advance, with the
/// `.dreq`-outlives-its-inputs ordering asserted after every sweep call.
///
/// Flip-line proof: drop the `holds.request_ids.contains(...)` arm of the
/// `held` decision in `sweep_erasure_requests`. The `.dreq` then goes at its
/// horizon while the stale logs snapshot still names the inputs, and the
/// at-the-horizon `dreq.deleted == 0` assertion fails.
#[tokio::test]
async fn logs_dreq_outlives_every_superseded_input_its_rewrite_left_resolvable() {
    logs_dreq_outlives_every_superseded_input_case(Drops::Present).await;
}

/// The production-shape twin of
/// [`logs_dreq_outlives_every_superseded_input_its_rewrite_left_resolvable`]:
/// a completion naming no buckets holds the same way. The same flip fails it at
/// the same assertion.
#[tokio::test]
async fn logs_dreq_outlives_every_superseded_input_its_rewrite_left_resolvable_in_production_shape()
{
    logs_dreq_outlives_every_superseded_input_case(Drops::Absent).await;
}

async fn logs_dreq_outlives_every_superseded_input_case(drops: Drops) {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let commit_keys = seed_two_logs_hours(mem.as_ref()).await;
    let input_data_keys = seeded_input_data_keys(mem.as_ref(), &commit_keys).await;

    fold_head_for(&mem, Signal::Logs, created, 1, None).await;
    run_logs_rewrite(mem.as_ref(), &clock, 0).await;
    fold_head_for(&mem, Signal::Logs, created + 3 * NS_PER_HOUR, 2, None).await;
    let rw_key = rewrite_record_key_in(mem.as_ref(), &old_bucket_for(Signal::Logs)).await;

    let (dreq_key, done_key) = seed_dreq_and_done_in(
        mem.as_ref(),
        Signal::Logs,
        request_id(),
        LOGS_VICTIM,
        created,
        drops.bucket_drops_for(Signal::Logs),
    )
    .await;

    let horizon = created + cfg().protection_horizon_ns;
    for (step, now) in [("pre-horizon", created), ("one ns early", horizon - 1)] {
        clock.set(now);
        let out = sweep_for(mem.as_ref(), &clock, Signal::Logs)
            .await
            .expect("superseded sweep");
        assert_eq!(
            (out.records_deleted, out.data_deleted),
            (0, 0),
            "{step}: nothing collectable yet"
        );
        assert_dreq_ordering(mem.as_ref(), &dreq_key, &input_data_keys, step).await;

        let dreq = sweep_dreq_for(mem.as_ref(), &clock, Signal::Logs)
            .await
            .expect("dreq sweep");
        assert_eq!(dreq.deleted, 0, "{step}: the .dreq horizon has not elapsed");
        assert_dreq_ordering(mem.as_ref(), &dreq_key, &input_data_keys, step).await;
    }

    clock.set(horizon);
    let out = sweep_for(mem.as_ref(), &clock, Signal::Logs)
        .await
        .expect("superseded sweep");
    assert_eq!(out.held_by_snapshot, 4, "at the horizon: all four held");
    assert_eq!((out.records_deleted, out.data_deleted), (0, 0));
    assert_eq!(
        present_keys(mem.as_ref(), &input_data_keys).await.len(),
        2,
        "the inputs the stale snapshot names are still present"
    );
    assert_dreq_ordering(mem.as_ref(), &dreq_key, &input_data_keys, "at the horizon").await;

    let dreq = sweep_dreq_for(mem.as_ref(), &clock, Signal::Logs)
        .await
        .expect("dreq sweep");
    assert_eq!(dreq.deleted, 0, "the .dreq outlives the held inputs");
    assert_eq!(dreq.kept, 1);
    assert_eq!(
        dreq.held_by_superseded_inputs, 1,
        "held for the stated reason, not merely by the horizon"
    );
    assert_dreq_ordering(mem.as_ref(), &dreq_key, &input_data_keys, "at the horizon").await;
    assert!(
        mem.head(&rw_key).await.is_ok(),
        "the rewrite record that supersedes them is untouched"
    );

    fold_head_for(&mem, Signal::Logs, horizon + 3 * NS_PER_HOUR, 3, Some(200)).await;
    let out = sweep_for(mem.as_ref(), &clock, Signal::Logs)
        .await
        .expect("superseded sweep");
    assert_eq!((out.records_deleted, out.data_deleted), (2, 2));
    assert_eq!(
        present_keys(mem.as_ref(), &input_data_keys).await,
        BTreeSet::new(),
        "every superseded input is physically gone"
    );
    assert_dreq_ordering(mem.as_ref(), &dreq_key, &input_data_keys, "after reconcile").await;

    let dreq = sweep_dreq_for(mem.as_ref(), &clock, Signal::Logs)
        .await
        .expect("dreq sweep");
    assert_eq!(dreq.deleted, 1, "the .dreq is removed once, and only now");
    assert_eq!(dreq.held_by_superseded_inputs, 0);
    assert!(mem.head(&dreq_key).await.is_err(), ".dreq physically gone");
    assert!(
        mem.head(&done_key).await.is_ok(),
        ".done is permanent audit evidence, never swept"
    );
}

/// The logs twin of [`three_deep_chain_holds_every_generation_and_every_request`]:
/// R1 applies the victim request, R2 and R3 each apply a request matching no
/// record and supersede the generation before them. Only R1's raw `.rlog`
/// inputs are HEAD-named, and that holds every record and part in the chain and
/// all three `.dreq` objects.
///
/// Flip-line proof: stop the walk in `gather_superseded_chain` after one
/// generation (`break` where `walk_superseded_chain` follows
/// `superseded_record_key`). R1 and its inputs then fall outside the group R3's
/// entry gates, a generation's record and part are deleted, and the
/// `(records_deleted, data_deleted) == (0, 0)` assertion fails with `(1, 1)`.
#[tokio::test]
async fn logs_three_deep_chain_holds_every_generation_and_every_request() {
    logs_three_deep_chain_holds_case(Drops::Present).await;
}

/// The production-shape twin of
/// [`logs_three_deep_chain_holds_every_generation_and_every_request`]: the same
/// holds come out of completions naming no buckets. The same flip fails it.
#[tokio::test]
async fn logs_three_deep_chain_holds_every_generation_and_every_request_in_production_shape() {
    logs_three_deep_chain_holds_case(Drops::Absent).await;
}

async fn logs_three_deep_chain_holds_case(drops: Drops) {
    let mem = Arc::new(MemoryStore::new());
    let created = sealed_now_ns();
    let clock = FixedClock::new(created);
    let fixture = seed_logs_chain(&mem, &clock, created, 3, None).await;
    let r1_parts = rewrite_part_keys(mem.as_ref(), &fixture.chain[0]).await;
    let r2_parts = rewrite_part_keys(mem.as_ref(), &fixture.chain[1]).await;
    assert_eq!(r1_parts.len(), 1);
    assert_eq!(r2_parts.len(), 1);

    assert_eq!(
        head_named_data_keys_for(mem.as_ref(), Signal::Logs, OLD_HOUR).await,
        fixture.input_data_keys,
        "only R1's raw inputs are HEAD-named"
    );

    let mut dreqs = BTreeSet::new();
    for n in 0..3u128 {
        let (dreq, _) = seed_dreq_and_done_in(
            mem.as_ref(),
            Signal::Logs,
            request_id_n(n),
            &logs_value(n),
            created,
            drops.bucket_drops_for(Signal::Logs),
        )
        .await;
        dreqs.insert(dreq);
    }
    assert_eq!(dreqs.len(), 3, "three distinct requests");

    clock.set(past_horizon(created));
    let out = sweep_for(mem.as_ref(), &clock, Signal::Logs)
        .await
        .expect("superseded sweep");
    assert_eq!(
        (out.records_deleted, out.data_deleted),
        (0, 0),
        "no record in the chain is deleted while R1's inputs are present"
    );
    assert_eq!(
        out.held_by_snapshot, 8,
        "one group of eight: two input commit records, two input data objects, R1's and R2's \
         one part each, and R1's and R2's own records"
    );
    assert_eq!(out.held_by_unreadable_head, 0);

    let mut survivors: BTreeSet<String> = fixture.chain.iter().cloned().collect();
    survivors.extend(fixture.commit_keys.iter().cloned());
    survivors.extend(fixture.input_data_keys.iter().cloned());
    survivors.extend(r1_parts.iter().cloned());
    survivors.extend(r2_parts.iter().cloned());
    assert_eq!(
        present_keys(mem.as_ref(), &survivors).await,
        survivors,
        "every generation, its parts, and the raw inputs all survive"
    );

    let dreq = sweep_dreq_for(mem.as_ref(), &clock, Signal::Logs)
        .await
        .expect("dreq sweep");
    assert_eq!(dreq.deleted, 0, "no filter retires");
    assert_eq!(dreq.kept, 3);
    assert_eq!(
        dreq.held_by_superseded_inputs, 3,
        "the victim request because R1's raw inputs are present, the other two because a \
         generation each superseded is still present"
    );
    assert_eq!(
        present_keys(mem.as_ref(), &dreqs).await,
        dreqs,
        "all three .dreq objects physically present"
    );
}
