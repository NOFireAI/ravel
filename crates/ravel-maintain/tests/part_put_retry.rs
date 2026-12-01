//! The bounded part PUT retry (issue #3829), driven through `compact_bucket`
//! over a `FaultStore` on a `MemoryStore`.
//!
//! The fixture is three metrics series in two inputs under part-size knobs
//! small enough that every series is its own part, so a bucket writes parts
//! 0000, 0001 and 0002 in that order and a fault on the third part PUT, or on
//! a key containing `.0002.`, hits the last part after two parts landed.
//! `CountingStore` counts PUTs and HEADs per key, faulted ones included; the
//! `FaultStore` counters prove each fault fired.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use ravel_commit::keys;
use ravel_fleet::claim::COMPACTION_CLAIMS_PREFIX;
use ravel_maintain::claim_guard::ClaimSleeper;
use ravel_maintain::{
    Checkpoint, ClaimParticipant, ClaimedCompaction, Clock, CompactionOutcome, CompactorConfig,
    Coordination, FixedClock, MaintainError, PublishOutcome, RequestLedger, compact_bucket,
    compact_bucket_claimed,
};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, StoreError};
use uuid::Uuid;

type Store = CountingStore<FaultStore<MemoryStore>>;

/// Three metrics series in two inputs (the `compaction_claims.rs` fixture).
async fn seed_three_metric_series(store: &dyn ObjectStoreBackend) {
    seed_input(
        store,
        &InputSpec::new(
            Uuid::from_u128(1),
            1,
            1,
            vec![
                raw_series("alpha", &[], &[(10, 1.0)]),
                raw_series("beta", &[], &[(20, 2.0)]),
            ],
        ),
    )
    .await;
    seed_input(
        store,
        &InputSpec::new(
            Uuid::from_u128(2),
            1,
            2,
            vec![raw_series("gamma", &[], &[(30, 3.0)])],
        ),
    )
    .await;
}

/// Part-size knobs under which every metrics series closes its own part.
fn tiny_parts(config: CompactorConfig) -> CompactorConfig {
    CompactorConfig {
        max_l1_part_bytes: 1,
        l1_part_memory_target_bytes: 1,
        ..config
    }
}

/// The seeded fixture behind `plan`, counted.
async fn faulted(plan: FaultPlan) -> Store {
    let inner = MemoryStore::new();
    seed_three_metric_series(&inner).await;
    CountingStore::new(FaultStore::new(inner, plan))
}

/// A rule faulting the `n`-th L1 part PUT with `fault`.
fn nth_part_put(fault: ScriptedFault, n: u64) -> FaultPlan {
    FaultPlan::empty().with_rule(
        Rule::new(Op::Put, fault)
            .with_key_contains("/l1/")
            .with_occurrence(Occurrence::Nth(n)),
    )
}

/// Every part key the bucket's one compaction record names, in part order.
async fn record_part_keys(store: &dyn ObjectStoreBackend) -> Vec<String> {
    let record = fetch_compaction_record(store, &bucket()).await;
    record
        .parts
        .iter()
        .map(|p| keys::reconstruct_l1_part_key(&record, p).expect("part key"))
        .collect()
}

/// The one key in `keys` whose part index is `index`.
fn part_key(keys: &[String], index: &str) -> String {
    let hits: Vec<&String> = keys
        .iter()
        .filter(|k| k.contains(&format!(".{index}.")))
        .collect();
    assert_eq!(hits.len(), 1, "one part {index} in {keys:?}");
    hits[0].clone()
}

/// No compaction record exists in the bucket.
async fn no_record(store: &dyn ObjectStoreBackend) -> bool {
    let b = bucket();
    let prefix =
        keys::commit_shard_hour_prefix(&b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket)
            .expect("prefix");
    ravel_object_store::list_all(store, &prefix)
        .await
        .expect("list")
        .iter()
        .all(|m| {
            !matches!(
                keys::partition_bucket_entry(&m.key),
                Ok(keys::BucketEntry::CompactionRecord(_))
            )
        })
}

/// (a) One `Transient` on the third part PUT is retried inside the bucket:
/// the run publishes a record naming three parts, parts 0000 and 0001 were PUT
/// exactly once and 0002 exactly twice, and the ledger counts one retry.
///
/// Rules out no retry (the run fails) and a retry that restarts the bucket
/// (0000 and 0001 would be PUT twice). Shown failing with
/// `PART_PUT_RETRY_BACKOFF_MS` emptied to `[]` (no retry): `compact_bucket`
/// returns `Store(Transient)` and the `expect` panics; and with
/// `note_part_put_retry` removed: left 0, right 1 on `part_put_retries`.
#[tokio::test]
async fn a_transient_third_part_put_is_retried_once_and_publishes() {
    let store = faulted(nth_part_put(
        ScriptedFault::Transient("connection reset by peer".into()),
        3,
    ))
    .await;
    let ledger = RequestLedger::new();
    let config = tiny_parts(CompactorConfig {
        request_ledger: Some(ledger.clone()),
        ..CompactorConfig::default()
    });
    let clock = FixedClock::new(sealed_now_ns());

    let outcome = compact_bucket(&store, &clock, &config, &bucket())
        .await
        .expect("a retried part PUT publishes");

    assert_eq!(
        outcome,
        CompactionOutcome::Compacted {
            parts: 3,
            publish: PublishOutcome::Published
        }
    );
    assert_eq!(store.inner.fault_count(Op::Put, FaultKind::Transient), 1);
    let parts = record_part_keys(&store).await;
    assert_eq!(parts.len(), 3, "{parts:?}");
    assert_eq!(store.puts(&part_key(&parts, "0000")), 1);
    assert_eq!(store.puts(&part_key(&parts, "0001")), 1);
    assert_eq!(store.puts(&part_key(&parts, "0002")), 2);
    let report = ledger.report();
    assert_eq!(report.part_put_retries, 1);
    assert_eq!(report.part_put.requests, 4, "three parts plus one retry");
}

/// (b) A `DuplicateDelivery` on the third part PUT lands the object and then
/// reports `Transient`; the retry's `AlreadyExists` is that attempt having
/// landed. The run publishes the same part keys as an unfaulted baseline, and
/// the post-publish verification HEADs the 0002 key exactly once (and no
/// other part key).
///
/// Rules out treating `AlreadyExists` on a retry as a conflict (the run would
/// fail) and mapping it to `Created` (no HEAD). Shown failing with the retry
/// arm of `put_part_once` mapping `AlreadyExists` to `Created`: left 0, right
/// 1 on the 0002 HEAD count.
#[tokio::test]
async fn a_duplicate_delivery_retry_is_an_already_existed_part_and_is_head_verified() {
    let baseline = MemoryStore::new();
    seed_three_metric_series(&baseline).await;
    let clock = FixedClock::new(sealed_now_ns());
    let config = tiny_parts(CompactorConfig::default());
    compact_bucket(&baseline, &clock, &config, &bucket())
        .await
        .expect("baseline");
    let expected = record_part_keys(&baseline).await;

    let store = faulted(nth_part_put(ScriptedFault::DuplicateDelivery, 3)).await;
    let outcome = compact_bucket(&store, &clock, &config, &bucket())
        .await
        .expect("a landed-then-retried part publishes");

    assert_eq!(
        outcome,
        CompactionOutcome::Compacted {
            parts: 3,
            publish: PublishOutcome::Published
        }
    );
    assert_eq!(
        store
            .inner
            .fault_count(Op::Put, FaultKind::DuplicateDelivery),
        1
    );
    let parts = record_part_keys(&store).await;
    assert_eq!(parts, expected, "the baseline's part keys");
    let third = part_key(&parts, "0002");
    assert_eq!(store.puts(&third), 2);
    assert_eq!(store.heads(&third), 1, "one post-publish HEAD of 0002");
    assert_eq!(store.heads(&part_key(&parts, "0000")), 0);
    assert_eq!(store.heads(&part_key(&parts, "0001")), 0);
}

/// (c) A part PUT that fails `Transient` on every attempt fails the bucket
/// with `PartPutFailed` after exactly three attempts, having waited exactly
/// 100 + 400 = 500 ms of (paused) tokio time, and publishes nothing.
///
/// Rules out retrying forever (the fault would fire more than 3 times), a
/// retry with no wait (0 ms elapsed), and a variant that drops the count.
/// Shown failing with the wait removed (`tokio::time::sleep` deleted): left
/// 0ns, right 500ms on the elapsed time.
#[tokio::test(start_paused = true)]
async fn a_persistent_transient_fails_after_three_attempts_and_500_ms() {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Put,
            ScriptedFault::Transient("connection reset by peer".into()),
        )
        .with_key_contains(".0002.")
        .with_occurrence(Occurrence::Always),
    );
    let store = faulted(plan).await;
    let ledger = RequestLedger::new();
    let config = tiny_parts(CompactorConfig {
        request_ledger: Some(ledger.clone()),
        ..CompactorConfig::default()
    });
    let clock = FixedClock::new(sealed_now_ns());

    let started = tokio::time::Instant::now();
    let err = compact_bucket(&store, &clock, &config, &bucket())
        .await
        .expect_err("an exhausted retry fails the bucket");
    let waited = started.elapsed();

    let third: Vec<String> = store.puts_matching(".0002.").into_keys().collect();
    assert_eq!(third.len(), 1, "{third:?}");
    match &err {
        MaintainError::PartPutFailed {
            key,
            attempts,
            source,
        } => {
            assert_eq!(key, &third[0]);
            assert_eq!(*attempts, 3);
            assert!(matches!(source, StoreError::Transient(_)), "{source:?}");
        }
        other => panic!("expected PartPutFailed, got {other:?}"),
    }
    let text = err.to_string();
    assert!(text.contains(&third[0]), "{text}");
    assert!(text.contains("after 3 attempts"), "{text}");
    assert!(text.contains("connection reset by peer"), "{text}");
    assert_eq!(store.inner.fault_count(Op::Put, FaultKind::Transient), 3);
    assert_eq!(store.puts(&third[0]), 3);
    assert_eq!(ledger.report().part_put_retries, 2);
    assert!(no_record(&store).await);
    // hygiene-allow: wall-clock -- `start_paused` tokio time only advances
    // through the retry's own sleeps, so this is exact, not a real-time band.
    assert_eq!(waited, Duration::from_millis(500));
}

/// (d) A non-retryable `Permanent` on the third part PUT is not retried: the
/// error is `MaintainError::Store(Permanent)` as before, the fault fired once
/// and 0002 was PUT once.
///
/// Rules out retrying every error. Shown failing with the
/// `.filter(|_| error.is_retryable())` removed: the one-shot fault is retried
/// past, the run returns `Compacted` and the `expect_err` panics.
#[tokio::test]
async fn a_permanent_part_put_error_is_not_retried() {
    let store = faulted(nth_part_put(
        ScriptedFault::Permanent("access revoked".into()),
        3,
    ))
    .await;
    let clock = FixedClock::new(sealed_now_ns());
    let config = tiny_parts(CompactorConfig::default());

    let err = compact_bucket(&store, &clock, &config, &bucket())
        .await
        .expect_err("a permanent part PUT error fails the bucket");

    assert!(
        matches!(&err, MaintainError::Store(StoreError::Permanent(m)) if m == "access revoked"),
        "{err:?}"
    );
    assert_eq!(
        err.to_string(),
        StoreError::Permanent("access revoked".into()).to_string()
    );
    assert_eq!(store.inner.fault_count(Op::Put, FaultKind::Permanent), 1);
    let third = store.puts_matching(".0002.");
    assert_eq!(
        third.values().copied().collect::<Vec<_>>(),
        vec![1],
        "{third:?}"
    );
    assert!(no_record(&store).await);
}

/// A claim lease long enough that the merge fits in a third of it unless the
/// test moves the claim clock.
const LEASE: Duration = Duration::from_secs(3);

/// A [`ClaimSleeper`] that returns immediately.
struct NoWait;

impl ClaimSleeper for NoWait {
    fn sleep(&self, _duration: Duration) -> futures::future::BoxFuture<'static, ()> {
        Box::pin(std::future::ready(()))
    }
}

/// (e) A claimed run whose claim is lost during the wait before a part PUT's
/// retry ends at the part-boundary checkpoint between the attempts: the run
/// is `Cancelled` at `PartBoundary`, part 0000 was PUT once (no retry
/// attempt), and nothing was published.
///
/// The first part PUT fails `Transient`; the same PUT advances the claim
/// clock a whole lease, so the checkpoint between attempts owes a renewal,
/// and a scripted conditional-write failure on the second claim PUT (the
/// first is the acquisition) rejects it.
///
/// Rules out a retry loop with no checkpoint: without one the retry PUTs
/// 0000 again and the checkpoint after the PUT cancels instead. Shown failing
/// with the `retry.claim` checkpoint removed: left [2], right [1] on the part
/// PUT counts.
#[tokio::test]
async fn a_claim_lost_during_the_retry_wait_cancels_before_the_retry() {
    let plan = nth_part_put(ScriptedFault::Transient("connection reset".into()), 1).with_rule(
        Rule::new(Op::Put, ScriptedFault::FailedConditionalWrite)
            .with_key_contains(COMPACTION_CLAIMS_PREFIX)
            .with_occurrence(Occurrence::Nth(2)),
    );
    let clock = FixedClock::new(sealed_now_ns());
    let advance = clock.clone();
    let advanced = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fired = advanced.clone();
    let store = faulted(plan).await.with_after_put(move |key| {
        if key.contains("/l1/") && !fired.swap(true, std::sync::atomic::Ordering::SeqCst) {
            advance.set(advance.now_ns() + LEASE.as_nanos() as i64);
        }
    });
    let ledger = RequestLedger::new();
    let config = tiny_parts(CompactorConfig {
        coordination: Coordination::On,
        claim_lease_duration: LEASE,
        claim_participant: Some(
            ClaimParticipant::new(
                Uuid::from_u128(1),
                Arc::new(clock.clone()) as Arc<dyn Clock>,
            )
            .with_sleeper(Arc::new(NoWait)),
        ),
        request_ledger: Some(ledger.clone()),
        ..CompactorConfig::default()
    });

    let outcome = compact_bucket_claimed(&store, &clock, &config, &bucket())
        .await
        .expect("a lost claim is an outcome");

    assert!(advanced.load(std::sync::atomic::Ordering::SeqCst));
    match outcome {
        ClaimedCompaction::Cancelled { at, .. } => assert_eq!(at, Checkpoint::PartBoundary),
        other => panic!("expected a cancelled run, got {other:?}"),
    }
    assert_eq!(store.inner.fault_count(Op::Put, FaultKind::Transient), 1);
    assert_eq!(
        store
            .inner
            .fault_count(Op::Put, FaultKind::FailedConditionalWrite),
        1
    );
    let parts = store.puts_matching("/l1/");
    assert_eq!(
        parts.values().copied().collect::<Vec<_>>(),
        vec![1],
        "part 0000 PUT once and no later part: {parts:?}"
    );
    assert!(parts.keys().all(|k| k.contains(".0000.")), "{parts:?}");
    let report = ledger.report();
    assert_eq!(report.part_put_retries, 0);
    assert_eq!(report.publish.requests, 0);
    assert!(no_record(&store).await);
}
