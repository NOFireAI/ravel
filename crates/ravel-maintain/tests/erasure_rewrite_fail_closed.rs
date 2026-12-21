//! The erasure rewrite fails closed on a part its rewrite record names but the
//! store does not hold (issue #5394), as compaction does (ADR-0979 decision 3):
//!
//! 1. A run that loses the rewrite record race converges only when every part
//!    the winning record names is present or re-PUT from this run's own bytes.
//!    A winner part this run did not build that is absent is
//!    [`MaintainError::RewriteConvergedWinnerPartMissing`], and the server's
//!    erasure pass writes no `.done` on that outcome.
//! 2. After this run publishes its record, every part whose PUT answered
//!    `AlreadyExists` is HEAD-verified; an absent one is re-PUT from the bytes
//!    this run holds and HEAD-checked again. Only a failed re-PUT or a part
//!    still absent after it is
//!    [`MaintainError::RewriteAlreadyExistsPartVanished`].
//!
//! Every test drives `erasure_rewrite_bucket`, the entry point the server's
//! maintenance loop runs for pending erasure requests, through a `FaultStore`
//! and asserts what the store saw.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::BTreeSet;

use common::*;
use prost::Message;
use ravel_commit::keys;
use ravel_maintain::error::{MaintainError, Result};
use ravel_maintain::{
    CompactorConfig, ErasureRewriteOutcome, FixedClock, LeaseCheck, MaintainMemo, NoLeases,
    PendingErasureRequest, PublishOutcome, bucket_erasure_completion, erasure_rewrite_bucket,
};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, ScriptedFault, Sequence,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, StoreError, list_all};
use ravel_proto::commit::v1::{
    CompactionPart, ErasurePredicateMatcher, ErasureRequest, RewriteRecord,
};
use ravel_types::Signal;
use uuid::Uuid;

/// Protects every key: the shape of a legal hold over the bucket's shard.
struct HoldEverything;

impl LeaseCheck for HoldEverything {
    fn is_protected(&self, _key: &str) -> bool {
        true
    }
}

fn pending_request(signal: Signal, key: &str, value: &str) -> Vec<PendingErasureRequest> {
    let request_id = Uuid::from_u128(0x5394);
    let request = ErasureRequest {
        format_version: 1,
        tenant_hash: tenant_hash().0.to_vec(),
        signal: ravel_commit::signal::to_proto(signal) as i32,
        request_id: request_id.to_string(),
        created_unix_ns: 0,
        predicate: vec![ErasurePredicateMatcher {
            key: key.to_string(),
            value: value.to_string(),
        }],
        window_start_ns: 0,
        window_end_ns: 0,
        reason: String::new(),
    };
    vec![PendingErasureRequest {
        request_key: keys::erasure_request_key(&tenant_hash(), signal, request_id)
            .expect("dreq key"),
        request,
    }]
}

/// Whether the server's erasure pass (`erasure_rewrite_pass` in
/// services/ravel-server/src/maintain.rs) would write the request's `.done`
/// after this bucket's rewrite returned `rewrite`. The pass defers every
/// completion of the tick on an `Err`, on `Held` and on an abandoned publish;
/// on any other outcome the catalog completion gate decides.
async fn pass_would_complete(
    store: &dyn ObjectStoreBackend,
    clock: &FixedClock,
    config: &CompactorConfig,
    bucket: &ravel_maintain::Bucket,
    pending: &[PendingErasureRequest],
    rewrite: &Result<ErasureRewriteOutcome>,
) -> bool {
    let deferred = matches!(
        rewrite,
        Err(_)
            | Ok(ErasureRewriteOutcome::Held)
            | Ok(ErasureRewriteOutcome::Rewritten {
                publish: PublishOutcome::Abandoned,
                ..
            })
    );
    let completion = bucket_erasure_completion(store, clock, config, &NoLeases, bucket, pending)
        .await
        .expect("completion gate");
    !deferred
        && !completion.unresolved
        && pending
            .iter()
            .all(|p| !completion.blocked.contains(&p.request.request_id))
}

async fn l1_keys(store: &dyn ObjectStoreBackend) -> BTreeSet<String> {
    list_all(store, &format!("t/{}/", tenant_hash().to_hex()))
        .await
        .expect("list tenant")
        .into_iter()
        .map(|m| m.key)
        .filter(|k| k.contains("/l1/"))
        .collect()
}

async fn only_rewrite_record(
    store: &dyn ObjectStoreBackend,
    bucket: &ravel_maintain::Bucket,
) -> (String, RewriteRecord) {
    let listing = ravel_maintain::read::list_bucket(store, bucket)
        .await
        .expect("list bucket");
    assert_eq!(
        listing.rewrite_record_keys.len(),
        1,
        "exactly one rewrite record: {:?}",
        listing.rewrite_record_keys
    );
    let key = listing.rewrite_record_keys[0].clone();
    let bytes = store.get(&key, GetRange::Full).await.expect("get").data;
    (key, RewriteRecord::decode(bytes.as_ref()).expect("decode"))
}

fn record_part_keys(record: &RewriteRecord) -> BTreeSet<String> {
    record
        .parts
        .iter()
        .map(|p| keys::reconstruct_rewrite_part_key(record, p).expect("part key"))
        .collect()
}

/// Two rewrites of one logs bucket race for the same rewrite record key. The
/// winner ran with a one-byte RLOG part memory target, so it closes a part per
/// record, and none of its content-addressed part keys is one the loser built.
/// The loser plans and PUTs its parts, then its record PUT is held; the winner
/// publishes; the winner's parts are deleted (a sweep or tombstone); the
/// loser's record PUT is
/// released and answers `AlreadyExists`.
///
/// The loser must return `RewriteConvergedWinnerPartMissing` naming that part,
/// not `Converged`, and the server's pass must write no `.done` on it.
///
/// Shown failing against: the loser logging and returning `Converged` (the
/// pre-#5394 code), and a fix that refuses to converge but reports an outcome
/// the pass completes on, such as `AlreadyApplied`. The completion assertion
/// fails on both.
///
/// It also pins the gap this fix leaves open: the next unheld pass reports
/// `AlreadyApplied` and would complete the request while the winner's part is
/// still absent. Only an operator hold keeps the request pending.
#[tokio::test]
async fn rewrite_loser_with_missing_winner_part_fails_closed() {
    let store = FaultStore::new(MemoryStore::new(), FaultPlan::empty());
    seed_rlog_input(
        store.inner(),
        Uuid::from_u128(1),
        1,
        1,
        &[log_record(0, 10, "alpha"), log_record(1, 20, "bravo")],
    )
    .await;
    seed_rlog_input(
        store.inner(),
        Uuid::from_u128(2),
        1,
        2,
        &[log_record(0, 15, "charlie"), log_record(1, 25, "delta")],
    )
    .await;
    let bucket = logs_bucket();
    let pending = pending_request(Signal::Logs, "service.name", "svc0");
    let clock = FixedClock::new(sealed_now_ns());
    let loser_config = CompactorConfig::default();
    let winner_config = CompactorConfig {
        rlog_l1_part_memory_target_bytes: Some(1),
        ..CompactorConfig::default()
    };

    let gate = store.hold(Op::Put, Some("/rw.".to_string()), Occurrence::Always);
    let mut loser_memo = MaintainMemo::with_default_interval();
    let loser = erasure_rewrite_bucket(
        &store,
        &clock,
        &loser_config,
        &NoLeases,
        &bucket,
        &pending,
        &mut loser_memo,
    );
    let race = async {
        gate.wait_until_held(1).await;
        let loser_parts = l1_keys(store.inner()).await;
        assert!(!loser_parts.is_empty(), "the loser PUTs its parts first");

        let mut winner_memo = MaintainMemo::with_default_interval();
        let winner = erasure_rewrite_bucket(
            store.inner(),
            &clock,
            &winner_config,
            &NoLeases,
            &bucket,
            &pending,
            &mut winner_memo,
        )
        .await
        .expect("winner rewrite");
        assert!(
            matches!(
                winner,
                ErasureRewriteOutcome::Rewritten {
                    publish: PublishOutcome::Published,
                    ..
                }
            ),
            "the winner publishes, got {winner:?}"
        );
        let (winner_key, winner_record) = only_rewrite_record(store.inner(), &bucket).await;
        let winner_parts = record_part_keys(&winner_record);
        assert!(
            winner_parts.is_disjoint(&loser_parts),
            "the winner's parts are ones the loser did not build: {winner_parts:?} vs \
             {loser_parts:?}"
        );
        for key in &winner_parts {
            store.inner().delete(key).await.expect("delete winner part");
            assert!(matches!(
                store.inner().head(key).await,
                Err(StoreError::NotFound)
            ));
        }

        let held = gate.held_details();
        assert_eq!(held.len(), 1, "only the loser's record PUT is held");
        assert_eq!(
            (held[0].1, held[0].2.as_str()),
            (Op::Put, winner_key.as_str())
        );
        assert!(gate.release(held[0].0));
        (winner_key, winner_parts)
    };
    let (loser_result, (winner_key, winner_parts)) = tokio::join!(loser, race);
    assert_eq!(gate.held_count(), 0);

    // Judged first, so a fix that refuses to converge but returns an outcome
    // the pass completes on fails here rather than on the variant check.
    assert!(
        !pass_would_complete(
            store.inner(),
            &clock,
            &loser_config,
            &bucket,
            &pending,
            &loser_result,
        )
        .await,
        "the pass writes no .done on the loser's outcome, got {loser_result:?}"
    );

    let err = match &loser_result {
        Err(err) => err,
        Ok(outcome) => panic!("the loser must fail closed, got {outcome:?}"),
    };
    let MaintainError::RewriteConvergedWinnerPartMissing {
        bucket: bucket_prefix,
        record_key,
        part_key,
    } = err
    else {
        panic!("expected RewriteConvergedWinnerPartMissing, got {err:?}");
    };
    assert!(winner_parts.contains(part_key), "names the absent part");
    assert_eq!(record_key, &winner_key);
    let expected_prefix =
        keys::commit_shard_hour_prefix(&tenant_hash(), Signal::Logs, SHARD, HOUR).unwrap();
    assert_eq!(bucket_prefix, &expected_prefix);
    let text = err.to_string();
    assert!(text.contains(part_key.as_str()) && text.contains(expected_prefix.as_str()));
    assert!(
        text.contains("ravel-cli hold set"),
        "names the operator step"
    );

    // The error text's claims: the next pass builds nothing for this bucket,
    // and a hold over it keeps the request pending.
    let mut memo = MaintainMemo::with_default_interval();
    let next = erasure_rewrite_bucket(
        store.inner(),
        &clock,
        &loser_config,
        &NoLeases,
        &bucket,
        &pending,
        &mut memo,
    )
    .await;
    assert!(
        matches!(next, Ok(ErasureRewriteOutcome::AlreadyApplied)),
        "{next:?}"
    );
    // The remaining gap: nothing re-PUTs the winner's part, and that unheld
    // pass completes the request with the part still absent.
    assert!(matches!(
        store.inner().head(part_key).await,
        Err(StoreError::NotFound)
    ));
    assert!(
        pass_would_complete(
            store.inner(),
            &clock,
            &loser_config,
            &bucket,
            &pending,
            &next,
        )
        .await,
        "an unheld next pass completes the request while the part is missing"
    );
    let held = erasure_rewrite_bucket(
        store.inner(),
        &clock,
        &loser_config,
        &HoldEverything,
        &bucket,
        &pending,
        &mut memo,
    )
    .await;
    assert!(matches!(held, Ok(ErasureRewriteOutcome::Held)), "{held:?}");
    assert!(
        !pass_would_complete(
            store.inner(),
            &clock,
            &loser_config,
            &bucket,
            &pending,
            &held,
        )
        .await,
        "a held bucket keeps the request pending"
    );
}

/// A metrics bucket whose erasure rewrite keeps one series, run once through a
/// `FaultStore` whose PUTs of part objects (keys under `/l1/`) follow
/// `part_puts`, step by step. The first step is always a
/// `FailedConditionalWrite`: the part PUT answers `AlreadyExists` without
/// writing, so the part is as absent as one a sweep deleted after an abandoned
/// run uploaded it. The second step governs the post-record re-PUT; a third
/// PUT, if any, would consume the third.
struct OnePartRun {
    store: FaultStore<MemoryStore>,
    result: Result<ErasureRewriteOutcome>,
    bucket: ravel_maintain::Bucket,
    pending: Vec<PendingErasureRequest>,
    clock: FixedClock,
    config: CompactorConfig,
}

impl OnePartRun {
    async fn new(reput: Sequence) -> Self {
        let part_puts = reput.with_key_contains("/l1/");
        assert!(matches!(
            part_puts.steps.first(),
            Some(ravel_object_store::fault::SequenceStep::Fault(
                ScriptedFault::FailedConditionalWrite
            ))
        ));
        let store = FaultStore::new(
            MemoryStore::new(),
            FaultPlan::empty().with_sequence(part_puts),
        );
        seed_input(
            store.inner(),
            &InputSpec::new(
                Uuid::from_u128(1),
                1,
                1,
                vec![
                    raw_series("alpha", &[], &[(10, 1.0), (20, 2.0)]),
                    raw_series("beta", &[], &[(15, 9.5)]),
                ],
            ),
        )
        .await;
        let bucket = bucket();
        let pending = pending_request(Signal::Metrics, "__name__", "alpha");
        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let result = erasure_rewrite_bucket(
            &store, &clock, &config, &NoLeases, &bucket, &pending, &mut memo,
        )
        .await;
        OnePartRun {
            store,
            result,
            bucket,
            pending,
            clock,
            config,
        }
    }

    /// The published rewrite record's key, its only part, and that part's key.
    async fn published(&self) -> (String, CompactionPart, String) {
        let (record_key, record) = only_rewrite_record(self.store.inner(), &self.bucket).await;
        assert_eq!(record.parts.len(), 1, "the rewrite builds one part");
        let part = record.parts[0].clone();
        let part_key = keys::reconstruct_rewrite_part_key(&record, &part).expect("part key");
        (record_key, part, part_key)
    }

    async fn pass_would_complete(&self) -> bool {
        pass_would_complete(
            self.store.inner(),
            &self.clock,
            &self.config,
            &self.bucket,
            &self.pending,
            &self.result,
        )
        .await
    }

    /// Asserts the run returned `RewriteAlreadyExistsPartVanished` for the
    /// published record's only part, with the operator text, and returns the
    /// variant's `reput_outcome`.
    async fn assert_vanished(&self) -> String {
        let (record_key_published, _, only_part) = self.published().await;
        assert!(matches!(
            self.store.inner().head(&only_part).await,
            Err(StoreError::NotFound)
        ));
        let err = match &self.result {
            Err(err) => err,
            Ok(outcome) => panic!("the run must fail closed, got {outcome:?}"),
        };
        let MaintainError::RewriteAlreadyExistsPartVanished {
            bucket: bucket_prefix,
            record_key,
            part_key,
            reput_outcome,
        } = err
        else {
            panic!("expected RewriteAlreadyExistsPartVanished, got {err:?}");
        };
        assert_eq!(part_key, &only_part);
        assert_eq!(record_key, &record_key_published);
        let expected_prefix =
            keys::commit_shard_hour_prefix(&tenant_hash(), Signal::Metrics, SHARD, HOUR).unwrap();
        assert_eq!(bucket_prefix, &expected_prefix);
        let text = err.to_string();
        assert!(text.contains(part_key.as_str()) && text.contains(expected_prefix.as_str()));
        assert!(
            text.contains("re-PUT the part from the bytes it still held")
                && text.contains(reput_outcome.as_str()),
            "says the in-run re-PUT failed and how: {text}"
        );
        assert!(
            text.contains("reports AlreadyApplied"),
            "says the next pass reports AlreadyApplied"
        );
        assert!(
            text.contains("ravel-cli hold set"),
            "names the operator step"
        );
        assert!(
            !self.pass_would_complete().await,
            "the pass writes no .done on the fail-closed outcome"
        );
        // The error text's claim: the next pass builds nothing for this bucket.
        let mut memo = MaintainMemo::with_default_interval();
        let next = erasure_rewrite_bucket(
            self.store.inner(),
            &self.clock,
            &self.config,
            &NoLeases,
            &self.bucket,
            &self.pending,
            &mut memo,
        )
        .await;
        assert!(
            matches!(next, Ok(ErasureRewriteOutcome::AlreadyApplied)),
            "{next:?}"
        );
        reput_outcome.clone()
    }
}

/// The rewrite's only part PUT answers `AlreadyExists` without writing, the
/// record PUT succeeds, and the post-record HEAD finds the part gone. The run
/// re-PUTs it from the bytes it holds: exactly one more part PUT, the part is
/// present afterwards with the bytes the record's content hash names, the run
/// reports `Published`, and the pass completes the request.
///
/// Shown failing against: the dbc4155 check that fails closed without a
/// re-PUT (the run returns `RewriteAlreadyExistsPartVanished`), and no
/// post-record check at all (the part stays absent).
#[tokio::test]
async fn rewrite_already_existed_part_gone_after_record_is_reput() {
    let run = OnePartRun::new(
        Sequence::new(Op::Put)
            .then_fault(ScriptedFault::FailedConditionalWrite)
            .then_passthrough()
            .then_passthrough(),
    )
    .await;

    assert!(
        matches!(
            run.result,
            Ok(ErasureRewriteOutcome::Rewritten {
                publish: PublishOutcome::Published,
                ..
            })
        ),
        "the re-PUT repairs the part, got {:?}",
        run.result
    );
    assert_eq!(
        run.store
            .fault_count(Op::Put, FaultKind::FailedConditionalWrite),
        1,
        "the part PUT answered AlreadyExists"
    );
    assert_eq!(
        run.store.sequence_progress(0),
        2,
        "the part PUT and exactly one re-PUT"
    );
    let (_, part, part_key) = run.published().await;
    let stored = run
        .store
        .inner()
        .get(&part_key, GetRange::Full)
        .await
        .expect("the re-PUT part is present")
        .data;
    assert_eq!(
        blake3::hash(stored.as_ref()).as_bytes().as_slice(),
        part.content_hash.as_slice(),
        "the re-PUT wrote the bytes the record names"
    );
    assert!(run.pass_would_complete().await);
}

/// As above, but the re-PUT fails with a non-retryable store error. The run
/// returns `RewriteAlreadyExistsPartVanished` carrying that error.
///
/// Shown failing against: a re-PUT whose error is ignored and that skips the
/// second HEAD (the run reports `Published`).
#[tokio::test]
async fn rewrite_already_existed_part_reput_fails_closed() {
    let run = OnePartRun::new(
        Sequence::new(Op::Put)
            .then_fault(ScriptedFault::FailedConditionalWrite)
            .then_fault(ScriptedFault::Permanent("re-PUT refused".to_string()))
            .then_passthrough(),
    )
    .await;

    assert_eq!(
        run.store
            .fault_count(Op::Put, FaultKind::FailedConditionalWrite),
        1
    );
    assert_eq!(
        run.store.fault_count(Op::Put, FaultKind::Permanent),
        1,
        "the re-PUT failed once and was not retried"
    );
    assert_eq!(run.store.sequence_progress(0), 2);
    let reput_outcome = run.assert_vanished().await;
    assert!(
        reput_outcome.contains("re-PUT refused"),
        "carries the re-PUT error: {reput_outcome}"
    );
}

/// As above, but the re-PUT answers `AlreadyExists` without writing, so
/// `put_part` returns success and the part is still absent. The second HEAD
/// finds it gone and the run returns `RewriteAlreadyExistsPartVanished`.
///
/// Shown failing against: a re-PUT with no second HEAD (the run reports
/// `Published`).
#[tokio::test]
async fn rewrite_already_existed_part_still_absent_after_reput_fails_closed() {
    let run = OnePartRun::new(
        Sequence::new(Op::Put)
            .then_fault(ScriptedFault::FailedConditionalWrite)
            .then_fault(ScriptedFault::FailedConditionalWrite)
            .then_passthrough(),
    )
    .await;

    assert_eq!(
        run.store
            .fault_count(Op::Put, FaultKind::FailedConditionalWrite),
        2,
        "the part PUT and its re-PUT both answered AlreadyExists"
    );
    assert_eq!(run.store.sequence_progress(0), 2);
    let reput_outcome = run.assert_vanished().await;
    assert!(
        reput_outcome.contains("still found the part absent"),
        "{reput_outcome}"
    );
}
