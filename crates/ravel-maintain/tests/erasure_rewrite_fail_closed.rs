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
//! 3. A pass over a bucket whose live rewrite record names at least one
//!    pending request HEADs each part that record names before it filters the
//!    requests by overlap (issue #5403), so a windowed request whose rows were
//!    all dropped is covered too. An absent part is
//!    [`MaintainError::RewriteLiveRecordPartMissing`], so the request stays
//!    pending while the part is missing.
//!
//! Every test drives `erasure_rewrite_bucket`, the entry point the server's
//! maintenance loop runs for pending erasure requests, through a `FaultStore`
//! and asserts what the store saw.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;

use common::*;
use prost::Message;
use ravel_commit::keys;
use ravel_maintain::error::{MaintainError, Result};
use ravel_maintain::{
    CompactorConfig, ErasureRewriteOutcome, FixedClock, LeaseCheck, MaintainMemo, NoLeases,
    PendingErasureRequest, PublishOutcome, bucket_erasure_completion, bucket_may_overlap,
    erasure_rewrite_bucket,
};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, ScriptedFault, Sequence, SequenceStep,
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
    pending_request_with_id(Uuid::from_u128(0x5394), signal, key, value)
}

fn pending_request_with_id(
    request_id: Uuid,
    signal: Signal,
    key: &str,
    value: &str,
) -> Vec<PendingErasureRequest> {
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

/// Asserts `result` is `RewriteLiveRecordPartMissing` for exactly this bucket,
/// record and part, with a text that names all three and the operator step.
fn assert_live_part_missing(
    result: &Result<ErasureRewriteOutcome>,
    expected_bucket: &str,
    expected_record: &str,
    expected_part: &str,
) {
    let err = match result {
        Err(err) => err,
        Ok(outcome) => panic!("the pass must fail closed, got {outcome:?}"),
    };
    let MaintainError::RewriteLiveRecordPartMissing {
        bucket,
        record_key,
        part_key,
    } = err
    else {
        panic!("expected RewriteLiveRecordPartMissing, got {err:?}");
    };
    assert_eq!(
        (bucket.as_str(), record_key.as_str(), part_key.as_str()),
        (expected_bucket, expected_record, expected_part)
    );
    let text = err.to_string();
    for named in [
        expected_bucket,
        expected_record,
        expected_part,
        "naming at least one pending erasure request, whether or not that request still overlaps",
        "ravel-cli hold set",
        "keeps the erasure request pending and those inputs in storage",
    ] {
        assert!(text.contains(named), "the text names {named:?}: {text}");
    }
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
/// The next unheld pass finds the winner's record live and naming the request,
/// and must return `RewriteLiveRecordPartMissing` (issue #5403) rather than
/// `AlreadyApplied`, so the request does not complete while the part is
/// absent.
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
        (winner_key, winner_record, winner_parts)
    };
    let (loser_result, (winner_key, winner_record, winner_parts)) = tokio::join!(loser, race);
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

    // The error text's claims: the next pass fails on the absent part and
    // builds nothing, and a hold over the bucket keeps the request pending.
    let parts_before = l1_keys(store.inner()).await;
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
        !pass_would_complete(
            store.inner(),
            &clock,
            &loser_config,
            &bucket,
            &pending,
            &next,
        )
        .await,
        "an unheld next pass writes no .done while the part is missing, got {next:?}"
    );
    let first_part = keys::reconstruct_rewrite_part_key(&winner_record, &winner_record.parts[0])
        .expect("part key");
    assert_live_part_missing(&next, &expected_prefix, &winner_key, &first_part);
    assert_eq!(l1_keys(store.inner()).await, parts_before, "builds nothing");
    assert_eq!(
        only_rewrite_record(store.inner(), &bucket).await.0,
        winner_key,
        "publishes nothing"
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
            text.contains("fails with RewriteLiveRecordPartMissing"),
            "says how a later pass fails: {text}"
        );
        assert!(
            text.contains("ravel-cli hold set"),
            "names the operator step"
        );
        assert!(
            !self.pass_would_complete().await,
            "the pass writes no .done on the fail-closed outcome"
        );
        // The error text's claim: a later pass fails on the absent part.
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
        assert_live_part_missing(&next, &expected_prefix, record_key, &only_part);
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

/// A logs bucket whose erasure rewrite has published a record naming at least
/// two parts, all stored: the state the next pass finds while the request is
/// still pending.
struct AppliedBucket {
    store: Arc<MemoryStore>,
    bucket: ravel_maintain::Bucket,
    bucket_prefix: String,
    pending: Vec<PendingErasureRequest>,
    clock: FixedClock,
    config: CompactorConfig,
    record_key: String,
    /// The record's part keys, in record order.
    parts: Vec<String>,
}

impl AppliedBucket {
    /// Rewritten for a windowless request, which overlaps every bucket.
    async fn new() -> Self {
        Self::rewritten_for(pending_request(Signal::Logs, "service.name", "svc0")).await
    }

    /// Rewritten for a request whose window holds only the record the rewrite
    /// dropped (event time 10). The kept parts span event times 20 to 30, so
    /// the request no longer overlaps the live record's parts.
    async fn windowed() -> Self {
        let mut pending = pending_request(Signal::Logs, "service.name", "svc0");
        pending[0].request.window_start_ns = 5;
        pending[0].request.window_end_ns = 15;
        let applied = Self::rewritten_for(pending).await;
        let (_, record) = only_rewrite_record(&applied.store, &applied.bucket).await;
        assert_eq!(record.drops.len(), 1);
        assert_eq!(
            (
                record.drops[0].request_id.as_str(),
                record.drops[0].dropped_count
            ),
            (applied.pending[0].request.request_id.as_str(), 1),
            "the rewrite dropped the request's only in-window record"
        );
        assert!(
            record.parts.iter().all(|p| !bucket_may_overlap(
                p.min_event_ts_ns,
                p.max_event_ts_ns,
                &applied.pending[0].request
            )),
            "every kept part lies outside the window: {:?}",
            record.parts
        );
        applied
    }

    async fn rewritten_for(pending: Vec<PendingErasureRequest>) -> Self {
        let store = Arc::new(MemoryStore::with_page_size(2));
        seed_rlog_input(
            &store,
            Uuid::from_u128(1),
            1,
            1,
            &[log_record(0, 10, "alpha"), log_record(1, 20, "bravo")],
        )
        .await;
        seed_rlog_input(
            &store,
            Uuid::from_u128(2),
            1,
            2,
            &[log_record(1, 25, "delta"), log_record(2, 30, "echo")],
        )
        .await;
        let bucket = logs_bucket();
        let clock = FixedClock::new(sealed_now_ns());
        // A one-byte target closes a part per record.
        let config = CompactorConfig {
            rlog_l1_part_memory_target_bytes: Some(1),
            ..CompactorConfig::default()
        };
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket,
            &pending,
            &mut MaintainMemo::with_default_interval(),
        )
        .await
        .expect("rewrite");
        assert!(
            matches!(
                outcome,
                ErasureRewriteOutcome::Rewritten {
                    publish: PublishOutcome::Published,
                    ..
                }
            ),
            "{outcome:?}"
        );
        let (record_key, record) = only_rewrite_record(&store, &bucket).await;
        let parts: Vec<String> = record
            .parts
            .iter()
            .map(|p| keys::reconstruct_rewrite_part_key(&record, p).expect("part key"))
            .collect();
        assert_eq!(parts.len(), 3, "one part per surviving record");
        assert_eq!(
            parts.iter().collect::<BTreeSet<_>>().len(),
            parts.len(),
            "distinct part keys"
        );
        AppliedBucket {
            store,
            bucket,
            bucket_prefix: keys::commit_shard_hour_prefix(
                &tenant_hash(),
                Signal::Logs,
                SHARD,
                HOUR,
            )
            .unwrap(),
            pending,
            clock,
            config,
            record_key,
            parts,
        }
    }

    /// A plan that counts HEADs: sequence `i` consumes the first
    /// [`COUNTED_HEADS`] HEADs of part `i`, and the last sequence those of any
    /// other key. `first_head` is what part `i`'s first HEAD answers.
    fn head_plan(&self, first_head: impl Fn(usize) -> SequenceStep) -> FaultPlan {
        let mut plan = FaultPlan::empty();
        for (i, key) in self.parts.iter().enumerate() {
            let mut steps = vec![first_head(i)];
            steps.resize(COUNTED_HEADS, SequenceStep::Passthrough);
            plan = plan.with_sequence(
                Sequence::new(Op::Head)
                    .with_key_contains(key.clone())
                    .with_steps(steps),
            );
        }
        plan.with_sequence(
            Sequence::new(Op::Head).with_steps(vec![SequenceStep::Passthrough; COUNTED_HEADS]),
        )
    }

    /// HEADs of each part in record order, then of every other key.
    fn heads(&self, store: &FaultStore<Arc<MemoryStore>>) -> Vec<u64> {
        (0..=self.parts.len())
            .map(|i| store.sequence_progress(i))
            .collect()
    }

    async fn pass(&self, store: &dyn ObjectStoreBackend) -> Result<ErasureRewriteOutcome> {
        erasure_rewrite_bucket(
            store,
            &self.clock,
            &self.config,
            &NoLeases,
            &self.bucket,
            &self.pending,
            &mut MaintainMemo::with_default_interval(),
        )
        .await
    }

    async fn would_complete(
        &self,
        store: &dyn ObjectStoreBackend,
        rewrite: &Result<ErasureRewriteOutcome>,
    ) -> bool {
        pass_would_complete(
            store,
            &self.clock,
            &self.config,
            &self.bucket,
            &self.pending,
            rewrite,
        )
        .await
    }
}

/// More steps than any correct pass consumes, so a repeated HEAD shows up in
/// the count.
const COUNTED_HEADS: usize = 4;

/// Every part of the live rewrite record is present: the pass reports
/// `AlreadyApplied`, the request completes, and the check costs exactly one
/// HEAD per part and no other HEAD.
///
/// Shown failing against: no check (every count is 0), a check that HEADs
/// only the first part (the other counts are 0), and a check in
/// `bucket_erasure_completion`, alone or as well (the counts move there).
#[tokio::test]
async fn applied_bucket_with_every_part_present_completes_with_one_head_per_part() {
    let applied = AppliedBucket::new().await;
    let store = FaultStore::new(
        applied.store.clone(),
        applied.head_plan(|_| SequenceStep::Passthrough),
    );
    let next = applied.pass(&store).await;
    assert!(
        matches!(next, Ok(ErasureRewriteOutcome::AlreadyApplied)),
        "{next:?}"
    );
    assert_eq!(applied.heads(&store), vec![1, 1, 1, 0]);
    assert!(applied.would_complete(&store, &next).await);
    assert_eq!(
        applied.heads(&store),
        vec![1, 1, 1, 0],
        "the completion gate adds no HEAD"
    );
}

/// One part of the live rewrite record is absent, each position in turn: the
/// pass returns `RewriteLiveRecordPartMissing` naming that part, HEADs each
/// part up to it once and none after, and the request does not complete.
///
/// Shown failing against: no check (`AlreadyApplied`) and a check that HEADs
/// only the first part (`AlreadyApplied` with the second part missing).
#[tokio::test]
async fn applied_bucket_with_one_part_missing_fails_closed() {
    for missing in 0..3 {
        let applied = AppliedBucket::new().await;
        let missing_key = &applied.parts[missing];
        applied.store.delete(missing_key).await.expect("delete");
        let store = FaultStore::new(
            applied.store.clone(),
            applied.head_plan(|_| SequenceStep::Passthrough),
        );
        let next = applied.pass(&store).await;
        assert!(
            !applied.would_complete(store.inner(), &next).await,
            "part {missing} missing: no .done, got {next:?}"
        );
        assert_live_part_missing(
            &next,
            &applied.bucket_prefix,
            &applied.record_key,
            missing_key,
        );
        let mut expected: Vec<u64> = (0..3).map(|i| u64::from(i <= missing)).collect();
        expected.push(0);
        assert_eq!(applied.heads(&store), expected, "part {missing} missing");
    }
}

/// A HEAD of the second part fails with an error that is not `NotFound`: the
/// pass returns that store error, not a missing part, and the request does not
/// complete. The part is stored, so the next pass reports `AlreadyApplied`.
///
/// Shown failing against: a check that treats any HEAD error as a missing part
/// (`RewriteLiveRecordPartMissing` for a part that is stored) and one that
/// ignores any error but `NotFound` (`AlreadyApplied`).
#[tokio::test]
async fn applied_bucket_part_head_error_propagates_as_a_store_error() {
    let applied = AppliedBucket::new().await;
    let store = FaultStore::new(
        applied.store.clone(),
        applied.head_plan(|i| {
            if i == 1 {
                SequenceStep::Fault(ScriptedFault::Permanent("HEAD refused".to_string()))
            } else {
                SequenceStep::Passthrough
            }
        }),
    );
    let next = applied.pass(&store).await;
    let Err(MaintainError::Store(StoreError::Permanent(detail))) = &next else {
        panic!("expected the store error, got {next:?}");
    };
    assert!(detail.contains("HEAD refused"), "{detail}");
    assert_eq!(store.fault_count(Op::Head, FaultKind::Permanent), 1);
    assert_eq!(applied.heads(&store), vec![1, 1, 0, 0]);
    assert!(!applied.would_complete(store.inner(), &next).await);

    let retry = applied.pass(&store).await;
    assert!(
        matches!(retry, Ok(ErasureRewriteOutcome::AlreadyApplied)),
        "{retry:?}"
    );
    assert!(applied.would_complete(store.inner(), &retry).await);
}

/// A windowed request whose in-window rows the live rewrite record already
/// dropped, with every kept part outside the window and present: the request
/// overlaps nothing left in the bucket, so the pass reports
/// `NoApplicableRequests` and the request completes. The part check costs one
/// HEAD per part.
///
/// Shown failing against: a check left after the overlap filter (every count
/// is 0).
#[tokio::test]
async fn windowed_request_with_every_kept_part_present_completes() {
    let applied = AppliedBucket::windowed().await;
    let store = FaultStore::new(
        applied.store.clone(),
        applied.head_plan(|_| SequenceStep::Passthrough),
    );
    let next = applied.pass(&store).await;
    assert!(
        matches!(next, Ok(ErasureRewriteOutcome::NoApplicableRequests)),
        "{next:?}"
    );
    assert!(applied.would_complete(&store, &next).await);
    assert_eq!(applied.heads(&store), vec![1, 1, 1, 0]);
}

/// As above, with one kept part absent, each position in turn: the pass
/// returns `RewriteLiveRecordPartMissing` naming that part and the request does
/// not complete. A held bucket still reports `Held` and pays no HEAD.
///
/// Shown failing against: a check left after the overlap filter
/// (`NoApplicableRequests`, and the request completes).
#[tokio::test]
async fn windowed_request_with_a_kept_part_missing_fails_closed() {
    for missing in 0..3 {
        let applied = AppliedBucket::windowed().await;
        let missing_key = &applied.parts[missing];
        applied.store.delete(missing_key).await.expect("delete");
        let store = FaultStore::new(
            applied.store.clone(),
            applied.head_plan(|_| SequenceStep::Passthrough),
        );
        let held = erasure_rewrite_bucket(
            &store,
            &applied.clock,
            &applied.config,
            &HoldEverything,
            &applied.bucket,
            &applied.pending,
            &mut MaintainMemo::with_default_interval(),
        )
        .await;
        assert!(matches!(held, Ok(ErasureRewriteOutcome::Held)), "{held:?}");
        assert_eq!(applied.heads(&store), vec![0, 0, 0, 0], "held");

        let next = applied.pass(&store).await;
        assert!(
            !applied.would_complete(store.inner(), &next).await,
            "part {missing} missing: no .done, got {next:?}"
        );
        assert_live_part_missing(
            &next,
            &applied.bucket_prefix,
            &applied.record_key,
            missing_key,
        );
        let mut expected: Vec<u64> = (0..3).map(|i| u64::from(i <= missing)).collect();
        expected.push(0);
        assert_eq!(applied.heads(&store), expected, "part {missing} missing");
    }
}

/// One pending request the live rewrite record names is enough to run the
/// check. A second pending request the record does not name, whether it
/// overlaps the kept parts or not, does not turn it off.
///
/// Shown failing against: a check that runs only when the record names every
/// pending request, and one that runs only when it names an overlapping one.
#[tokio::test]
async fn a_second_unnamed_request_does_not_skip_the_part_check() {
    for (window_start_ns, window_end_ns) in [(100, 200), (0, 0)] {
        let mut applied = AppliedBucket::windowed().await;
        let mut second = pending_request_with_id(
            Uuid::from_u128(0x5403),
            Signal::Logs,
            "service.name",
            "svc1",
        );
        second[0].request.window_start_ns = window_start_ns;
        second[0].request.window_end_ns = window_end_ns;
        applied.pending.splice(0..0, second);
        let missing_key = &applied.parts[1];
        applied.store.delete(missing_key).await.expect("delete");
        let next = applied.pass(&applied.store).await;
        assert_live_part_missing(
            &next,
            &applied.bucket_prefix,
            &applied.record_key,
            missing_key,
        );
    }
}

/// The live rewrite record names no pending request: the pass HEADs none of
/// the record's parts, whether the pending request overlaps the kept parts
/// (the pass rewrites them) or not (`NoApplicableRequests`).
///
/// Shown failing against: a check that runs for every live rewrite record
/// (each part is HEADed once).
#[tokio::test]
async fn a_live_rewrite_naming_no_pending_request_costs_no_part_head() {
    for overlaps in [false, true] {
        let mut applied = AppliedBucket::windowed().await;
        applied.pending = pending_request_with_id(
            Uuid::from_u128(0x5403),
            Signal::Logs,
            "service.name",
            "svc1",
        );
        if !overlaps {
            applied.pending[0].request.window_start_ns = 100;
            applied.pending[0].request.window_end_ns = 200;
        }
        let store = FaultStore::new(
            applied.store.clone(),
            applied.head_plan(|_| SequenceStep::Passthrough),
        );
        let next = applied.pass(&store).await;
        if overlaps {
            assert!(
                matches!(
                    next,
                    Ok(ErasureRewriteOutcome::Rewritten {
                        publish: PublishOutcome::Published,
                        ..
                    })
                ),
                "{next:?}"
            );
        } else {
            assert!(
                matches!(next, Ok(ErasureRewriteOutcome::NoApplicableRequests)),
                "{next:?}"
            );
        }
        assert_eq!(applied.heads(&store)[..3], [0, 0, 0], "overlaps {overlaps}");
    }
}
