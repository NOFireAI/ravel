//! Issue #1130: a multi-shard Strict write where some shards commit durably
//! and at least one shard fails in the same `write()` call must report a
//! partial commit that carries every durable sibling token, on the metrics
//! and span routers, exactly as the log router already does. All-shards-fail
//! stays the plain (non-partial) error, and an ack round that times out
//! carries no tokens at all.
//!
//! When several shards of one metrics write fail, the first retryable shard
//! error in shard order answers, and the first shard error only when none is
//! retryable (ADR-0716 decision 5, issue #5715).
//!
//! docs/consistency-model.md "Partial multi-shard commits" is normative for
//! all three signals.
#![allow(clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{SplitBrainOnFirstCommit, TestClock, make_point, span_on_shard, tenant};
use ravel_commit::{keys, record};
use ravel_ingest::{
    IngestConfig, IngestPoint, IngestRouter, IngestValue, PendingAckBudget, SpanIngestRouter,
    WriteError, WriteMode, WriteReceipt,
};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, list_all};
use ravel_otlp::NormalizedPoint;
use ravel_segment::{HistogramCounts, HistogramSample, HistogramValue, ResetHint};
use ravel_types::{Signal, TenantHash, TenantId, shard_for};

const BASE_NS: i64 = 1_700_000_000_000_000_000;

/// Flushes on the first point/span (`target_bytes: 1`) and never on age, so a
/// strict write drives one complete flush inline and returns its outcome.
fn flush_on_first(shard_count: u32) -> IngestConfig {
    IngestConfig {
        shard_count,
        target_bytes: 1,
        max_flush_delay: Duration::from_secs(3600),
        flush_tick: Duration::from_millis(20),
        put_retry_base_delay: Duration::from_millis(1),
        put_retry_max_delay: Duration::from_millis(5),
        ..IngestConfig::default()
    }
}

/// First `host` label value whose point routes to `want_shard`.
fn point_on_shard(
    tenant: &ravel_types::TenantId,
    want_shard: u32,
    shard_count: u32,
    ts_ns: i64,
) -> NormalizedPoint {
    metric_point_on_shard(tenant, "cpu_usage", want_shard, shard_count, ts_ns)
}

/// [`point_on_shard`] for a series of `metric`.
fn metric_point_on_shard(
    tenant: &ravel_types::TenantId,
    metric: &str,
    want_shard: u32,
    shard_count: u32,
    ts_ns: i64,
) -> NormalizedPoint {
    for i in 0..100_000u32 {
        let point = make_point(tenant, metric, &[("host", &i.to_string())], ts_ns, 1.0);
        if shard_for(&point.series_id, shard_count) == want_shard {
            return point;
        }
    }
    panic!("no series found for shard {want_shard} of {shard_count}");
}

/// Asserts the store holds exactly one commit record for `token`, proving the
/// recovered token names a shard that actually committed.
async fn assert_commit_record_present(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
    signal: Signal,
    token: &ravel_types::CommitToken,
) {
    let commit_key = keys::commit_key_for_token(tenant_hash, signal, token).expect("commit key");
    let outcome = store
        .get(&commit_key, ravel_object_store::GetRange::Full)
        .await;
    assert!(
        outcome.is_ok(),
        "durable token's commit record must exist at {commit_key}"
    );
}

/// A `FaultPlan` that fails every data-object PUT for one shard permanently.
/// A non-retryable store error abandons that flush on the first attempt with
/// no backoff, so the outcome is deterministic and needs no clock advance.
fn fail_shard_data_puts(shard: u32) -> FaultPlan {
    let key = format!("/l0/{shard:04}/");
    FaultPlan::empty().with_rule(
        Rule::new(
            Op::Put,
            ScriptedFault::Permanent("simulated permanent data-object PUT failure".into()),
        )
        .with_key_contains(key)
        .with_occurrence(Occurrence::Always),
    )
}

/// 5a: a metrics Strict write over three shards where shard 1's flush is
/// abandoned while shards 0 and 2 commit durably. The failure surfaces as
/// `PartialWrite` carrying exactly the two surviving tokens in shard order.
///
/// Non-vacuity: the failing shard (shard 1) sorts before shard 2 in the
/// router's ascending-shard ack loop, so the pre-fix `tokens.push(inner?)`
/// returned at shard 1 and dropped both siblings' tokens. Against that unfixed
/// loop this test fails at the `PartialWrite` match below, because the error
/// is the bare abandonment and carries no recovered tokens at all. The
/// injected fault is asserted via the `FaultStore` counter so the abandonment
/// is proven to have fired.
#[tokio::test]
async fn metrics_partial_commit_reports_surviving_tokens_in_shard_order() {
    let shard_count = 3;
    let store = Arc::new(FaultStore::new(MemoryStore::new(), fail_shard_data_puts(1)));
    let clock = TestClock::new(BASE_NS);
    let router = IngestRouter::new(
        flush_on_first(shard_count),
        store.clone() as Arc<dyn ObjectStoreBackend>,
        Signal::Metrics,
        clock.clone(),
        Arc::new(PendingAckBudget::new(0)),
    );

    let tenant = tenant("acme");
    let points = vec![
        point_on_shard(&tenant, 0, shard_count, 1_000),
        point_on_shard(&tenant, 1, shard_count, 2_000),
        point_on_shard(&tenant, 2, shard_count, 3_000),
    ];

    let err = router
        .write(
            tenant.clone(),
            points,
            WriteMode::Strict,
            Duration::from_secs(5),
        )
        .await
        .expect_err("shard 1's flush was abandoned, so the write is a failure");

    let (inner, durable) = match &err {
        WriteError::PartialWrite { inner, durable } => (inner, durable),
        other => panic!("expected PartialWrite, got {other:?}"),
    };
    assert!(
        err.is_retryable(),
        "an abandoned-flush partial write delegates retryability to its (retryable) inner, got {inner}"
    );
    assert_eq!(
        durable.len(),
        2,
        "exactly the two surviving shards' tokens are recovered, got {durable:?}"
    );
    assert_eq!(durable[0].shard, 0, "tokens are in ascending shard order");
    assert_eq!(durable[1].shard, 2, "tokens are in ascending shard order");
    for token in durable {
        assert_commit_record_present(store.as_ref(), &tenant.hash(), Signal::Metrics, token).await;
    }

    assert_eq!(
        router.metrics().snapshot().partial_writes,
        1,
        "the partial write is counted exactly once"
    );
    assert_eq!(
        store.fault_count(Op::Put, FaultKind::Permanent),
        1,
        "the permanent data-object PUT fault fired exactly once (shard 1, no retry)"
    );

    router.shutdown().await;
}

/// 5b: the span-router counterpart of 5a. Same three-shard shape, shard 1
/// abandoned, shards 0 and 2 durable, `SpanWriteError::PartialWrite` carrying
/// the two tokens in shard order. Non-vacuity is identical to 5a.
#[tokio::test]
async fn spans_partial_commit_reports_surviving_tokens_in_shard_order() {
    let shard_count = 3;
    let store = Arc::new(FaultStore::new(MemoryStore::new(), fail_shard_data_puts(1)));
    let clock = TestClock::new(BASE_NS);
    let router = SpanIngestRouter::new(
        flush_on_first(shard_count),
        store.clone() as Arc<dyn ObjectStoreBackend>,
        clock.clone(),
        Arc::new(PendingAckBudget::new(0)),
    );

    let tenant = tenant("acme");
    let spans = vec![
        span_on_shard(0, shard_count, 1_000),
        span_on_shard(1, shard_count, 2_000),
        span_on_shard(2, shard_count, 3_000),
    ];

    let err = router
        .write(
            tenant.clone(),
            spans,
            WriteMode::Strict,
            Duration::from_secs(5),
        )
        .await
        .expect_err("shard 1's flush was abandoned, so the write is a failure");

    let durable = match &err {
        ravel_ingest::SpanWriteError::PartialWrite { durable, .. } => durable,
        other => panic!("expected PartialWrite, got {other:?}"),
    };
    assert!(
        err.is_retryable(),
        "an abandoned-flush partial write delegates retryability to its (retryable) inner, got {err}"
    );
    assert_eq!(
        durable.len(),
        2,
        "exactly the two surviving shards' tokens are recovered, got {durable:?}"
    );
    assert_eq!(durable[0].shard, 0, "tokens are in ascending shard order");
    assert_eq!(durable[1].shard, 2, "tokens are in ascending shard order");
    for token in durable {
        assert_commit_record_present(store.as_ref(), &tenant.hash(), Signal::Spans, token).await;
    }

    assert_eq!(
        router.metrics().snapshot().partial_writes,
        1,
        "the partial write is counted exactly once"
    );
    assert_eq!(
        store.fault_count(Op::Put, FaultKind::Permanent),
        1,
        "the permanent data-object PUT fault fired exactly once (shard 1, no retry)"
    );

    router.shutdown().await;
}

/// 5c (metrics): when every involved shard fails, no shard committed durably,
/// so the error is the plain abandonment, never `PartialWrite`. Two shards,
/// both abandoned via a fault on every data-object PUT.
///
/// Non-vacuity: the fix only wraps a failure in `PartialWrite` when the durable
/// set is non-empty; a regression that wrapped unconditionally would produce
/// `PartialWrite` here and fail the `matches!` assertion.
#[tokio::test]
async fn metrics_all_shards_fail_is_plain_error_not_partial() {
    let shard_count = 2;
    // Fail every data-object PUT (`/l0/`) for every shard.
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Put,
            ScriptedFault::Permanent("simulated permanent data-object PUT failure".into()),
        )
        .with_key_contains("/l0/")
        .with_occurrence(Occurrence::Always),
    );
    let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let clock = TestClock::new(BASE_NS);
    let router = IngestRouter::new(
        flush_on_first(shard_count),
        store.clone() as Arc<dyn ObjectStoreBackend>,
        Signal::Metrics,
        clock.clone(),
        Arc::new(PendingAckBudget::new(0)),
    );

    let tenant = tenant("acme");
    let points = vec![
        point_on_shard(&tenant, 0, shard_count, 1_000),
        point_on_shard(&tenant, 1, shard_count, 2_000),
    ];

    let err = router
        .write(
            tenant.clone(),
            points,
            WriteMode::Strict,
            Duration::from_secs(5),
        )
        .await
        .expect_err("every shard's flush was abandoned");
    assert!(
        !matches!(err, WriteError::PartialWrite { .. }),
        "no shard committed, so the error is the plain abandonment, got {err:?}"
    );
    assert_eq!(
        err.durable_tokens().len(),
        0,
        "an all-failed write recovers no tokens"
    );
    assert_eq!(
        router.metrics().snapshot().partial_writes,
        0,
        "an all-failed write is not counted as a partial commit"
    );
    assert_eq!(
        store.fault_count(Op::Put, FaultKind::Permanent),
        2,
        "both shards' data PUTs were rejected once each"
    );

    router.shutdown().await;
}

/// 5c (spans): the span-router counterpart of the all-shards-fail case.
#[tokio::test]
async fn spans_all_shards_fail_is_plain_error_not_partial() {
    let shard_count = 2;
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Put,
            ScriptedFault::Permanent("simulated permanent data-object PUT failure".into()),
        )
        .with_key_contains("/l0/")
        .with_occurrence(Occurrence::Always),
    );
    let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let clock = TestClock::new(BASE_NS);
    let router = SpanIngestRouter::new(
        flush_on_first(shard_count),
        store.clone() as Arc<dyn ObjectStoreBackend>,
        clock.clone(),
        Arc::new(PendingAckBudget::new(0)),
    );

    let tenant = tenant("acme");
    let spans = vec![
        span_on_shard(0, shard_count, 1_000),
        span_on_shard(1, shard_count, 2_000),
    ];

    let err = router
        .write(
            tenant.clone(),
            spans,
            WriteMode::Strict,
            Duration::from_secs(5),
        )
        .await
        .expect_err("every shard's flush was abandoned");
    assert!(
        !matches!(err, ravel_ingest::SpanWriteError::PartialWrite { .. }),
        "no shard committed, so the error is the plain abandonment, got {err:?}"
    );
    assert_eq!(
        err.durable_tokens().len(),
        0,
        "an all-failed write recovers no tokens"
    );
    assert_eq!(
        router.metrics().snapshot().partial_writes,
        0,
        "an all-failed write is not counted as a partial commit"
    );
    assert_eq!(
        store.fault_count(Op::Put, FaultKind::Permanent),
        2,
        "both shards' data PUTs were rejected once each"
    );

    router.shutdown().await;
}

/// 5e: an ack round whose only shard's flush is held open past the ack
/// deadline returns `AckTimeout` with no recovered tokens (a sibling that
/// commits inside the elapsed window is unknowable to the caller). After the
/// hold is released the flush completes: the shard's commit record is present
/// in the store at its exact key, exactly the crash-matrix row that says a
/// commit can land after the client already received the retryable timeout.
///
/// Non-vacuity: before the fix, `AckTimeout` was returned identically, so this
/// pins the invariant the fix must not regress (no tokens on timeout) and the
/// documented after-timeout durability, rather than the token-recovery change.
#[tokio::test]
async fn ack_timeout_recovers_no_tokens_but_commit_lands_after_release() {
    let shard_count = 1;
    let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    // Hold shard 0's data-object PUT so its flush blocks before the commit
    // record is written; the ack never resolves within the deadline.
    let gate = store.hold(Op::Put, Some("/l0/0000/".to_string()), Occurrence::Always);
    let clock = TestClock::new(BASE_NS);
    let router = IngestRouter::new(
        flush_on_first(shard_count),
        store.clone() as Arc<dyn ObjectStoreBackend>,
        Signal::Metrics,
        clock.clone(),
        Arc::new(PendingAckBudget::new(0)),
    );

    let tenant = tenant("acme");
    let point = point_on_shard(&tenant, 0, shard_count, 1_000);

    // A short ack deadline: the held flush cannot resolve, so the whole ack
    // round times out.
    let err = router
        .write(
            tenant.clone(),
            vec![point],
            WriteMode::Strict,
            Duration::from_millis(200),
        )
        .await
        .expect_err("the held flush cannot ack before the deadline");
    assert!(
        matches!(err, WriteError::AckTimeout),
        "a whole-round timeout is AckTimeout, got {err:?}"
    );
    assert_eq!(
        err.durable_tokens().len(),
        0,
        "a timed-out ack round recovers no tokens"
    );

    // Release the held PUT; the shard actor completes the abandoned-caller
    // flush in the background and its commit record lands.
    gate.wait_until_held(1).await;
    for id in gate.held() {
        assert!(gate.release(id), "held call {id} is released");
    }

    // Shutdown joins every in-flight flush, so once it returns the released
    // shard's commit is durable or was abandoned: one LIST decides, with no
    // wall-clock band.
    router.shutdown().await;
    let commit_prefix =
        keys::commit_shard_prefix(&tenant.hash(), Signal::Metrics, 0).expect("commit shard prefix");
    let commit_keys: Vec<String> = list_all(store.as_ref(), &commit_prefix)
        .await
        .expect("list")
        .into_iter()
        .map(|o| o.key)
        .filter(|k| k.ends_with(".cmt"))
        .collect();
    assert_eq!(
        commit_keys.len(),
        1,
        "the held shard's commit lands after release, at exactly one key: {commit_keys:?}"
    );
}

/// What the points of one shard make that shard answer.
#[derive(Clone, Copy, Debug)]
enum Part {
    /// This many scalar points of one series, which the shard accepts.
    Accepted(usize),
    /// A scalar and a histogram point for one series, and a scalar point of
    /// an unrelated series that the refusal takes with it.
    MixedKind,
    /// Two label sets under one series id.
    Collision,
}

/// The points of a write whose shard `i` gets `parts[i]`.
fn points_for(tenant: &TenantId, parts: &[Part]) -> Vec<IngestPoint> {
    let shard_count = parts.len() as u32;
    let mut points = Vec::new();
    for (shard, part) in (0..).zip(parts) {
        let of_metric = |metric, ts_ns| {
            let point = metric_point_on_shard(tenant, metric, shard, shard_count, ts_ns);
            IngestPoint {
                series_id: point.series_id,
                labels: point.labels,
                value: IngestValue::Scalar(point.sample),
            }
        };
        let scalar = |ts_ns| of_metric("cpu_usage", ts_ns);
        match *part {
            Part::Accepted(count) => points.extend((1..=count as i64).map(scalar)),
            Part::MixedKind => {
                let mut histogram = scalar(2);
                histogram.value = IngestValue::Histogram(HistogramSample {
                    ts_ns: 2,
                    value: HistogramValue {
                        scale: 0,
                        zero_threshold: 0.0,
                        sum: Some(0.0),
                        custom_values: None,
                        positive_spans: vec![],
                        negative_spans: vec![],
                        counts: HistogramCounts::Int {
                            zero_count: 1,
                            count: 1,
                            positive: vec![],
                            negative: vec![],
                        },
                        reset_hint: ResetHint::Unknown,
                    },
                });
                points.extend([of_metric("unrelated", 1), scalar(1), histogram]);
            }
            Part::Collision => {
                let mut forged = scalar(2);
                forged.labels =
                    make_point(tenant, "cpu_usage", &[("host", "forged")], 2, 1.0).labels;
                points.extend([scalar(1), forged]);
            }
        }
    }
    points
}

/// A router with `shard_count` shards that gives up on a flush at its first
/// failed PUT, so one scripted transient fault abandons one flush.
fn router_without_put_retries(
    shard_count: u32,
    store: Arc<dyn ObjectStoreBackend>,
) -> IngestRouter {
    IngestRouter::new(
        IngestConfig {
            put_retry_max_attempts: 0,
            ..flush_on_first(shard_count)
        },
        store,
        Signal::Metrics,
        TestClock::new(BASE_NS),
        Arc::new(PendingAckBudget::new(0)),
    )
}

/// A transient fault on the first data-object PUT of `shard`, and on no later
/// one.
fn fail_first_data_put(shard: u32) -> Rule {
    Rule::new(
        Op::Put,
        ScriptedFault::Transient(format!("simulated outage on shard {shard}")),
    )
    .with_key_contains(format!("/l0/{shard:04}/"))
    .with_occurrence(Occurrence::Nth(1))
}

async fn write_parts(
    router: &IngestRouter,
    tenant: &TenantId,
    parts: &[Part],
) -> Result<WriteReceipt, WriteError> {
    router
        .write_values(
            tenant.clone(),
            points_for(tenant, parts),
            WriteMode::Strict,
            Duration::from_secs(5),
        )
        .await
}

/// The sample count of every commit record in `store`.
async fn committed_sample_counts(store: &dyn ObjectStoreBackend) -> Vec<u64> {
    let mut counts = Vec::new();
    for object in list_all(store, "t/").await.expect("list") {
        if object.key.contains("/c/") {
            let raw = store
                .get(&object.key, ravel_object_store::GetRange::Full)
                .await
                .expect("get commit record");
            let decoded = record::decode(&raw.data).expect("decode commit record");
            counts.push(decoded.sample_count);
        }
    }
    counts
}

/// A two-shard write whose `mismatch_shard` refuses its part for good and
/// whose other shard loses its flush to one transient store fault: the write
/// answers with the retryable failure, and the resend commits the other
/// shard's 3 points, none of the refused shard's unrelated series, and answers
/// with the mismatch.
async fn assert_retryable_failure_outranks_the_mismatch(mismatch_shard: usize) {
    let faulted_shard = 1 - mismatch_shard;
    let mut parts = [Part::Accepted(3); 2];
    parts[mismatch_shard] = Part::MixedKind;
    let store = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_rule(fail_first_data_put(faulted_shard as u32)),
    ));
    let router = router_without_put_retries(2, store.clone());
    let tenant = tenant("acme");

    let err = write_parts(&router, &tenant, &parts)
        .await
        .expect_err("both shards fail their part");
    assert_eq!(store.fault_count(Op::Put, FaultKind::Transient), 1);
    assert_eq!(router.metrics().snapshot().series_id_collisions, 1);
    assert!(matches!(err, WriteError::Abandoned(_)), "{err:?}");
    assert!(err.is_retryable());
    assert_eq!(committed_sample_counts(store.as_ref()).await, [0u64; 0]);

    let err = write_parts(&router, &tenant, &parts)
        .await
        .expect_err("the mixed-kind part is refused again");
    assert_eq!(
        store.fault_count(Op::Put, FaultKind::Transient),
        1,
        "the fault is spent"
    );
    assert!(err.is_series_value_kind_mismatch(), "{err:?}");
    assert!(!err.is_retryable());
    let shards: Vec<u32> = err.durable_tokens().iter().map(|t| t.shard).collect();
    assert_eq!(shards, [faulted_shard as u32]);

    // The drain would commit anything the refusing shard had kept.
    router.shutdown().await;
    assert_eq!(committed_sample_counts(store.as_ref()).await, [3]);
}

/// The masking case: the mismatch comes first in shard order.
#[tokio::test]
async fn a_retryable_shard_failure_outranks_a_kind_mismatch_on_a_lower_shard() {
    assert_retryable_failure_outranks_the_mismatch(0).await;
}

/// The mirror: the retryable failure comes first in shard order.
#[tokio::test]
async fn a_retryable_shard_failure_outranks_a_kind_mismatch_on_a_higher_shard() {
    assert_retryable_failure_outranks_the_mismatch(1).await;
}

/// The retryable failure that answers still carries the token of a third shard
/// that committed, wherever the three shards stand in shard order.
#[tokio::test]
async fn the_answering_retryable_failure_keeps_a_committed_siblings_token() {
    for [mismatch, faulted, committed] in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let mut parts = [Part::Accepted(1); 3];
        parts[mismatch] = Part::MixedKind;
        let store = Arc::new(FaultStore::new(
            MemoryStore::new(),
            FaultPlan::empty().with_rule(fail_first_data_put(faulted as u32)),
        ));
        let router = router_without_put_retries(3, store.clone());
        let tenant = tenant("acme");

        let err = write_parts(&router, &tenant, &parts)
            .await
            .expect_err("two shards fail their part");
        assert_eq!(store.fault_count(Op::Put, FaultKind::Transient), 1);
        let WriteError::PartialWrite { inner, durable } = &err else {
            panic!("shard {committed} committed, got {err:?}");
        };
        assert!(matches!(**inner, WriteError::Abandoned(_)), "{inner:?}");
        assert!(err.is_retryable());
        assert_eq!(durable.len(), 1, "{durable:?}");
        assert_eq!(durable[0].shard, committed as u32);
        assert_commit_record_present(store.as_ref(), &tenant.hash(), Signal::Metrics, &durable[0])
            .await;
        assert_eq!(router.metrics().snapshot().partial_writes, 1);
        router.shutdown().await;
    }
}

/// Among several retryable failures the first in shard order answers, also
/// when a non-retryable one comes before them all. The two here differ in
/// kind: one shard's actor dies, the other's flush is abandoned.
#[tokio::test]
async fn the_first_of_two_retryable_shard_failures_answers() {
    for (dying, faulted) in [(1u32, 2u32), (2, 1)] {
        let store = Arc::new(FaultStore::new(
            SplitBrainOnFirstCommit::new(format!("/c/{dying:04}/"), Signal::Metrics),
            FaultPlan::empty().with_rule(fail_first_data_put(faulted)),
        ));
        let router = router_without_put_retries(3, store.clone());
        let parts = [Part::MixedKind, Part::Accepted(1), Part::Accepted(1)];
        let err = write_parts(&router, &tenant("acme"), &parts)
            .await
            .expect_err("all three shards fail their part");
        assert_eq!(store.fault_count(Op::Put, FaultKind::Transient), 1);
        let first_answers = if dying == 1 {
            matches!(err, WriteError::ShardUnavailable)
        } else {
            matches!(err, WriteError::Abandoned(_))
        };
        assert!(first_answers, "shard {dying} died: {err:?}");
        router.shutdown().await;
    }
}

/// With no retryable failure among them, the first shard error in shard order
/// answers.
#[tokio::test]
async fn the_first_of_two_non_retryable_shard_failures_answers() {
    for parts in [
        [Part::Collision, Part::MixedKind],
        [Part::MixedKind, Part::Collision],
    ] {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = router_without_put_retries(2, store);
        let err = write_parts(&router, &tenant("acme"), &parts)
            .await
            .expect_err("both shards refuse their part");
        assert_eq!(router.metrics().snapshot().series_id_collisions, 2);
        let first_answers = match parts[0] {
            Part::Collision => matches!(err, WriteError::SeriesIdCollision(_)),
            _ => matches!(err, WriteError::SeriesValueKindMismatch(_)),
        };
        assert!(first_answers, "{parts:?}: {err:?}");
        router.shutdown().await;
    }
}

/// A shard actor that dies during the flush is a retryable failure too: it
/// answers ahead of a mismatch on a lower shard, and its death is counted, so
/// the resend reaches a respawned actor and commits.
#[tokio::test]
async fn a_dead_shard_outranks_a_kind_mismatch_on_a_lower_shard() {
    let store: Arc<dyn ObjectStoreBackend> =
        Arc::new(SplitBrainOnFirstCommit::new("/c/0001/", Signal::Metrics));
    let router = router_without_put_retries(2, store);
    let tenant = tenant("acme");
    let parts = [Part::MixedKind, Part::Accepted(3)];

    let err = write_parts(&router, &tenant, &parts)
        .await
        .expect_err("shard 1's actor dies in its flush");
    assert!(matches!(err, WriteError::ShardUnavailable), "{err:?}");
    assert_eq!(router.metrics().snapshot().shard_deaths, 1);

    let err = write_parts(&router, &tenant, &parts)
        .await
        .expect_err("the mixed-kind part is refused again");
    assert!(err.is_series_value_kind_mismatch(), "{err:?}");
    let shards: Vec<u32> = err.durable_tokens().iter().map(|t| t.shard).collect();
    assert_eq!(shards, [1]);
    router.shutdown().await;
}
