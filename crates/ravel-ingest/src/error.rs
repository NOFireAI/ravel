//! Errors returned to strict-mode waiters and to [`crate::IngestRouter::write`].

use ravel_types::CommitToken;

/// Failure classification for a single shard's contribution to a write.
///
/// Variants carry only owned strings (not the underlying store/publish
/// errors) so a single flush outcome can be cloned out to every strict-mode
/// waiter of that flush.
#[derive(Debug, Clone, thiserror::Error)]
pub enum WriteError {
    /// The shard actor's channel is closed: the router observed either its
    /// send half or a strict-mode ack fail because the actor task is gone.
    /// This means the router is shutting down, or an individual shard actor
    /// task ended without shutdown (e.g. it panicked mid-flush); the latter
    /// leaves the router serving the surviving shards while the write that
    /// observed the death, and any concurrent one to the same shard, fails
    /// here. The router counts each death (`IngestMetricsSnapshot::shard_deaths`)
    /// so the degraded state is observable rather than silent (issue #1299).
    /// Retryable at the client, and usually transient: the router respawns the
    /// dead shard with a fresh writer identity (up to
    /// [`crate::IngestRouter::MAX_SHARD_RESPAWNS`] within one decay window), so
    /// a retry routed after the respawn reaches a live actor. The buffered points the dead actor held
    /// are not recovered by the respawn, which is why even a buffered-mode
    /// writer's already-acked points for that flush are lost. Once a shard
    /// exhausts its respawn budget it is condemned: writes to it keep failing,
    /// and the router reports not-ready (`IngestRouter::ready`), which sheds
    /// traffic from this replica but does not replace it. Recovering the shard
    /// needs the process rolled.
    ///
    /// Also the strict waiter's answer when the ADR-1702 write gate returns
    /// no result for a flush's encode (the job panicked, or the runtime
    /// cancelled it while shutting down). That is the answer an encode panic
    /// produced before the encode moved onto the gate, when it took the actor
    /// down; now the actor survives, and no death is counted.
    #[error("shard actor unavailable")]
    ShardUnavailable,
    /// A strict-mode ack did not arrive within the caller's `ack_deadline`.
    #[error("timed out waiting for shard ack")]
    AckTimeout,
    /// The flush was abandoned: the data-object or commit-record PUT
    /// exhausted its retry budget, or `max_flush_lifetime` elapsed first.
    /// Per docs/consistency-model.md, nothing in this flush was acknowledged
    /// so retrying the whole write is safe.
    ///
    /// Also the outcome-unknown answer for a waiter taken off a buffer whose
    /// rows stay buffered: a flush the clock checks refused at flush open
    /// (ADR-1307, ADR-1685), and a strict waiter on a buffer whose deferral
    /// reached the flush deferral cap (ADR-1642 deferral cap amendment). Those
    /// rows are written by a later flush, so a retry stores them twice.
    #[error("flush abandoned: {0}")]
    Abandoned(String),
    /// Building the RSEG segment failed (a deterministic input problem, e.g.
    /// oversized batch); retrying identical input will fail again.
    #[error("segment build failed: {0}")]
    SegmentBuild(String),
    /// Two points in one shard buffer carried the same `series_id` but
    /// distinct canonical label sets: a series-id collision (ADR-0005). The
    /// batch is rejected fail-loud rather than silently merging the losing
    /// label set into the winning one. Not retryable: identical input
    /// reproduces the same collision.
    #[error("series id collision: {0}")]
    SeriesIdCollision(String),
    /// Two points in one shard buffer carried the same `series_id` but
    /// different value kinds (scalar or histogram, cumulative or delta): a
    /// series is one value kind within a segment (`value_kind`), and one
    /// buffer flushes to one segment.
    /// The shard's batch is rejected fail-loud rather than silently picking
    /// one kind and dropping the other's points. The rejection is
    /// deterministic within one buffer window, not across time: a batch of
    /// one kind that met the other kind in the buffer can succeed when it is
    /// replayed after the buffer flushes, while a batch that carries both
    /// kinds itself is rejected in any window. Not retryable, because a
    /// client must not hot-retry it: until the buffer flushes, the same input
    /// gets the same answer. The gateway maps it to HTTP 400 / gRPC
    /// `INVALID_ARGUMENT` ([`Self::is_client_error`]).
    #[error("series value-kind mismatch: {0}")]
    SeriesValueKindMismatch(String),
    /// The write holds a delta-temporality point and the `rseg` version this
    /// process writes cannot store one (ADR-5698 decision 3). The whole write
    /// is refused at admission, before any shard buffers it. Not retryable: the
    /// same input gets the same answer until this process reads an activation
    /// of `rseg` 8, which it does on its next `sys/compat` refresh after the
    /// operator runs it. The gateway maps it to HTTP 400 / gRPC
    /// `INVALID_ARGUMENT` ([`Self::is_client_error`]).
    #[error(transparent)]
    DeltaRefused(#[from] crate::delta::DeltaRefusal),
    /// The router's cached provisioning-record view for this tenant is missing,
    /// or older than the refresh interval `C` and past its grace window, and no
    /// re-read installed one it can route on, so the
    /// write is refused rather than routed on a view that could have missed a
    /// shard-generation activation (ADR-0052 section 3). Retryable: a later
    /// write starts a new re-read once the read backoff allows one.
    #[error("provisioning view stale: refusing to route on a view older than the refresh interval")]
    StaleProvisioningView,
    /// The process-wide ingest buffer byte budget is at its ceiling
    /// (`--max-ingest-buffer-bytes`, ADR-0069 decision 1): charging this
    /// request's estimated buffered bytes would exceed it, so the request is
    /// shed before any buffering, with no shard touched and no commit token
    /// issued. Retryable: a buffer slot frees as soon as any in-flight flush
    /// completes. The gateway maps this to HTTP 429 with `Retry-After` / gRPC
    /// `RESOURCE_EXHAUSTED`, not the 503 the other write failures take. The
    /// byte budget is the only cause: a shard at the flush deferral cap answers
    /// with [`Self::DeferralCapReached`] instead.
    #[error("ingest buffer byte budget reached")]
    BufferBudgetExceeded,
    /// The router's pending-strict-ack budget (ADR-2793 decision 4; one
    /// shared `Arc`, sized by ravel-server from `--max-pending-strict-acks`,
    /// makes it process-wide, #2797) is at its
    /// ceiling: `submit` could not take a pending-ack permit, so the write is
    /// refused before the byte budget is charged and before any shard is
    /// touched, with no commit token issued. Retryable, classified the same as
    /// [`Self::BufferBudgetExceeded`]: a permit frees as
    /// [`crate::PendingAckPermit`] states. Gateway status mapping is not yet
    /// wired to this variant.
    #[error("pending strict-ack budget reached")]
    PendingAckLimitReached,
    /// A shard this write routes to has a flush that has stayed deferred at the
    /// queued-flush cap for the whole flush deferral cap
    /// ([`crate::IngestConfig::flush_deferral_cap_ns`], ADR-1642 deferral cap
    /// amendment), so the write is refused before anything is buffered: no
    /// row is stored and no commit token issued, in either write mode. The
    /// router refuses before enqueue, and the shard refuses a strict append
    /// that reaches it at the cap. Retryable: the shard accepts again once its
    /// deferred flushes have opened. The gateway maps it the same way as
    /// [`Self::BufferBudgetExceeded`], HTTP 429 with `Retry-After` / gRPC
    /// `RESOURCE_EXHAUSTED`.
    #[error("ingest shard flush deferral cap reached")]
    DeferralCapReached,
    /// The write would have published an object below the tenant's recorded
    /// format floor for its family (ADR-1746 decision 4). A write is refused at
    /// admission, on the router's cached provisioning view and before any shard
    /// buffers it, buffered mode included. Rows already buffered when a refresh
    /// raised the floor are refused at flush open instead, before the flush's
    /// PUT, and dropped; their strict waiters get this error. Retryable: the
    /// refusal is a property of the writer's build, so a writer that can write
    /// at the floor does not refuse the retry.
    #[error(transparent)]
    BelowFormatFloor(#[from] crate::format_floor::BelowFormatFloor),
    /// The `sys/compat` activation policy refused the write's publish
    /// (ADR-4233): at admission when the cached view already refuses, or at
    /// permit grant and before every PUT attempt of its flush, whose rows are
    /// then dropped. No commit record is published by the refused attempt; a
    /// data object already stored before the refusal is left for orphan GC.
    /// Always retryable ([`crate::CompatPublishRefusal::is_retryable`]).
    #[error(transparent)]
    CompatRefused(#[from] crate::compat::CompatPublishRefusal),
    /// A multi-shard Strict write in which at least one shard failed *after*
    /// one or more sibling shards had already acked their commit durably in
    /// the same [`IngestRouter::write`](crate::IngestRouter::write) call
    /// (issue #1130), the metrics-pipeline counterpart of
    /// [`crate::LogWriteError::PartialWrite`]. `inner` is the underlying
    /// single-shard classification the write would otherwise have surfaced;
    /// `durable` carries the commit tokens the successful siblings actually
    /// acked, in shard order, so that durable data is reportable instead of
    /// being silently discarded by the error return. The message is `inner`'s
    /// own, followed by a fixed sentence that part of the request was
    /// committed.
    ///
    /// When several shards fail, `inner` is the first retryable shard error in
    /// shard order, or the first shard error when none is retryable.
    ///
    /// The router constructs this only when `durable` is non-empty: a failure
    /// that touched no durably-committed sibling still surfaces as the bare
    /// underlying variant, so an existing single-shard caller sees no change.
    /// `durable` never includes a shard whose ack failed to resolve (a
    /// panicked actor): an unresolved ack is not a durable write and reporting
    /// it as one would be worse than the bug this closes.
    ///
    /// This is an information-carrying wrapper, not a new failure mode: it is
    /// exactly as retryable as its `inner` cause ([`Self::is_retryable`]), and
    /// a caller that ignores [`Self::durable_tokens`] behaves exactly as it did
    /// before (the write is still reported as a failure).
    #[error("{inner}. Part of this request was committed and is not rolled back.")]
    PartialWrite {
        inner: Box<WriteError>,
        durable: Vec<CommitToken>,
    },
}

impl WriteError {
    /// Whether a client may reasonably retry the whole write after this
    /// error. `SegmentBuild` is excluded: it reflects a problem with the
    /// input itself, not a transient condition. A [`Self::PartialWrite`] is
    /// exactly as retryable as its underlying cause: it is the same failure,
    /// carrying recovered sibling tokens.
    pub fn is_retryable(&self) -> bool {
        match self {
            WriteError::ShardUnavailable
            | WriteError::AckTimeout
            | WriteError::Abandoned(_)
            | WriteError::StaleProvisioningView
            | WriteError::BufferBudgetExceeded
            | WriteError::PendingAckLimitReached
            | WriteError::DeferralCapReached
            | WriteError::BelowFormatFloor(_) => true,
            WriteError::CompatRefused(refusal) => refusal.is_retryable(),
            WriteError::SegmentBuild(_)
            | WriteError::SeriesIdCollision(_)
            | WriteError::SeriesValueKindMismatch(_)
            | WriteError::DeltaRefused(_) => false,
            WriteError::PartialWrite { inner, .. } => inner.is_retryable(),
        }
    }

    /// Whether the transports answer this as the client's error (HTTP 400,
    /// gRPC `INVALID_ARGUMENT`): a value-kind mismatch (ADR-0716 decision 5) or
    /// a refused delta point (ADR-5698 decision 3), bare or as the `inner` of a
    /// [`Self::PartialWrite`]. The wrapper counts too: a sibling shard's commit
    /// does not make the refused part acceptable.
    pub fn is_client_error(&self) -> bool {
        match self {
            WriteError::SeriesValueKindMismatch(_) | WriteError::DeltaRefused(_) => true,
            WriteError::PartialWrite { inner, .. } => inner.is_client_error(),
            WriteError::ShardUnavailable
            | WriteError::AckTimeout
            | WriteError::Abandoned(_)
            | WriteError::SegmentBuild(_)
            | WriteError::SeriesIdCollision(_)
            | WriteError::StaleProvisioningView
            | WriteError::BufferBudgetExceeded
            | WriteError::PendingAckLimitReached
            | WriteError::DeferralCapReached
            | WriteError::BelowFormatFloor(_)
            | WriteError::CompatRefused(_) => false,
        }
    }

    /// Whether the cause is [`Self::SeriesValueKindMismatch`], bare or as the
    /// `inner` of a [`Self::PartialWrite`].
    pub fn is_series_value_kind_mismatch(&self) -> bool {
        match self {
            WriteError::SeriesValueKindMismatch(_) => true,
            WriteError::PartialWrite { inner, .. } => inner.is_series_value_kind_mismatch(),
            _ => false,
        }
    }

    /// The commit tokens for sibling shards that acked durable in the same
    /// multi-shard `write()` call as this failure (issue #1130). Empty for
    /// every variant except [`Self::PartialWrite`]: a failure that committed
    /// no sibling durably carries no tokens, and neither does a failure whose
    /// ack round never resolved (an [`Self::AckTimeout`], or a
    /// [`Self::ShardUnavailable`] raised at send time before any ack was
    /// awaited). A caller that ignores this loses only information, never
    /// correctness -- the write is still an error.
    pub fn durable_tokens(&self) -> &[CommitToken] {
        match self {
            WriteError::PartialWrite { durable, .. } => durable,
            _ => &[],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_build_is_not_retryable() {
        assert!(!WriteError::SegmentBuild("bad input".into()).is_retryable());
    }

    #[test]
    fn series_id_collision_is_not_retryable() {
        assert!(!WriteError::SeriesIdCollision("collision".into()).is_retryable());
    }

    #[test]
    fn series_value_kind_mismatch_is_not_retryable() {
        assert!(!WriteError::SeriesValueKindMismatch("mismatch".into()).is_retryable());
    }

    /// Both delta refusals are the client's error and not retryable, bare and
    /// inside a partial write, and their messages name rseg 8 and differ. The
    /// retryable and the server-fault causes are not client errors.
    #[test]
    fn delta_refusals_are_client_errors_and_not_retryable() {
        use crate::delta::DeltaRefusal;
        let not_active = WriteError::from(DeltaRefusal::RsegNotActive { active: 7 });
        let no_policy = WriteError::from(DeltaRefusal::NoActivationPolicy { writes: 7 });
        assert_ne!(not_active.to_string(), no_policy.to_string());
        for err in [not_active, no_policy] {
            assert!(!err.is_retryable(), "{err}");
            assert!(err.is_client_error(), "{err}");
            assert!(!err.is_series_value_kind_mismatch(), "{err}");
            assert!(
                err.to_string().starts_with(
                    "delta-temporality points need rseg version 8, which is not active"
                ),
                "{err}"
            );
            let partial = WriteError::PartialWrite {
                inner: Box::new(err),
                durable: Vec::new(),
            };
            assert!(partial.is_client_error());
            assert!(!partial.is_retryable());
        }
        assert!(WriteError::SeriesValueKindMismatch("x".into()).is_client_error());
        for err in [
            WriteError::SegmentBuild("x".into()),
            WriteError::SeriesIdCollision("x".into()),
            WriteError::ShardUnavailable,
        ] {
            assert!(!err.is_client_error(), "{err}");
        }
    }

    #[test]
    fn abandoned_and_timeout_and_unavailable_are_retryable() {
        assert!(WriteError::Abandoned("x".into()).is_retryable());
        assert!(WriteError::AckTimeout.is_retryable());
        assert!(WriteError::ShardUnavailable.is_retryable());
    }

    #[test]
    fn deferral_cap_reached_is_retryable_and_names_the_cap() {
        assert!(WriteError::DeferralCapReached.is_retryable());
        assert!(
            WriteError::DeferralCapReached
                .to_string()
                .contains("deferral cap")
        );
    }

    #[test]
    fn non_partial_variants_carry_no_durable_tokens() {
        assert!(WriteError::ShardUnavailable.durable_tokens().is_empty());
        assert!(WriteError::AckTimeout.durable_tokens().is_empty());
        assert!(
            WriteError::SegmentBuild("x".into())
                .durable_tokens()
                .is_empty()
        );
    }

    #[test]
    fn partial_write_carries_tokens_and_delegates_retryability_and_display() {
        let token = CommitToken {
            shard: 2,
            writer_id: uuid::Uuid::nil(),
            epoch: 0,
            seq: 5,
            ingest_hour_bucket: 0,
        };
        // A retryable cause: the wrapper is retryable, and its message starts
        // with the cause's own and then names the partial commit.
        let retryable = WriteError::PartialWrite {
            inner: Box::new(WriteError::ShardUnavailable),
            durable: vec![token.clone()],
        };
        assert!(retryable.is_retryable());
        assert_eq!(retryable.durable_tokens(), std::slice::from_ref(&token));
        assert_eq!(
            retryable.to_string(),
            "shard actor unavailable. Part of this request was committed and is not rolled back."
        );

        assert!(!retryable.is_series_value_kind_mismatch());
        let mismatch = WriteError::PartialWrite {
            inner: Box::new(WriteError::SeriesValueKindMismatch("mixed".into())),
            durable: vec![token.clone()],
        };
        assert!(mismatch.is_series_value_kind_mismatch());
        assert_eq!(
            mismatch.to_string(),
            "series value-kind mismatch: mixed. Part of this request was committed and is not \
             rolled back."
        );

        // A non-retryable cause makes the wrapper non-retryable too.
        let not_retryable = WriteError::PartialWrite {
            inner: Box::new(WriteError::SegmentBuild("bad".into())),
            durable: vec![token],
        };
        assert!(!not_retryable.is_retryable());
        assert!(!not_retryable.is_series_value_kind_mismatch());
    }

    /// Test debt (formal/tla/TRACEABILITY.md, ingest row 2, `AdmitFailClosed`
    /// fence / `StaleProvisioningView`): a writer whose cached provisioning
    /// view has gone stale past the refresh interval `C`, and whose re-read
    /// of the provisioning record cannot complete, and whose grace-extend
    /// horizon has already been crossed, gets exactly
    /// `WriteError::StaleProvisioningView` and durably writes nothing --
    /// no data object and no commit record appear in the store.
    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn stale_provisioning_view_fails_closed_past_the_staleness_fence() {
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicI64, Ordering};
        use std::time::Duration;

        use ravel_object_store::fault::{
            FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
        };
        use ravel_object_store::memory::MemoryStore;
        use ravel_object_store::{ObjectStoreBackend, list_all};
        use ravel_otlp::NormalizedPoint;
        use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantId};

        use crate::clock::Clock;
        use crate::config::IngestConfig;
        use crate::router::{IngestRouter, WriteMode};

        const NS_PER_HOUR: i64 = 3_600_000_000_000;

        struct FrozenClock(AtomicI64);

        impl Clock for FrozenClock {
            fn now_ns(&self) -> i64 {
                self.0.load(Ordering::SeqCst)
            }

            fn sleep(&self, _dur: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
                // Never resolves: a sleep that completes at once makes the shard
                // actors spin without yielding, which starves the provisioning
                // read this write waits for.
                Box::pin(std::future::pending())
            }
        }

        let plan = FaultPlan::empty().with_rule(
            Rule::new(
                Op::Get,
                ScriptedFault::Transient("simulated sustained store latency".into()),
            )
            .with_occurrence(Occurrence::Always),
        );
        let store: Arc<dyn ObjectStoreBackend> =
            Arc::new(FaultStore::new(MemoryStore::new(), plan));

        let t0 = 10 * NS_PER_HOUR;
        let clock = Arc::new(FrozenClock(AtomicI64::new(t0)));
        let router = IngestRouter::new(
            IngestConfig {
                shard_count: 4,
                ..IngestConfig::default()
            },
            Arc::clone(&store),
            Signal::Metrics,
            clock.clone(),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );

        let tenant = TenantId::new("acme");

        // Seed a fresh cached view the ordinary way (this call never touches
        // the store), then move the clock past both the refresh interval `C`
        // and the grace-extend horizon (`min_lead_hours(C)` = 2 hours past t0
        // for the default `C`), so the upcoming write's re-read is forced and
        // its grace fallback is refused.
        router.refresh_generations(tenant.hash(), vec![], t0);
        clock.0.store(t0 + 3 * NS_PER_HOUR, Ordering::SeqCst);

        let labels = LabelSet::new(vec![Label {
            name: METRIC_NAME_LABEL.to_string(),
            value: "cpu_usage".to_string(),
        }])
        .expect("valid labels");
        let series_id = SeriesId::compute(&tenant, "cpu_usage", &labels).expect("series id");
        let point = NormalizedPoint {
            series_id,
            labels: Arc::new(labels),
            sample: Sample {
                ts_ns: t0,
                value: 1.0,
            },
            is_monotonic_sum: false,
            temporality: ravel_otlp::Temporality::Cumulative,
        };

        let result = router
            .write(
                tenant.clone(),
                vec![point],
                WriteMode::Buffered,
                Duration::from_secs(5),
            )
            .await;

        match result {
            Err(WriteError::StaleProvisioningView) => {}
            Ok(_) => panic!("past the staleness fence, must fail closed, not route"),
            Err(other) => panic!("past the staleness fence, wrong error: {other:?}"),
        }
        assert_eq!(
            router.metrics().snapshot().stale_provisioning_flushes,
            1,
            "the fail-closed counter fires exactly once"
        );

        let objects = list_all(store.as_ref(), "t/")
            .await
            .expect("list must succeed: only Get is faulted");
        assert!(
            objects.is_empty(),
            "a write that fails closed on a stale provisioning view must not \
             durably write anything, but the store holds {objects:?}"
        );
    }
}
