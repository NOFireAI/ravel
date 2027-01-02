//! One actor per span shard: actor-local buffering, pipelined flush, and the
//! pinned-identity commit sequence, the span-pipeline counterpart of
//! [`crate::log_shard`] (docs/ingest.md "Shard actor", docs/catalog-and-mvcc.md
//! "Pinned flush identity" and "Commit sequence", ADR-0041).
//!
//! Buffer ownership and flush execution are split (ADR-0067 decision 1): the
//! actor pins the flush's identity and moves its `SpanTenantBuf` (with its
//! waiters and its ADR-0069 byte charges) into a task spawned onto
//! [`SpanFlushCtx::run_flush`], then keeps draining its channel.
//! `max_inflight_flushes` (ADR-0067 decision 2) bounds concurrent flush tasks
//! per shard via a semaphore acquired INSIDE the spawned task (issue #1641):
//! the actor spawns and returns, so a stalled flush -- a tenant whose S3 key
//! prefix is being throttled -- parks only its own task on the permit, never the
//! actor, so every co-resident tenant's age tick and channel drain keep running.
//! Backpressure at the bound propagates through the ADR-0069 byte budget
//! (charges held until a flush completes), not through parking the actor;
//! ADR-1642 supersedes ADR-0067 decision 2 with that. This ports ADR-0067
//! decisions 1 and 2 from the
//! metrics [`crate::shard`]; the adaptive flush delay (decision 3) is
//! metrics-only and deliberately absent here (the age trigger stays the fixed
//! `max_flush_delay`/`max_flush_delay_idle`, plus the opt-in ADR-1737
//! sub-floor hold shared with the metrics actor, in
//! [`SpanShardActor::age_threshold_ns`]).
//!
//! The divergences from the log shard actor are otherwise deliberate and narrow: the
//! buffer holds [`NormalizedSpan`]s, the flush builds an RSPAN object with
//! [`RspanWriter`] instead of an RLOG one, the commit record is published under
//! [`Signal::Spans`], and the commit record's `series_count` counts distinct
//! `trace_id`s rather than distinct stream ids. There is also no
//! identity-collision check anywhere in this path: a span's `trace_id` and
//! `span_id` come from the sender verbatim, so unlike a log's derived
//! `stream_id` there is nothing that two different inputs could collide on
//! (see [`SpanWriteError`]).
//!
//! Event-time bounds on the commit record come from the span *interval*: the
//! minimum `start_ts_ns` and the maximum `end_ts_ns` across the batch, so the
//! range a commit record advertises is the same interval RSPAN's skip index
//! prunes with (ADR-0041 decision 3), not a point-in-time min/max.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;

use bytes::Bytes;
use ravel_commit::keys;
use ravel_commit::publish::{self, PublishError, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_commit::rng::RngSource;
use ravel_object_store::{ObjectStoreBackend, RequestTally};
use ravel_otlp::traces_normalize::NormalizedSpan;
use ravel_proto::commit::v1::CommitRecord;
use ravel_rspan::footer::WriteVersion;
use ravel_rspan::{ObjectIdentity, RspanConfig, RspanWriter, SpanRecord};
use ravel_types::{CommitToken, Signal, TenantHash, TenantId};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::{self, JoinError, JoinSet};
use tokio::time::Duration;
use uuid::Uuid;

use crate::acked_rows::{AckedLossCause, AckedRuns};
use crate::budget::{BufferBudgetCeiling, IngestByteCharge};
use crate::clock::Clock;
use crate::compat::{
    CompatPublishRefusal, PublishGrant, PutAbort, stale_view_wait, warn_publish_refused,
};
use crate::config::{
    DrainIntent, FlushClockError, IngestConfig, LagCheck, MAX_FLUSH_ALL_PASSES,
    MAX_FLUSH_CLOCK_HOLD_NS, StoreClockLag, checked_ingest_hour_bucket, duration_nanos_saturating,
    grant_deadline_ns, idle_age_threshold, memory_backstop_crossed, object_backstop_crossed,
    size_trigger_fires, store_clock_lag,
};
use crate::deferral::{DEFERRAL_CAP_ABANDONED, DeferralCapFlag, deferral_cap_reached};
use crate::flush_log::{CommittedFlush, EndedCall, FlushLog, outcome_of};
use crate::flush_requests::FlushPut;
use crate::flush_share::TenantFlushShares;
use crate::format_floor::{
    BelowFormatFloor, FormatFamily, warn_flush_refused, warn_flush_written_below,
};
use crate::generation::{
    FloorCheck, FlushScope, HandBackArrival, HandBackReason, HandedBack, HoldState,
    STALE_VIEW_ABANDONED, ScanCheck, StaleViewHold, mismatch_retry_spent, reread_and_check,
    send_hand_back,
};
use crate::metrics::FlushTrigger;
use crate::shard::{InPlaceCause, InPlaceWarnings};
use crate::span_error::SpanWriteError;
use crate::span_metrics::SpanIngestMetrics;
use crate::span_router::shard_for_span;
use crate::unwritten_age::{FlushRows, HandedArrival, OpenFlush, ShardUnwritten};
use crate::write_gate::{GATE_DEADLINE_MESSAGE, WriteGateSlot};
use ravel_cpu_gate::WriteSite;

pub(crate) type SpanAck = oneshot::Sender<Result<CommitToken, SpanWriteError>>;

pub(crate) enum SpanShardMsg {
    Write {
        tenant: TenantId,
        spans: Vec<NormalizedSpan>,
        ack: Option<SpanAck>,
        /// This request's global ingest-byte-budget charge (ADR-0069), held in
        /// the tenant buffer until it flushes, then dropped -- refunding the
        /// bytes -- at the flush's outcome. `None` only for a test write that
        /// bypasses the budget; production charges via
        /// [`crate::SpanIngestRouter`].
        charge: Option<Arc<IngestByteCharge>>,
        /// Set for a [`crate::WriteMode::StrictArrival`] write that carries an
        /// ack: the actor opens the tenant's flush on arrival rather than on
        /// the age tick (ADR-2793 decision 2).
        arrival: bool,
    },
    /// Spans a retiring shard handed back at flush open instead of writing
    /// them outside the scan set of the hour they would have pinned (ADR-1642
    /// scan-set amendment), routed to this shard under the tenant's current
    /// generation. Already admitted and charged; no strict waiter rides along.
    HandBack {
        tenant: TenantId,
        spans: Vec<NormalizedSpan>,
        /// How each of `spans` was acknowledged, in the same order.
        acked: AckedRuns,
        charges: Vec<Arc<IngestByteCharge>>,
        arrival: HandBackArrival,
        /// Keeps the oldest unwritten age at these rows' arrival until the
        /// receiving actor has them.
        unwritten: HandedArrival,
    },
    /// Flush every buffered tenant now, regardless of size/age thresholds.
    FlushNow { done: oneshot::Sender<()> },
    /// Flush every buffered tenant, then stop the actor loop.
    Shutdown { done: oneshot::Sender<()> },
}

/// Estimated buffered byte cost of one span, per the `est_bytes` rule
/// (docs/ingest.md, mirroring [`crate::log_shard`]'s `est_record_bytes`): the
/// name, the status message, every attribute key and value, plus a fixed 64
/// covering the two i64 timestamps, the 16-byte trace id, the two 8-byte span
/// ids, and the status code. A `target_bytes` flush-trigger estimate, not a
/// byte-exact accounting of the RSPAN output.
///
/// Each attribute also costs its `(String, String)` pair header, the span
/// analogue of the `size_of::<Label>()` term [`crate::shard::TenantBuf::merge`]
/// and [`crate::value::IngestPoint::est_charge_bytes`] apply per label (and
/// byte-identical to it, since a span attribute pair is two `String` headers
/// just as `Label` is): the buffer holds that struct whatever the key and value
/// bytes contain, and all three signals charge the one process-wide byte budget
/// (ADR-0069), so leaving the header term out here would undercharge the shared
/// ceiling on attribute-heavy spans while metrics charge it honestly.
pub(crate) fn est_span_bytes(span: &NormalizedSpan) -> usize {
    let attr_bytes: usize = span
        .attrs
        .iter()
        .map(|(k, v)| size_of::<(String, String)>() + k.len() + v.len())
        .sum();
    span.name.len() + span.status_message.as_ref().map(String::len).unwrap_or(0) + attr_bytes + 64
}

/// Fixed per-span cost in the object a span flush writes: the two i64
/// timestamps, the 16-byte trace id, the two 8-byte span ids, and the status
/// code. The same 64 [`est_span_bytes`] charges, which is already the stored
/// width of those fields rather than their in-memory width.
const SPAN_OBJECT_FIXED_BYTES: usize = 64;

/// Estimated bytes one span contributes to the object a span flush writes, for
/// the size trigger only (`target_bytes` and `min_flush_bytes`, issue #1305).
/// The memory-side figure stays [`est_span_bytes`], which the ADR-0069 ceiling
/// charges.
///
/// Model: the span's stored payload -- name, status message, and every
/// attribute key and value byte -- plus [`SPAN_OBJECT_FIXED_BYTES`]. No
/// `(String, String)` pair header appears, because none reaches the object; a
/// twenty-attribute span charges nearly a kilobyte of struct headers to the
/// ceiling that RSPAN does not store.
///
/// Direction: an upper bound on the bytes the flush writes, for the reason
/// [`crate::value::IngestPoint::est_object_sample_bytes`] states. RSPAN interns
/// repeated attribute keys and compresses its blocks, both strictly below the
/// raw bytes counted here.
pub(crate) fn est_span_object_bytes(span: &NormalizedSpan) -> usize {
    let attr_bytes: usize = span.attrs.iter().map(|(k, v)| k.len() + v.len()).sum();
    span.name.len()
        + span.status_message.as_ref().map(String::len).unwrap_or(0)
        + attr_bytes
        + SPAN_OBJECT_FIXED_BYTES
}

/// The object-bytes figure a span shard buffer's size trigger adds for
/// `spans`: [`est_span_object_bytes`] summed. Public so a bulk loader can size
/// `target_bytes` in rows from one decoded batch.
pub fn est_spans_object_bytes(spans: &[NormalizedSpan]) -> usize {
    spans.iter().map(est_span_object_bytes).sum()
}

/// Type-level bridge from the OTLP-independent [`NormalizedSpan`] to the
/// writer's [`SpanRecord`]. Every field maps one to one; there is no data
/// transformation, only a struct rename. In particular `attrs` is already the
/// merged resource+scope+span map [`ravel_rspan::merge_attrs`] produced during
/// normalization, so no merge happens at flush time.
fn to_rspan_record(span: NormalizedSpan) -> SpanRecord {
    SpanRecord {
        trace_id: span.trace_id,
        span_id: span.span_id,
        parent_span_id: span.parent_span_id,
        name: span.name,
        start_ts_ns: span.start_ts_ns,
        end_ts_ns: span.end_ts_ns,
        status_code: span.status_code,
        status_message: span.status_message,
        attrs: span.attrs,
    }
}

/// One tenant's accumulated spans in a single shard buffer, the span-pipeline
/// counterpart of [`crate::log_shard`]'s `LogTenantBuf`.
#[derive(Default)]
struct SpanTenantBuf {
    spans: Vec<NormalizedSpan>,
    /// How each of `spans` was acknowledged, in the same order (ADR-5479
    /// decision 5). `waiters` cannot say it: a strict waiter can be answered
    /// while its spans stay buffered.
    acked: AckedRuns,
    est_bytes: usize,
    /// Estimated bytes the object this buffer's flush writes will hold, the
    /// size trigger's own figure (issue #1305, [`est_span_object_bytes`]).
    /// `est_bytes` above stays the buffered-memory charge behind the ADR-0069
    /// ceiling.
    flush_est_bytes: usize,
    oldest_arrival_ns: Option<i64>,
    min_ingest_ts_ns: Option<i64>,
    max_ingest_ts_ns: Option<i64>,
    waiters: Vec<SpanAck>,
    /// Global ingest-byte-budget charges (ADR-0069) for every request whose
    /// spans this buffer holds. Dropped -- refunding the bytes -- when the
    /// buffer flushes (or its flush fails), never before.
    charges: Vec<Arc<IngestByteCharge>>,
    /// When this buffer's flush trigger was first refused at the queued-flush
    /// cap, carried across every later refusal (issue #1916); see
    /// [`crate::shard`]'s `TenantBuf::deferred_since_ns`.
    deferred_since_ns: Option<i64>,
    /// See [`crate::shard`]'s `TenantBuf::stale_view_counted`.
    stale_view_counted: bool,
    /// See [`crate::shard`]'s `TenantBuf::stale_view_hold`.
    stale_view_hold: StaleViewHold,
    /// See [`crate::shard`]'s `TenantBuf::hand_back_blocked`.
    hand_back_blocked: bool,
    /// See [`crate::shard`]'s `TenantBuf::mismatch_held_since_ns`.
    mismatch_held_since_ns: Option<i64>,
    /// See [`crate::shard`]'s `TenantBuf::arrival_pending`.
    arrival_pending: bool,
}

impl SpanTenantBuf {
    /// Merges spans that are already admitted and charged: spans handed back
    /// to this shard, or spans a failed hand-back send returned.
    fn absorb(
        &mut self,
        spans: Vec<NormalizedSpan>,
        acked: AckedRuns,
        charges: Vec<Arc<IngestByteCharge>>,
        arrival: HandBackArrival,
    ) {
        self.merge_unstamped(spans);
        self.acked.append(acked);
        self.charges.extend(charges);
        arrival.fold_into(
            &mut self.oldest_arrival_ns,
            &mut self.min_ingest_ts_ns,
            &mut self.max_ingest_ts_ns,
        );
    }

    fn note_arrival(&mut self, arrival_ns: i64) {
        self.oldest_arrival_ns.get_or_insert(arrival_ns);
        self.min_ingest_ts_ns = Some(match self.min_ingest_ts_ns {
            Some(m) => m.min(arrival_ns),
            None => arrival_ns,
        });
        self.max_ingest_ts_ns = Some(match self.max_ingest_ts_ns {
            Some(m) => m.max(arrival_ns),
            None => arrival_ns,
        });
    }

    /// Appends one write's `spans` to this buffer, `buffered` when the write
    /// carried no ack, and returns the estimated byte cost added (per
    /// [`est_span_bytes`]). Like the log buffer and unlike the metrics one
    /// this never fails: there is no identity check to reject on.
    fn merge(&mut self, spans: Vec<NormalizedSpan>, buffered: bool, arrival_ns: i64) -> usize {
        self.note_arrival(arrival_ns);
        self.acked.push(spans.len() as u64, buffered);
        self.merge_unstamped(spans)
    }

    /// [`Self::merge`] without the arrival stamp and the acknowledgement
    /// runs, for handed-back spans, which bring both with them
    /// ([`HandBackArrival`], [`AckedRuns`]).
    fn merge_unstamped(&mut self, spans: Vec<NormalizedSpan>) -> usize {
        let bytes_added: usize = spans.iter().map(est_span_bytes).sum();
        let object_bytes_added: usize = spans.iter().map(est_span_object_bytes).sum();
        self.spans.extend(spans);
        self.est_bytes += bytes_added;
        self.flush_est_bytes += object_bytes_added;
        bytes_added
    }
}

/// Everything one span flush task needs to encode, PUT twice, and ack, bundled
/// so it can be handed to a spawned task by move (ADR-0067 decision 1: "no
/// shared mutable state is introduced"). Built once per shard actor and shared
/// by every flush's task through an `Arc`.
struct SpanFlushCtx {
    shard: u32,
    writer_id: Uuid,
    epoch: u64,
    store: Arc<dyn ObjectStoreBackend>,
    clock: Arc<dyn Clock>,
    rng: Arc<dyn RngSource>,
    config: IngestConfig,
    metrics: Arc<SpanIngestMetrics>,
    /// The ADR-1702 write gate the encode runs on, shared with the router.
    write_gate: WriteGateSlot,
}

/// What a span flush's encode job hands back to the flush task: the RSPAN bytes
/// and their blake3 hash, and the byte charges the job held while it waited and
/// ran.
struct EncodedSpanFlush {
    encoded: Result<(Vec<u8>, [u8; 32]), ravel_rspan::SpanSegError>,
    charges: Vec<Arc<IngestByteCharge>>,
}

/// One span flush's identity and payload, pinned by the actor before the flush
/// task takes over (docs/catalog-and-mvcc.md "Pinned flush identity"): `seq`,
/// `ingest_hour_bucket`, and every field derived from the clock are fixed here
/// and carried verbatim into the task. Nothing in [`SpanFlushCtx::run_flush`]
/// may re-read the clock or re-derive any of these.
struct SpanPinnedFlush {
    /// What opened the flush, for the data-PUT counters (ADR-5559 decision 3).
    trigger: FlushTrigger,
    tenant_hash: ravel_types::TenantHash,
    seq: u64,
    identity: ObjectIdentity,
    ingest_hour_bucket: u32,
    flush_open_ns: i64,
    deadline_ns: i64,
    min_ingest_ts_ns: i64,
    max_ingest_ts_ns: i64,
    spans: Vec<NormalizedSpan>,
    /// How many of `spans` were acknowledged in buffered mode.
    buffered_rows: u64,
    /// The buffer's `est_bytes`, which sizes the encode against the write
    /// gate's inline floor.
    input_bytes: u64,
    /// The buffer's `deferred_since_ns`, for the `flush committed` line.
    deferred_since_ns: Option<i64>,
    waiters: Vec<SpanAck>,
    /// The global ingest-byte-budget charges this flush's buffer held (ADR-0069).
    /// Carried into the flush task purely so they are dropped -- and the bytes
    /// refunded -- when the flush's terminal outcome is reached, no earlier.
    charges: Vec<Arc<IngestByteCharge>>,
}

impl SpanFlushCtx {
    /// Runs the full pinned-identity commit sequence for one flush, mirroring
    /// [`crate::shard::FlushCtx::run_flush`] step for step: the serialized RSPAN
    /// object and its blake3 hash are each computed exactly once here and reused
    /// verbatim by every retry (docs/catalog-and-mvcc.md "Pinned flush
    /// identity"). Nothing below may re-serialize, accrete new spans, or re-read
    /// the clock for identity purposes.
    async fn run_flush(&self, pinned: SpanPinnedFlush, grant: PublishGrant) {
        let SpanPinnedFlush {
            trigger,
            tenant_hash,
            seq,
            identity,
            ingest_hour_bucket,
            flush_open_ns,
            deadline_ns,
            min_ingest_ts_ns,
            max_ingest_ts_ns,
            spans,
            buffered_rows,
            input_bytes,
            deferred_since_ns,
            waiters,
            charges,
        } = pinned;

        // The version was chosen at permit grant (ADR-4233 decision 2); with
        // no activation policy it is `WriteVersion::CURRENT`.
        let Ok(write_version) = WriteVersion::new(grant.version()) else {
            self.refuse_compat(tenant_hash, buffered_rows, waiters, grant.unencodable());
            drop(charges);
            return;
        };

        // One pass computes the commit-record fields RspanWriter does not
        // surface after `finish()`: the distinct trace count (the span analogue
        // of series_count, ADR-0041's routing key) and the event-time interval
        // bounds. `spans` is never empty here: the actor's `flush_tenant`
        // returns before spawning for an empty buffer.
        let mut trace_ids: HashSet<[u8; 16]> = HashSet::new();
        let mut min_event_ts_ns = i64::MAX;
        let mut max_event_ts_ns = i64::MIN;
        for span in &spans {
            trace_ids.insert(span.trace_id);
            min_event_ts_ns = min_event_ts_ns.min(span.start_ts_ns);
            max_event_ts_ns = max_event_ts_ns.max(span.end_ts_ns);
        }
        let series_count = trace_ids.len() as u64;
        let sample_count = spans.len() as u64;

        // The encode and its content hash run on the write gate when one is
        // attached (ADR-1702). The job takes the byte charges with the spans and
        // returns them with the object, so they stay held through the permit
        // wait and the encode whether or not this task is still waiting. The
        // wait is bounded by the flush's deadline, as its store calls are.
        let encode = self
            .write_gate
            .encode(WriteSite::SpanFlush, input_bytes, move || {
                let mut writer = RspanWriter::new(RspanConfig::default(), identity)
                    .with_write_version(write_version);
                for span in spans {
                    writer.push(to_rspan_record(span));
                }
                EncodedSpanFlush {
                    encoded: writer.finish().map(|bytes| {
                        let content_hash = *blake3::hash(&bytes).as_bytes();
                        (bytes, content_hash)
                    }),
                    charges,
                }
            });
        let encoded = match self.bound_to_deadline(deadline_ns, encode).await {
            Some(Ok(encoded)) => encoded,
            Some(Err(err)) => {
                // Gate fault: see `GATE_DEADLINE_MESSAGE`.
                self.metrics.record_flush_gate_fault();
                self.lose(tenant_hash, AckedLossCause::GateFault, buffered_rows);
                tracing::error!(
                    shard = self.shard,
                    error = %err,
                    "ravel-ingest: write gate returned no span flush encode result"
                );
                self.ack_waiters(waiters, Err(SpanWriteError::ShardUnavailable));
                return;
            }
            None => {
                // Deadline: see `GATE_DEADLINE_MESSAGE`.
                self.metrics.record_abandoned_queue_deadline();
                self.lose(tenant_hash, AckedLossCause::QueueDeadline, buffered_rows);
                self.ack_waiters(
                    waiters,
                    Err(SpanWriteError::Abandoned(GATE_DEADLINE_MESSAGE.into())),
                );
                return;
            }
        };
        // Held to this flush's terminal outcome (every early `return` below is
        // still inside this scope), then dropped here: that drop is the
        // ADR-0069 budget refund for exactly the bytes this buffer held.
        let _charges = encoded.charges;
        let (bytes, content_hash) = match encoded.encoded {
            Ok(encoded) => encoded,
            Err(e) => {
                self.metrics.record_abandoned_input_rejected();
                self.lose(tenant_hash, AckedLossCause::InputRejected, buffered_rows);
                self.ack_waiters(waiters, Err(SpanWriteError::SegmentBuild(e.to_string())));
                return;
            }
        };
        let data = Bytes::from(bytes);

        let data_key = match keys::data_key(
            &tenant_hash,
            Signal::Spans,
            self.shard,
            self.writer_id,
            self.epoch,
            seq,
            &content_hash,
        ) {
            Ok(k) => k,
            Err(e) => {
                self.metrics.record_abandoned_input_rejected();
                self.lose(tenant_hash, AckedLossCause::InputRejected, buffered_rows);
                self.ack_waiters(waiters, Err(SpanWriteError::SegmentBuild(e.to_string())));
                return;
            }
        };

        // ADR-4233 decision 4: the bucket is fenced before the first PUT of
        // an object above the family's baseline.
        if let Err(refused) = grant
            .ensure_fenced(
                self.store.as_ref(),
                Signal::Spans,
                self.clock.as_ref(),
                self.rng.as_ref(),
                deadline_ns,
            )
            .await
        {
            self.refuse_compat(tenant_hash, buffered_rows, waiters, refused);
            return;
        }

        let mut log = FlushLog::new(
            Signal::Spans,
            self.shard,
            tenant_hash,
            seq,
            self.metrics.slow_lines(),
        );
        match self
            .put_data_object_with_retry(&data_key, data.clone(), deadline_ns, &grant, &mut log)
            .await
        {
            Ok(()) => self.metrics.record_data_put(trigger, data.len() as u64),
            Err(PutAbort::Refused(refused)) => {
                self.refuse_compat(tenant_hash, buffered_rows, waiters, refused);
                return;
            }
            Err(PutAbort::Exhausted) => {
                self.metrics.record_abandoned_retry_exhausted();
                self.lose(tenant_hash, AckedLossCause::RetryExhausted, buffered_rows);
                self.ack_waiters(
                    waiters,
                    Err(SpanWriteError::Abandoned(
                        "data object put exhausted retry budget or exceeded max_flush_lifetime"
                            .into(),
                    )),
                );
                return;
            }
        }

        let record = match record::build(NewCommitRecord {
            tenant_hash,
            signal: Signal::Spans,
            shard: self.shard,
            writer_id: self.writer_id,
            writer_epoch: self.epoch,
            writer_seq: seq,
            object_size: data.len() as u64,
            content_hash,
            sample_count,
            series_count,
            min_event_ts_ns,
            max_event_ts_ns,
            min_ingest_ts_ns,
            max_ingest_ts_ns,
            segment_format_version: u32::from(write_version.number()),
            created_unix_ns: flush_open_ns,
            ingest_hour_bucket,
        }) {
            Ok(r) => r,
            Err(e) => {
                self.metrics.record_abandoned_input_rejected();
                self.lose(tenant_hash, AckedLossCause::InputRejected, buffered_rows);
                self.ack_waiters(waiters, Err(SpanWriteError::SegmentBuild(e.to_string())));
                return;
            }
        };

        match self
            .publish_with_retry(&record, deadline_ns, &grant, &mut log)
            .await
        {
            Ok(token) => {
                // Both PUTs landed: attribute this flush's PUT cost to the
                // tenant (ADR-0076 decision 2, success-time). `tenant_hash` is
                // `Copy` and untouched by the commit-record build above.
                self.metrics.record_flush_puts(tenant_hash);
                self.metrics.acked_rows().record_written(buffered_rows);
                self.ack_waiters(waiters, Ok(token));
                log.committed(CommittedFlush {
                    rows: record.sample_count,
                    input_bytes,
                    trigger,
                    flush_open_ns,
                    deferred_since_ns,
                });
            }
            Err(PutAbort::Refused(refused)) => {
                self.refuse_compat(tenant_hash, buffered_rows, waiters, refused);
            }
            Err(PutAbort::Exhausted) => {
                self.metrics.record_abandoned_retry_exhausted();
                self.lose(tenant_hash, AckedLossCause::RetryExhausted, buffered_rows);
                // NoPublishAfterAbandon is deliberately metrics-shard only (see
                // the same note in `log_shard.rs`): a logs/spans flush in flight
                // when a write times out can land past the seal on correct code,
                // so the property is not evaluated here.
                self.ack_waiters(
                    waiters,
                    Err(SpanWriteError::Abandoned(
                        "commit publish exhausted retry budget or exceeded max_flush_lifetime"
                            .into(),
                    )),
                );
            }
        }
    }

    /// Counts the `buffered_rows` of one dropped flush or buffer of `tenant`
    /// under `cause` (ADR-5479 decision 5).
    fn lose(&self, tenant: TenantHash, cause: AckedLossCause, buffered_rows: u64) {
        self.metrics.acked_rows().record_lost(
            Signal::Spans,
            self.shard,
            tenant,
            cause,
            buffered_rows,
        );
    }

    /// Acks exactly this flush's own waiters with exactly this flush's own
    /// result: `waiters` was moved out of this flush's `SpanTenantBuf` at pin
    /// time and never merged with another flush's.
    fn ack_waiters(&self, waiters: Vec<SpanAck>, result: Result<CommitToken, SpanWriteError>) {
        let ok = result.is_ok();
        self.metrics.record_acks(waiters.len(), ok);
        for waiter in waiters {
            let _ = waiter.send(result.clone());
        }
    }

    /// Abandons a flush whose flush-open deadline already elapsed while it was
    /// queued for a permit, before it took one or attempted any store call
    /// (issue #1739). Its waiters are acked with a retryable `Abandoned` error
    /// and its byte charges are dropped, refunding the ADR-0069 budget.
    fn abandon_in_queue(&self, pinned: SpanPinnedFlush) {
        let SpanPinnedFlush {
            tenant_hash,
            buffered_rows,
            waiters,
            charges,
            ..
        } = pinned;
        self.metrics.record_abandoned_queue_deadline();
        self.lose(tenant_hash, AckedLossCause::QueueDeadline, buffered_rows);
        self.ack_waiters(
            waiters,
            Err(SpanWriteError::Abandoned(
                "flush lifetime elapsed while queued for a shard flush permit".into(),
            )),
        );
        drop(charges);
    }

    /// Abandons a flush granted its permit at or past its pinned ingest hour's
    /// end plus `max_flush_lifetime`, before any store call (ADR-2708 D3). Its
    /// waiters are acked with a retryable `Abandoned` error and its byte
    /// charges are dropped.
    fn abandon_hour_bound(&self, pinned: SpanPinnedFlush) {
        let SpanPinnedFlush {
            tenant_hash,
            buffered_rows,
            waiters,
            charges,
            ..
        } = pinned;
        self.metrics.record_abandoned_hour_bound();
        self.lose(tenant_hash, AckedLossCause::HourBound, buffered_rows);
        self.ack_waiters(
            waiters,
            Err(SpanWriteError::Abandoned(
                "flush permit granted past its ingest hour's flush bound".into(),
            )),
        );
        drop(charges);
    }

    /// Fails a flush the activation policy refused (ADR-4233): counted under
    /// its reason, its `buffered_rows` counted as lost, and its waiters acked
    /// with the refusal. The caller drops the flush's byte charges. The count
    /// is an upper bound for a refusal between commit retries: a commit PUT
    /// whose reply was lost may have landed.
    fn refuse_compat(
        &self,
        tenant_hash: TenantHash,
        buffered_rows: u64,
        waiters: Vec<SpanAck>,
        refused: CompatPublishRefusal,
    ) {
        self.metrics.record_compat_refused(refused.reason());
        self.lose(tenant_hash, AckedLossCause::CompatRefused, buffered_rows);
        warn_publish_refused(Signal::Spans, Some(self.shard), tenant_hash, &refused);
        self.ack_waiters(waiters, Err(SpanWriteError::CompatRefused(refused)));
    }

    /// Abandons a flush the activation policy refused at permit grant, before
    /// any store call, dropping its byte charges.
    fn abandon_compat(&self, pinned: SpanPinnedFlush, refused: CompatPublishRefusal) {
        let SpanPinnedFlush {
            tenant_hash,
            buffered_rows,
            waiters,
            charges,
            ..
        } = pinned;
        self.refuse_compat(tenant_hash, buffered_rows, waiters, refused);
        drop(charges);
    }

    /// Abandons a flush whose version chosen at permit grant sits below the
    /// tenant's format floor (ADR-1746 decision 4), before any store call.
    fn abandon_below_floor(&self, pinned: SpanPinnedFlush, refused: BelowFormatFloor) {
        let SpanPinnedFlush {
            tenant_hash,
            buffered_rows,
            waiters,
            charges,
            ..
        } = pinned;
        warn_flush_refused(Signal::Spans, self.shard, tenant_hash, &refused);
        self.lose(tenant_hash, AckedLossCause::FormatFloor, buffered_rows);
        self.ack_waiters(waiters, Err(SpanWriteError::BelowFormatFloor(refused)));
        drop(charges);
    }

    /// Races `fut` against the remaining budget to `deadline_ns` on the injected
    /// `Clock`, returning `None` if the deadline is already past or elapses
    /// while `fut` is still in flight. Built on `tokio::select!` racing
    /// `self.clock.sleep(..)` rather than `tokio::time::timeout`, so the
    /// deadline stays on the injected clock a test can pin and advance.
    async fn bound_to_deadline<F, T>(&self, deadline_ns: i64, fut: F) -> Option<T>
    where
        F: Future<Output = T>,
    {
        let remaining_ns = deadline_ns.saturating_sub(self.clock.now_ns());
        if remaining_ns <= 0 {
            return None;
        }
        let remaining = Duration::from_nanos(u64::try_from(remaining_ns).unwrap_or(u64::MAX));
        tokio::select! {
            result = fut => Some(result),
            () = self.clock.sleep(remaining) => None,
        }
    }

    /// Retries the data-object PUT on a retryable store error until
    /// `deadline_ns`, or until `put_retry_max_attempts` retries when that sets
    /// a count limit, reusing the pinned `key`/`bytes` on every attempt. Each
    /// attempt is bounded to `deadline_ns` via [`Self::bound_to_deadline`], so
    /// one still running then is treated exactly like the abandonment path.
    /// The activation policy is asked before every attempt (ADR-4233
    /// decision 3).
    async fn put_data_object_with_retry(
        &self,
        key: &str,
        bytes: Bytes,
        deadline_ns: i64,
        grant: &PublishGrant,
        log: &mut FlushLog<'_>,
    ) -> Result<(), PutAbort> {
        let mut attempt: u32 = 0;
        loop {
            grant
                .attempt_when_fresh(self.clock.as_ref(), deadline_ns)
                .await
                .map_err(PutAbort::Refused)?;
            let tally = RequestTally::new();
            let call = tally.scope(publish::put_data_object(
                self.store.as_ref(),
                key,
                bytes.clone(),
            ));
            let started_ns = self.clock.now_ns();
            let outcome = self.bound_to_deadline(deadline_ns, call).await;
            let ended_ns = self.clock.now_ns();
            self.metrics
                .record_flush_store_requests(FlushPut::Data, tally.requests());
            log.call_ended(EndedCall {
                put: FlushPut::Data,
                started_ns,
                ended_ns,
                requests: tally.requests(),
                outcome: outcome_of(&outcome),
            });
            match outcome {
                Some(Ok(())) => return Ok(()),
                Some(Err(PublishError::Store { source, .. })) if source.is_retryable() => {
                    // The deadline ends the retries. A `put_retry_max_attempts`
                    // below `u32::MAX` also limits their count, the first
                    // attempt not included (total attempts = this + 1).
                    if attempt >= self.config.put_retry_max_attempts
                        || self.clock.now_ns() >= deadline_ns
                    {
                        return Err(PutAbort::Exhausted);
                    }
                    self.metrics.record_put_retry();
                    self.backoff_sleep(attempt).await;
                    attempt = attempt.saturating_add(1);
                }
                Some(Err(_)) | None => return Err(PutAbort::Exhausted),
            }
        }
    }

    /// Retries the commit-record PUT under the same bounds as
    /// [`Self::put_data_object_with_retry`], passing `publish` a zero-retry
    /// policy so it attempts once per call and this loop checks `deadline_ns`
    /// between attempts. Includes the pinned-identity
    /// split-brain panic: identity is fixed at flush open, so a split-brain
    /// cannot fire on a benign retry and means the pinning invariant was broken
    /// upstream. The activation policy is asked before every attempt.
    async fn publish_with_retry(
        &self,
        record: &CommitRecord,
        deadline_ns: i64,
        grant: &PublishGrant,
        log: &mut FlushLog<'_>,
    ) -> Result<CommitToken, PutAbort> {
        let single_attempt = RetryPolicy {
            max_attempts: 0,
            base_delay: self.config.put_retry_base_delay,
            max_delay: self.config.put_retry_max_delay,
        };
        let mut attempt: u32 = 0;
        loop {
            grant
                .attempt_when_fresh(self.clock.as_ref(), deadline_ns)
                .await
                .map_err(PutAbort::Refused)?;
            let tally = RequestTally::new();
            let call = tally.scope(publish::publish_deferring_evidence(
                self.store.as_ref(),
                record,
                &single_attempt,
            ));
            let started_ns = self.clock.now_ns();
            let outcome = self.bound_to_deadline(deadline_ns, call).await;
            let ended_ns = self.clock.now_ns();
            self.metrics
                .record_flush_store_requests(FlushPut::Commit, tally.requests());
            log.call_ended(EndedCall {
                put: FlushPut::Commit,
                started_ns,
                ended_ns,
                requests: tally.requests(),
                outcome: outcome_of(&outcome),
            });
            match outcome {
                Some(Ok(token)) => {
                    // After the race, so the instrumented build's evidence
                    // read cannot abandon a landed commit, and bounded so it
                    // cannot hold the ack either.
                    publish::assert_commit_has_data_unless(self.store.as_ref(), record, || {
                        self.clock.sleep(publish::EVIDENCE_HEAD_TIMEOUT)
                    })
                    .await;
                    return Ok(token);
                }
                Some(Err(PublishError::SplitBrain { this, stored })) => {
                    panic!(
                        "ravel-ingest: fatal split-brain on pinned span flush identity: this={this} stored={stored}"
                    );
                }
                Some(Err(PublishError::Store { source, .. })) if source.is_retryable() => {
                    // Same bounds as `put_data_object_with_retry`: the deadline,
                    // and a count only below `u32::MAX`.
                    if attempt >= self.config.put_retry_max_attempts
                        || self.clock.now_ns() >= deadline_ns
                    {
                        return Err(PutAbort::Exhausted);
                    }
                    self.metrics.record_put_retry();
                    self.backoff_sleep(attempt).await;
                    attempt = attempt.saturating_add(1);
                }
                Some(Err(_)) | None => return Err(PutAbort::Exhausted),
            }
        }
    }

    async fn backoff_sleep(&self, attempt: u32) {
        let shift = attempt.min(20);
        let exp = self
            .config
            .put_retry_base_delay
            .saturating_mul(1u32 << shift);
        let capped = exp.min(self.config.put_retry_max_delay);
        let capped_ms = u64::try_from(capped.as_millis()).unwrap_or(u64::MAX);
        let jittered_ms = self.rng.jitter_ms(capped_ms);
        // Route the backoff wait through the injected `Clock`, not the tokio
        // timer, so retry timing shares the one clock the rest of the flush path
        // already uses (`bound_to_deadline`) and a test can drive it
        // deterministically by advancing that clock, with no real sleep.
        self.clock.sleep(Duration::from_millis(jittered_ms)).await;
    }
}

/// Handles one reaped flush task's outcome. A panic inside
/// [`SpanFlushCtx::run_flush`] (the `SplitBrain` panic on a broken pinning
/// invariant, or any other) must still take this shard actor down with it:
/// resuming the unwind here propagates it out of `run()`'s own task, which
/// drops this actor (and `rx` with it), so the router observes the closed
/// mailbox and reports `ShardUnavailable`. A task ending by cancellation (never
/// triggered in today's code; `flushes` is never explicitly aborted) is merely
/// logged, since it carries no panic payload to propagate.
fn handle_flush_join_result(shard: u32, result: Result<(), JoinError>) {
    if let Err(join_err) = result {
        if join_err.is_panic() {
            std::panic::resume_unwind(join_err.into_panic());
        }
        tracing::error!(
            shard,
            error = %join_err,
            "ravel-ingest: span flush task ended abnormally (cancelled)"
        );
    }
}

/// RAII in-flight-flush accounting, the span-pipeline counterpart of
/// [`crate::shard`]'s guard. [`InFlightFlushGuard::new`] is the only way to
/// construct one and it performs the `+1`; `Drop` performs the `-1`. Pairing
/// them in one value is what keeps the gauge unbiased: an increment written as
/// a separate statement inside the spawned task never runs for a task dropped
/// before its first poll (a `JoinSet` dropped with tasks still queued, when the
/// actor unwinds out of `handle_flush_join_result` or the router drops the
/// actor), while dropping that task's future still fires the `Drop`. The gauge
/// clamps at 0 on read so nothing underflows, but the negative bias would
/// persist in that shard index's entry of the shared [`SpanIngestMetrics`] map
/// for the process lifetime: entries are never removed, and every shard-actor
/// set (one per active `shard_count`, ADR-0052) records into the same entry
/// for a given index, so an entry biased to -2 would report 0 in flight while
/// two real flushes ran on another set's actor at that index.
///
/// The guard is constructed on the actor, in the same non-awaiting region that
/// moves the buffer into the flush task, so the gauge counts a flush from the
/// moment its memory leaves the actor: a task still waiting for a permit holds
/// its buffer and its ADR-0069 byte charge exactly as an executing one does, and
/// that memory is what ADR-0067's in-flight consequence is about.
struct InFlightFlushGuard {
    metrics: Arc<SpanIngestMetrics>,
    shard: u32,
}

impl InFlightFlushGuard {
    fn new(metrics: Arc<SpanIngestMetrics>, shard: u32) -> Self {
        metrics.record_inflight_flush_delta(shard, 1);
        InFlightFlushGuard { metrics, shard }
    }
}

impl Drop for InFlightFlushGuard {
    fn drop(&mut self) {
        self.metrics.record_inflight_flush_delta(self.shard, -1);
    }
}

pub(crate) struct SpanShardActor {
    shard: u32,
    writer_id: Uuid,
    epoch: u64,
    next_seq: u64,
    /// Per-writer monotonic floor for the flush-open stamp (ADR-1307): every
    /// reading is raised to this value and this value advances to the result,
    /// so [`SpanShardActor::monotonic_flush_open_ns`] never returns below a
    /// stamp already committed by this writer. In-process state only, never
    /// persisted: it resets to 0 on restart by construction (a fresh actor
    /// starts the floor at 0). The guarantee is therefore per-process; ADR-1307
    /// records the cross-restart limitation.
    last_flush_open_ns: i64,
    clock: Arc<dyn Clock>,
    config: IngestConfig,
    metrics: Arc<SpanIngestMetrics>,
    /// Immutable bundle handed by `Arc::clone` to every spawned flush task
    /// (ADR-0067 decision 1).
    ctx: Arc<SpanFlushCtx>,
    /// Bounds concurrently in-flight flush tasks (ADR-0067 decision 2). The
    /// shard's one FIFO flush semaphore.
    semaphore: Arc<Semaphore>,
    /// Each tenant's flush share on this shard (ADR-2708 D3).
    shares: TenantFlushShares,
    /// Tracks spawned flush tasks so `join_all_flushes` can await durability
    /// before `FlushNow`/`Shutdown`/the channel-close drain return, and so the
    /// actor loop can opportunistically reap finished ones.
    flushes: JoinSet<()>,
    /// The arrivals of `flushes`, and the oldest arrival this actor publishes
    /// over them and `tenants`.
    unwritten: ShardUnwritten,
    rx: mpsc::Receiver<SpanShardMsg>,
    tenants: HashMap<TenantId, SpanTenantBuf>,
    /// The configured ADR-0069 ceiling, shared live with the router so the
    /// per-buffer memory backstop is a fraction of the limit the operator set.
    /// Read at trigger time rather than resolved once, because the router
    /// installs the budget after the actors are spawned.
    backstop_ceiling: BufferBudgetCeiling,
    /// [`IngestConfig::flush_deferral_cap_ns`], resolved once.
    deferral_cap_ns: i64,
    /// The earliest `deferred_since_ns` across `tenants`, `None` when no buffer
    /// is deferred. Lowered on every refusal and recomputed after each age
    /// tick and drain, so between those it can only read older than the
    /// truth, which errs toward refusing an append rather than accepting one.
    /// Published to `cap_flag` on every change.
    oldest_deferral_ns: Option<i64>,
    /// This shard's at-cap flag, shared with the router's `SpanShardHandle`
    /// so the router refuses a write to a shard at the deferral cap before
    /// enqueue, buffered mode included.
    cap_flag: DeferralCapFlag,
    /// The router's generation state, for the scan-set check at flush open
    /// and the hand-back it may lead to (ADR-1642 scan-set amendment).
    scope: Arc<dyn FlushScope<SpanShardMsg>>,
    /// See [`crate::shard`]'s `ShardActor::handing_back`.
    handing_back: bool,
    /// See [`crate::shard`]'s `ShardActor::in_place_warnings`.
    in_place_warnings: InPlaceWarnings,
    /// See [`crate::shard`]'s `ShardActor::mismatch_in_place`.
    mismatch_in_place: bool,
    /// See [`crate::shard`]'s `ShardActor::drain_rereads`.
    drain_rereads: Option<HashSet<TenantHash>>,
}

impl SpanShardActor {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        shard: u32,
        writer_id: Uuid,
        epoch: u64,
        store: Arc<dyn ObjectStoreBackend>,
        clock: Arc<dyn Clock>,
        rng: Arc<dyn RngSource>,
        config: IngestConfig,
        metrics: Arc<SpanIngestMetrics>,
        rx: mpsc::Receiver<SpanShardMsg>,
        backstop_ceiling: BufferBudgetCeiling,
        cap_flag: DeferralCapFlag,
        scope: Arc<dyn FlushScope<SpanShardMsg>>,
        write_gate: WriteGateSlot,
    ) -> Self {
        cap_flag.publish(None, clock.now_ns());
        let unwritten = metrics.unwritten_arrivals().actor();
        let ctx = Arc::new(SpanFlushCtx {
            shard,
            writer_id,
            epoch,
            store,
            clock: Arc::clone(&clock),
            rng,
            config,
            metrics: Arc::clone(&metrics),
            write_gate,
        });
        SpanShardActor {
            shard,
            writer_id,
            epoch,
            next_seq: 0,
            last_flush_open_ns: 0,
            clock,
            config,
            metrics,
            ctx,
            semaphore: Arc::new(Semaphore::new(config.max_inflight_flushes as usize)),
            shares: TenantFlushShares::new(config.flush_share_per_tenant()),
            flushes: JoinSet::new(),
            unwritten,
            rx,
            tenants: HashMap::new(),
            backstop_ceiling,
            deferral_cap_ns: config.flush_deferral_cap_ns(),
            oldest_deferral_ns: None,
            cap_flag,
            scope,
            handing_back: false,
            in_place_warnings: InPlaceWarnings::default(),
            mismatch_in_place: false,
            drain_rereads: None,
        }
    }

    pub(crate) async fn run(mut self) {
        // Dropped after every other local and before `self`, so a return or a
        // panic clears this actor's deferral before its mailbox closes.
        let _clear_cap_on_exit = self.cap_flag.clear_on_exit();
        // The flush-tick cadence runs on the injected `Clock`, not the tokio
        // timer, exactly as [`crate::log_shard`] does it: age-based flush
        // timing shares the one clock the age check itself reads, so a test
        // that advances the injected clock past `max_flush_delay` drives a
        // flush tick deterministically with no real sleep.
        let clock = Arc::clone(&self.clock);
        let flush_tick_ns =
            i64::try_from(self.config.effective_flush_tick().as_nanos()).unwrap_or(i64::MAX);
        let mut next_tick_ns = clock.now_ns().saturating_add(flush_tick_ns);
        loop {
            let until_ns = next_tick_ns.saturating_sub(clock.now_ns()).max(0);
            let until = Duration::from_nanos(u64::try_from(until_ns).unwrap_or(u64::MAX));
            tokio::select! {
                msg = self.rx.recv() => {
                    match msg {
                        Some(SpanShardMsg::Write { tenant, spans, ack, charge, arrival }) => {
                            // Per-shard skew (issue #865, ADR-1692): time the
                            // serial on-actor section only, matching
                            // `crate::shard`'s own on-actor span.
                            let started_ns = self.clock.now_ns();
                            self.handle_write(tenant, spans, ack, charge, arrival).await;
                            let on_actor_ns =
                                self.clock.now_ns().saturating_sub(started_ns).max(0) as u64;
                            self.metrics.record_shard_processed(self.shard, on_actor_ns);
                        }
                        Some(SpanShardMsg::HandBack {
                            tenant,
                            spans,
                            acked,
                            charges,
                            arrival,
                            unwritten,
                        }) => {
                            self.handle_hand_back(tenant, spans, acked, charges, arrival)
                                .await;
                            self.unwritten.take_over(unwritten);
                        }
                        Some(SpanShardMsg::FlushNow { done }) => {
                            // Not a teardown: this arm does not break, so the
                            // actor keeps running and anything the drain could
                            // not stamp is retried by a later trigger.
                            self.flush_all(FlushTrigger::Manual, DrainIntent::Retryable)
                                .await;
                            let _ = done.send(());
                        }
                        Some(SpanShardMsg::Shutdown { done }) => {
                            let unprocessed = self.close_mailbox().await;
                            self.flush_all(FlushTrigger::Manual, DrainIntent::Teardown)
                                .await;
                            // No write can be queued behind `Shutdown`: only
                            // `SpanIngestRouter::shutdown(self)` sends it, and
                            // it owns the router every `submit` borrows.
                            drop(unprocessed);
                            let _ = done.send(());
                            break;
                        }
                        None => {
                            // Every sender was dropped without an explicit
                            // shutdown. A graceful teardown is not a crash, and
                            // buffered spans are only permitted to be lost to a
                            // crash (docs/consistency-model.md), so flush before
                            // breaking; log first so the close is observable
                            // even if the flush is abandoned.
                            if !self.tenants.is_empty() {
                                let (tenant_count, buffered_spans) = self.buffered_summary();
                                tracing::warn!(
                                    shard = self.shard,
                                    tenant_count,
                                    buffered_spans,
                                    "span shard actor channel closed without shutdown; \
                                     flushing buffered tenants before stopping"
                                );
                            }
                            self.flush_all(FlushTrigger::Manual, DrainIntent::Teardown)
                                .await;
                            break;
                        }
                    }
                }
                _ = clock.sleep(until) => {
                    self.flush_aged().await;
                    next_tick_ns = clock.now_ns().saturating_add(flush_tick_ns);
                }
                Some(result) = self.flushes.join_next_with_id(), if !self.flushes.is_empty() => {
                    self.flush_reaped(result);
                    self.shares.prune();
                    self.flush_arrival_pending().await;
                    self.record_queued_flushes();
                }
            }
        }
    }

    /// Closes this actor's mailbox before its teardown flush and absorbs every
    /// hand-back already queued; see `shard::ShardActor::close_mailbox`.
    async fn close_mailbox(&mut self) -> Vec<SpanShardMsg> {
        self.rx.close();
        let mut unprocessed = Vec::new();
        while let Some(msg) = self.rx.recv().await {
            match msg {
                SpanShardMsg::HandBack {
                    tenant,
                    spans,
                    acked,
                    charges,
                    arrival,
                    unwritten,
                } => {
                    self.absorb_spans(&tenant, spans, acked, charges, arrival);
                    self.unwritten.take_over(unwritten);
                }
                other => unprocessed.push(other),
            }
        }
        unprocessed
    }

    async fn handle_write(
        &mut self,
        tenant: TenantId,
        spans: Vec<NormalizedSpan>,
        mut ack: Option<SpanAck>,
        charge: Option<Arc<IngestByteCharge>>,
        arrival: bool,
    ) {
        if spans.is_empty() && ack.is_none() {
            // Nothing buffered: dropping `charge` here refunds its bytes.
            return;
        }
        let arrival_ns = self.clock.now_ns();
        if self.refuse_at_deferral_cap(&mut ack, arrival_ns) {
            return;
        }
        let spans_len = spans.len() as u64;

        let buf = self.tenants.entry(tenant.clone()).or_default();
        let bytes_added = buf.merge(spans, ack.is_none(), arrival_ns);
        // The spans are now buffered: hold their budget charge with the buffer
        // until it flushes (ADR-0069).
        if let Some(charge) = charge {
            buf.charges.push(charge);
        }
        if let Some(ack) = ack {
            buf.waiters.push(ack);
        }
        self.metrics.record_buffered(bytes_added as u64, spans_len);
        self.unwritten.arrived(arrival_ns);

        let should_flush = self
            .tenants
            .get(&tenant)
            .map(|b| {
                size_trigger_fires(
                    b.flush_est_bytes,
                    b.est_bytes,
                    &self.config,
                    self.backstop_ceiling.get(),
                )
            })
            .unwrap_or(false);
        if should_flush {
            if let Some(buf) = self.take_for_flush(&tenant) {
                self.flush_tenant(tenant, buf, FlushTrigger::Size, LagCheck::Enforced)
                    .await;
            }
        } else if arrival {
            self.open_arrival_flush(tenant).await;
        }
    }

    /// Merges spans another shard handed back at flush open (ADR-1642 scan-set
    /// amendment), the span counterpart of
    /// `shard::ShardActor::handle_hand_back`: no deferral-cap refusal, their
    /// charges join this buffer's, and their arrival bookkeeping widens it.
    async fn handle_hand_back(
        &mut self,
        tenant: TenantId,
        spans: Vec<NormalizedSpan>,
        acked: AckedRuns,
        charges: Vec<Arc<IngestByteCharge>>,
        arrival: HandBackArrival,
    ) {
        let buf = self.absorb_spans(&tenant, spans, acked, charges, arrival);
        let (flush_est_bytes, est_bytes) = (buf.flush_est_bytes, buf.est_bytes);
        let should_flush = size_trigger_fires(
            flush_est_bytes,
            est_bytes,
            &self.config,
            self.backstop_ceiling.get(),
        );
        if should_flush && let Some(buf) = self.take_for_flush(&tenant) {
            self.flush_tenant(tenant, buf, FlushTrigger::Size, LagCheck::Enforced)
                .await;
        }
    }

    /// Merges spans that are already admitted and charged into `tenant`'s
    /// buffer: a hand-back arriving here, or spans a failed hand-back send
    /// returned to this shard.
    fn absorb_spans(
        &mut self,
        tenant: &TenantId,
        spans: Vec<NormalizedSpan>,
        acked: AckedRuns,
        charges: Vec<Arc<IngestByteCharge>>,
        arrival: HandBackArrival,
    ) -> &mut SpanTenantBuf {
        let buf = self.tenants.entry(tenant.clone()).or_default();
        buf.absorb(spans, acked, charges, arrival);
        buf
    }

    /// Hands `buf`'s spans to the shards of the `count`-shard set that
    /// `shard_for_span` routes them to, the span counterpart of
    /// `shard::ShardActor::hand_back`: every target's liveness first, the
    /// buffer back untouched if one is not live, then strict waiters answered
    /// `Abandoned` and a clone of every charge to each target. A failed send
    /// returns its spans and charges in [`HandedBack::kept`], as in the
    /// metrics actor, and so does a full mailbox on a send that may not wait.
    async fn hand_back(
        &mut self,
        tenant: &TenantId,
        mut buf: SpanTenantBuf,
        count: u32,
        reason: HandBackReason,
    ) -> HandedBack<SpanTenantBuf> {
        let mut targets: Vec<u32> = buf
            .spans
            .iter()
            .map(|s| shard_for_span(&s.trace_id, count))
            .collect();
        targets.sort_unstable();
        targets.dedup();
        let mut senders = Vec::with_capacity(targets.len());
        for &target in &targets {
            match self.scope.live_sender(count, target) {
                Some(tx) => senders.push(tx),
                None => {
                    return HandedBack {
                        delivered: false,
                        kept: Some(buf),
                        target_dead: true,
                    };
                }
            }
        }

        let waiters = std::mem::take(&mut buf.waiters);
        self.ctx.ack_waiters(
            waiters,
            Err(SpanWriteError::Abandoned(reason.abandoned_message().into())),
        );
        let SpanTenantBuf {
            spans,
            acked,
            oldest_arrival_ns,
            min_ingest_ts_ns,
            max_ingest_ts_ns,
            charges,
            deferred_since_ns,
            hand_back_blocked,
            mismatch_held_since_ns,
            ..
        } = buf;
        let arrival = HandBackArrival {
            oldest_arrival_ns,
            min_ingest_ts_ns,
            max_ingest_ts_ns,
        };
        let mut by_target: HashMap<u32, (Vec<NormalizedSpan>, AckedRuns)> = HashMap::new();
        let mut row_flags = acked.row_flags();
        for span in spans {
            let (part, part_acked) = by_target
                .entry(shard_for_span(&span.trace_id, count))
                .or_default();
            part.push(span);
            // The runs cover every span, so there is a flag for each; driven
            // by the spans, a missing one could cost a count and not a span.
            part_acked.push(1, row_flags.next().unwrap_or(false));
        }
        let wait = self.scope.may_wait_on(count);
        let mut delivered = false;
        let mut kept: Option<SpanTenantBuf> = None;
        let mut target_dead = false;
        for (target, tx) in targets.into_iter().zip(senders) {
            let (spans, acked) = by_target.remove(&target).unwrap_or_default();
            let unwritten = self
                .metrics
                .unwritten_arrivals()
                .hand_over(oldest_arrival_ns, acked.buffered_rows() > 0);
            let msg = SpanShardMsg::HandBack {
                tenant: tenant.clone(),
                spans,
                acked,
                charges: charges.clone(),
                arrival,
                unwritten,
            };
            let Err(refused) = send_hand_back(&tx, msg, wait).await else {
                delivered = true;
                continue;
            };
            target_dead |= refused.closed;
            let SpanShardMsg::HandBack {
                spans,
                acked,
                charges: returned,
                unwritten,
                ..
            } = refused.msg
            else {
                continue;
            };
            unwritten.returned();
            let charges = if kept.is_some() { Vec::new() } else { returned };
            kept.get_or_insert_with(|| SpanTenantBuf {
                deferred_since_ns,
                hand_back_blocked,
                mismatch_held_since_ns,
                ..SpanTenantBuf::default()
            })
            .absorb(spans, acked, charges, arrival);
        }
        HandedBack {
            delivered,
            kept,
            target_dead,
        }
    }

    /// The scan-set check at flush open, re-reading an untrusted view once per
    /// drain and never waiting on the store outside one; see
    /// `shard::ShardActor::scan_check`.
    async fn scan_check(
        &mut self,
        tenant: TenantHash,
        hour: u32,
        now_ns: i64,
        hold: &mut StaleViewHold,
        lag_check: LagCheck,
    ) -> ScanCheck {
        let verdict = self.scope.check(tenant, self.shard, hour, now_ns);
        if verdict != ScanCheck::Unknown
            || !self
                .drain_rereads
                .as_mut()
                .is_some_and(|reread| reread.insert(tenant))
            || hold.advance(
                self.scope.as_ref(),
                tenant,
                now_ns,
                self.config.max_flush_lifetime,
                matches!(lag_check, LagCheck::Enforced),
            ) == HoldState::Drop
        {
            return verdict;
        }
        reread_and_check(
            self.scope.as_ref(),
            self.clock.as_ref(),
            self.config.max_flush_lifetime,
            tenant,
            self.shard,
            hour,
            now_ns,
        )
        .await
    }

    /// Whether a flush on a generation view this router cannot trust stays
    /// unopened, its buffer kept whole for a later trigger; see
    /// `shard::ShardActor::keeps_unconfirmed_flush`.
    fn keeps_unconfirmed_flush(&self, lag_check: LagCheck, reason: &str) -> bool {
        if matches!(lag_check, LagCheck::Enforced) {
            return true;
        }
        tracing::warn!(
            signal = ?Signal::Spans,
            shard = self.shard,
            reason,
            "ravel-ingest: teardown bypass pass: writing a flush in place although it could \
             not be confirmed inside the read-side scan set"
        );
        false
    }

    /// Drops a buffer held closed on an untrusted generation view for
    /// `max_flush_lifetime` once a read issued after the hold was spent
    /// failed, or `max_flush_lifetime` more passed with no read confirming the
    /// view, or a teardown drain did not confirm it; see `shard::ShardActor::drop_stale_view_flush`.
    fn drop_stale_view_flush(
        &self,
        tenant_hash: TenantHash,
        buf: SpanTenantBuf,
        lag_check: LagCheck,
    ) {
        self.metrics.record_abandoned_stale_provisioning();
        self.ctx.lose(
            tenant_hash,
            AckedLossCause::StaleProvisioning,
            buf.acked.buffered_rows(),
        );
        tracing::error!(
            signal = ?Signal::Spans,
            shard = self.shard,
            tenant_hash = %tenant_hash.to_hex(),
            rows = buf.spans.len(),
            bytes = buf.est_bytes,
            teardown = !matches!(lag_check, LagCheck::Enforced),
            "ravel-ingest: dropping a flush held closed for max_flush_lifetime on a provisioning \
             view this router cannot trust: a read issued after the hold was spent failed, or \
             max_flush_lifetime more passed with no read confirming the view, or a teardown \
             drain did not confirm it; its spans are not written"
        );
        self.ctx.ack_waiters(
            buf.waiters,
            Err(SpanWriteError::Abandoned(STALE_VIEW_ABANDONED.into())),
        );
    }

    /// A buffer with a strict-mode waiter, or one whose flush would write at
    /// least `min_flush_bytes` of object,
    /// already justifies a PUT on the fast `max_flush_delay` clock; anything
    /// else is idle and waits for the slower `max_flush_delay_idle` instead
    /// (ADR-0051 section 7), or, below a non-zero `idle_flush_byte_floor`, for
    /// the sub-floor hold, `max_flush_lifetime` less one `effective_flush_tick()`
    /// (ADR-1737, [`idle_age_threshold`]). "Worth a PUT"
    /// is a claim about the object, so this
    /// reads the object-bytes estimate, not the buffered-memory charge (issue
    /// #1305). Strict-mode ack latency is unaffected:
    /// a strict write always leaves `waiters` non-empty for its whole flush
    /// window. Returns the trigger to record alongside the threshold.
    fn age_threshold_ns(&self, buf: &SpanTenantBuf) -> (i64, FlushTrigger) {
        let has_priority =
            !buf.waiters.is_empty() || buf.flush_est_bytes >= self.config.min_flush_bytes;
        if has_priority {
            (
                duration_nanos_saturating(self.config.max_flush_delay),
                FlushTrigger::Age,
            )
        } else {
            idle_age_threshold(buf.flush_est_bytes, &self.config)
        }
    }

    /// Fires every due age trigger, deferred buffers first and oldest deferral
    /// first, exactly as [`crate::shard`]'s `ShardActor::flush_aged` does.
    async fn flush_aged(&mut self) {
        let now = self.clock.now_ns();
        let mut due: Vec<(i64, i64, TenantId, FlushTrigger)> = self
            .tenants
            .iter()
            .filter_map(|(tenant, buf)| {
                let oldest = buf.oldest_arrival_ns?;
                let (threshold_ns, trigger) = self.age_threshold_ns(buf);
                (buf.deferred_since_ns.is_some() || now.saturating_sub(oldest) >= threshold_ns)
                    .then(|| {
                        let since = buf.deferred_since_ns.unwrap_or(i64::MAX);
                        (since, oldest, tenant.clone(), trigger)
                    })
            })
            .collect();
        due.sort_unstable_by_key(|(since, oldest, ..)| (*since, *oldest));
        for (_, _, tenant, trigger) in due {
            if let Some(buf) = self.take_for_flush(&tenant) {
                self.flush_tenant(tenant, buf, trigger, LagCheck::Enforced)
                    .await;
            }
        }
        self.refresh_oldest_deferral();
        self.publish_unwritten();
    }

    /// The span counterpart of `crate::shard::ShardActor::take_for_flush`.
    fn take_for_flush(&mut self, tenant: &TenantId) -> Option<SpanTenantBuf> {
        let mut buf = self.tenants.remove(tenant)?;
        buf.arrival_pending = false;
        Some(buf)
    }

    /// The span counterpart of `crate::shard::ShardActor::open_arrival_flush`.
    async fn open_arrival_flush(&mut self, tenant: TenantId) {
        if self.shares.in_flight(tenant.hash()) == 0 {
            if let Some(buf) = self.take_for_flush(&tenant) {
                self.flush_tenant(tenant, buf, FlushTrigger::Arrival, LagCheck::Enforced)
                    .await;
            }
        } else if let Some(buf) = self.tenants.get_mut(&tenant) {
            buf.arrival_pending = true;
            self.metrics.record_arrival_coalesced();
        }
    }

    /// Opens the flush of every buffer a strict-arrival write marked pending
    /// whose tenant now has no flush in flight, in [`Self::flush_aged`]'s
    /// order. The scan is over buffers the actor already holds, so it costs
    /// the tenant count per reap and nothing per write.
    async fn flush_arrival_pending(&mut self) {
        let mut due: Vec<(i64, i64, TenantId)> = self
            .tenants
            .iter()
            .filter(|(tenant, buf)| {
                buf.arrival_pending
                    && !buf.waiters.is_empty()
                    && self.shares.in_flight(tenant.hash()) == 0
            })
            .map(|(tenant, buf)| {
                (
                    buf.deferred_since_ns.unwrap_or(i64::MAX),
                    buf.oldest_arrival_ns.unwrap_or(i64::MAX),
                    tenant.clone(),
                )
            })
            .collect();
        if due.is_empty() {
            return;
        }
        due.sort_unstable_by_key(|(since, oldest, _)| (*since, *oldest));
        for (_, _, tenant) in due {
            if let Some(buf) = self.take_for_flush(&tenant) {
                self.flush_tenant(tenant, buf, FlushTrigger::Arrival, LagCheck::Enforced)
                    .await;
            }
        }
        self.refresh_oldest_deferral();
    }

    /// Answers a strict-mode write with [`SpanWriteError::DeferralCapReached`],
    /// taking its ack, when a deferred flush on this shard has reached the
    /// deferral cap; the router refuses such a write before enqueue, and this
    /// catches one enqueued before the shard reached the cap. The caller
    /// returns on `true`, dropping the write's charge, which refunds it. A
    /// buffered-mode write carries no ack because the router already
    /// acknowledged it, so it is never refused here.
    fn refuse_at_deferral_cap(&self, ack: &mut Option<SpanAck>, now_ns: i64) -> bool {
        let reached = self
            .oldest_deferral_ns
            .is_some_and(|since| deferral_cap_reached(since, now_ns, self.deferral_cap_ns));
        match ack.take() {
            Some(ack) if reached => {
                self.metrics.record_deferral_cap_refused();
                self.cap_flag.note_refusal(Signal::Spans, self.shard);
                self.ctx
                    .ack_waiters(vec![ack], Err(SpanWriteError::DeferralCapReached));
                true
            }
            other => {
                *ack = other;
                false
            }
        }
    }

    /// Recomputes `oldest_deferral_ns` from the buffers, clearing it once every
    /// deferred flush has opened, and publishes it to the router.
    fn refresh_oldest_deferral(&mut self) {
        self.oldest_deferral_ns = self
            .tenants
            .values()
            .filter_map(|buf| buf.deferred_since_ns)
            .min();
        self.cap_flag
            .publish(self.oldest_deferral_ns, self.clock.now_ns());
    }

    /// Returns `(tenant_count, buffered_span_count)` across every buffered
    /// tenant, for the channel-close log line.
    fn buffered_summary(&self) -> (usize, u64) {
        let spans: u64 = self
            .tenants
            .values()
            .map(|buf| buf.spans.len() as u64)
            .sum();
        (self.tenants.len(), spans)
    }

    /// Drains every buffered tenant, then awaits durability (ADR-1307 finding
    /// F1). A clock-refused flush re-buffers its tenant (`flush_tenant`'s
    /// `RegressionRefused` arm), so a single snapshot of the key set is not
    /// exhaustive: a tenant re-inserted after the snapshot consumed its key
    /// would never be retried in this call. On the `Shutdown` and channel-close
    /// paths there is no later actor tick to retry it, so the re-buffered
    /// tenant would drop on teardown -- the exact loss the channel-close arm
    /// forbids. Retry over fresh snapshots until the map empties, bounded by
    /// [`MAX_FLUSH_ALL_PASSES`]. A *regression* refusal (ADR-1307) re-anchors
    /// the monotonic floor to the raw reading, so the next pass stamps it and
    /// proceeds; for that refusal the bound only guards a pathological clock
    /// stepping back on every reading.
    ///
    /// A *lag* refusal (ADR-1685) re-anchors nothing, so the bound is what ends
    /// the enforced loop and a [`DrainIntent::Teardown`] then keeps making
    /// passes with [`LagCheck::BypassedAtTeardown`] while tenants remain, under
    /// the same bound, rather than strand acknowledged buffered-mode rows; see
    /// [`MAX_FLUSH_ALL_PASSES`] for why those passes are a loop, and the
    /// ADR-1685 teardown amendment for what teardown residue takes.
    /// [`DrainIntent::Retryable`] never bypasses: its
    /// actor keeps running, so a later trigger retries once the host clock
    /// converges.
    ///
    /// Residue left by the bounds is never dropped silently, but it is only a
    /// durability defect when nothing will retry it, so `intent` decides how it
    /// is reported: an ERROR and the `flush_all_residue_tenants` bump on a
    /// [`DrainIntent::Teardown`], a WARN on [`DrainIntent::Retryable`], where
    /// the residue is still in the tenant map with its arrival bookkeeping and
    /// the actor is still running to flush it.
    ///
    /// Spans a generation-mismatch hand-back returned from a full mailbox
    /// get one last pass that writes them in place, and can still be left
    /// buffered by the cases `shard::ShardActor::flush_all` names.
    async fn flush_all(&mut self, trigger: FlushTrigger, intent: DrainIntent) {
        self.drain_rereads = Some(HashSet::new());
        let mut passes = 0;
        while !self.tenants.is_empty() && passes < MAX_FLUSH_ALL_PASSES {
            self.flush_all_pass(trigger, LagCheck::Enforced).await;
            passes += 1;
            if self.holds_mismatch_rows() {
                tokio::task::yield_now().await;
            }
        }
        if matches!(intent, DrainIntent::Retryable) && self.holds_mismatch_rows() {
            self.mismatch_in_place = true;
            let held: Vec<TenantId> = self
                .tenants
                .iter()
                .filter(|(_, buf)| buf.mismatch_held_since_ns.is_some())
                .map(|(tenant, _)| tenant.clone())
                .collect();
            for tenant in held {
                if let Some(buf) = self.take_for_flush(&tenant) {
                    self.flush_tenant(tenant, buf, trigger, LagCheck::Enforced)
                        .await;
                }
            }
            self.mismatch_in_place = false;
        }
        let mut bypass_passes = 0;
        if matches!(intent, DrainIntent::Teardown) {
            while !self.tenants.is_empty() && bypass_passes < MAX_FLUSH_ALL_PASSES {
                self.flush_all_pass(trigger, LagCheck::BypassedAtTeardown)
                    .await;
                bypass_passes += 1;
            }
        }
        if !self.tenants.is_empty() {
            let (tenant_count, buffered_spans) = self.buffered_summary();
            match intent {
                DrainIntent::Teardown => {
                    self.metrics.record_flush_all_residue(tenant_count as u64);
                    for (tenant, buf) in &self.tenants {
                        self.ctx.lose(
                            tenant.hash(),
                            AckedLossCause::ShutdownResidue,
                            buf.acked.buffered_rows(),
                        );
                    }
                    tracing::error!(
                        shard = self.shard,
                        tenant_count,
                        buffered_spans,
                        passes,
                        bypass_passes,
                        "ravel-ingest: flush_all left buffered tenants unflushed after \
                         exhausting retry passes; acknowledged buffered-mode rows lost \
                         on this graceful drain"
                    );
                }
                DrainIntent::Retryable => {
                    tracing::warn!(
                        shard = self.shard,
                        tenant_count,
                        buffered_spans,
                        passes,
                        "ravel-ingest: flush_all left buffered tenants unflushed after \
                         exhausting retry passes; the actor keeps running and these \
                         tenants stay buffered, so the next trigger (age tick or \
                         explicit flush) retries them"
                    );
                }
            }
        }
        self.drain_rereads = None;
        self.join_all_flushes().await;
        self.refresh_oldest_deferral();
        match intent {
            DrainIntent::Retryable => self.publish_unwritten(),
            DrainIntent::Teardown => self.unwritten.drained(),
        }
    }

    /// Whether a buffer still holds spans a generation-mismatch hand-back
    /// left undelivered.
    fn holds_mismatch_rows(&self) -> bool {
        self.tenants
            .values()
            .any(|buf| buf.mismatch_held_since_ns.is_some())
    }

    /// One drain pass: a fresh snapshot of the buffered tenant keys, each
    /// flushed under `lag_check`. A refused flush re-inserts its key, which the
    /// next pass's snapshot picks up.
    async fn flush_all_pass(&mut self, trigger: FlushTrigger, lag_check: LagCheck) {
        let tenants: Vec<TenantId> = self.tenants.keys().cloned().collect();
        for tenant in tenants {
            if let Some(buf) = self.take_for_flush(&tenant) {
                self.flush_tenant(tenant, buf, trigger, lag_check).await;
            }
        }
    }

    /// Awaits every spawned flush task, not only ones triggered by this call:
    /// any still in flight from an earlier size/age trigger too. So a caller of
    /// `flush_all` (`FlushNow`, `Shutdown`, or the channel-close drain) only
    /// observes completion once every flush this shard has ever opened is
    /// durable or abandoned. Without this, pipelining would let `Shutdown`
    /// return (and the process exit) while an earlier flush's PUT was still in
    /// flight, silently discarding an acknowledged span -- and
    /// docs/consistency-model.md's buffered-mode contract tolerates only crash
    /// loss, not a graceful shutdown racing its own flushes.
    async fn join_all_flushes(&mut self) {
        while let Some(result) = self.flushes.join_next_with_id().await {
            self.flush_reaped(result);
            self.record_queued_flushes();
            self.publish_unwritten();
        }
        self.shares.prune();
    }

    /// Takes one ended flush task off the unwritten record, then hands its
    /// outcome to [`handle_flush_join_result`], which ends this actor when the
    /// task panicked.
    fn flush_reaped(&mut self, result: Result<(task::Id, ()), JoinError>) {
        match &result {
            Ok((id, ())) => self.unwritten.reaped(*id),
            Err(err) if err.is_panic() => {
                let buffered = self
                    .tenants
                    .values()
                    .filter(|buf| buf.acked.buffered_rows() > 0);
                self.unwritten
                    .leave(buffered.map(|buf| buf.oldest_arrival_ns));
            }
            Err(err) => self.unwritten.reaped(err.id()),
        }
        handle_flush_join_result(self.shard, result.map(|(_, ())| ()));
    }

    /// Publishes this shard's oldest unwritten arrival. It reads every buffer,
    /// so it does not run on a message: it runs at the age tick, after each
    /// flush that a drain reaps, and at the end of a drain that leaves the
    /// actor running.
    fn publish_unwritten(&self) {
        let buffers = self.tenants.values();
        self.unwritten
            .publish(buffers.map(|buf| buf.oldest_arrival_ns));
    }

    /// Whether `trigger` must be refused because this shard already has
    /// `max_queued_flushes` flush tasks spawned and not yet reaped (issue
    /// #1740), the span counterpart of
    /// [`crate::shard::ShardActor::queued_flush_cap_reached`]. `JoinSet::len`
    /// is exactly that count: a task leaves the set only when the select
    /// loop's reap arm or a drain joins it, so it covers both the flushes
    /// executing against the object store and the ones parked on the
    /// `max_inflight_flushes` semaphore. That parked queue is what ADR-1642
    /// left unbounded, and under `IngestByteBudgetLimit::Unlimited` nothing
    /// else bounds it.
    ///
    /// [`FlushTrigger::Manual`] is never refused. A drain (`FlushNow`,
    /// shutdown, channel close) has no later tick to retry a refusal, so
    /// refusing there would strand acknowledged buffered-mode spans on
    /// teardown; it also needs no bound of its own, since `flush_all` awaits
    /// every spawned flush before it returns.
    ///
    /// A buffer that has crossed its per-(shard, tenant) memory backstop
    /// ([`memory_backstop_crossed`]) is never refused either, whatever the
    /// trigger, for the reasons on
    /// [`crate::shard::ShardActor::queued_flush_cap_reached`]: that backstop is
    /// the only bound on one buffer's resident memory, so the queue may exceed
    /// `max_queued_flushes` under memory pressure rather than let the buffer
    /// grow without one (PR #1903 review finding 1). The exempt path is this
    /// early return, the only way past the length check below; a refusal
    /// always counts on `flush_trigger_deferred`.
    ///
    /// The per-tenant share and the object backstop (ADR-2708 D3) apply as on
    /// [`crate::shard::ShardActor::queued_flush_cap_reached`]: an object-backstop
    /// crossing is exempt, a tenant at its share is refused, and a tenant with
    /// nothing spawned is never refused by the queue cap.
    fn queued_flush_cap_reached(
        &self,
        trigger: FlushTrigger,
        tenant_hash: TenantHash,
        buf: &SpanTenantBuf,
    ) -> bool {
        if matches!(trigger, FlushTrigger::Manual) {
            return false;
        }
        if memory_backstop_crossed(buf.est_bytes, &self.config, self.backstop_ceiling.get())
            || object_backstop_crossed(buf.flush_est_bytes, &self.config)
        {
            return false;
        }
        if self.shares.at_share(tenant_hash) {
            return true;
        }
        if self.shares.in_flight(tenant_hash) == 0 {
            return false;
        }
        self.flushes.len() >= self.config.queued_flush_cap()
    }

    /// Publishes this shard's spawned-but-unreaped flush-task count (issue
    /// #1740). Called wherever `flushes` changes length, so the gauge always
    /// reads the value the next trigger will be tested against.
    fn record_queued_flushes(&self) {
        self.metrics
            .record_shard_flushes_queued(self.shard, self.flushes.len() as u64);
    }

    /// The flush-open stamp for this flush: `raw_ns` (the single flush-open
    /// clock reading) raised to this writer's monotonic floor (ADR-1307),
    /// mirroring [`crate::shard::ShardActor::monotonic_flush_open_ns`].
    ///
    /// `raw_ns` is plausibility-checked here first
    /// (`checked_ingest_hour_bucket`), so a sub-floor or otherwise garbage
    /// reading fails loud before the floor can hide it: raising a garbage
    /// reading to an armed floor would defeat that check.
    ///
    /// The reading carries no ordering guarantee on its own: a backwards
    /// wall-clock step (an NTP correction, a manual set) can read below a stamp
    /// this writer already committed. Stamping that raw reading as
    /// `created_unix_ns` would let a stale duplicate span outrank its own
    /// correction under the query-time dedup order (docs/catalog-and-mvcc.md
    /// "Cross-segment duplicate samples"), whose primary key is
    /// `created_unix_ns`. Raising each reading to `last_flush_open_ns` keeps
    /// stamps non-decreasing within this writer's process lifetime and counts
    /// every step it absorbs (`clock_regressions`).
    ///
    /// A backwards step is absorbed only up to [`MAX_FLUSH_CLOCK_HOLD_NS`].
    /// Beyond that the flush is refused with a typed error rather than stamped
    /// (`clock_regressions_refused`) and the floor re-anchors to `raw_ns`, so a
    /// single spurious forward glitch that ratcheted the floor into a future
    /// ingest hour cannot pin every later flush there.
    ///
    /// The floor is in-process state, never persisted, so it resets to 0 on
    /// restart by construction. The guarantee is per-process; ADR-1307 records
    /// the cross-restart limitation.
    fn monotonic_flush_open_ns(
        &mut self,
        raw_ns: i64,
        lag_check: LagCheck,
    ) -> Result<i64, FlushClockError> {
        checked_ingest_hour_bucket(raw_ns).map_err(FlushClockError::InvalidReading)?;
        match store_clock_lag(raw_ns, self.ctx.store.observed_store_time_ns()) {
            StoreClockLag::WithinAllowance => {}
            StoreClockLag::Unobserved => self.metrics.record_clock_lag_unchecked(),
            StoreClockLag::Refused { lag_ns, msg } => match lag_check {
                LagCheck::Enforced => {
                    self.metrics.record_clock_lag_refused();
                    tracing::warn!(
                        shard = self.shard,
                        raw_ns,
                        lag_ns,
                        "ravel-ingest: span flush clock lags the object store's observed clock beyond the clock-skew allowance; refusing the flush"
                    );
                    return Err(FlushClockError::LagRefused(msg));
                }
                LagCheck::BypassedAtTeardown => {
                    self.metrics.record_clock_lag_bypassed_at_shutdown();
                    tracing::warn!(
                        shard = self.shard,
                        raw_ns,
                        lag_ns,
                        "ravel-ingest: span teardown bypass pass: publishing despite store-clock lag; the commit may land in a sealed hour"
                    );
                }
            },
        }
        if raw_ns >= self.last_flush_open_ns {
            self.last_flush_open_ns = raw_ns;
            return Ok(raw_ns);
        }
        let held_ns = self.last_flush_open_ns - raw_ns;
        if held_ns > MAX_FLUSH_CLOCK_HOLD_NS {
            self.last_flush_open_ns = raw_ns;
            self.metrics.record_clock_regression_refused();
            tracing::warn!(
                shard = self.shard,
                held_ns,
                bound_ns = MAX_FLUSH_CLOCK_HOLD_NS,
                "ravel-ingest: flush clock regressed beyond the monotonic hold bound; refusing the flush and re-anchoring the floor"
            );
            return Err(FlushClockError::RegressionRefused(format!(
                "flush clock regressed {held_ns} ns below the previous flush-open stamp, \
                 beyond the monotonic hold bound of {MAX_FLUSH_CLOCK_HOLD_NS} ns; \
                 refusing the flush (ADR-1307)"
            )));
        }
        self.metrics.record_clock_regression();
        tracing::warn!(
            shard = self.shard,
            regression_ns = held_ns,
            "ravel-ingest: flush clock stepped backwards; held flush-open stamp to per-writer monotonic floor"
        );
        Ok(self.last_flush_open_ns)
    }

    /// Pins `buf`'s flush identity, then moves `buf`'s payload, waiters, and
    /// ADR-0069 charges into a task spawned onto [`SpanFlushCtx::run_flush`]
    /// (ADR-0067 decision 1), mirroring [`crate::log_shard`]'s `flush_tenant`.
    /// Everything up to the spawn runs here, on the actor; nothing after it
    /// does. The `max_inflight_flushes` acquire is inside the spawned task
    /// (ADR-1642), so neither a slow encode, a slow PUT, nor a wait for a permit
    /// blocks the actor from processing its next message.
    ///
    /// An empty buffer never reaches a spawned task: there is nothing to encode,
    /// and a flush identity pinned for nothing would burn a `seq` for no object.
    async fn flush_tenant(
        &mut self,
        tenant: TenantId,
        mut buf: SpanTenantBuf,
        trigger: FlushTrigger,
        lag_check: LagCheck,
    ) {
        if buf.spans.is_empty() {
            // Nothing to write, so no flush task runs: dropping `charges` here
            // is the ADR-0069 refund for this (span-less) buffer.
            drop(buf.charges);
            // `waiters` is empty here by construction: the span router mints a
            // strict-mode ack only for a shard that actually received spans
            // (`by_shard` only holds shards with at least one span, and the ack
            // rides that same shard message), so a span-less buffer has nobody
            // to answer. If that ever changes, this returns without acking and
            // the router reads the dropped oneshot as a dead shard; the assert
            // makes the invariant loud rather than silently dropping.
            debug_assert!(buf.waiters.is_empty());
            return;
        }
        let raw_ns = self.clock.now_ns();
        let tenant_hash = tenant.hash();
        let refused = self.queued_flush_cap_reached(trigger, tenant_hash, &buf);
        if refused {
            buf.deferred_since_ns.get_or_insert(raw_ns);
        }
        if buf
            .deferred_since_ns
            .is_some_and(|since| deferral_cap_reached(since, raw_ns, self.deferral_cap_ns))
            && !buf.waiters.is_empty()
        {
            // Deferred for the whole deferral cap, so a flush opening from here
            // on pins past the read-side slack for this buffer's strict spans.
            // Its strict-mode waiters are not acknowledged from that flush; the
            // spans are still written, by the flush that opens past the cap, so
            // the answer is the outcome-unknown `Abandoned` (503), and a client
            // retry stores them twice: spans have no query-time dedup.
            let waiters = std::mem::take(&mut buf.waiters);
            self.ctx.ack_waiters(
                waiters,
                Err(SpanWriteError::Abandoned(DEFERRAL_CAP_ABANDONED.into())),
            );
        }
        if refused {
            // Issue #1740: this shard is already holding `max_queued_flushes`
            // flush windows, and this buffer is still under its memory
            // backstop. Refuse the trigger rather than spawn another task
            // to park on the semaphore, and put the buffer back exactly as it
            // arrived: spans, waiters, `charges`, and the trigger bookkeeping
            // (`flush_est_bytes`, `est_bytes`, `oldest_arrival_ns`) all ride
            // back, so the age clock is not reset and the next tick re-fires
            // this same trigger once a flush has been reaped. Nothing is acked
            // and nothing is dropped, so this is a deferral, not a shed
            // (ADR-1642 amendment).
            //
            // The spans carry no ingest-hour bucket across the deferral, and
            // `deferred_since_ns` dates the first refusal so the deferral cap
            // bounds it; see `shard::ShardActor::flush_tenant` for why moving
            // that pin ahead of this check is not the fix it looks like.
            self.metrics.record_shard_flush_trigger_deferred(self.shard);
            let since = buf.deferred_since_ns.unwrap_or(raw_ns);
            self.oldest_deferral_ns = Some(self.oldest_deferral_ns.map_or(since, |o| o.min(since)));
            self.cap_flag.publish(self.oldest_deferral_ns, raw_ns);
            self.tenants.insert(tenant, buf);
            return;
        }
        // The flush-open stamp is decided before the buffer is consumed and
        // before `record_flush`: a refused flush never touched the store, so it
        // must not be counted as a flush that happened, and (on the retryable
        // arm) its rows must be re-buffered rather than dropped (ADR-1307
        // finding 1).
        let flush_open_ns = match self.monotonic_flush_open_ns(raw_ns, lag_check) {
            Ok(ns) => ns,
            Err(FlushClockError::InvalidReading(msg)) => {
                // A grossly broken raw reading is fail-loud and non-retryable
                // (`SegmentBuild`, 400): the buffer is dropped, `charges` refund
                // on drop.
                self.metrics.record_abandoned_input_rejected();
                self.ctx.lose(
                    tenant_hash,
                    AckedLossCause::InputRejected,
                    buf.acked.buffered_rows(),
                );
                self.ctx
                    .ack_waiters(buf.waiters, Err(SpanWriteError::SegmentBuild(msg)));
                return;
            }
            Err(FlushClockError::RegressionRefused(msg) | FlushClockError::LagRefused(msg)) => {
                // Both arms are already counted inside the helper
                // (`clock_regressions_refused`, `clock_lag_refused`) and are
                // transient server conditions a later flush recovers from, so
                // both are retryable (`Abandoned`, 503), not a client
                // `SegmentBuild` (400) that would drop the buffered rows on a
                // conformant exporter. What recovers them differs.
                //
                // A REGRESSION refusal re-anchored the floor to `raw_ns` inside
                // the helper, so the next reading at or above `raw_ns`
                // proceeds: the bound is per backwards step, not global, and a
                // single backwards step refuses exactly one flush. It is not a
                // guarantee that only one flush is refused over the process
                // lifetime (ADR-1307 Consequences). A clock that keeps stepping
                // back beyond the bound refuses every flush for as long as that
                // continues, and within one drain the absorb path returns the held
                // stamp without advancing the floor, so a receding clock can refuse
                // one tenant, absorb the next few against the re-anchored value,
                // and refuse again.
                //
                // A LAG refusal (ADR-1685) re-anchors nothing, so every retry
                // against the same clock refuses identically until the host
                // clock converges. `MAX_FLUSH_ALL_PASSES` carries what that
                // means inside a drain, including the teardown bypass passes.
                //
                // Re-buffer the rows
                // so that next trigger flushes them (finding 1): `charges` ride
                // back with the buffer (the byte budget is not refunded, the bytes
                // are still held), and the whole buffer -- spans and the trigger
                // bookkeeping -- is preserved intact. Only `waiters` are acked here
                // and taken out of the re-inserted buffer: a waiter left in it
                // would be re-acked by the next flush against an already-answered
                // oneshot. A strict-mode waiter that retries on the 503 re-enqueues
                // spans this buffer still holds, and spans have no query-time
                // dedup, so once both flush the retry has stored them twice
                // (docs/consistency-model.md, "Duplicates and idempotency").
                let waiters = std::mem::take(&mut buf.waiters);
                self.ctx
                    .ack_waiters(waiters, Err(SpanWriteError::Abandoned(msg)));
                self.tenants.insert(tenant, buf);
                return;
            }
        };
        let ingest_hour_bucket = match checked_ingest_hour_bucket(flush_open_ns) {
            Ok(bucket) => bucket,
            Err(msg) => {
                // Defensive: `flush_open_ns` was already hour-bucket-validated;
                // if it ever fails here it is fail-loud like InvalidReading.
                self.metrics.record_abandoned_input_rejected();
                self.ctx.lose(
                    tenant_hash,
                    AckedLossCause::InputRejected,
                    buf.acked.buffered_rows(),
                );
                self.ctx
                    .ack_waiters(buf.waiters, Err(SpanWriteError::SegmentBuild(msg)));
                return;
            }
        };
        // ADR-1642 scan-set amendment: write under this shard index only if
        // the read side scans it for the hour this flush is about to pin, and
        // no other generation owns that hour alone (issue #2429).
        let verdict = self
            .scan_check(
                tenant_hash,
                ingest_hour_bucket,
                raw_ns,
                &mut buf.stale_view_hold,
                lag_check,
            )
            .await;
        let buf = match verdict {
            ScanCheck::InScanSet => {
                self.handing_back = false;
                self.in_place_warnings.rearm(tenant_hash);
                buf.stale_view_hold.clear();
                buf
            }
            ScanCheck::HandBack {
                target_count,
                reason: HandBackReason::GenerationMismatch,
                ..
            } if mismatch_retry_spent(
                buf.mismatch_held_since_ns,
                buf.deferred_since_ns,
                raw_ns,
                self.deferral_cap_ns,
            ) =>
            {
                // This flush opens at or past the cap, so, as on the deferral
                // path, no strict waiter is acknowledged from it.
                buf.stale_view_hold.clear();
                let waiters = std::mem::take(&mut buf.waiters);
                self.ctx.ack_waiters(
                    waiters,
                    Err(SpanWriteError::Abandoned(DEFERRAL_CAP_ABANDONED.into())),
                );
                self.metrics.record_generation_mismatch_written_in_place();
                self.handing_back = false;
                if self.in_place_warnings.should_warn(
                    tenant_hash,
                    InPlaceCause::RetrySpent,
                    ingest_hour_bucket,
                ) {
                    tracing::warn!(
                        signal = ?Signal::Spans,
                        shard = self.shard,
                        tenant_hash = %tenant_hash.to_hex(),
                        ingest_hour_bucket,
                        target_count,
                        "ravel-ingest: a generation-mismatch hand-back kept failing for the \
                         flush deferral cap; writing the flush in place in an ingest hour \
                         another shard generation owns; readers find the spans, but a \
                         pushdown split over this hour may see their traces at two shard \
                         indices"
                    );
                }
                buf
            }
            ScanCheck::HandBack {
                scan_count,
                target_count,
                reason,
            } => {
                let handed = self.hand_back(&tenant, buf, target_count, reason).await;
                if handed.delivered {
                    self.metrics.record_rerouted_flush(reason);
                    if !std::mem::replace(&mut self.handing_back, true) {
                        tracing::warn!(
                            signal = ?Signal::Spans,
                            shard = self.shard,
                            ingest_hour_bucket,
                            scan_count,
                            target_count,
                            reason = reason.label(),
                            "ravel-ingest: flush would write outside the read-side scan set \
                             of its ingest hour, or into an hour another shard generation \
                             owns; handing its rows to that hour's shard generation"
                        );
                    }
                }
                let target_dead = handed.target_dead;
                let Some(mut buf) = handed.kept else {
                    self.in_place_warnings.rearm(tenant_hash);
                    return;
                };
                buf.stale_view_counted = false;
                buf.stale_view_hold.clear();
                let enforced = matches!(lag_check, LagCheck::Enforced);
                // A target that is not live cannot take the spans on a later
                // flush, so only a full mailbox is retried.
                if reason == HandBackReason::GenerationMismatch
                    && (target_dead || !enforced || self.mismatch_in_place)
                {
                    self.metrics.record_generation_mismatch_written_in_place();
                    if !handed.delivered {
                        self.handing_back = false;
                    }
                    if self.in_place_warnings.should_warn(
                        tenant_hash,
                        InPlaceCause::DeadTarget,
                        ingest_hour_bucket,
                    ) {
                        tracing::warn!(
                            signal = ?Signal::Spans,
                            shard = self.shard,
                            tenant_hash = %tenant_hash.to_hex(),
                            ingest_hour_bucket,
                            target_count,
                            target_dead,
                            "ravel-ingest: writing a flush in place in an ingest hour another \
                             shard generation owns, because a hand-back target shard is dead, \
                             condemned or closed, or a drain found its mailbox still full; \
                             readers find the spans, but a pushdown split over this hour may \
                             see their traces at two shard indices"
                        );
                    }
                    buf
                } else if enforced {
                    if reason == HandBackReason::GenerationMismatch {
                        buf.mismatch_held_since_ns.get_or_insert(raw_ns);
                    }
                    if !std::mem::replace(&mut buf.hand_back_blocked, true) {
                        self.metrics.record_hand_back_failure();
                        tracing::error!(
                            signal = ?Signal::Spans,
                            shard = self.shard,
                            tenant_hash = %tenant_hash.to_hex(),
                            ingest_hour_bucket,
                            target_count,
                            "ravel-ingest: a hand-back target span shard is dead, condemned, \
                             closed, or its mailbox full on a send that may not wait; keeping \
                             the spans in this shard's buffer for a later flush to retry"
                        );
                    }
                    self.tenants.insert(tenant, buf);
                    return;
                } else {
                    self.metrics.record_teardown_unscanned_write();
                    tracing::error!(
                        signal = ?Signal::Spans,
                        shard = self.shard,
                        tenant_hash = %tenant_hash.to_hex(),
                        ingest_hour_bucket,
                        scan_count,
                        target_count,
                        "ravel-ingest: teardown bypass pass: writing a flush in place under a \
                         shard index readers do not scan for its ingest hour, because a \
                         hand-back target shard is dead or condemned; the spans are stored \
                         but no query returns them"
                    );
                    buf
                }
            }
            ScanCheck::Unknown => {
                let mut buf = buf;
                if !std::mem::replace(&mut buf.stale_view_counted, true) {
                    self.metrics.record_stale_provisioning_flush();
                }
                let enforced = matches!(lag_check, LagCheck::Enforced);
                if buf
                    .stale_view_hold
                    .advance(
                        self.scope.as_ref(),
                        tenant_hash,
                        raw_ns,
                        self.config.max_flush_lifetime,
                        enforced,
                    )
                    .drops(enforced)
                {
                    self.drop_stale_view_flush(tenant_hash, buf, lag_check);
                    return;
                }
                if self.keeps_unconfirmed_flush(lag_check, "no trusted generation view") {
                    self.tenants.insert(tenant, buf);
                    return;
                }
                buf
            }
        };
        // ADR-1746 decision 4, as in the metrics shard: refused on the cached
        // record before a `seq` is pinned or the PUT task is spawned.
        let open_version = self.scope.writing_version(FormatFamily::Rspan);
        let buf = match self
            .scope
            .floor_check(tenant_hash, FormatFamily::Rspan, open_version)
        {
            FloorCheck::Write => buf,
            FloorCheck::WriteBelow(below) => {
                warn_flush_written_below(Signal::Spans, self.shard, tenant_hash, &below);
                buf
            }
            FloorCheck::Refuse(refused) => {
                warn_flush_refused(Signal::Spans, self.shard, tenant_hash, &refused);
                self.ctx.lose(
                    tenant_hash,
                    AckedLossCause::FormatFloor,
                    buf.acked.buffered_rows(),
                );
                self.ctx
                    .ack_waiters(buf.waiters, Err(SpanWriteError::BelowFormatFloor(refused)));
                return;
            }
            FloorCheck::NoView => {
                if self.keeps_unconfirmed_flush(lag_check, "no cached format floor") {
                    self.tenants.insert(tenant, buf);
                    return;
                }
                buf
            }
        };
        let seq = self.next_seq;
        self.next_seq += 1;
        let SpanTenantBuf {
            spans,
            acked,
            est_bytes,
            oldest_arrival_ns,
            min_ingest_ts_ns,
            max_ingest_ts_ns,
            waiters,
            charges,
            deferred_since_ns,
            ..
        } = buf;
        self.metrics.record_flush(trigger);
        if trigger == FlushTrigger::Size {
            self.metrics.record_shard_size_flush(self.shard);
        }
        // The deadline pinned here is the flush-open deadline. It bounds how
        // long the flush may sit queued for a permit: the spawned task checks it
        // before acquiring and abandons a flush already past it without taking a
        // permit (issue #1739 part 2). The budget for the flush's own store
        // calls is re-derived from the moment the permit is granted (part 1), so
        // a flush that waited behind a stalled prefix does not spend its lifetime
        // in the queue and drop already-acked rows with no PUT.
        // ADR-1307 finding 4: it derives from the raw clock reading, not the
        // (possibly floor-raised) stamp.
        let deadline_ns =
            raw_ns.saturating_add(duration_nanos_saturating(self.config.max_flush_lifetime));

        let identity = ObjectIdentity {
            tenant_hash: tenant_hash.0,
            shard: self.shard,
            writer_id: self.writer_id.into_bytes(),
            writer_epoch: self.epoch,
            writer_seq: seq,
        };
        let min_ingest_ts_ns = min_ingest_ts_ns.unwrap_or(flush_open_ns);
        let max_ingest_ts_ns = max_ingest_ts_ns.unwrap_or(flush_open_ns);

        let pinned = SpanPinnedFlush {
            trigger,
            tenant_hash,
            seq,
            identity,
            ingest_hour_bucket,
            flush_open_ns,
            deadline_ns,
            min_ingest_ts_ns,
            max_ingest_ts_ns,
            spans,
            buffered_rows: acked.buffered_rows(),
            input_bytes: est_bytes as u64,
            deferred_since_ns,
            waiters,
            charges,
        };

        // ADR-0067 decision 2, amended for tenant isolation (issue #1641): the
        // `max_inflight_flushes` acquire runs INSIDE the spawned flush task, not
        // on the actor. Acquiring on the actor parked the whole `select!` loop at
        // the bound -- it stopped pulling channel messages, stopped the age-flush
        // tick, and stopped reaping finished flushes -- so one tenant whose
        // key prefix was throttled (S3 `503 SlowDown` is per-prefix) stalled
        // every co-resident tenant on the shard, including their age triggers.
        // Handing the acquire to the task keeps the actor draining and ticking no
        // matter how long a flush is stalled. Backpressure now propagates through
        // the ADR-0069 global byte budget: each flush's `charges` are held until
        // it completes, so a shard wedged on a throttled prefix drains the budget
        // and `try_charge` sheds at the ceiling, rather than parking the actor and
        // filling the bounded channel. ADR-1642 supersedes ADR-0067 decision 2
        // with exactly this, for all three ingest pipelines.
        //
        // The in-flight gauge is incremented here, by the guard's constructor,
        // and decremented by its `Drop` inside the task: see
        // [`InFlightFlushGuard`] for why the two must be one value. A flush
        // still waiting for a permit counts as in flight, because it is holding
        // a flush window of memory.
        let guard = InFlightFlushGuard::new(Arc::clone(&self.metrics), self.shard);
        let slot = self.shares.enter(tenant_hash);
        let semaphore = Arc::clone(&self.semaphore);
        let shard = self.shard;
        let ctx = Arc::clone(&self.ctx);
        let metrics = Arc::clone(&self.metrics);
        let scope = Arc::clone(&self.scope);
        let rows = FlushRows::new(pinned.buffered_rows > 0);
        let open = OpenFlush::new(oldest_arrival_ns.unwrap_or(raw_ns), &rows);
        let task = self.flushes.spawn(async move {
            let _guard = guard;
            let _rows = rows;
            let slot = slot;
            let mut pinned = pinned;
            // Issue #1739 part 2: a flush whose flush-open deadline already
            // elapsed while it sat in the spawn queue must not take a permit only
            // to fail the deadline check inside `run_flush` and waste the slot.
            // Check the pinned flush-open deadline here, before the acquire; if
            // it has passed, abandon in the queue with no permit taken. In normal
            // operation the deadline is a full `max_flush_lifetime` ahead of
            // flush-open, so this fires only when this task is scheduled
            // pathologically late.
            if ctx
                .bound_to_deadline(pinned.deadline_ns, std::future::ready(()))
                .await
                .is_none()
            {
                ctx.abandon_in_queue(pinned);
                return;
            }
            // Wait for a flush permit here, off the actor. At the bound this task
            // parks; the actor does not. The wait is this shard's
            // `flush_permit_wait_ns` (issue #865), measured on the injected clock.
            let mut first_grant_deadline_ns = None;
            let (_permit, grant) = loop {
                let permit_wait_start_ns = ctx.clock.now_ns();
                // The tenant's share permit is taken first (ADR-2708 D3).
                let permit = match slot.acquire(&semaphore).await {
                    Ok(permit) => permit,
                    Err(_) => panic!(
                        "ravel-ingest: span flush semaphore closed unexpectedly on shard {shard}"
                    ),
                };
                let permit_wait_ns = ctx
                    .clock
                    .now_ns()
                    .saturating_sub(permit_wait_start_ns)
                    .max(0) as u64;
                metrics.record_shard_flush_permit_wait_ns(shard, permit_wait_ns);
                // Issue #1739 part 1: re-derive the abandonment deadline from the
                // moment the permit is granted, not from flush-open. A flush that
                // queued behind a stalled prefix must get its full
                // `max_flush_lifetime` for its own store calls; pinning at flush-open
                // spent that budget in the queue and dropped already-acked buffered
                // rows with no PUT. The re-derived value only ever moves the deadline
                // later (grant is at or after open), so it never shortens a flush's
                // store budget. A flush requeued for a stale view keeps the
                // deadline of its first grant.
                //
                // ADR-2708 D3 clamps it to the pinned hour's end plus
                // `max_flush_lifetime` and abandons a flush granted past that bound
                // without a PUT. The hour is not re-pinned.
                pinned.deadline_ns = match first_grant_deadline_ns {
                    Some(deadline_ns) => deadline_ns,
                    None => match grant_deadline_ns(
                        ctx.clock.now_ns(),
                        pinned.ingest_hour_bucket,
                        ctx.config.max_flush_lifetime,
                    ) {
                        Some(deadline_ns) => deadline_ns,
                        None => {
                            ctx.abandon_hour_bound(pinned);
                            return;
                        }
                    },
                };
                first_grant_deadline_ns = Some(pinned.deadline_ns);
                // ADR-4233 decision 2: the version is chosen here, at grant, as in
                // the metrics shard, and a stale view requeues the flush until its
                // deadline the same way.
                match scope.compat_grant(pinned.tenant_hash, FormatFamily::Rspan) {
                    Ok(grant) => break (permit, grant),
                    Err(refused) if refused.is_view_stale() => {
                        drop(permit);
                        if !stale_view_wait(ctx.clock.as_ref(), pinned.deadline_ns).await {
                            ctx.abandon_compat(pinned, refused);
                            return;
                        }
                    }
                    Err(refused) => {
                        ctx.abandon_compat(pinned, refused);
                        return;
                    }
                }
            };
            if u32::from(grant.version()) != open_version {
                match scope.floor_check(
                    pinned.tenant_hash,
                    FormatFamily::Rspan,
                    u32::from(grant.version()),
                ) {
                    FloorCheck::Write | FloorCheck::NoView => {}
                    FloorCheck::WriteBelow(below) => {
                        warn_flush_written_below(Signal::Spans, shard, pinned.tenant_hash, &below);
                    }
                    FloorCheck::Refuse(refused) => {
                        ctx.abandon_below_floor(pinned, refused);
                        return;
                    }
                }
            }
            // Per-shard skew (issue #865, ADR-1692): time the whole flush,
            // matching `crate::shard`'s own off-actor span.
            let started_ns = ctx.clock.now_ns();
            ctx.run_flush(pinned, grant).await;
            let off_actor_ns = ctx.clock.now_ns().saturating_sub(started_ns).max(0) as u64;
            metrics.record_shard_off_actor_ns(shard, off_actor_ns);
        });
        self.unwritten.spawned(task.id(), open);
        self.record_queued_flushes();
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::pin::Pin;
    use std::sync::atomic::{AtomicI64, Ordering};

    use ravel_commit::rng::RngSource;
    use ravel_commit::{keys, record};
    use ravel_object_store::fault::{
        FaultKind, FaultPlan, FaultStore, GateHandle, Occurrence, Op, Rule, ScriptedFault, Sequence,
    };
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{GetRange, list_all};
    use ravel_rspan::{RspanReader, SpanQuery, StatusCode};
    use ravel_types::TenantHash;
    use tokio::sync::watch;
    use tokio::task::JoinHandle;

    use super::*;
    use crate::acked_rows::AckedRowsSnapshot;
    use crate::budget::{IngestByteBudget, IngestByteBudgetLimit};
    use crate::compat::IngestCompatPolicy;
    use crate::compat_signal_tests::{CompatTestClock, above_baseline};
    use crate::format_floor::{FormatFloorMetrics, FormatFloorPolicy};
    use crate::generation::ScriptedRead;
    use crate::generation::WarnCapture;
    use crate::pending_ack::PendingAckBudget;
    use crate::router::WriteMode;
    use crate::span_router::{SpanIngestRouter, SpanSubmitted};

    const BASE_NS: i64 = 1_700_000_000_000_000_000;

    /// Deterministic injected clock, the shard actor's flush tick sleeps on it
    /// (mirrors `log_shard`'s own `TestClock`, restated here because unit tests
    /// cannot import another module's private test harness).
    struct TestClock {
        now_ns: AtomicI64,
        wake_tx: watch::Sender<()>,
    }

    impl TestClock {
        fn new(start_ns: i64) -> Arc<Self> {
            let (wake_tx, _rx) = watch::channel(());
            Arc::new(TestClock {
                now_ns: AtomicI64::new(start_ns),
                wake_tx,
            })
        }

        fn advance_ns(&self, delta_ns: i64) {
            self.now_ns.fetch_add(delta_ns, Ordering::SeqCst);
            let _ = self.wake_tx.send(());
        }
    }

    impl Clock for TestClock {
        fn now_ns(&self) -> i64 {
            self.now_ns.load(Ordering::SeqCst)
        }

        fn sleep(&self, dur: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            let deadline = self
                .now_ns()
                .saturating_add(i64::try_from(dur.as_nanos()).unwrap_or(i64::MAX));
            let mut rx = self.wake_tx.subscribe();
            Box::pin(async move {
                loop {
                    if self.now_ns() >= deadline {
                        return;
                    }
                    if rx.changed().await.is_err() {
                        return;
                    }
                }
            })
        }
    }

    /// Flushes on the first write (`target_bytes: 1`) and never on age, so a
    /// strict write drives one complete flush inline.
    fn flush_on_first() -> IngestConfig {
        IngestConfig {
            shard_count: 1,
            target_bytes: 1,
            max_flush_delay: Duration::from_secs(3600),
            flush_tick: Duration::from_millis(10),
            put_retry_base_delay: Duration::from_millis(1),
            put_retry_max_delay: Duration::from_millis(5),
            ..IngestConfig::default()
        }
    }

    /// Never flushes on size (`target_bytes` huge); only age or manual can.
    fn no_size_flush(max_flush_delay: Duration) -> IngestConfig {
        IngestConfig {
            shard_count: 1,
            target_bytes: 8 * 1024 * 1024,
            max_flush_delay,
            flush_tick: Duration::from_millis(10),
            put_retry_base_delay: Duration::from_millis(1),
            put_retry_max_delay: Duration::from_millis(5),
            ..IngestConfig::default()
        }
    }

    struct Harness {
        tx: mpsc::Sender<SpanShardMsg>,
        task: JoinHandle<()>,
        store: Arc<dyn ObjectStoreBackend>,
        metrics: Arc<SpanIngestMetrics>,
        clock: Arc<TestClock>,
    }

    impl Harness {
        fn spawn(config: IngestConfig) -> Self {
            Self::spawn_with_store(config, Arc::new(MemoryStore::new()))
        }

        fn spawn_with_store(config: IngestConfig, store: Arc<dyn ObjectStoreBackend>) -> Self {
            let clock = TestClock::new(BASE_NS);
            let metrics = Arc::new(SpanIngestMetrics::new(config.shard_count));
            let (tx, rx) = mpsc::channel(64);
            let actor = SpanShardActor::new(
                0,
                Uuid::new_v4(),
                7,
                Arc::clone(&store),
                clock.clone(),
                Arc::new(ravel_commit::rng::SystemRng),
                config,
                Arc::clone(&metrics),
                rx,
                BufferBudgetCeiling::unlimited(),
                DeferralCapFlag::new(config.flush_deferral_cap_ns()),
                Arc::new(crate::generation::AlwaysInScope),
                WriteGateSlot::default(),
            );
            let task = tokio::spawn(actor.run());
            Harness {
                tx,
                task,
                store,
                metrics,
                clock,
            }
        }

        async fn shutdown(self) {
            let (done_tx, done_rx) = oneshot::channel();
            let _ = self.tx.send(SpanShardMsg::Shutdown { done: done_tx }).await;
            let _ = done_rx.await;
            let _ = self.task.await;
        }
    }

    fn norm_span(trace: u8, span: u8, start_ns: i64, name: &str) -> NormalizedSpan {
        NormalizedSpan {
            trace_id: [trace; 16],
            span_id: [span; 8],
            parent_span_id: None,
            name: name.to_string(),
            start_ts_ns: start_ns,
            end_ts_ns: start_ns + 100,
            status_code: StatusCode::Unset,
            status_message: None,
            attrs: vec![("service.name".to_string(), "checkout".to_string())],
        }
    }

    /// Follows the commit token to its RSPAN object and returns the decoded
    /// commit record plus every span an unfiltered scan yields.
    async fn read_back(
        store: &dyn ObjectStoreBackend,
        tenant_hash: &TenantHash,
        token: &CommitToken,
    ) -> (CommitRecord, Vec<SpanRecord>) {
        let commit_key =
            keys::commit_key_for_token(tenant_hash, Signal::Spans, token).expect("commit key");
        let commit_bytes = store
            .get(&commit_key, GetRange::Full)
            .await
            .expect("get commit record")
            .data;
        let rec = record::decode(&commit_bytes).expect("decode commit record");
        let data_bytes = store
            .get(&rec.object_key, GetRange::Full)
            .await
            .expect("get data object")
            .data;
        let reader = RspanReader::new(&data_bytes, &RspanConfig::default()).expect("open rspan");
        let (spans, _stats) = reader
            .scan(&SpanQuery::ts_range(i64::MIN, i64::MAX))
            .expect("unfiltered scan");
        (rec, spans)
    }

    #[tokio::test]
    async fn size_flush_round_trips_to_a_readable_rspan_object() {
        let h = Harness::spawn(flush_on_first());
        let tenant = TenantId::new("acme");
        let spans = vec![
            norm_span(1, 1, 1_000, "root"),
            norm_span(1, 2, 2_000, "child"),
            norm_span(2, 1, 3_000, "other trace"),
        ];

        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(SpanShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            spans,
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");
        // The strict ack only fires after the commit publishes.
        let token = ack_rx
            .await
            .expect("ack sender not dropped")
            .expect("strict write commits");

        let (rec, scanned) = read_back(h.store.as_ref(), &tenant.hash(), &token).await;
        assert_eq!(
            rec.segment_format_version,
            u32::from(crate::SPAN_SEGMENT_FORMAT_VERSION)
        );
        assert_eq!(rec.sample_count, 3, "every span is in one RSPAN object");
        assert_eq!(rec.series_count, 2, "two distinct trace ids");
        // The commit record's event-time range is the batch's span interval.
        assert_eq!(rec.min_event_ts_ns, 1_000);
        assert_eq!(rec.max_event_ts_ns, 3_100);
        assert_eq!(scanned.len(), 3, "every pushed span reads back");

        let snap = h.metrics.snapshot();
        assert_eq!(snap.flushes_by_size, 1);
        assert_eq!(snap.acks_ok, 1);
        h.shutdown().await;
    }

    #[tokio::test]
    async fn every_span_field_survives_the_round_trip() {
        let h = Harness::spawn(flush_on_first());
        let tenant = TenantId::new("acme");
        let mut span = norm_span(9, 4, 5_000, "GET /checkout");
        span.parent_span_id = Some([8u8; 8]);
        span.end_ts_ns = 9_000;
        span.status_code = StatusCode::Error;
        span.status_message = Some("boom".to_string());
        span.attrs = vec![
            ("http.method".to_string(), "GET".to_string()),
            ("service.name".to_string(), "checkout".to_string()),
        ];
        let expected = span.clone();

        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(SpanShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            spans: vec![span],
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");
        let token = ack_rx.await.expect("ack").expect("commit");

        let (_rec, scanned) = read_back(h.store.as_ref(), &tenant.hash(), &token).await;
        assert_eq!(scanned, vec![to_rspan_record(expected)]);
        h.shutdown().await;
    }

    #[tokio::test]
    async fn age_flush_fires_when_the_injected_clock_advances() {
        let h = Harness::spawn(no_size_flush(Duration::from_millis(50)));
        let tenant = TenantId::new("acme");

        // Buffer first (so oldest_arrival is the pre-advance time), then push
        // the clock past max_flush_delay from the joined arm.
        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(SpanShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            spans: vec![norm_span(1, 1, 1_000, "op")],
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");

        let (ack, ()) = tokio::join!(ack_rx, async {
            while h.metrics.snapshot().buffered_spans_total < 1 {
                tokio::task::yield_now().await;
            }
            h.clock.advance_ns(100_000_000);
        });
        let token = ack
            .expect("ack sender not dropped")
            .expect("age flush commits");

        let (_rec, scanned) = read_back(h.store.as_ref(), &tenant.hash(), &token).await;
        assert_eq!(scanned.len(), 1);
        let snap = h.metrics.snapshot();
        assert_eq!(snap.flushes_by_age, 1);
        assert_eq!(snap.flushes_by_size, 0);
        h.shutdown().await;
    }

    #[tokio::test]
    async fn shutdown_drains_buffered_spans_under_the_spans_keyspace() {
        let h = Harness::spawn(no_size_flush(Duration::from_secs(3600)));
        let tenant = TenantId::new("acme");
        // Buffered (no ack): the span only reaches the store via the drain.
        h.tx.send(SpanShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            spans: vec![norm_span(1, 1, 1_000, "op")],
            ack: None,
            charge: None,
        })
        .await
        .expect("send write");
        while h.metrics.snapshot().buffered_spans_total < 1 {
            tokio::task::yield_now().await;
        }

        let store = Arc::clone(&h.store);
        let metrics = Arc::clone(&h.metrics);
        h.shutdown().await;

        let prefix = format!("t/{}/s/", tenant.hash().to_hex());
        let objects = list_all(store.as_ref(), "t/").await.expect("list");
        assert!(
            objects
                .iter()
                .any(|o| o.key.starts_with(&prefix) && o.key.contains("/l0/")),
            "the shutdown drain stored a data object under the spans keyspace"
        );
        assert!(
            objects
                .iter()
                .any(|o| o.key.starts_with(&prefix) && o.key.contains("/c/")),
            "the shutdown drain stored a commit record"
        );
        assert_eq!(metrics.snapshot().flushes_manual, 1);
    }

    #[tokio::test]
    async fn two_tenants_in_one_shard_flush_independently() {
        let h = Harness::spawn(flush_on_first());
        let mut tokens = Vec::new();
        for (i, name) in ["acme", "globex"].into_iter().enumerate() {
            let tenant = TenantId::new(name);
            let (ack_tx, ack_rx) = oneshot::channel();
            h.tx.send(SpanShardMsg::Write {
                arrival: false,
                tenant: tenant.clone(),
                spans: vec![norm_span(i as u8 + 1, 1, 1_000, "op")],
                ack: Some(ack_tx),
                charge: None,
            })
            .await
            .expect("send write");
            let token = ack_rx.await.expect("ack").expect("commit");
            let (_rec, scanned) = read_back(h.store.as_ref(), &tenant.hash(), &token).await;
            assert_eq!(scanned.len(), 1);
            tokens.push(token);
        }
        assert_ne!(tokens[0], tokens[1], "each tenant flushes its own object");
        h.shutdown().await;
    }

    /// Flushes on the first write with zero backoff, so a retry-exhaustion
    /// count is deterministic with no clock advance.
    fn exhaustion_config(max_attempts: u32) -> IngestConfig {
        IngestConfig {
            shard_count: 1,
            target_bytes: 1,
            max_flush_delay: Duration::from_secs(3600),
            flush_tick: Duration::from_millis(10),
            put_retry_max_attempts: max_attempts,
            put_retry_base_delay: Duration::from_millis(0),
            put_retry_max_delay: Duration::from_millis(0),
            ..IngestConfig::default()
        }
    }

    /// A permanently-retryable fault on every RSPAN data-object PUT drives
    /// exactly `put_retry_max_attempts + 1` inner PUT calls: one first attempt
    /// plus `max_attempts` retries, counted off the FaultStore.
    #[tokio::test]
    async fn span_data_put_makes_exactly_max_attempts_plus_one_calls() {
        let max_attempts = 3;
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Transient("data down".into()))
                .with_key_contains("/l0/"),
        );
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let h = Harness::spawn_with_store(exhaustion_config(max_attempts), Arc::clone(&store));

        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(SpanShardMsg::Write {
            arrival: false,
            tenant: TenantId::new("acme"),
            spans: vec![norm_span(1, 1, 1_000, "op")],
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");
        let err = ack_rx
            .await
            .expect("ack sender not dropped")
            .expect_err("a data PUT that always fails must abandon the flush");
        assert!(matches!(err, SpanWriteError::Abandoned(_)));

        assert_eq!(
            fault.fault_count(Op::Put, FaultKind::Transient),
            u64::from(max_attempts) + 1,
            "total data PUT calls must be max_attempts + 1"
        );
        let snap = h.metrics.snapshot();
        assert_eq!(snap.put_retries, u64::from(max_attempts));
        assert_eq!(snap.abandoned_retry_exhausted, 1);
        h.shutdown().await;
    }

    /// Same budget on the commit-record PUT: the data object lands, then every
    /// commit PUT fails, giving `max_attempts + 1` commit PUT calls.
    #[tokio::test]
    async fn span_commit_put_makes_exactly_max_attempts_plus_one_calls() {
        let max_attempts = 3;
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Transient("commit down".into()))
                .with_key_contains("/c/"),
        );
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let h = Harness::spawn_with_store(exhaustion_config(max_attempts), Arc::clone(&store));

        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(SpanShardMsg::Write {
            arrival: false,
            tenant: TenantId::new("acme"),
            spans: vec![norm_span(1, 1, 1_000, "op")],
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");
        let err = ack_rx
            .await
            .expect("ack sender not dropped")
            .expect_err("a commit PUT that always fails must abandon the flush");
        assert!(matches!(err, SpanWriteError::Abandoned(_)));

        assert_eq!(
            fault.fault_count(Op::Put, FaultKind::Transient),
            u64::from(max_attempts) + 1,
            "total commit PUT calls must be max_attempts + 1"
        );
        let snap = h.metrics.snapshot();
        assert_eq!(snap.put_retries, u64::from(max_attempts));
        assert_eq!(snap.abandoned_retry_exhausted, 1);

        let objects = list_all(store.as_ref(), "t/").await.expect("list");
        assert!(
            objects.iter().any(|o| o.key.contains("/l0/")),
            "the data object landed (orphan) before the commit PUT failed"
        );
        assert!(
            !objects.iter().any(|o| o.key.contains("/c/")),
            "no commit record ever lands"
        );
        h.shutdown().await;
    }

    /// The retry backoff waits on the injected `Clock`: with a huge backoff
    /// delay the flush parks after one retryable data-PUT fault and does not
    /// ack until the test advances the injected clock past that delay. A real
    /// timer would ignore the advance and could only finish by truly sleeping.
    #[tokio::test]
    async fn span_retry_backoff_waits_on_the_injected_clock() {
        let plan = FaultPlan::empty().with_sequence(
            Sequence::new(Op::Put)
                .with_key_contains("/l0/")
                .then_fault(ScriptedFault::Transient("blip".into()))
                .then_passthrough(),
        );
        let store: Arc<dyn ObjectStoreBackend> =
            Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let backoff = Duration::from_secs(1_000);
        let config = IngestConfig {
            shard_count: 1,
            target_bytes: 1,
            max_flush_delay: Duration::from_secs(3600),
            flush_tick: Duration::from_millis(10),
            put_retry_max_attempts: 4,
            put_retry_base_delay: backoff,
            put_retry_max_delay: backoff,
            ..IngestConfig::default()
        };
        let h = Harness::spawn_with_store(config, Arc::clone(&store));
        let tenant = TenantId::new("acme");

        let (ack_tx, mut ack_rx) = oneshot::channel();
        h.tx.send(SpanShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            spans: vec![norm_span(1, 1, 1_000, "op")],
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");

        // Wait until the one retry is taken and the flush parks in backoff.
        while h.metrics.snapshot().put_retries < 1 {
            tokio::task::yield_now().await;
        }
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert!(
            matches!(
                ack_rx.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ),
            "the flush must stay parked in backoff while the injected clock is still"
        );

        h.clock.advance_ns(1_100 * 1_000_000_000);
        let token = ack_rx
            .await
            .expect("ack sender not dropped")
            .expect("the retried flush commits once the clock advances");
        let (_rec, scanned) = read_back(h.store.as_ref(), &tenant.hash(), &token).await;
        assert_eq!(scanned.len(), 1);
        assert_eq!(h.metrics.snapshot().put_retries, 1);
        h.shutdown().await;
    }

    /// An `RngSource` whose jitter draw panics, used only to inject a panic
    /// inside a spawned flush task's retry backoff (`backoff_sleep` is the one
    /// call site that touches the rng). `new_uuid` is never reached on that
    /// path.
    struct PanicOnJitterRng;

    impl RngSource for PanicOnJitterRng {
        fn jitter_ms(&self, _max_ms: u64) -> u64 {
            panic!("injected panic inside the flush task");
        }

        fn new_uuid(&self) -> Uuid {
            Uuid::nil()
        }
    }

    /// ADR-0067 decision 1 + requirement 5: `Shutdown` must not return until
    /// every in-flight flush is durable. The flush's data PUT is held so the
    /// flush is provably in flight when `Shutdown` is requested; the actor must
    /// stay inside `join_all_flushes` (its `done` unfired) until the PUT is
    /// released and the object and commit record are durable.
    ///
    /// Flip proof: deleting `self.join_all_flushes().await;` from
    /// `SpanShardActor::flush_all` makes this test fail -- `done` then fires
    /// while the data PUT is still held, so the `try_recv() == Empty` assertion
    /// trips and no `/l0/` object is durable.
    #[tokio::test]
    async fn shutdown_joins_inflight_flush_before_returning() {
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let h = Harness::spawn_with_store(flush_on_first(), Arc::clone(&store));
        let gate = fault.hold(Op::Put, Some("/l0/".to_string()), Occurrence::Nth(1));

        h.tx.send(SpanShardMsg::Write {
            arrival: false,
            tenant: TenantId::new("acme"),
            spans: vec![norm_span(1, 1, 1_000, "op")],
            ack: None,
            charge: None,
        })
        .await
        .expect("send write");
        gate.wait_until_held(1).await;

        let (done_tx, mut done_rx) = oneshot::channel();
        h.tx.send(SpanShardMsg::Shutdown { done: done_tx })
            .await
            .expect("send shutdown");
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
        assert!(
            matches!(
                done_rx.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ),
            "shutdown returned while a flush PUT was still in flight"
        );
        let before = list_all(store.as_ref(), "t/").await.expect("list");
        assert!(
            !before.iter().any(|o| o.key.contains("/l0/")),
            "the held PUT has written no object yet"
        );

        let ids = gate.held();
        assert_eq!(ids.len(), 1, "exactly one PUT is held");
        gate.release(ids[0]);
        done_rx
            .await
            .expect("shutdown completes once the flush is durable");

        let objects = list_all(store.as_ref(), "t/").await.expect("list");
        assert!(
            objects.iter().any(|o| o.key.contains("/l0/")),
            "the joined flush stored its data object before shutdown returned"
        );
        assert!(
            objects.iter().any(|o| o.key.contains("/c/")),
            "the joined flush stored its commit record before shutdown returned"
        );
        let _ = h.task.await;
    }

    /// ADR-0069 refund on the happy path, asserted against the budget's own
    /// `in_flight_bytes` gauge: the flush charge returns the gauge to exactly
    /// the sentinel it started at.
    #[tokio::test]
    async fn charge_refunded_once_on_successful_flush() {
        const SENTINEL: u64 = 4_242;
        const FLUSH: u64 = 777;
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000_000));
        let _sentinel = budget.try_charge(SENTINEL).expect("sentinel charge");
        let charge = Arc::new(budget.try_charge(FLUSH).expect("flush charge"));
        assert_eq!(budget.in_flight_bytes(), SENTINEL + FLUSH);

        let h = Harness::spawn(flush_on_first());
        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(SpanShardMsg::Write {
            arrival: false,
            tenant: TenantId::new("acme"),
            spans: vec![norm_span(1, 1, 1_000, "op")],
            ack: Some(ack_tx),
            charge: Some(charge),
        })
        .await
        .expect("send write");
        ack_rx.await.expect("ack").expect("strict write commits");
        h.shutdown().await;
        assert_eq!(
            budget.in_flight_bytes(),
            SENTINEL,
            "the flush charge refunded exactly once on a successful flush"
        );
    }

    /// ADR-0069 refund when the flush is abandoned at the commit PUT.
    #[tokio::test]
    async fn charge_refunded_once_on_publish_failure() {
        const SENTINEL: u64 = 4_242;
        const FLUSH: u64 = 777;
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000_000));
        let _sentinel = budget.try_charge(SENTINEL).expect("sentinel charge");
        let charge = Arc::new(budget.try_charge(FLUSH).expect("flush charge"));

        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Transient("commit down".into()))
                .with_key_contains("/c/"),
        );
        let store: Arc<dyn ObjectStoreBackend> =
            Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let h = Harness::spawn_with_store(exhaustion_config(2), Arc::clone(&store));
        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(SpanShardMsg::Write {
            arrival: false,
            tenant: TenantId::new("acme"),
            spans: vec![norm_span(1, 1, 1_000, "op")],
            ack: Some(ack_tx),
            charge: Some(charge),
        })
        .await
        .expect("send write");
        let err = ack_rx
            .await
            .expect("ack")
            .expect_err("commit PUT that always fails abandons the flush");
        assert!(matches!(err, SpanWriteError::Abandoned(_)));
        h.shutdown().await;
        assert_eq!(
            budget.in_flight_bytes(),
            SENTINEL,
            "the flush charge refunded exactly once on publish failure"
        );
    }

    /// ADR-0069 refund when the flush task panics: `_charges` drops during the
    /// unwind, so the bytes still refund exactly once.
    #[tokio::test]
    async fn charge_refunded_once_on_flush_task_panic() {
        const SENTINEL: u64 = 4_242;
        const FLUSH: u64 = 777;
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000_000));
        let _sentinel = budget.try_charge(SENTINEL).expect("sentinel charge");
        let charge = Arc::new(budget.try_charge(FLUSH).expect("flush charge"));

        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Transient("data down".into()))
                .with_key_contains("/l0/"),
        );
        let store: Arc<dyn ObjectStoreBackend> =
            Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let clock = TestClock::new(BASE_NS);
        let metrics = Arc::new(SpanIngestMetrics::new(1));
        let (tx, rx) = mpsc::channel(64);
        let actor = SpanShardActor::new(
            0,
            Uuid::new_v4(),
            7,
            Arc::clone(&store),
            clock.clone(),
            Arc::new(PanicOnJitterRng),
            exhaustion_config(4),
            Arc::clone(&metrics),
            rx,
            BufferBudgetCeiling::unlimited(),
            DeferralCapFlag::new(exhaustion_config(4).flush_deferral_cap_ns()),
            Arc::new(crate::generation::AlwaysInScope),
            WriteGateSlot::default(),
        );
        let task = tokio::spawn(actor.run());

        tx.send(SpanShardMsg::Write {
            arrival: false,
            tenant: TenantId::new("acme"),
            spans: vec![norm_span(1, 1, 1_000, "op")],
            ack: None,
            charge: Some(charge),
        })
        .await
        .expect("send write");

        let mut refunded = false;
        for _ in 0..100_000 {
            if budget.in_flight_bytes() == SENTINEL {
                refunded = true;
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            refunded,
            "the panicking flush task must still refund the charge exactly once (gauge {} != {SENTINEL})",
            budget.in_flight_bytes()
        );
        let _ = task.await;
    }

    /// Spans do not dedup at query time (docs/consistency-model.md), so
    /// resolution over pipelined flushes must include BOTH landed commits even
    /// when a higher seq lands first. seq0's commit PUT is held so seq1 commits
    /// first; both objects resolve independently with no loss and no
    /// duplication.
    #[tokio::test]
    async fn catalog_resolve_correct_over_out_of_order_commit_landings() {
        let config = IngestConfig {
            max_inflight_flushes: 2,
            max_inflight_flushes_per_tenant: Some(2),
            ..flush_on_first()
        };
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let h = Harness::spawn_with_store(config, Arc::clone(&store));
        let tenant = TenantId::new("acme");
        let gate = fault.hold(Op::Put, Some("/c/".to_string()), Occurrence::Nth(1));

        let (ack_a_tx, mut ack_a_rx) = oneshot::channel();
        h.tx.send(SpanShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            spans: vec![norm_span(1, 1, 1_000, "a")],
            ack: Some(ack_a_tx),
            charge: None,
        })
        .await
        .expect("send A");
        gate.wait_until_held(1).await;

        let (ack_b_tx, ack_b_rx) = oneshot::channel();
        h.tx.send(SpanShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            spans: vec![norm_span(2, 1, 2_000, "b")],
            ack: Some(ack_b_tx),
            charge: None,
        })
        .await
        .expect("send B");
        let token_b = ack_b_rx.await.expect("ack B").expect("B commits first");
        assert!(
            matches!(
                ack_a_rx.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ),
            "seq0 must still be in flight while seq1 has already committed"
        );

        let ids = gate.held();
        assert_eq!(ids.len(), 1);
        gate.release(ids[0]);
        let token_a = ack_a_rx
            .await
            .expect("ack A")
            .expect("A commits after release");

        let (rec_a, spans_a) = read_back(store.as_ref(), &tenant.hash(), &token_a).await;
        let (rec_b, spans_b) = read_back(store.as_ref(), &tenant.hash(), &token_b).await;
        assert_eq!(rec_a.writer_seq, 0, "A pinned first -> seq 0");
        assert_eq!(
            rec_b.writer_seq, 1,
            "B pinned second -> seq 1, though it landed first"
        );
        assert_ne!(token_a, token_b, "each flush resolves to its own object");
        assert_eq!(spans_a.len(), 1);
        assert_eq!(spans_b.len(), 1);
        assert_eq!(
            spans_a[0].name, "a",
            "seq0's span resolves to its own object"
        );
        assert_eq!(
            spans_b[0].name, "b",
            "seq1's span resolves to its own object"
        );
        h.shutdown().await;
    }

    /// Issue #865: the span pipeline's `flush_permit_wait_ns` is measured on
    /// the injected clock, exactly like the metrics and log pipelines. Flush
    /// A holds the only permit (`max_inflight_flushes: 1`) with its data PUT
    /// held open; flush B queues behind it. Advancing the clock while B waits
    /// on the semaphore, then releasing A, pins B's recorded wait to exactly
    /// the advance.
    ///
    /// Prove-the-test: reverting the acquire site in `flush` to the pre-fix
    /// code (no `permit_wait_start_ns` / `record_shard_flush_permit_wait_ns`
    /// around `semaphore.acquire_owned()`) makes the final assertion fail --
    /// `flush_permit_wait_ns_total` stays 0 no matter how long B actually
    /// waited for the permit.
    #[tokio::test]
    async fn permit_wait_is_measured_on_the_injected_clock() {
        let config = IngestConfig {
            max_inflight_flushes: 1,
            ..flush_on_first()
        };
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let h = Harness::spawn_with_store(config, Arc::clone(&store));
        let tenant = TenantId::new("acme");
        // Held on A's data PUT, so A holds the flush's one permit for its
        // whole duration rather than releasing it before B is sent.
        let gate = fault.hold(Op::Put, Some("/l0/".to_string()), Occurrence::Nth(1));

        let (ack_a_tx, ack_a_rx) = oneshot::channel();
        h.tx.send(SpanShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            spans: vec![norm_span(1, 1, 1_000, "a")],
            ack: Some(ack_a_tx),
            charge: None,
        })
        .await
        .expect("send A");
        gate.wait_until_held(1).await;

        let (ack_b_tx, ack_b_rx) = oneshot::channel();
        h.tx.send(SpanShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            spans: vec![norm_span(2, 1, 2_000, "b")],
            ack: Some(ack_b_tx),
            charge: None,
        })
        .await
        .expect("send B");

        // Nothing else in this test blocks the executor, so yielding a
        // bounded number of times deterministically lets B's flush task run
        // up to (and park on) the semaphore acquire before the clock moves.
        for _ in 0..1_000 {
            tokio::task::yield_now().await;
        }

        h.clock.advance_ns(5_000);

        let ids = gate.held();
        assert_eq!(ids.len(), 1, "exactly one PUT is held (A's)");
        gate.release(ids[0]);

        ack_a_rx.await.expect("ack A").expect("A commits");
        ack_b_rx
            .await
            .expect("ack B")
            .expect("B commits once A releases the permit");

        let snapshot = h.metrics.snapshot();
        assert_eq!(
            snapshot.flush_permit_wait_ns_total, 5_000,
            "B's recorded wait must equal exactly the clock advance while it queued for the permit"
        );
        let by_shard = h.metrics.shard_skew_by_shard();
        let shard0 = by_shard
            .iter()
            .find(|(shard, _)| *shard == 0)
            .expect("shard 0 flushed both A and B");
        assert_eq!(
            shard0.1.flush_permit_wait_ns, 5_000,
            "the wait must be recorded against the shard that actually flushed, not a constant"
        );

        h.shutdown().await;
    }

    /// One span shard actor (index 3) whose scan-set check and hand-back target
    /// the test scripts, the span counterpart of `crate::shard`'s
    /// `HandBackRig`. The clock never advances, so only the test's
    /// `FlushNow`/`Shutdown` messages flush.
    struct HandBackRig {
        tx: mpsc::Sender<SpanShardMsg>,
        scope: Arc<crate::generation::ScriptedScope<SpanShardMsg>>,
        metrics: Arc<SpanIngestMetrics>,
        store: Arc<dyn ObjectStoreBackend>,
        budget: Arc<IngestByteBudget>,
        clock: Arc<TestClock>,
        task: JoinHandle<()>,
    }

    const HAND_BACK: ScanCheck = ScanCheck::HandBack {
        scan_count: 3,
        target_count: 2,
        reason: HandBackReason::RetiredIndex,
    };

    /// The same two-shard target, for an hour another generation owns.
    const MISMATCH: ScanCheck = ScanCheck::HandBack {
        scan_count: 4,
        target_count: 2,
        reason: HandBackReason::GenerationMismatch,
    };

    /// See `crate::shard`'s `ticking_config`.
    fn ticking_config() -> IngestConfig {
        IngestConfig {
            shard_count: 4,
            max_flush_delay: Duration::from_millis(50),
            max_flush_delay_idle: Duration::from_millis(50),
            flush_tick: Duration::from_millis(10),
            ..IngestConfig::default()
        }
    }

    /// A hand-back target whose two-slot mailbox is already full.
    fn full_target() -> (mpsc::Sender<SpanShardMsg>, mpsc::Receiver<SpanShardMsg>) {
        let (tx, rx) = mpsc::channel(2);
        fill(&tx);
        (tx, rx)
    }

    fn fill(tx: &mpsc::Sender<SpanShardMsg>) {
        while tx
            .try_send(SpanShardMsg::FlushNow {
                done: oneshot::channel().0,
            })
            .is_ok()
        {}
    }

    /// Advances the clock one 10 ms tick at a time, yielding after each,
    /// until `probe` holds or 400 ticks pass.
    async fn tick_until(clock: &TestClock, mut probe: impl FnMut() -> bool) -> bool {
        for _ in 0..400 {
            if probe() {
                return true;
            }
            clock.advance_ns(10_000_000);
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
        }
        probe()
    }

    /// Yields, without moving the clock, until `probe` holds or the budget
    /// runs out.
    async fn yields_until(mut probe: impl FnMut() -> bool) -> bool {
        for _ in 0..10_000 {
            if probe() {
                return true;
            }
            tokio::task::yield_now().await;
        }
        probe()
    }

    impl HandBackRig {
        fn new(target: Option<mpsc::Sender<SpanShardMsg>>) -> Self {
            let config = IngestConfig {
                shard_count: 4,
                ..IngestConfig::default()
            };
            Self::with(HAND_BACK, target, config)
        }

        fn with(
            verdict: ScanCheck,
            target: Option<mpsc::Sender<SpanShardMsg>>,
            config: IngestConfig,
        ) -> Self {
            let (rig, start) = Self::parked(verdict, target, config);
            start.send(()).expect("actor task waits for its start");
            rig
        }

        /// See `crate::shard`'s `HandBackRig::parked`.
        fn parked(
            verdict: ScanCheck,
            target: Option<mpsc::Sender<SpanShardMsg>>,
            config: IngestConfig,
        ) -> (Self, oneshot::Sender<()>) {
            let scope = crate::generation::ScriptedScope::new(verdict, target);
            let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
            let metrics = Arc::new(SpanIngestMetrics::new(4));
            let clock = TestClock::new(BASE_NS);
            scope.set_clock(clock.clone());
            let (tx, rx) = mpsc::channel(64);
            let actor = Self::actor(
                config,
                scope.clone(),
                Arc::clone(&store),
                Arc::clone(&metrics),
                clock.clone(),
                rx,
            );
            let (start, started) = oneshot::channel::<()>();
            let rig = HandBackRig {
                tx,
                scope,
                metrics,
                store,
                budget: IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1 << 30)),
                clock,
                task: tokio::spawn(async move {
                    if started.await.is_ok() {
                        actor.run().await;
                    }
                }),
            };
            (rig, start)
        }

        /// The shard-3 actor a rig runs.
        fn actor(
            config: IngestConfig,
            scope: Arc<crate::generation::ScriptedScope<SpanShardMsg>>,
            store: Arc<dyn ObjectStoreBackend>,
            metrics: Arc<SpanIngestMetrics>,
            clock: Arc<TestClock>,
            rx: mpsc::Receiver<SpanShardMsg>,
        ) -> SpanShardActor {
            SpanShardActor::new(
                3,
                Uuid::new_v4(),
                1,
                store,
                clock,
                Arc::new(ravel_commit::rng::SystemRng),
                config,
                metrics,
                rx,
                BufferBudgetCeiling::unlimited(),
                DeferralCapFlag::new(config.flush_deferral_cap_ns()),
                scope,
                WriteGateSlot::default(),
            )
        }

        /// An actor over `config` that never runs, for a test that calls its
        /// methods directly.
        fn idle_actor(config: IngestConfig) -> SpanShardActor {
            Self::actor(
                config,
                crate::generation::ScriptedScope::new(ScanCheck::InScanSet, None),
                Arc::new(MemoryStore::new()),
                Arc::new(SpanIngestMetrics::new(4)),
                TestClock::new(BASE_NS),
                mpsc::channel(1).1,
            )
        }

        /// Commit records written under this rig's shard index, 3.
        async fn own_commits(&self) -> usize {
            list_all(self.store.as_ref(), "t/")
                .await
                .expect("list")
                .into_iter()
                .filter(|o| o.key.contains("/c/0003/"))
                .count()
        }

        /// Spans across the commit records written under shard index 3.
        async fn own_spans(&self) -> u64 {
            let mut spans = 0;
            for object in list_all(self.store.as_ref(), "t/").await.expect("list") {
                if object.key.contains("/c/0003/") {
                    let bytes = self
                        .store
                        .get(&object.key, GetRange::Full)
                        .await
                        .expect("get commit record")
                        .data;
                    spans += record::decode(&bytes).expect("decode").sample_count;
                }
            }
            spans
        }

        /// Six spans on six traces, which split across a two-shard set.
        fn six_spans() -> Vec<NormalizedSpan> {
            let spans: Vec<NormalizedSpan> =
                (0..6u8).map(|i| norm_span(i + 1, 1, 1_000, "op")).collect();
            let targets: HashSet<u32> = spans
                .iter()
                .map(|s| shard_for_span(&s.trace_id, 2))
                .collect();
            assert_eq!(targets.len(), 2, "the spans split across both targets");
            spans
        }

        /// Buffers six spans of tenant `acme` on six traces, under one charge
        /// of `bytes`.
        async fn write(&self, bytes: u64) -> Arc<IngestByteCharge> {
            self.write_acked(bytes, None).await
        }

        /// [`Self::write`] with a strict waiter, answered on the returned
        /// receiver.
        async fn write_strict(
            &self,
            bytes: u64,
        ) -> (
            Arc<IngestByteCharge>,
            oneshot::Receiver<Result<CommitToken, SpanWriteError>>,
        ) {
            let (ack, answer) = oneshot::channel();
            (self.write_acked(bytes, Some(ack)).await, answer)
        }

        async fn write_acked(&self, bytes: u64, ack: Option<SpanAck>) -> Arc<IngestByteCharge> {
            self.write_as("acme", bytes, ack).await
        }

        /// Buffers the six spans for `tenant`, under one charge of `bytes`.
        async fn write_tenant(&self, tenant: &str, bytes: u64) -> Arc<IngestByteCharge> {
            self.write_as(tenant, bytes, None).await
        }

        async fn write_as(
            &self,
            tenant: &str,
            bytes: u64,
            ack: Option<SpanAck>,
        ) -> Arc<IngestByteCharge> {
            let charge = Arc::new(self.budget.try_charge(bytes).expect("charge"));
            self.tx
                .send(SpanShardMsg::Write {
                    arrival: false,
                    tenant: TenantId::new(tenant),
                    spans: Self::six_spans(),
                    ack,
                    charge: Some(Arc::clone(&charge)),
                })
                .await
                .expect("send write");
            charge
        }

        async fn flush_now(&self) {
            let (done, wait) = oneshot::channel();
            self.tx
                .send(SpanShardMsg::FlushNow { done })
                .await
                .expect("send FlushNow");
            wait.await.expect("FlushNow answered");
        }

        /// Hands the buffer to a live test-owned target and returns every
        /// span and charge the actor sends it.
        async fn drain_to_live_target(&self) -> (usize, Vec<Arc<IngestByteCharge>>) {
            let (target, mut inbox) = mpsc::channel(16);
            self.scope.set(HAND_BACK, Some(target));
            self.flush_now().await;
            let (mut records, mut charges) = (0, Vec::new());
            while let Ok(msg) = inbox.try_recv() {
                if let SpanShardMsg::HandBack {
                    spans, charges: c, ..
                } = msg
                {
                    records += spans.len();
                    charges.extend(c);
                }
            }
            (records, charges)
        }
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_target_closed_after_the_liveness_check_returns_the_rows`.
    ///
    /// Guard: the `.absorb(..)` call on the kept buffer in `hand_back`'s
    /// failed-send branch.
    #[tokio::test]
    async fn a_target_closed_after_the_liveness_check_returns_the_spans() {
        let (closed, inbox) = mpsc::channel(16);
        drop(inbox);
        let rig = HandBackRig::new(Some(closed));
        let charge = rig.write(4_096).await;
        let charge_ptr = Arc::as_ptr(&charge);
        drop(charge);

        rig.flush_now().await;
        let snap = rig.metrics.snapshot();
        assert_eq!(
            rig.budget.in_flight_bytes(),
            4_096,
            "the charge is still held"
        );
        assert_eq!(snap.hand_back_failures, 1);
        assert_eq!(snap.rerouted_flushes, 0);

        let (spans, charges) = rig.drain_to_live_target().await;
        assert_eq!(spans, 6, "every span stayed in the source buffer");
        assert_eq!(charges.len(), 2, "one clone per target message");
        assert!(
            charges
                .iter()
                .all(|c| std::ptr::eq(Arc::as_ptr(c), charge_ptr))
        );
        drop(charges);
        assert_eq!(rig.budget.in_flight_bytes(), 0);
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// A dead or condemned target keeps the whole buffer, counted once.
    ///
    /// Guard: `self.tenants.insert(tenant, buf)` in the `else if enforced`
    /// branch of `flush_tenant`'s hand-back arm.
    #[tokio::test]
    async fn a_dead_target_keeps_the_whole_source_buffer() {
        let rig = HandBackRig::new(None);
        drop(rig.write(4_096).await);

        rig.flush_now().await;
        rig.flush_now().await;
        assert_eq!(rig.metrics.snapshot().hand_back_failures, 1);
        assert_eq!(rig.budget.in_flight_bytes(), 4_096);
        let (spans, charges) = rig.drain_to_live_target().await;
        assert_eq!(spans, 6);
        drop(charges);
        assert!(
            list_all(rig.store.as_ref(), "t/")
                .await
                .expect("list")
                .is_empty()
        );
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// A teardown whose hand-back target is not live writes in place and
    /// counts it.
    ///
    /// Guard: `self.metrics.record_teardown_unscanned_write()` in the last
    /// branch of `flush_tenant`'s hand-back arm, and the `buf` it falls
    /// through with.
    #[tokio::test]
    async fn a_teardown_with_a_dead_target_writes_in_place_and_counts_it() {
        let rig = HandBackRig::new(None);
        drop(rig.write(4_096).await);

        let (done, wait) = oneshot::channel();
        rig.tx
            .send(SpanShardMsg::Shutdown { done })
            .await
            .expect("send Shutdown");
        wait.await.expect("Shutdown answered");
        let snap = rig.metrics.snapshot();
        assert_eq!(snap.teardown_unscanned_writes, 1);
        assert_eq!(snap.flush_all_residue_tenants, 0);
        assert_eq!(rig.budget.in_flight_bytes(), 0);
        let commits: Vec<String> = list_all(rig.store.as_ref(), "t/")
            .await
            .expect("list")
            .into_iter()
            .map(|o| o.key)
            .filter(|k| k.contains("/c/0003/"))
            .collect();
        assert_eq!(commits.len(), 1, "one commit under shard 3, {commits:?}");
        rig.task.await.expect("actor ends");
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_full_upward_mailbox_is_retried_until_the_deferral_cap`.
    ///
    /// Guards: the `mismatch_retry_spent(..)` arm of `flush_tenant` and its
    /// waiter strip, and the `.absorb(..)` call on the kept buffer in
    /// `hand_back`.
    #[tokio::test]
    async fn a_full_upward_mailbox_is_retried_until_the_deferral_cap() {
        let config = ticking_config();
        let (target, mut inbox) = full_target();
        let rig = HandBackRig::with(MISMATCH, Some(target.clone()), config);
        rig.scope.set_wait(false);
        drop(rig.write(4_096).await);

        assert!(
            tick_until(&rig.clock, || rig.metrics.snapshot().hand_back_failures
                == 1)
            .await,
            "the age trigger tries the hand-back"
        );
        let snap = rig.metrics.snapshot();
        assert_eq!(
            rig.budget.in_flight_bytes(),
            4_096,
            "the spans and their charge are back in the source buffer"
        );
        assert_eq!(snap.rerouted_flushes, 0);
        assert_eq!(snap.generation_mismatch_written_in_place, 0);

        while inbox.try_recv().is_ok() {}
        assert!(
            tick_until(&rig.clock, || rig.metrics.snapshot().rerouted_flushes == 1).await,
            "a later trigger with room hands the spans over"
        );
        let (mut spans, mut charges) = (0, Vec::new());
        while let Ok(msg) = inbox.try_recv() {
            if let SpanShardMsg::HandBack {
                spans: s,
                charges: c,
                ..
            } = msg
            {
                spans += s.len();
                charges.extend(c);
            }
        }
        assert_eq!(spans, 6, "every span is handed over");
        assert_eq!(
            rig.metrics.snapshot().rerouted_flushes_generation_mismatch,
            1
        );
        drop(charges);
        assert_eq!(rig.budget.in_flight_bytes(), 0);

        fill(&target);
        drop(rig.write(4_096).await);
        assert!(
            tick_until(&rig.clock, || rig.metrics.snapshot().hand_back_failures
                == 2)
            .await,
            "the second buffer's hand-back fails on the full mailbox"
        );
        let cap_ns = config.flush_deferral_cap_ns();
        rig.clock.advance_ns(cap_ns - 1);
        assert!(!yields_until(|| rig.budget.in_flight_bytes() == 0).await);
        assert_eq!(
            rig.metrics.snapshot().generation_mismatch_written_in_place,
            0,
            "retried, not written, short of the cap"
        );
        // A strict write joining after that retry is still attached when the
        // cap is reached.
        let (charge, answer) = rig.write_strict(4_096).await;
        drop(charge);
        // Before the clock moves, or the tick can win the actor's select and
        // write the buffer before the strict write joins it.
        assert!(
            yields_until(|| rig.tx.capacity() == rig.tx.max_capacity()).await,
            "the actor takes the strict write"
        );
        assert!(
            tick_until(&rig.clock, || rig.budget.in_flight_bytes() == 0).await,
            "written once the deferral reaches the cap"
        );
        for _ in 0..5 {
            rig.clock.advance_ns(10_000_000);
            yields_until(|| false).await;
        }
        let snap = rig.metrics.snapshot();
        assert_eq!(snap.generation_mismatch_written_in_place, 1);
        assert_eq!(snap.rerouted_flushes, 1);
        assert_eq!(rig.own_commits().await, 1, "written under shard 3");
        match answer.await.expect("waiter answered") {
            Err(SpanWriteError::Abandoned(msg)) => assert_eq!(
                msg, DEFERRAL_CAP_ABANDONED,
                "not acknowledged from a flush at the cap"
            ),
            other => panic!("expected the deferral-cap Abandoned, got {other:?}"),
        }
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_drain_with_a_full_upward_target_answers_with_nothing_buffered`.
    ///
    /// Guard: the `DrainIntent::Retryable` last pass in `flush_all`.
    #[tokio::test]
    async fn a_drain_with_a_full_upward_target_answers_with_nothing_buffered() {
        let config = IngestConfig {
            shard_count: 4,
            ..IngestConfig::default()
        };
        let (target, _inbox) = full_target();
        let rig = HandBackRig::with(MISMATCH, Some(target), config);
        rig.scope.set_wait(false);
        drop(rig.write(4_096).await);

        rig.flush_now().await;
        let snap = rig.metrics.snapshot();
        assert_eq!(
            rig.budget.in_flight_bytes(),
            0,
            "nothing is left buffered when the drain answers"
        );
        assert_eq!(snap.generation_mismatch_written_in_place, 1);
        assert_eq!(snap.rerouted_flushes, 0);
        assert_eq!(rig.own_commits().await, 1, "written under shard 3");
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// See `crate::shard`'s `first_mismatch_flush`.
    async fn first_mismatch_flush(
        rig: &HandBackRig,
    ) -> crate::span_metrics::SpanIngestMetricsSnapshot {
        assert!(
            tick_until(&rig.clock, || {
                let snap = rig.metrics.snapshot();
                snap.generation_mismatch_written_in_place + snap.hand_back_failures > 0
            })
            .await,
            "the age trigger opens the flush"
        );
        for _ in 0..5 {
            rig.clock.advance_ns(10_000_000);
            yields_until(|| false).await;
        }
        rig.metrics.snapshot()
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_strict_waiter_on_a_spent_stale_view_hold_is_abandoned`.
    #[tokio::test]
    async fn a_strict_waiter_on_a_spent_stale_view_hold_is_abandoned() {
        let config = IngestConfig {
            shard_count: 4,
            max_flush_lifetime: Duration::from_secs(60),
            ..IngestConfig::default()
        };
        let rig = HandBackRig::with(ScanCheck::Unknown, None, config);
        let (charge, mut answer) = rig.write_strict(4_096).await;
        drop(charge);
        rig.flush_now().await;
        rig.clock.advance_ns(60_000_000_000 - 1);
        rig.flush_now().await;
        assert!(
            matches!(answer.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "held one nanosecond inside the bound"
        );
        assert_eq!(rig.budget.in_flight_bytes(), 4_096);

        rig.clock.advance_ns(1);
        rig.flush_now().await;
        match answer.try_recv() {
            Ok(Err(SpanWriteError::Abandoned(msg))) => assert_eq!(msg, STALE_VIEW_ABANDONED),
            other => panic!("expected the stale-view Abandoned, got {other:?}"),
        }
        let snap = rig.metrics.snapshot();
        assert_eq!(snap.abandoned_stale_provisioning, 1);
        assert_eq!(snap.stale_provisioning_flushes, 1);
        assert_eq!(rig.budget.in_flight_bytes(), 0, "the bytes are refunded");
        assert_eq!(rig.own_commits().await, 0, "nothing is written");
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// A spent stale-view hold whose provisioning read never answers does not
    /// stop the actor: twice its mailbox's capacity of `beta` writes is queued
    /// without waiting, and `beta`'s buffer is published on its age trigger
    /// while `acme`'s stays held (issue #4363).
    ///
    /// Guard: the actor only requesting the read outside a drain
    /// (`StaleViewHold::advance`), never awaiting it. Awaiting the re-read on
    /// the trigger that finds the hold spent, bounded by `max_flush_lifetime`
    /// or unbounded, parks the actor: the 65th write finds the mailbox full and `beta` is never published.
    #[tokio::test]
    async fn a_hanging_read_on_a_spent_hold_does_not_stop_the_actor() {
        let config = IngestConfig {
            max_flush_lifetime: Duration::from_secs(60),
            ..ticking_config()
        };
        let rig = HandBackRig::with(ScanCheck::Unknown, None, config);
        rig.scope.set_read(ScriptedRead::Hangs);
        drop(rig.write(4_096).await);
        assert!(
            tick_until(&rig.clock, || rig
                .metrics
                .snapshot()
                .stale_provisioning_flushes
                == 1)
            .await,
            "the age trigger holds the flush"
        );
        rig.clock.advance_ns(STALE_BOUND_NS);
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
        assert_eq!(rig.scope.reads(), 1, "the spent hold requested a read");

        rig.scope
            .set_tenant_verdict(TenantId::new("beta").hash(), ScanCheck::InScanSet);
        for i in 0..2 * rig.tx.max_capacity() {
            let sent = rig.tx.try_send(SpanShardMsg::Write {
                arrival: false,
                tenant: TenantId::new("beta"),
                spans: HandBackRig::six_spans(),
                ack: None,
                charge: None,
            });
            assert!(sent.is_ok(), "write {i} found room");
            rig.clock.advance_ns(1_000_000);
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
        }
        drop(rig.write_tenant("beta", 8_192).await);
        assert!(
            tick_until(&rig.clock, || rig.budget.in_flight_bytes() == 4_096).await,
            "beta is published; acme is held"
        );
        assert_eq!(rig.metrics.snapshot().abandoned_stale_provisioning, 0);
        assert_eq!(rig.scope.reads(), 1, "the later triggers joined the read");

        let HandBackRig {
            tx, clock, task, ..
        } = rig;
        drop(tx);
        for _ in 0..10 {
            if task.is_finished() {
                break;
            }
            clock.advance_ns(STALE_BOUND_NS);
            for _ in 0..200 {
                tokio::task::yield_now().await;
            }
        }
        task.await.expect("actor ends");
    }

    /// The stale-view bound of [`stale_view_config`].
    const STALE_BOUND_NS: i64 = 60_000_000_000;

    fn stale_view_config() -> IngestConfig {
        IngestConfig {
            shard_count: 4,
            max_flush_lifetime: Duration::from_secs(60),
            ..IngestConfig::default()
        }
    }

    /// Drains the rig under an untrusted view and returns how many flushes it
    /// has dropped on a spent stale-view hold so far.
    async fn unknown_flush(rig: &HandBackRig) -> u64 {
        rig.scope.set(ScanCheck::Unknown, None);
        rig.flush_now().await;
        rig.metrics.snapshot().abandoned_stale_provisioning
    }

    /// Asserts one more bound after the hold restarted drops the buffer, and
    /// ends the rig.
    async fn assert_dropped_one_bound_later(rig: HandBackRig) {
        rig.clock.advance_ns(STALE_BOUND_NS - 1);
        assert_eq!(unknown_flush(&rig).await, 0, "inside the restarted hold");
        assert_eq!(rig.budget.in_flight_bytes(), 4_096);
        rig.clock.advance_ns(1);
        assert_eq!(unknown_flush(&rig).await, 1, "the restarted hold is spent");
        assert_eq!(rig.budget.in_flight_bytes(), 0);
        assert_eq!(rig.own_commits().await, 0);
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_successful_read_during_a_stale_view_hold_restarts_it`.
    #[tokio::test]
    async fn a_successful_read_during_a_stale_view_hold_restarts_it() {
        let rig = HandBackRig::with(ScanCheck::Unknown, None, stale_view_config());
        drop(rig.write(4_096).await);
        assert_eq!(unknown_flush(&rig).await, 0);
        rig.scope.set_refreshed_at(Some(BASE_NS + 1_000_000));
        rig.clock.advance_ns(2 * STALE_BOUND_NS);
        assert_eq!(unknown_flush(&rig).await, 0, "the read restarted the hold");
        assert_eq!(rig.metrics.snapshot().stale_provisioning_flushes, 1);
        assert_dropped_one_bound_later(rig).await;
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_read_from_before_a_stale_view_hold_does_not_restart_it`.
    #[tokio::test]
    async fn a_read_from_before_a_stale_view_hold_does_not_restart_it() {
        let rig = HandBackRig::with(ScanCheck::Unknown, None, stale_view_config());
        rig.scope.set_refreshed_at(Some(BASE_NS - 1));
        drop(rig.write(4_096).await);
        assert_eq!(unknown_flush(&rig).await, 0);
        rig.clock.advance_ns(STALE_BOUND_NS - 1);
        assert_eq!(unknown_flush(&rig).await, 0);
        rig.clock.advance_ns(1);
        assert_eq!(unknown_flush(&rig).await, 1, "no read since the hold began");
        assert_eq!(rig.budget.in_flight_bytes(), 0);
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The span counterpart of `crate::shard`'s
    /// `assert_kept_hand_back_restarts_the_hold`.
    async fn assert_kept_hand_back_restarts_the_hold(target: Option<mpsc::Sender<SpanShardMsg>>) {
        let rig = HandBackRig::with(ScanCheck::Unknown, None, stale_view_config());
        rig.scope.set_wait(false);
        drop(rig.write(4_096).await);
        assert_eq!(unknown_flush(&rig).await, 0);
        rig.scope.set(HAND_BACK, target);
        rig.clock.advance_ns(1_000_000_000);
        rig.flush_now().await;
        assert_eq!(rig.metrics.snapshot().hand_back_failures, 1);
        assert_eq!(rig.budget.in_flight_bytes(), 4_096, "the rows were kept");
        rig.clock.advance_ns(STALE_BOUND_NS - 1_000_000_000);
        assert_eq!(unknown_flush(&rig).await, 0, "the hold restarted here");
        assert_dropped_one_bound_later(rig).await;
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_hand_back_to_a_dead_target_restarts_the_stale_view_hold`.
    #[tokio::test]
    async fn a_hand_back_to_a_dead_target_restarts_the_stale_view_hold() {
        assert_kept_hand_back_restarts_the_hold(None).await;
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_hand_back_to_a_full_mailbox_restarts_the_stale_view_hold`.
    #[tokio::test]
    async fn a_hand_back_to_a_full_mailbox_restarts_the_stale_view_hold() {
        let (target, _inbox) = full_target();
        assert_kept_hand_back_restarts_the_hold(Some(target)).await;
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_scan_set_verdict_restarts_the_stale_view_hold`.
    #[tokio::test]
    async fn a_scan_set_verdict_restarts_the_stale_view_hold() {
        let rig = HandBackRig::with(ScanCheck::Unknown, None, stale_view_config());
        rig.scope.set_floor(FloorCheck::NoView);
        drop(rig.write(4_096).await);
        assert_eq!(unknown_flush(&rig).await, 0);
        rig.scope.set(ScanCheck::InScanSet, None);
        rig.clock.advance_ns(1_000_000_000);
        rig.flush_now().await;
        assert_eq!(rig.budget.in_flight_bytes(), 4_096, "the floor held it");
        rig.clock.advance_ns(STALE_BOUND_NS - 1_000_000_000);
        assert_eq!(unknown_flush(&rig).await, 0, "the hold restarted here");
        assert_dropped_one_bound_later(rig).await;
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_spent_mismatch_retry_restarts_the_stale_view_hold`.
    #[tokio::test]
    async fn a_spent_mismatch_retry_restarts_the_stale_view_hold() {
        let config = stale_view_config();
        let cap_ns = config.flush_deferral_cap_ns();
        assert!(cap_ns > STALE_BOUND_NS);
        let rig = HandBackRig::with(MISMATCH, None, config);
        rig.scope.set_wait(false);
        rig.scope.set_floor(FloorCheck::NoView);
        let (target, _inbox) = full_target();
        rig.scope.set(MISMATCH, Some(target.clone()));
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(rig.metrics.snapshot().hand_back_failures, 1);
        rig.clock.advance_ns(1_000_000_000);
        assert_eq!(unknown_flush(&rig).await, 0, "the hold begins");
        rig.clock.advance_ns(cap_ns);
        rig.scope.set(MISMATCH, Some(target));
        let in_place = rig.metrics.snapshot().generation_mismatch_written_in_place;
        rig.flush_now().await;
        assert!(rig.metrics.snapshot().generation_mismatch_written_in_place > in_place);
        assert_eq!(rig.budget.in_flight_bytes(), 4_096, "the floor held it");
        rig.clock.advance_ns(1_000_000_000);
        assert_eq!(unknown_flush(&rig).await, 0, "the hold restarted");
        assert_dropped_one_bound_later(rig).await;
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_mismatch_to_a_target_not_live_at_the_check_is_written_in_place_at_once`.
    ///
    /// Guard: `target_dead` in the condition of the in-place branch of
    /// `flush_tenant`'s hand-back arm. Without it `hand_back_failures` reads
    /// 1 and nothing is written.
    #[tokio::test]
    async fn a_mismatch_to_a_target_not_live_at_the_check_is_written_in_place_at_once() {
        let rig = HandBackRig::with(MISMATCH, None, ticking_config());
        rig.scope.set_wait(false);
        let (charge, answer) = rig.write_strict(4_096).await;
        drop(charge);

        let snap = first_mismatch_flush(&rig).await;
        assert_eq!(snap.hand_back_failures, 0, "not kept for a retry");
        assert_eq!(snap.generation_mismatch_written_in_place, 1);
        assert_eq!(snap.flushes_by_age, 1, "exactly one flush");
        assert_eq!(snap.rerouted_flushes, 0);
        answer
            .await
            .expect("waiter answered")
            .expect("the in-place write acknowledges the strict waiter");
        assert!(yields_until(|| rig.budget.in_flight_bytes() == 0).await);
        assert_eq!(rig.own_commits().await, 1, "written under shard 3");
        assert_eq!(rig.own_spans().await, 6, "every span, once");
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_mismatch_to_a_target_closed_at_the_send_is_written_in_place_at_once`.
    ///
    /// Guard: `target_dead |= refused.closed` in `hand_back`.
    #[tokio::test]
    async fn a_mismatch_to_a_target_closed_at_the_send_is_written_in_place_at_once() {
        let (closed, inbox) = mpsc::channel(16);
        drop(inbox);
        let rig = HandBackRig::with(MISMATCH, Some(closed), ticking_config());
        rig.scope.set_wait(false);
        let (charge, answer) = rig.write_strict(4_096).await;
        drop(charge);

        let snap = first_mismatch_flush(&rig).await;
        assert_eq!(snap.hand_back_failures, 0, "not kept for a retry");
        assert_eq!(snap.generation_mismatch_written_in_place, 1);
        assert_eq!(snap.flushes_by_age, 1, "exactly one flush");
        assert!(matches!(
            answer.await.expect("waiter answered"),
            Err(SpanWriteError::Abandoned(_))
        ));
        assert!(yields_until(|| rig.budget.in_flight_bytes() == 0).await);
        assert_eq!(rig.own_commits().await, 1, "written under shard 3");
        assert_eq!(rig.own_spans().await, 6, "every span, once");
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_hand_back_queued_behind_shutdown_is_written_exactly_once`.
    ///
    /// Guard: the `self.absorb_spans(..)` call in `close_mailbox`. Pushing
    /// the queued `HandBack` to `unprocessed` instead drops it after the
    /// drain, and the commit count reads 0.
    #[tokio::test]
    async fn a_hand_back_queued_behind_shutdown_is_written_exactly_once() {
        let config = IngestConfig {
            shard_count: 4,
            ..IngestConfig::default()
        };
        let (rig, start) = HandBackRig::parked(ScanCheck::InScanSet, None, config);
        let charge = Arc::new(rig.budget.try_charge(4_096).expect("charge"));
        let mut acked = AckedRuns::default();
        acked.push(6, true);
        let (done, answered) = oneshot::channel();
        rig.tx
            .send(SpanShardMsg::Shutdown { done })
            .await
            .expect("send Shutdown");
        rig.tx
            .send(SpanShardMsg::HandBack {
                tenant: TenantId::new("acme"),
                spans: HandBackRig::six_spans(),
                acked,
                charges: vec![Arc::clone(&charge)],
                arrival: HandBackArrival {
                    oldest_arrival_ns: Some(BASE_NS),
                    min_ingest_ts_ns: Some(BASE_NS),
                    max_ingest_ts_ns: Some(BASE_NS),
                },
                unwritten: HandedArrival::untracked(),
            })
            .await
            .expect("send HandBack behind Shutdown");
        drop(charge);
        start.send(()).expect("actor task waits for its start");

        answered.await.expect("Shutdown answered");
        let snap = rig.metrics.snapshot();
        assert_eq!(snap.flush_all_residue_tenants, 0);
        assert_eq!(rig.budget.in_flight_bytes(), 0, "the charge is released");
        assert_eq!(rig.own_commits().await, 1, "one teardown write");
        assert_eq!(rig.own_spans().await, 6, "every handed-back span, once");
        rig.task.await.expect("actor ends");
    }

    /// See `crate::shard`'s `HAND_BACK_WARN` and its two neighbours.
    const HAND_BACK_WARN: &str = "handing its rows to that hour's shard generation";
    const DEAD_TARGET_WARN: &str = "because a hand-back target shard is dead";
    const RETRY_SPENT_WARN: &str = "kept failing for the flush deferral cap";

    /// The span counterpart of `crate::shard`'s
    /// `a_run_of_in_place_mismatch_writes_warns_once`.
    ///
    /// Guards: `self.in_place_warnings.should_warn(..)` gating the WARN in
    /// the in-place branch of `flush_tenant`'s hand-back arm, and
    /// `self.in_place_warnings.rearm(tenant_hash)` in the `InScanSet` arm.
    #[tokio::test]
    async fn a_run_of_in_place_mismatch_writes_warns_once() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let config = IngestConfig {
            shard_count: 4,
            ..IngestConfig::default()
        };
        let rig = HandBackRig::with(MISMATCH, None, config);
        for _ in 0..3 {
            drop(rig.write(4_096).await);
            rig.flush_now().await;
        }
        assert_eq!(
            rig.metrics.snapshot().generation_mismatch_written_in_place,
            3
        );
        assert_eq!(rig.own_commits().await, 3);
        assert_eq!(warns.count(DEAD_TARGET_WARN), 1, "one WARN for the run");

        rig.scope.set(ScanCheck::InScanSet, None);
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        rig.scope.set(MISMATCH, None);
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(
            rig.metrics.snapshot().generation_mismatch_written_in_place,
            4
        );
        assert_eq!(rig.own_commits().await, 5);
        assert_eq!(
            warns.count(DEAD_TARGET_WARN),
            2,
            "the in-scan flush ended the run"
        );
        assert_eq!(warns.count(HAND_BACK_WARN), 0);
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_run_of_retry_spent_in_place_writes_warns_once`.
    ///
    /// Guard: `self.in_place_warnings.should_warn(..)` gating the WARN in
    /// `flush_tenant`'s `mismatch_retry_spent(..)` arm.
    #[tokio::test]
    async fn a_run_of_retry_spent_in_place_writes_warns_once() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let config = IngestConfig {
            shard_count: 4,
            max_flush_lifetime: Duration::from_secs(7200),
            ..IngestConfig::default()
        };
        assert_eq!(config.flush_deferral_cap_ns(), 0);
        let (target, _inbox) = full_target();
        let rig = HandBackRig::with(MISMATCH, Some(target), config);
        rig.scope.set_wait(false);
        for _ in 0..2 {
            drop(rig.write(4_096).await);
            rig.flush_now().await;
        }
        let snap = rig.metrics.snapshot();
        assert_eq!(snap.hand_back_failures, 2, "each buffer was retried once");
        assert_eq!(snap.generation_mismatch_written_in_place, 2);
        assert_eq!(warns.count(RETRY_SPENT_WARN), 1, "one WARN for the run");
        assert_eq!(warns.count(DEAD_TARGET_WARN), 0);
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The span counterpart of `crate::shard`'s
    /// `an_in_place_write_ends_a_hand_back_run`.
    ///
    /// Guard: `self.handing_back = false` under `!handed.delivered` in the
    /// in-place branch of `flush_tenant`'s hand-back arm.
    #[tokio::test]
    async fn an_in_place_write_ends_a_hand_back_run() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let config = IngestConfig {
            shard_count: 4,
            ..IngestConfig::default()
        };
        let (target, _inbox) = mpsc::channel(64);
        let rig = HandBackRig::with(HAND_BACK, Some(target.clone()), config);
        for _ in 0..2 {
            drop(rig.write(4_096).await);
            rig.flush_now().await;
        }
        assert_eq!(rig.metrics.snapshot().rerouted_flushes, 2);
        assert_eq!(warns.count(HAND_BACK_WARN), 1, "one WARN for the run");

        rig.scope.set(MISMATCH, None);
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(
            rig.metrics.snapshot().generation_mismatch_written_in_place,
            1
        );
        assert_eq!(warns.count(DEAD_TARGET_WARN), 1);

        rig.scope.set(HAND_BACK, Some(target));
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(rig.metrics.snapshot().rerouted_flushes, 3);
        assert_eq!(
            warns.count(HAND_BACK_WARN),
            2,
            "the in-place write ended the run"
        );
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// See `crate::shard`'s `spent_at_once_config`.
    fn spent_at_once_config() -> IngestConfig {
        let config = IngestConfig {
            shard_count: 4,
            max_flush_lifetime: Duration::from_secs(7200),
            ..IngestConfig::default()
        };
        assert_eq!(config.flush_deferral_cap_ns(), 0);
        config
    }

    /// The span counterpart of `crate::shard`'s
    /// `in_place_mismatch_warnings_are_kept_per_tenant`.
    ///
    /// Guard: the tenant in `InPlaceWarnings::should_warn`'s key.
    #[tokio::test]
    async fn in_place_mismatch_warnings_are_kept_per_tenant() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let rig = HandBackRig::with(MISMATCH, None, spent_at_once_config());
        drop(rig.write_tenant("acme", 4_096).await);
        rig.flush_now().await;
        drop(rig.write_tenant("beta", 4_096).await);
        rig.flush_now().await;
        assert_eq!(
            rig.metrics.snapshot().generation_mismatch_written_in_place,
            2
        );
        assert_eq!(warns.count(DEAD_TARGET_WARN), 2, "one WARN per tenant");
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_second_in_place_cause_in_the_same_hour_warns_again`.
    ///
    /// Guard: the cause in `InPlaceWarnings::should_warn`'s key.
    #[tokio::test]
    async fn a_second_in_place_cause_in_the_same_hour_warns_again() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let rig = HandBackRig::with(MISMATCH, None, spent_at_once_config());
        rig.scope.set_wait(false);
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(warns.count(DEAD_TARGET_WARN), 1);

        let (target, _inbox) = full_target();
        rig.scope.set(MISMATCH, Some(target));
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        let snap = rig.metrics.snapshot();
        assert_eq!(snap.hand_back_failures, 1, "retried once");
        assert_eq!(snap.generation_mismatch_written_in_place, 2);
        assert_eq!(warns.count(RETRY_SPENT_WARN), 1, "the second cause warns");
        assert_eq!(warns.count(DEAD_TARGET_WARN), 1);
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The span counterpart of `crate::shard`'s
    /// `an_in_place_write_in_the_next_hour_warns_again`.
    ///
    /// Guard: the hour in `InPlaceWarnings::should_warn`'s comparison.
    #[tokio::test]
    async fn an_in_place_write_in_the_next_hour_warns_again() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let rig = HandBackRig::with(MISMATCH, None, spent_at_once_config());
        for _ in 0..2 {
            drop(rig.write(4_096).await);
            rig.flush_now().await;
        }
        assert_eq!(warns.count(DEAD_TARGET_WARN), 1, "one WARN for the hour");

        rig.clock.advance_ns(3_600_000_000_000);
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(
            rig.metrics.snapshot().generation_mismatch_written_in_place,
            3
        );
        assert_eq!(warns.count(DEAD_TARGET_WARN), 2, "the next hour warns");
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_full_hand_over_ends_an_in_place_episode`.
    ///
    /// Guard: `self.in_place_warnings.rearm(tenant_hash)` where `handed.kept`
    /// is `None` in `flush_tenant`'s hand-back arm.
    #[tokio::test]
    async fn a_full_hand_over_ends_an_in_place_episode() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let rig = HandBackRig::with(MISMATCH, None, spent_at_once_config());
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(warns.count(DEAD_TARGET_WARN), 1);

        let (target, _inbox) = mpsc::channel(64);
        rig.scope.set(MISMATCH, Some(target));
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(rig.metrics.snapshot().rerouted_flushes, 1);

        rig.scope.set(MISMATCH, None);
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(
            rig.metrics.snapshot().generation_mismatch_written_in_place,
            2
        );
        assert_eq!(
            warns.count(DEAD_TARGET_WARN),
            2,
            "the full hand-over ended the episode"
        );
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_partial_hand_over_written_in_place_stays_in_the_hand_back_run`.
    ///
    /// Guard: `if !handed.delivered` around `self.handing_back = false` in
    /// the in-place branch of `flush_tenant`'s hand-back arm.
    #[tokio::test]
    async fn a_partial_hand_over_written_in_place_stays_in_the_hand_back_run() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let rig = HandBackRig::with(MISMATCH, None, spent_at_once_config());
        let (live, _inbox) = mpsc::channel(64);
        let (closed, gone) = mpsc::channel(64);
        drop(gone);
        rig.scope.set_split(MISMATCH, vec![live.clone(), closed]);
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        let snap = rig.metrics.snapshot();
        assert_eq!(snap.rerouted_flushes, 1, "one target took its spans");
        assert_eq!(snap.generation_mismatch_written_in_place, 1);
        assert_eq!(warns.count(HAND_BACK_WARN), 1);
        assert_eq!(warns.count(DEAD_TARGET_WARN), 1);

        rig.scope.set(HAND_BACK, Some(live));
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(rig.metrics.snapshot().rerouted_flushes, 2);
        assert_eq!(warns.count(HAND_BACK_WARN), 1, "still one run");
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_retry_spent_write_ends_a_hand_back_run`.
    ///
    /// Guard: `self.handing_back = false` in `flush_tenant`'s
    /// `mismatch_retry_spent(..)` arm.
    #[tokio::test]
    async fn a_retry_spent_write_ends_a_hand_back_run() {
        let warns = crate::generation::WarnCapture::default();
        let _capture = warns.install();
        let (live, _inbox) = mpsc::channel(64);
        let rig = HandBackRig::with(HAND_BACK, Some(live.clone()), spent_at_once_config());
        rig.scope.set_wait(false);
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(warns.count(HAND_BACK_WARN), 1);

        let (full, _full_inbox) = full_target();
        rig.scope.set(MISMATCH, Some(full));
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(warns.count(RETRY_SPENT_WARN), 1);

        rig.scope.set(HAND_BACK, Some(live));
        drop(rig.write(4_096).await);
        rig.flush_now().await;
        assert_eq!(rig.metrics.snapshot().rerouted_flushes, 2);
        assert_eq!(
            warns.count(HAND_BACK_WARN),
            2,
            "the retry-spent write ended the run"
        );
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_max_flush_delay_past_i64_nanos_never_ages_a_waiting_buffer`.
    ///
    /// Guard: `duration_nanos_saturating(self.config.max_flush_delay)` in
    /// `age_threshold_ns`: cast with `as i64`, the threshold reads -1 and the
    /// buffer is flushed on the first tick.
    #[tokio::test]
    async fn a_max_flush_delay_past_i64_nanos_never_ages_a_waiting_buffer() {
        let config = IngestConfig {
            max_flush_delay: Duration::from_nanos(u64::MAX),
            ..ticking_config()
        };
        let rig = HandBackRig::with(ScanCheck::InScanSet, None, config);
        let (charge, mut answer) = rig.write_strict(4_096).await;
        drop(charge);
        assert!(
            yields_until(|| rig.tx.capacity() == rig.tx.max_capacity()).await,
            "the actor takes the strict write"
        );
        assert!(
            !tick_until(&rig.clock, || rig.metrics.snapshot().flushes_by_age > 0).await,
            "a waiting buffer is not due by age"
        );
        assert!(matches!(
            answer.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(rig.own_commits().await, 0);
        drop(rig.tx);
        rig.task.await.expect("actor ends");

        let mut buf = SpanTenantBuf::default();
        buf.waiters.push(oneshot::channel().0);
        assert_eq!(
            HandBackRig::idle_actor(config).age_threshold_ns(&buf),
            (i64::MAX, FlushTrigger::Age)
        );
    }

    /// The span counterpart of `crate::shard`'s
    /// `a_max_flush_lifetime_past_i64_nanos_never_abandons_a_flush`.
    ///
    /// Guards: `duration_nanos_saturating(self.config.max_flush_lifetime)` in
    /// `flush_tenant`'s flush-open deadline: cast, `abandoned_queue_deadline`
    /// reads 1. And `duration_nanos_saturating(ctx.config.max_flush_lifetime)`
    /// at the permit grant: cast, `abandoned_retry_exhausted` reads 1.
    #[tokio::test]
    async fn a_max_flush_lifetime_past_i64_nanos_never_abandons_a_flush() {
        let config = IngestConfig {
            shard_count: 4,
            max_flush_lifetime: Duration::from_nanos(u64::MAX),
            ..IngestConfig::default()
        };
        let rig = HandBackRig::with(ScanCheck::InScanSet, None, config);
        let (charge, answer) = rig.write_strict(4_096).await;
        drop(charge);

        rig.flush_now().await;
        let snap = rig.metrics.snapshot();
        assert_eq!(snap.abandoned_queue_deadline, 0);
        assert_eq!(snap.abandoned_retry_exhausted, 0);
        answer
            .await
            .expect("waiter answered")
            .expect("the flush is written");
        assert_eq!(rig.own_commits().await, 1);
        assert_eq!(rig.own_spans().await, 6, "every span, once");
        drop(rig.tx);
        rig.task.await.expect("actor ends");
    }

    const NO_COMMIT_WITHOUT_DATA: &str =
        "commit: a commit record never exists without its data object";
    const EVIDENCE_COMPLETES: &str =
        "commit: a commit's data-object evidence read completes before it gives up";

    /// The `l0/` and `c/` key prefixes of `tenant`'s spans.
    fn span_prefixes(tenant: &TenantId) -> (String, String) {
        let root = format!(
            "t/{}/{}",
            tenant.hash().to_hex(),
            Signal::Spans.key_prefix()
        );
        (format!("{root}/l0/"), format!("{root}/c/"))
    }

    /// Sends one strict write of `tenant` and waits until the commit's
    /// evidence HEAD on its data object is held at `gate`.
    async fn write_until_evidence_held(
        h: &Harness,
        tenant: &TenantId,
        gate: &GateHandle,
    ) -> oneshot::Receiver<Result<CommitToken, SpanWriteError>> {
        let (ack_tx, ack_rx) = oneshot::channel();
        h.tx.send(SpanShardMsg::Write {
            arrival: false,
            tenant: tenant.clone(),
            spans: vec![norm_span(1, 1, 1_000, "op")],
            ack: Some(ack_tx),
            charge: None,
        })
        .await
        .expect("send write");
        tokio::time::timeout(Duration::from_secs(10), gate.wait_until_held(1))
            .await
            .expect("the commit's evidence read reached the store");
        let objects = list_all(h.store.as_ref(), &format!("t/{}/", tenant.hash().to_hex()))
            .await
            .expect("list");
        assert!(
            objects.iter().any(|o| o.key.contains("/c/")),
            "the commit record landed before the evidence read"
        );
        ack_rx
    }

    /// The NoCommitWithoutData evidence read runs after the commit PUT's
    /// deadline race: a HEAD held past the flush deadline delays the ack of a
    /// landed span commit but does not abandon it.
    #[tokio::test]
    async fn a_slow_evidence_read_does_not_abandon_a_landed_span_commit() {
        if !crate::router::invariant_capture::capturing() {
            return;
        }
        let tenant = TenantId::new("no-commit-without-data-slow-span-head");
        let (data_prefix, _) = span_prefixes(&tenant);
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let gate = fault.hold(Op::Head, Some(data_prefix.clone()), Occurrence::Nth(1));
        // Twice this stays inside `EVIDENCE_HEAD_TIMEOUT`, so the held read
        // still completes and evaluates.
        let lifetime = Duration::from_millis(500);
        let h = Harness::spawn_with_store(
            IngestConfig {
                max_flush_lifetime: lifetime,
                ..flush_on_first()
            },
            fault.clone(),
        );

        let ack_rx = write_until_evidence_held(&h, &tenant, &gate).await;
        h.clock
            .advance_ns(2 * i64::try_from(lifetime.as_nanos()).expect("fits"));
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        for id in gate.held() {
            assert!(gate.release(id));
        }
        ack_rx
            .await
            .expect("ack sender not dropped")
            .expect("the landed commit is acked although its evidence read outlived the deadline");
        assert_eq!(h.metrics.snapshot().abandoned_retry_exhausted, 0);
        let evaluations =
            crate::router::invariant_capture::evaluations(NO_COMMIT_WITHOUT_DATA, &data_prefix);
        assert_eq!(evaluations.len(), 1, "{evaluations:?}");
        assert!(evaluations[0].0, "{evaluations:?}");
        h.shutdown().await;
    }

    /// A NoCommitWithoutData evidence read that never answers holds the ack
    /// only until `EVIDENCE_HEAD_TIMEOUT` on the injected clock, and its
    /// expiry evaluates nothing.
    #[tokio::test]
    async fn a_stalled_evidence_read_gives_up_at_the_timeout_for_spans() {
        if !crate::router::invariant_capture::capturing() {
            return;
        }
        let tenant = TenantId::new("no-commit-without-data-stalled-span-head");
        let (data_prefix, commit_prefix) = span_prefixes(&tenant);
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let gate = fault.hold(Op::Head, Some(data_prefix.clone()), Occurrence::Nth(1));
        let h = Harness::spawn_with_store(
            IngestConfig {
                max_flush_lifetime: Duration::from_secs(60),
                ..flush_on_first()
            },
            fault.clone(),
        );

        let mut ack_rx = write_until_evidence_held(&h, &tenant, &gate).await;
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
        assert!(
            ack_rx.try_recv().is_err(),
            "the ack waits for the evidence read until the timeout"
        );
        h.clock
            .advance_ns(i64::try_from(publish::EVIDENCE_HEAD_TIMEOUT.as_nanos()).expect("fits"));
        tokio::time::timeout(Duration::from_secs(10), ack_rx)
            .await
            .expect("the ack follows the evidence timeout")
            .expect("ack sender not dropped")
            .expect("the landed commit is acked");
        assert_eq!(gate.held_count(), 1, "the evidence read is still held");
        assert_eq!(h.metrics.snapshot().abandoned_retry_exhausted, 0);
        let evaluations =
            crate::router::invariant_capture::evaluations(NO_COMMIT_WITHOUT_DATA, &data_prefix);
        assert!(evaluations.is_empty(), "{evaluations:?}");
        let completed =
            crate::router::invariant_capture::evaluations(EVIDENCE_COMPLETES, &commit_prefix);
        assert_eq!(completed.len(), 1, "{completed:?}");
        assert!(!completed[0].0, "{completed:?}");
        for id in gate.held() {
            assert!(gate.release(id));
        }
        h.shutdown().await;
    }

    /// Rows [`interleaved_writes`] sends in buffered and in strict mode. They
    /// differ, so a count of the strict rows, of every row or of flushes
    /// cannot read as the buffered count.
    const BUFFERED_ROWS: u64 = 7;
    const STRICT_ROWS: u64 = 5;

    const LOST_LINE: &str = "dropped rows acknowledged in buffered mode";

    /// One shard that flushes only when a drain asks, with every retry
    /// immediate.
    fn drained_config() -> IngestConfig {
        IngestConfig {
            max_flush_delay_idle: Duration::from_secs(3600),
            put_retry_max_attempts: 3,
            put_retry_base_delay: Duration::ZERO,
            put_retry_max_delay: Duration::ZERO,
            ..no_size_flush(Duration::from_secs(3600))
        }
    }

    fn span_router(
        config: IngestConfig,
        store: Arc<dyn ObjectStoreBackend>,
        clock: Arc<dyn Clock>,
    ) -> SpanIngestRouter {
        SpanIngestRouter::new(config, store, clock, Arc::new(PendingAckBudget::new(0)))
    }

    fn rows_of(rows: u64) -> Vec<NormalizedSpan> {
        (0..rows)
            .map(|i| norm_span(i as u8 + 1, 1, 1_000, "op"))
            .collect()
    }

    async fn submit<'a>(
        router: &'a SpanIngestRouter,
        tenant: &str,
        rows: u64,
        mode: WriteMode,
    ) -> SpanSubmitted<'a> {
        router
            .submit(
                TenantId::new(tenant),
                rows_of(rows),
                mode,
                Duration::from_secs(60),
            )
            .await
            .expect("submitted")
    }

    /// Four writes of tenant `acme` through the router, 3 buffered, 2 strict,
    /// 4 buffered and 3 strict rows, into one shard's one buffer. Returns the
    /// strict ones.
    async fn interleaved_writes(router: &SpanIngestRouter) -> Vec<SpanSubmitted<'_>> {
        let before = router.metrics().acked_rows().unwritten_signed();
        let mut strict = Vec::new();
        let (mut buffered_rows, mut strict_rows) = (0, 0);
        for (rows, mode) in [
            (3, WriteMode::Buffered),
            (2, WriteMode::Strict),
            (4, WriteMode::Buffered),
            (3, WriteMode::Strict),
        ] {
            let submitted = submit(router, "acme", rows, mode).await;
            if mode == WriteMode::Strict {
                strict.push(submitted);
                strict_rows += rows;
            } else {
                buffered_rows += rows;
            }
        }
        assert_eq!((buffered_rows, strict_rows), (BUFFERED_ROWS, STRICT_ROWS));
        assert_eq!(
            router.metrics().acked_rows().unwritten_signed() - before,
            BUFFERED_ROWS as i64,
            "the gauge rises by the buffered rows alone"
        );
        strict
    }

    /// Asserts every strict write of [`interleaved_writes`] was answered with
    /// an error `expected` accepts.
    async fn assert_strict_errors(
        label: &str,
        strict: Vec<SpanSubmitted<'_>>,
        expected: impl Fn(&SpanWriteError) -> bool,
    ) {
        assert_eq!(strict.len(), 2);
        for submitted in strict {
            let err = submitted
                .acks()
                .await
                .expect_err("a strict write whose flush is lost fails");
            assert!(expected(&err), "{label}: unexpected {err:?}");
        }
    }

    /// Asserts the metrics snapshot counts exactly `lost` under `cause` and
    /// nothing under any other, that the gauge is back at 0, and that one
    /// ERROR line per tenant carries its rows.
    fn assert_lost(
        label: &str,
        metrics: &SpanIngestMetrics,
        capture: &WarnCapture,
        cause: AckedLossCause,
        lost: &[(&str, u64)],
    ) {
        let total: u64 = lost.iter().map(|(_, rows)| rows).sum();
        assert_eq!(
            metrics.snapshot().acked_rows,
            AckedRowsSnapshot {
                lost_by_cause: AckedLossCause::ALL.map(|c| if c == cause { total } else { 0 }),
                unwritten: 0,
            },
            "{label}"
        );
        assert_eq!(metrics.acked_rows().unwritten_signed(), 0, "{label}");
        let lines = capture.errors(LOST_LINE);
        assert_eq!(lines.len(), lost.len(), "{label}: {lines:?}");
        for (tenant, rows) in lost {
            let fields = format!(
                "tenant_hash={};cause=\"{}\";rows={rows};",
                TenantId::new(*tenant).hash().to_hex(),
                cause.as_str()
            );
            assert_eq!(
                lines
                    .iter()
                    .filter(|line| line.contains("signal=Spans;") && line.contains(&fields))
                    .count(),
                1,
                "{label}: no line with {fields} in {lines:?}"
            );
        }
    }

    const ACME_LOST: &[(&str, u64)] = &[("acme", BUFFERED_ROWS)];

    fn is_abandoned(err: &SpanWriteError) -> bool {
        matches!(err, SpanWriteError::Abandoned(_))
    }

    /// Lets every other task on the test's thread run until none has work
    /// that needs no clock advance.
    async fn settle() {
        yields_until(|| false).await;
    }

    /// Longer than any flush lifetime, hour bound included, from
    /// [`BASE_NS`].
    const PAST_EVERY_BOUND_NS: i64 = 3 * 3_600_000_000_000;

    /// Steps back by more than the monotonic hold bound on every reading once
    /// armed.
    struct RecedingClock {
        now_ns: AtomicI64,
        step_ns: AtomicI64,
    }

    impl Clock for RecedingClock {
        fn now_ns(&self) -> i64 {
            self.now_ns
                .fetch_sub(self.step_ns.load(Ordering::SeqCst), Ordering::SeqCst)
        }
    }

    /// ADR-5479 decision 5: a lost flush counts the rows its buffer took from
    /// buffered writes, once for each cause the shard decides, through the
    /// real router and shard actor.
    #[tokio::test]
    async fn abandoned_buffered_flush_counts_acked_rows() {
        retry_exhausted_counts_acked_rows("/l0/").await;
        retry_exhausted_counts_acked_rows("/c/").await;
        queue_deadline_counts_acked_rows().await;
        gate_deadline_counts_acked_rows().await;
        hour_bound_counts_acked_rows().await;
        stale_provisioning_counts_acked_rows().await;
        input_rejected_counts_acked_rows().await;
        inverted_spans_count_acked_rows().await;
        gate_fault_counts_acked_rows(ravel_cpu_gate::CpuGateError::Panicked).await;
        gate_fault_counts_acked_rows(ravel_cpu_gate::CpuGateError::Cancelled).await;
        format_floor_at_open_counts_acked_rows().await;
        format_floor_at_grant_counts_acked_rows().await;
        compat_refused_counts_acked_rows(CompatStage::Grant).await;
        compat_refused_counts_acked_rows(CompatStage::DataPut).await;
        compat_refused_counts_acked_rows(CompatStage::CommitPut).await;
        compat_fence_failure_counts_acked_rows().await;
        shutdown_residue_counts_acked_rows().await;
    }

    async fn retry_exhausted_counts_acked_rows(put: &str) {
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Transient("down".into())).with_key_contains(put),
        );
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let router = span_router(drained_config(), fault.clone(), TestClock::new(BASE_NS));
        let strict = interleaved_writes(&router).await;
        router.flush_all().await;
        assert_eq!(fault.fault_count(Op::Put, FaultKind::Transient), 4, "{put}");
        assert_strict_errors(put, strict, is_abandoned).await;
        assert_eq!(router.metrics_snapshot().abandoned_retry_exhausted, 1);
        assert_lost(
            put,
            router.metrics(),
            &capture,
            AckedLossCause::RetryExhausted,
            ACME_LOST,
        );
    }

    /// A zero flush lifetime puts the flush past its deadline at its first
    /// poll, before it takes a permit.
    async fn queue_deadline_counts_acked_rows() {
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let config = IngestConfig {
            max_flush_lifetime: Duration::ZERO,
            ..drained_config()
        };
        let router = span_router(
            config,
            Arc::new(MemoryStore::new()),
            TestClock::new(BASE_NS),
        );
        let strict = interleaved_writes(&router).await;
        router.flush_all().await;
        assert_strict_errors("queue deadline", strict, |err| {
            matches!(err, SpanWriteError::Abandoned(msg) if msg.contains("queued for a shard flush permit"))
        })
        .await;
        assert_eq!(router.metrics_snapshot().abandoned_queue_deadline, 1);
        assert_lost(
            "queue deadline",
            router.metrics(),
            &capture,
            AckedLossCause::QueueDeadline,
            ACME_LOST,
        );
    }

    fn one_permit_gate() -> Arc<ravel_cpu_gate::WriteGate> {
        Arc::new(ravel_cpu_gate::WriteGate::new(
            ravel_cpu_gate::CpuGateConfig {
                inline_floor_bytes: 0,
                ..ravel_cpu_gate::CpuGateConfig::with_permits(1)
            },
            Arc::new(ravel_cpu_gate::InstantClock::new()),
        ))
    }

    /// The flush's encode waits behind a job that holds the write gate's one
    /// permit until the flush's lifetime is over.
    async fn gate_deadline_counts_acked_rows() {
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let gate = one_permit_gate();
        let (release, parked) = std::sync::mpsc::channel::<()>();
        let blocker = tokio::spawn({
            let gate = Arc::clone(&gate);
            async move {
                gate.run(
                    WriteSite::OtapDecode,
                    ravel_cpu_gate::JobSize::Bytes(0),
                    move || {
                        let _ = parked.recv();
                    },
                )
                .await
            }
        });
        assert!(yields_until(|| gate.running() == 1).await);
        let clock = TestClock::new(BASE_NS);
        let router = span_router(
            drained_config(),
            Arc::new(MemoryStore::new()),
            clock.clone(),
        )
        .with_write_gate(Arc::clone(&gate));
        let strict = interleaved_writes(&router).await;
        tokio::join!(router.flush_all(), async {
            assert!(yields_until(|| gate.queued() == 1).await);
            clock.advance_ns(PAST_EVERY_BOUND_NS);
        });
        release.send(()).expect("the parked job waits");
        blocker.await.expect("joined").expect("the parked job ran");
        assert_strict_errors(
            "gate deadline",
            strict,
            |err| matches!(err, SpanWriteError::Abandoned(msg) if msg == GATE_DEADLINE_MESSAGE),
        )
        .await;
        assert_lost(
            "gate deadline",
            router.metrics(),
            &capture,
            AckedLossCause::QueueDeadline,
            ACME_LOST,
        );
    }

    /// `parked`'s flush holds the shard's one permit until the clock is past
    /// the hour bound of `acme`'s flush behind it. `parked` is strict, so its
    /// own abandoned flush counts nothing.
    async fn hour_bound_counts_acked_rows() {
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let config = IngestConfig {
            max_inflight_flushes: 1,
            ..drained_config()
        };
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let gate = fault.hold(Op::Put, Some("/l0/".to_string()), Occurrence::Nth(1));
        let clock = TestClock::new(BASE_NS);
        let router = span_router(config, fault.clone(), clock.clone());
        let parked = submit(&router, "parked", 6, WriteMode::StrictArrival).await;
        gate.wait_until_held(1).await;
        let strict = interleaved_writes(&router).await;
        tokio::join!(router.flush_all(), async {
            let in_flight = || router.metrics_snapshot().in_flight_flushes_total;
            assert!(yields_until(|| in_flight() == 2).await);
            settle().await;
            clock.advance_ns(PAST_EVERY_BOUND_NS);
        });
        assert!(is_abandoned(&parked.acks().await.expect_err("abandoned")));
        assert_strict_errors("hour bound", strict, |err| {
            matches!(err, SpanWriteError::Abandoned(msg) if msg.contains("ingest hour's flush bound"))
        })
        .await;
        let snap = router.metrics_snapshot();
        assert_eq!(
            (snap.abandoned_hour_bound, snap.abandoned_retry_exhausted),
            (1, 1)
        );
        assert_lost(
            "hour bound",
            router.metrics(),
            &capture,
            AckedLossCause::HourBound,
            ACME_LOST,
        );
    }

    /// The tenant's provisioning record stops decoding after the writes, so
    /// no read confirms the view again.
    async fn stale_provisioning_counts_acked_rows() {
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let config = IngestConfig {
            max_flush_lifetime: Duration::from_secs(60),
            ..drained_config()
        };
        let store = Arc::new(MemoryStore::new());
        let clock = TestClock::new(BASE_NS);
        let router = span_router(config, store.clone(), clock.clone());
        let strict = interleaved_writes(&router).await;
        store
            .put(
                &format!("t/{}/s/prov", TenantId::new("acme").hash().to_hex()),
                Bytes::from_static(b"not a provisioning record"),
                ravel_object_store::PutOptions::default(),
            )
            .await
            .expect("overwrite the provisioning record");
        settle().await;
        for _ in 0..3 {
            clock.advance_ns(PAST_EVERY_BOUND_NS);
            router.flush_all().await;
        }
        assert_strict_errors(
            "stale provisioning",
            strict,
            |err| matches!(err, SpanWriteError::Abandoned(msg) if msg == STALE_VIEW_ABANDONED),
        )
        .await;
        let snap = router.metrics_snapshot();
        assert_eq!(snap.abandoned_stale_provisioning, 1);
        assert!(snap.provisioning_read_failures_decode > 0);
        assert_lost(
            "stale provisioning",
            router.metrics(),
            &capture,
            AckedLossCause::StaleProvisioning,
            ACME_LOST,
        );
    }

    /// The flush opens on a clock reading that names no ingest hour.
    async fn input_rejected_counts_acked_rows() {
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let clock = TestClock::new(BASE_NS);
        let router = span_router(
            drained_config(),
            Arc::new(MemoryStore::new()),
            clock.clone(),
        );
        let strict = interleaved_writes(&router).await;
        settle().await;
        clock.now_ns.store(0, Ordering::SeqCst);
        router.flush_all().await;
        assert_strict_errors("input rejected", strict, |err| {
            matches!(err, SpanWriteError::SegmentBuild(_))
        })
        .await;
        assert_eq!(router.metrics_snapshot().abandoned_input_rejected, 1);
        assert_lost(
            "input rejected",
            router.metrics(),
            &capture,
            AckedLossCause::InputRejected,
            ACME_LOST,
        );
    }

    /// Spans that all end before they start leave the commit record's event
    /// range inverted, so the record does not build once the data object is
    /// stored.
    async fn inverted_spans_count_acked_rows() {
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let store = Arc::new(MemoryStore::new());
        let router = span_router(drained_config(), store.clone(), TestClock::new(BASE_NS));
        let mut strict = Vec::new();
        for (rows, mode) in [(4, WriteMode::Buffered), (3, WriteMode::Strict)] {
            let mut spans = rows_of(rows);
            for span in &mut spans {
                span.end_ts_ns = span.start_ts_ns - 1;
            }
            let submitted = router
                .submit(TenantId::new("acme"), spans, mode, Duration::from_secs(60))
                .await
                .expect("submitted");
            if mode == WriteMode::Strict {
                strict.push(submitted);
            }
        }
        router.flush_all().await;
        for submitted in strict {
            assert!(matches!(
                submitted.acks().await,
                Err(SpanWriteError::SegmentBuild(_))
            ));
        }
        assert_eq!(router.metrics_snapshot().abandoned_input_rejected, 1);
        assert_eq!(data_objects(store.as_ref()).await, 1, "the encode passed");
        assert_lost(
            "inverted spans",
            router.metrics(),
            &capture,
            AckedLossCause::InputRejected,
            &[("acme", 4)],
        );
    }

    async fn data_objects(store: &dyn ObjectStoreBackend) -> usize {
        list_all(store, "t/")
            .await
            .expect("list")
            .iter()
            .filter(|o| o.key.contains("/l0/"))
            .count()
    }

    async fn gate_fault_counts_acked_rows(injected: ravel_cpu_gate::CpuGateError) {
        let label = format!("gate fault {injected:?}");
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let router = span_router(
            drained_config(),
            Arc::new(MemoryStore::new()),
            TestClock::new(BASE_NS),
        )
        .with_write_gate(one_permit_gate());
        router.write_gate.fail_next_encode(injected);
        let strict = interleaved_writes(&router).await;
        router.flush_all().await;
        assert_strict_errors(&label, strict, |err| {
            matches!(err, SpanWriteError::ShardUnavailable)
        })
        .await;
        assert_eq!(router.metrics_snapshot().flush_gate_faults, 1);
        assert_lost(
            &label,
            router.metrics(),
            &capture,
            AckedLossCause::GateFault,
            ACME_LOST,
        );
    }

    /// The tenant's floor rises above this build after the writes, and a
    /// refused write refreshes the view the flush then opens on.
    async fn format_floor_at_open_counts_acked_rows() {
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let acme = TenantId::new("acme");
        let family = FormatFamily::Rspan;
        let store = Arc::new(MemoryStore::new());
        ravel_catalog::validate_or_adopt(
            store.as_ref(),
            &acme.hash(),
            Signal::Spans,
            1,
            BASE_NS,
            ravel_catalog::AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("provision");
        let floors = Arc::new(FormatFloorMetrics::default());
        let clock = TestClock::new(BASE_NS);
        let router = span_router(drained_config(), store.clone(), clock.clone())
            .with_format_floor_policy(FormatFloorPolicy::new(false, Arc::clone(&floors)));
        let strict = interleaved_writes(&router).await;
        ravel_catalog::raise_format_floor(
            store.as_ref(),
            &acme.hash(),
            Signal::Spans,
            family.as_str(),
            family.writable_version() + 1,
            ravel_catalog::FloorBasis {
                observed_entries: 0,
                observed_newest_created_unix_ns: 0,
                observed_shards: 1,
            },
            "test",
            BASE_NS,
        )
        .await
        .expect("raise floor");
        clock.advance_ns(61_000_000_000);
        router
            .write(
                acme,
                rows_of(2),
                WriteMode::Buffered,
                Duration::from_secs(60),
            )
            .await
            .expect_err("the refreshed view carries the floor");
        router.flush_all().await;
        assert_strict_errors("floor at open", strict, |err| {
            matches!(err, SpanWriteError::BelowFormatFloor(_))
        })
        .await;
        assert_eq!(floors.refused(family), 2, "the write and the flush");
        assert_lost(
            "floor at open",
            router.metrics(),
            &capture,
            AckedLossCause::FormatFloor,
            ACME_LOST,
        );
    }

    /// The flush opens at a version above the floor and is granted one below
    /// it. The scope is scripted, so the writes go to the actor directly and
    /// the test raises the gauge the router would have.
    async fn format_floor_at_grant_counts_acked_rows() {
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let rig = HandBackRig::with(ScanCheck::InScanSet, None, drained_config());
        let writing = FormatFamily::Rspan.writable_version();
        rig.scope.set_open_version(writing + 1);
        rig.scope.set_floor(FloorCheck::Refuse(BelowFormatFloor {
            family: FormatFamily::Rspan,
            floor: writing + 1,
            writing,
        }));
        let mut answers = Vec::new();
        for (rows, strict) in [(3, false), (2, true), (4, false), (3, true)] {
            answers.extend(rig.write_rows(rows_of(rows), strict).await);
        }
        rig.flush_now().await;
        for answer in answers {
            assert!(matches!(
                answer.await.expect("waiter answered"),
                Err(SpanWriteError::BelowFormatFloor(_))
            ));
        }
        assert_eq!(rig.metrics.snapshot().flushes_manual, 1, "the flush opened");
        assert_lost(
            "floor at grant",
            &rig.metrics,
            &capture,
            AckedLossCause::FormatFloor,
            ACME_LOST,
        );
    }

    /// What the flush is about to do when its `sys/compat` view goes stale.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum CompatStage {
        /// Take its permit.
        Grant,
        /// Retry its data PUT, whose first attempt failed.
        DataPut,
        /// Attempt its commit PUT, the data object being stored.
        CommitPut,
    }

    /// The `sys/compat` view goes stale at `stage` and stays stale for the
    /// rest of the flush's lifetime.
    async fn compat_refused_counts_acked_rows(stage: CompatStage) {
        let label = format!("compat refused at {stage:?}");
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let plan = if stage == CompatStage::DataPut {
            let mut rule = Rule::new(Op::Put, ScriptedFault::Transient("down".into()))
                .with_key_contains("/l0/");
            rule.occurrence = Occurrence::Nth(1);
            FaultPlan::empty().with_rule(rule)
        } else {
            FaultPlan::empty()
        };
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        ravel_catalog::validate_or_adopt(
            store.as_ref(),
            &TenantId::new("acme").hash(),
            Signal::Spans,
            1,
            BASE_NS,
            ravel_catalog::AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("provision");
        let compat_clock = Arc::new(CompatTestClock(AtomicI64::new(BASE_NS)));
        let view = ravel_catalog::CompatView::new(
            Arc::clone(&store),
            ravel_catalog::CompatKeys::from_file_keys(&[[4; 32]]).expect("one key"),
            compat_clock.clone(),
        );
        view.refresh().await.expect("absent reads");
        let clock = TestClock::new(BASE_NS);
        let router = span_router(drained_config(), Arc::clone(&store), clock.clone())
            .with_compat_policy(Some(Arc::new(IngestCompatPolicy::new(
                view,
                compat_clock.clone(),
            ))))
            .expect("no publish bound");
        let strict = interleaved_writes(&router).await;
        let go_stale = || {
            compat_clock.0.fetch_add(
                ravel_catalog::compat::COMPAT_VIEW_HORIZON_NS,
                Ordering::SeqCst,
            )
        };
        let gate = (stage != CompatStage::Grant)
            .then(|| fault.hold(Op::Put, Some("/l0/".into()), Occurrence::Nth(1)));
        if gate.is_none() {
            go_stale();
        }
        tokio::join!(router.flush_all(), async {
            if let Some(gate) = &gate {
                gate.wait_until_held(1).await;
                go_stale();
                assert!(gate.release(gate.held()[0]));
            }
            settle().await;
            clock.advance_ns(PAST_EVERY_BOUND_NS);
        });
        assert_strict_errors(&label, strict, |err| {
            matches!(err, SpanWriteError::CompatRefused(_))
        })
        .await;
        assert_eq!(
            (
                data_objects(store.as_ref()).await,
                fault.fault_count(Op::Put, FaultKind::Transient)
            ),
            match stage {
                CompatStage::Grant => (0, 0),
                CompatStage::DataPut => (0, 1),
                CompatStage::CommitPut => (1, 0),
            },
            "{label}"
        );
        assert_eq!(
            router.metrics_snapshot().compat_publish_refused.view_stale,
            1
        );
        assert_lost(
            &label,
            router.metrics(),
            &capture,
            AckedLossCause::CompatRefused,
            ACME_LOST,
        );
    }

    /// The flush's version needs the bucket fenced first, and the fence's PUT
    /// does not return inside the flush's lifetime.
    async fn compat_fence_failure_counts_acked_rows() {
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let (fault, _compat_clock, policy) =
            above_baseline(&TenantId::new("acme"), Signal::Spans, FormatFamily::Rspan).await;
        let clock = TestClock::new(BASE_NS);
        let router = span_router(drained_config(), fault.clone(), clock.clone())
            .with_compat_policy(Some(policy))
            .expect("no publish bound");
        let strict = interleaved_writes(&router).await;
        let gate = fault.hold(Op::Put, Some("/prov".into()), Occurrence::Nth(1));
        tokio::join!(router.flush_all(), async {
            gate.wait_until_held(1).await;
            clock.advance_ns(PAST_EVERY_BOUND_NS);
        });
        assert_strict_errors("compat fence", strict, |err| {
            matches!(err, SpanWriteError::CompatRefused(_))
        })
        .await;
        let refused = router.metrics_snapshot().compat_publish_refused;
        assert_eq!((refused.fence_failed, refused.total()), (1, 1));
        assert_lost(
            "compat fence",
            router.metrics(),
            &capture,
            AckedLossCause::CompatRefused,
            ACME_LOST,
        );
    }

    /// Every flush of the drain is refused by a clock that keeps stepping
    /// back. The refusals before the teardown answer the strict waiters and
    /// leave their rows buffered, so the residue has no waiter and still
    /// counts only the buffered rows, one line per tenant.
    async fn shutdown_residue_counts_acked_rows() {
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let clock = Arc::new(RecedingClock {
            now_ns: AtomicI64::new(BASE_NS),
            step_ns: AtomicI64::new(0),
        });
        let config = IngestConfig {
            flush_tick: Duration::from_secs(3600),
            ..drained_config()
        };
        let router = span_router(config, Arc::new(MemoryStore::new()), clock.clone());
        let metrics = router.metrics_handle();
        // One commit arms the monotonic floor the later readings fall below.
        submit(&router, "acme", 1, WriteMode::StrictArrival)
            .await
            .acks()
            .await
            .expect("commits");
        let strict = interleaved_writes(&router).await;
        drop(submit(&router, "beta", 2, WriteMode::Buffered).await);
        clock
            .step_ns
            .store(MAX_FLUSH_CLOCK_HOLD_NS + 1, Ordering::SeqCst);
        router.flush_all().await;
        assert_strict_errors("shutdown residue", strict, is_abandoned).await;
        assert_eq!(
            metrics.snapshot().acked_rows,
            AckedRowsSnapshot {
                unwritten: BUFFERED_ROWS + 2,
                ..Default::default()
            },
            "a refused flush keeps its rows and counts nothing"
        );
        router.shutdown().await;
        assert_eq!(metrics.snapshot().flush_all_residue_tenants, 2);
        assert_lost(
            "shutdown residue",
            &metrics,
            &capture,
            AckedLossCause::ShutdownResidue,
            &[("acme", BUFFERED_ROWS), ("beta", 2)],
        );
    }

    /// A strict waiter answered `Abandoned` at the deferral cap leaves its
    /// rows buffered, so the later loss of that buffer, with no waiter left,
    /// counts the buffered writes' rows alone.
    #[tokio::test]
    async fn a_loss_after_the_deferral_cap_answered_the_waiters_counts_buffered_rows() {
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let config = IngestConfig {
            max_flush_delay: Duration::from_millis(50),
            max_inflight_flushes: 1,
            ..drained_config()
        };
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let gate = fault.hold(Op::Put, Some("/l0/".to_string()), Occurrence::Nth(1));
        let clock = TestClock::new(BASE_NS);
        let router = span_router(config, fault.clone(), clock.clone());
        let parked = submit(&router, "acme", 1, WriteMode::StrictArrival).await;
        gate.wait_until_held(1).await;
        let strict = interleaved_writes(&router).await;
        settle().await;
        clock.advance_ns(60_000_000);
        let deferred = || router.metrics_snapshot().flush_trigger_deferred_total;
        assert!(
            yields_until(|| deferred() > 0).await,
            "acme is at its flush share"
        );
        clock.advance_ns(config.flush_deferral_cap_ns());
        assert_strict_errors(
            "deferral cap",
            strict,
            |err| matches!(err, SpanWriteError::Abandoned(msg) if msg == DEFERRAL_CAP_ABANDONED),
        )
        .await;
        assert_eq!(
            router.metrics_snapshot().acked_rows,
            AckedRowsSnapshot {
                unwritten: BUFFERED_ROWS,
                ..Default::default()
            },
            "every row is still buffered"
        );

        assert!(gate.release(gate.held()[0]));
        parked.acks().await.expect("the held flush commits");
        clock.now_ns.store(0, Ordering::SeqCst);
        router.flush_all().await;
        assert_lost(
            "deferral cap",
            router.metrics(),
            &capture,
            AckedLossCause::InputRejected,
            ACME_LOST,
        );
    }

    /// A published flush of buffered and strict rows counts nothing and
    /// returns the gauge to 0.
    #[tokio::test]
    async fn a_published_flush_counts_no_lost_rows_and_lowers_the_gauge() {
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let router = span_router(
            drained_config(),
            Arc::new(MemoryStore::new()),
            TestClock::new(BASE_NS),
        );
        let strict = interleaved_writes(&router).await;
        assert_eq!(
            router.metrics_snapshot().acked_rows.unwritten,
            BUFFERED_ROWS
        );
        router.flush_all().await;
        for submitted in strict {
            submitted.acks().await.expect("the flush commits");
        }
        assert_eq!(
            router.metrics_snapshot().acked_rows,
            AckedRowsSnapshot::default()
        );
        assert_eq!(router.metrics().acked_rows().unwritten_signed(), 0);
        assert!(capture.errors(LOST_LINE).is_empty());
    }

    impl HandBackRig {
        /// Sends `spans` of tenant `acme` as one write, returning a strict
        /// one's answer, and raises the gauge a buffered one raises in the
        /// router.
        async fn write_rows(
            &self,
            spans: Vec<NormalizedSpan>,
            strict: bool,
        ) -> Option<oneshot::Receiver<Result<CommitToken, SpanWriteError>>> {
            let (ack, answer) = oneshot::channel();
            let rows = spans.len() as u64;
            if !strict {
                self.metrics.acked_rows().raise_unwritten(rows).enqueued();
            }
            self.tx
                .send(SpanShardMsg::Write {
                    arrival: false,
                    tenant: TenantId::new("acme"),
                    spans,
                    ack: strict.then_some(ack),
                    charge: None,
                })
                .await
                .expect("send write");
            strict.then_some(answer)
        }
    }

    /// Handed-back rows stay in the oldest unwritten age while no actor has
    /// them. When the message dies with its target, they stay in it if a
    /// buffered-mode write brought them, as in the unwritten gauge.
    #[tokio::test]
    async fn handed_back_rows_keep_their_age_between_shards() {
        const SECOND: i64 = 1_000_000_000;
        let age = |rig: &HandBackRig| {
            let arrivals = rig.metrics.unwritten_arrivals();
            i64::try_from(arrivals.oldest_age_ns(rig.clock.as_ref())).expect("fits")
        };
        for strict in [false, true] {
            let (tx, mut inbox) = mpsc::channel(4);
            let source = HandBackRig::new(Some(tx));
            let _answer = source.write_rows(HandBackRig::six_spans(), strict).await;
            source.flush_now().await;
            source.clock.advance_ns(SECOND);
            assert_eq!(age(&source), SECOND, "in two messages");

            let target = HandBackRig::with(ScanCheck::InScanSet, None, drained_config());
            target.clock.advance_ns(SECOND);
            let handed = inbox.try_recv().expect("one message");
            assert!(target.tx.send(handed).await.is_ok());
            for _ in 0..100 {
                tokio::task::yield_now().await;
            }
            assert_eq!(age(&target), SECOND, "in the target's buffer");
            assert_eq!(age(&source), SECOND, "in the other message");
            target.flush_now().await;
            assert_eq!(age(&target), 0);

            assert_eq!(inbox.len(), 1);
            drop(inbox);
            assert_eq!(age(&source), if strict { 0 } else { SECOND });
        }

        // A full mailbox sends the rows back, and this shard writes them later.
        let (full, _full_inbox) = full_target();
        let source = HandBackRig::new(Some(full));
        source.scope.set_wait(false);
        let _answer = source.write_rows(HandBackRig::six_spans(), false).await;
        source.flush_now().await;
        source.clock.advance_ns(SECOND);
        assert_eq!(age(&source), SECOND, "back in the source's buffer");
        source.scope.set(ScanCheck::InScanSet, None);
        source.flush_now().await;
        assert_eq!(age(&source), 0);
    }

    /// A buffer of interleaved buffered and strict writes handed back to two
    /// targets, one of which refuses the send, splits its buffered total
    /// between them: each row's flag travels with it, and a later loss at the
    /// source, then at the target, counts its own share.
    #[tokio::test]
    async fn a_partial_hand_back_moves_the_buffered_rows_it_sends() {
        let capture = WarnCapture::default();
        let _guard = capture.install();
        let config = IngestConfig {
            shard_count: 4,
            ..IngestConfig::default()
        };
        let rig = HandBackRig::with(HAND_BACK, None, config);
        let (live, mut inbox) = mpsc::channel(4);
        let (full, _full_inbox) = full_target();
        rig.scope.set_split(HAND_BACK, vec![live, full]);
        rig.scope.set_wait(false);

        // The span id marks the write's mode, so a row's flag can be checked
        // after it moved. `shares[target]` is (buffered, strict) rows.
        const BUFFERED_ID: u8 = 1;
        const STRICT_ID: u8 = 2;
        let writes: [(&[u8], bool); 5] = [
            (&[1, 2, 3], false),
            (&[4, 1, 5], true),
            (&[6, 2, 4, 1], false),
            (&[3, 6], true),
            (&[5, 5], false),
        ];
        let mut shares = [(0u64, 0u64); 2];
        let mut answers = Vec::new();
        for (traces, strict) in writes {
            let id = if strict { STRICT_ID } else { BUFFERED_ID };
            let spans: Vec<NormalizedSpan> = traces
                .iter()
                .map(|trace| norm_span(*trace, id, 1_000, "op"))
                .collect();
            for span in &spans {
                let share = &mut shares[shard_for_span(&span.trace_id, 2) as usize];
                if strict {
                    share.1 += 1;
                } else {
                    share.0 += 1;
                }
            }
            answers.extend(rig.write_rows(spans, strict).await);
        }
        let [(sent, sent_strict), (kept, kept_strict)] = shares;
        assert_eq!((sent + kept, sent_strict + kept_strict), (9, 5));
        assert!(
            sent > 0 && kept > 0 && sent != kept && sent_strict > 0 && kept_strict > 0,
            "both targets get rows of both modes: {shares:?}"
        );

        rig.flush_now().await;
        for answer in answers {
            assert!(is_abandoned(
                &answer
                    .await
                    .expect("waiter answered")
                    .expect_err("abandoned")
            ));
        }
        let handed = inbox.try_recv().expect("the live target got its rows");
        assert!(inbox.try_recv().is_err(), "one message for one target");
        let SpanShardMsg::HandBack { spans, acked, .. } = &handed else {
            panic!("expected a hand-back");
        };
        assert_eq!(acked.buffered_rows(), sent);
        assert_eq!(
            acked.row_flags().collect::<Vec<_>>(),
            spans
                .iter()
                .map(|span| span.span_id == [BUFFERED_ID; 8])
                .collect::<Vec<_>>(),
            "each row brings its own flag"
        );
        assert_eq!(
            rig.metrics.snapshot().acked_rows,
            AckedRowsSnapshot {
                unwritten: 9,
                ..Default::default()
            },
            "a hand-back neither loses nor admits a row"
        );

        // The target shares the router's metrics, as two sets of one router do.
        let target_clock = TestClock::new(BASE_NS);
        let (target, target_rx) = mpsc::channel(4);
        let target_task = tokio::spawn(
            HandBackRig::actor(
                config,
                crate::generation::ScriptedScope::new(ScanCheck::InScanSet, None),
                Arc::clone(&rig.store),
                Arc::clone(&rig.metrics),
                target_clock.clone(),
                target_rx,
            )
            .run(),
        );
        assert!(target.send(handed).await.is_ok());

        rig.clock.now_ns.store(0, Ordering::SeqCst);
        rig.flush_now().await;
        let snap = rig.metrics.snapshot().acked_rows;
        assert_eq!(
            (snap.lost(AckedLossCause::InputRejected), snap.unwritten),
            (kept, sent),
            "the source loses the rows it kept"
        );

        settle().await;
        target_clock.now_ns.store(0, Ordering::SeqCst);
        let (done, wait) = oneshot::channel();
        assert!(target.send(SpanShardMsg::FlushNow { done }).await.is_ok());
        wait.await.expect("FlushNow answered");
        assert_lost(
            "hand-back",
            &rig.metrics,
            &capture,
            AckedLossCause::InputRejected,
            &[("acme", kept), ("acme", sent)],
        );
        drop((rig.tx, target));
        rig.task.await.expect("source ends");
        target_task.await.expect("target ends");
    }
}

#[cfg(test)]
mod inflight_guard_tests {
    use super::*;

    /// The span-pipeline counterpart of
    /// `crate::shard::inflight_guard_tests::a_flush_task_dropped_before_its_first_poll_leaves_the_gauge_balanced`.
    /// A flush task spawned and then dropped before its first poll has to leave
    /// the gauge exactly where it found it; pairing the `+1` and the `-1` in one
    /// value is what makes that hold, and the public reader's clamp at 0 is why
    /// this asserts on the raw signed count.
    #[test]
    fn a_flush_task_dropped_before_its_first_poll_leaves_the_gauge_balanced() {
        let metrics = Arc::new(SpanIngestMetrics::new(1));
        assert_eq!(metrics.in_flight_flushes_signed(0), 0);

        let guard = InFlightFlushGuard::new(Arc::clone(&metrics), 0);
        assert_eq!(
            metrics.in_flight_flushes_signed(0),
            1,
            "the buffer has left the actor, so the flush counts as in flight"
        );

        let flush_task = async move {
            let _guard = guard;
        };
        drop(flush_task);

        assert_eq!(
            metrics.in_flight_flushes_signed(0),
            0,
            "the guard's own Drop ran, so the pair balanced"
        );
    }
}
