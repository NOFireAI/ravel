//! Per-tenant counting of the normalization layer's admission decisions
//! (ADR-0051 section 3, layer 3).
//!
//! Layer 3 enforces structural and event-time bounds per point, record, and
//! span. Until now its decisions were visible only inside an OTLP
//! partial-success response: an operator could see a tenant's data being
//! dropped by a client-side log line, and nothing at all on `/metrics`. This
//! collector records them under the `skew` and `structural` reasons ADR-0051
//! section 6 already reserved on `ravel_admission_rejected_total`, and under
//! `resolved_label_bytes` for the whole-request label-byte bound (ADR-2708
//! D2).
//!
//! It is a `ravel-server`-local counter, separate from the `ravel-ingest`
//! `AdmissionController`'s per-tenant usage, for the same reason
//! [`crate::ingest_byte_metrics`] is: the controller enforces layers 2 and 4
//! and its usage snapshot has no row for a decision normalization made.
//!
//! Counting happens where the rejection is observed, at the ingest surface
//! that builds the partial-success response, not inside `ravel-otlp`: the
//! normalizer is a pure function that knows no tenant, and both the OTLP and
//! the OTAP surface hand it the same request. That is also what keeps the two
//! transports counting identically, so switching a fleet from OTLP to OTAP
//! does not move this signal.
//!
//! Body conversions are counted here too, and deliberately not as a
//! rejection: a structured log body that was converted to canonical JSON was
//! stored, so an operator alerting on rejection reasons must see nothing from
//! it. It gets its own family.
//!
//! The IPCrypt value counter (ADR-2993 decision 3) lives here too, in its own
//! process-wide map: like a body conversion it counts stored data, not a
//! rejection, and every ingest surface already holds this one `Arc`. Its
//! labels carry no tenant (the ADR fixes them as `signal`, `variant`,
//! `outcome`), so its cardinality is bounded by those enums alone.
//!
//! The OTLP/HTTP logs direct-decode switch and its counters (ADR-5213,
//! [`crate::logs_direct::LogsDirectDecode`]) ride here for the same reason:
//! the logs handler and the `/metrics` renderer already share this `Arc`, and
//! the process sets the switch where it builds it
//! ([`NormalizeRejectMetrics::with_logs_direct_decode`]). So do the
//! acknowledgement counts (ADR-5479 decision 2,
//! [`crate::ingest_mode::IngestAcknowledgements`]).

use std::collections::HashMap;

use parking_lot::Mutex;
use ravel_ipcrypt::policy::Variant;
use ravel_ipcrypt::render::RenderOutcome;
use ravel_ipcrypt::tally::IpcryptTally;
use ravel_otlp::NormalizeRejectCounts;
use ravel_types::{Signal, TenantHash, TenantId};

use crate::ingest_mode::IngestAcknowledgements;
use crate::logs_direct::{DirectDecode, LogsDirectDecode};

const IPCRYPT_VARIANTS: [Variant; 2] = [Variant::Deterministic, Variant::Prefix];
const IPCRYPT_OUTCOMES: [RenderOutcome; 2] = [RenderOutcome::Encrypted, RenderOutcome::Unparsed];

/// Accumulated normalize-layer decisions per `(tenant, signal)`. Keyed by the
/// tenant hash (not the full id), matching how the admission `/metrics` family
/// folds tenants, so the rendered cardinality is bounded the same way.
#[derive(Default)]
pub struct NormalizeRejectMetrics {
    rows: Mutex<HashMap<(TenantHash, Signal), Counts>>,
    ipcrypt: Mutex<HashMap<(Signal, Variant, RenderOutcome), u64>>,
    logs_direct: LogsDirectDecode,
    acknowledgements: IngestAcknowledgements,
}

/// One `(signal, variant, outcome)` row of `ravel_ingest_ipcrypt_values_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IpcryptValues {
    pub signal: Signal,
    pub variant: Variant,
    pub outcome: RenderOutcome,
    /// Rule-matched values stored under this variant with this outcome.
    pub total: u64,
}

#[derive(Default, Clone, Copy)]
struct Counts {
    skew: u64,
    structural: u64,
    resolved_label_bytes: u64,
    body_conversions: u64,
    resource_attrs_dropped: u64,
}

/// One `(tenant, signal)` row of accumulated normalize-layer decisions, for
/// the `/metrics` renderer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TenantNormalizeRejects {
    pub tenant_hash: TenantHash,
    pub signal: Signal,
    /// Points, records, or spans rejected for an event timestamp outside the
    /// admissible window.
    pub skew_total: u64,
    /// Points, records, or spans rejected for a structural bound: an
    /// unsupported type or temporality, a name or attribute over its limit, a
    /// malformed identifier.
    pub structural_total: u64,
    /// Points, records, or spans rejected because their request's projected
    /// resolved-label bytes exceeded `max_resolved_label_bytes_per_request`
    /// (ADR-2708 D2). Every datum of the request counts, matching the
    /// partial-success count.
    pub resolved_label_bytes_total: u64,
    /// Log records whose structured body was converted to its canonical JSON
    /// form at normalization. Never a rejection, and not a count of stored
    /// records: the handler adds these as soon as normalization returns, which
    /// is before the active-stream cap and before the shard write, so a
    /// counted record can still be dropped or lost. Read it as a conversion
    /// rate. Normative description: docs/guides/observability.md.
    pub body_conversions_total: u64,
    /// Resource attributes outside the allowlist, dropped rather than turned
    /// into labels. Informational, like `body_conversions_total`: counted
    /// before the series cap and the write, so not a count of stored points,
    /// and this must never be read as, or folded into, a rejection reason. A
    /// tenant whose resources
    /// carry high-cardinality attributes the allowlist does not cover shows up
    /// here; the count says nothing about which attribute, since key names are
    /// caller-controlled and unbounded and this crate does not label by them
    /// (see the module docs on cardinality). Normative description:
    /// docs/guides/observability.md.
    pub resource_attrs_dropped_total: u64,
}

impl NormalizeRejectMetrics {
    /// Direct decode on (`--logs-direct-decode` unset).
    pub fn new() -> Self {
        Self::default()
    }

    /// [`Self::new`] with the OTLP/HTTP logs direct-decode switch set to
    /// `switch`.
    pub fn with_logs_direct_decode(switch: DirectDecode) -> Self {
        NormalizeRejectMetrics {
            logs_direct: LogsDirectDecode::new(switch),
            ..Self::default()
        }
    }

    /// The direct-decode switch and its counters.
    pub fn logs_direct(&self) -> &LogsDirectDecode {
        &self.logs_direct
    }

    /// The acknowledged OTLP and OTAP writes, by mode and source.
    pub fn acknowledgements(&self) -> &IngestAcknowledgements {
        &self.acknowledgements
    }

    /// Adds one request's normalize-layer rejections to `(tenant, signal)`.
    ///
    /// `counts` is what the rejections in the normalizer's output classify to,
    /// already multiplied out: a rejection that drops a whole scope counts
    /// every point it dropped, matching the `rejected_data_points` the same
    /// request reports back to the sender.
    pub fn record(&self, tenant: &TenantId, signal: Signal, counts: NormalizeRejectCounts) {
        if counts.is_empty() {
            return;
        }
        let mut rows = self.rows.lock();
        let row = rows.entry((tenant.hash(), signal)).or_default();
        row.skew = row.skew.saturating_add(counts.skew as u64);
        row.structural = row.structural.saturating_add(counts.structural as u64);
        row.resolved_label_bytes = row
            .resolved_label_bytes
            .saturating_add(counts.resolved_label_bytes as u64);
    }

    /// Adds `count` admitted-after-conversion log records to `(tenant,
    /// signal)`. Separate from [`Self::record`] because a conversion is not a
    /// rejection and must not move a rejection reason.
    pub fn record_body_conversions(&self, tenant: &TenantId, signal: Signal, count: usize) {
        if count == 0 {
            return;
        }
        let mut rows = self.rows.lock();
        let row = rows.entry((tenant.hash(), signal)).or_default();
        row.body_conversions = row.body_conversions.saturating_add(count as u64);
    }

    /// Adds `count` dropped-outside-the-allowlist resource attributes to
    /// `(tenant, signal)`. Separate from [`Self::record`] for the same
    /// reason [`Self::record_body_conversions`] is: this is not a rejection
    /// and must not move a rejection reason.
    pub fn record_resource_attrs_dropped(&self, tenant: &TenantId, signal: Signal, count: usize) {
        if count == 0 {
            return;
        }
        let mut rows = self.rows.lock();
        let row = rows.entry((tenant.hash(), signal)).or_default();
        row.resource_attrs_dropped = row.resource_attrs_dropped.saturating_add(count as u64);
    }

    /// Adds one normalizer call's IPCrypt tally to `signal`'s rows. Callers
    /// record only after the write is acknowledged, only for a batch the
    /// admission layer admitted whole, and only the tally of what that write
    /// carries (never that of discarded exemplars).
    pub fn record_ipcrypt(&self, signal: Signal, tally: &IpcryptTally) {
        if tally.is_empty() {
            return;
        }
        let mut rows = self.ipcrypt.lock();
        for variant in IPCRYPT_VARIANTS {
            for outcome in IPCRYPT_OUTCOMES {
                let count = tally.count(variant, outcome);
                if count > 0 {
                    let row = rows.entry((signal, variant, outcome)).or_default();
                    *row = row.saturating_add(count);
                }
            }
        }
    }

    /// A point-in-time copy of every non-zero IPCrypt row, for `/metrics`.
    pub fn ipcrypt_snapshot(&self) -> Vec<IpcryptValues> {
        self.ipcrypt
            .lock()
            .iter()
            .map(|(&(signal, variant, outcome), &total)| IpcryptValues {
                signal,
                variant,
                outcome,
                total,
            })
            .collect()
    }

    /// A point-in-time copy of every accumulated row, for `/metrics` rendering.
    pub fn snapshot(&self) -> Vec<TenantNormalizeRejects> {
        self.rows
            .lock()
            .iter()
            .map(|(&(tenant_hash, signal), counts)| TenantNormalizeRejects {
                tenant_hash,
                signal,
                skew_total: counts.skew,
                structural_total: counts.structural,
                resolved_label_bytes_total: counts.resolved_label_bytes,
                body_conversions_total: counts.body_conversions,
                resource_attrs_dropped_total: counts.resource_attrs_dropped,
            })
            .collect()
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn tenant(name: &str) -> TenantId {
        TenantId::new(name)
    }

    #[test]
    fn empty_counts_create_no_row() {
        let metrics = NormalizeRejectMetrics::new();
        metrics.record(
            &tenant("acme"),
            Signal::Metrics,
            NormalizeRejectCounts::default(),
        );
        metrics.record_body_conversions(&tenant("acme"), Signal::Logs, 0);
        metrics.record_resource_attrs_dropped(&tenant("acme"), Signal::Metrics, 0);
        metrics.record_ipcrypt(Signal::Metrics, &IpcryptTally::new());
        assert!(metrics.snapshot().is_empty());
        assert!(metrics.ipcrypt_snapshot().is_empty());
    }

    #[test]
    fn ipcrypt_tallies_accumulate_per_signal_variant_and_outcome() {
        let metrics = NormalizeRejectMetrics::new();
        let mut tally = IpcryptTally::new();
        tally.record(Variant::Deterministic, RenderOutcome::Encrypted);
        tally.record(Variant::Deterministic, RenderOutcome::Encrypted);
        tally.record(Variant::Prefix, RenderOutcome::Unparsed);
        metrics.record_ipcrypt(Signal::Logs, &tally);
        metrics.record_ipcrypt(Signal::Logs, &tally);
        metrics.record_ipcrypt(Signal::Spans, &tally);

        let mut rows = metrics.ipcrypt_snapshot();
        rows.sort_by_key(|r| (r.signal == Signal::Spans, r.variant == Variant::Prefix));
        assert_eq!(
            rows,
            vec![
                IpcryptValues {
                    signal: Signal::Logs,
                    variant: Variant::Deterministic,
                    outcome: RenderOutcome::Encrypted,
                    total: 4,
                },
                IpcryptValues {
                    signal: Signal::Logs,
                    variant: Variant::Prefix,
                    outcome: RenderOutcome::Unparsed,
                    total: 2,
                },
                IpcryptValues {
                    signal: Signal::Spans,
                    variant: Variant::Deterministic,
                    outcome: RenderOutcome::Encrypted,
                    total: 2,
                },
                IpcryptValues {
                    signal: Signal::Spans,
                    variant: Variant::Prefix,
                    outcome: RenderOutcome::Unparsed,
                    total: 1,
                },
            ]
        );
    }

    #[test]
    fn counts_accumulate_per_tenant_and_signal() {
        let metrics = NormalizeRejectMetrics::new();
        metrics.record(
            &tenant("acme"),
            Signal::Metrics,
            NormalizeRejectCounts {
                skew: 2,
                structural: 3,
                resolved_label_bytes: 0,
            },
        );
        metrics.record(
            &tenant("acme"),
            Signal::Metrics,
            NormalizeRejectCounts {
                skew: 1,
                structural: 0,
                resolved_label_bytes: 0,
            },
        );
        metrics.record(
            &tenant("acme"),
            Signal::Logs,
            NormalizeRejectCounts {
                skew: 0,
                structural: 7,
                resolved_label_bytes: 0,
            },
        );
        metrics.record_body_conversions(&tenant("acme"), Signal::Logs, 4);
        metrics.record(
            &tenant("other"),
            Signal::Metrics,
            NormalizeRejectCounts {
                skew: 5,
                structural: 0,
                resolved_label_bytes: 0,
            },
        );
        metrics.record(
            &tenant("acme"),
            Signal::Spans,
            NormalizeRejectCounts {
                skew: 0,
                structural: 0,
                resolved_label_bytes: 9,
            },
        );
        metrics.record_resource_attrs_dropped(&tenant("acme"), Signal::Metrics, 2);
        metrics.record_resource_attrs_dropped(&tenant("acme"), Signal::Metrics, 3);

        let mut rows = metrics.snapshot();
        rows.sort_by_key(|r| (r.tenant_hash, r.signal as u8));
        assert_eq!(rows.len(), 4);

        let acme_spans = rows
            .iter()
            .find(|r| r.tenant_hash == tenant("acme").hash() && r.signal == Signal::Spans)
            .expect("acme spans row");
        assert_eq!(acme_spans.resolved_label_bytes_total, 9);
        assert_eq!(acme_spans.structural_total, 0);

        let acme_metrics = rows
            .iter()
            .find(|r| r.tenant_hash == tenant("acme").hash() && r.signal == Signal::Metrics)
            .expect("acme metrics row");
        assert_eq!(acme_metrics.skew_total, 3);
        assert_eq!(acme_metrics.structural_total, 3);
        assert_eq!(acme_metrics.resolved_label_bytes_total, 0);
        assert_eq!(acme_metrics.body_conversions_total, 0);
        assert_eq!(acme_metrics.resource_attrs_dropped_total, 5);

        let acme_logs = rows
            .iter()
            .find(|r| r.tenant_hash == tenant("acme").hash() && r.signal == Signal::Logs)
            .expect("acme logs row");
        assert_eq!(acme_logs.skew_total, 0);
        assert_eq!(acme_logs.structural_total, 7);
        assert_eq!(acme_logs.body_conversions_total, 4);

        let other = rows
            .iter()
            .find(|r| r.tenant_hash == tenant("other").hash())
            .expect("other tenant row");
        assert_eq!(other.skew_total, 5);
        assert_eq!(other.structural_total, 0);
    }
}
