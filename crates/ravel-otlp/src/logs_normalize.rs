//! Normalization from a decoded OTLP `ExportLogsServiceRequest` into Ravel's
//! canonical log record representation (ADR-0029,
//! docs/log-segment-format.md).
//!
//! Log stream identity is the canonical hash of the OTLP resource attributes
//! plus the scope name, version, and attributes; per-record attributes never
//! enter identity. Identity is computed once per `ScopeLogs` and reused by
//! every record under it. [`ravel_logseg::stream_attrs_bytes`] builds the
//! record's `stream_attrs` preimage once, and the stream id is
//! [`ravel_types::logstream::log_stream_id_from_preimage`] over those same
//! bytes, so `stream_id == blake3("ravel-logstream-v1" || stream_attrs)[..16]`
//! holds by construction: the id is computed from the stored bytes rather than
//! from a second encoding of the attributes.
//!
//! Rejection granularity has three levels, mirroring
//! [`crate::normalize`]'s: request-wide (`TooManyRecords` short-circuits
//! before any record is processed), scope-wide (a resource or scope whose
//! attributes are over the limit or cannot be converted rejects every record
//! under it through one [`LogRejection::Grouped`]), and per-record. Attribute
//! problems inside an admitted record drop that one attribute and report it,
//! never the whole record.
//!
//! Nothing here panics for malformed or oversized input: every problem
//! becomes a [`LogRejection`] so the caller can build an OTLP partial-success
//! response. This includes deeply nested array/kvlist attribute values:
//! `convert_value` recurses, so it enforces its own
//! [`MAX_ATTRIBUTE_NESTING_DEPTH`] bound and rejects anything past it. That
//! bound is what makes the no-overflow guarantee hold on its own terms; it
//! does not depend on prost's decode-time recursion limit (an upstream
//! default this crate neither sets nor controls) still being in force.
//!
//! Attribute values that convert are then held to the stricter storage rule,
//! [`ravel_logseg::attr_value_fits_storage`]: a resource, scope or record
//! attribute nested past what the log segment format holds is rejected here
//! with [`LogRejection::AttributeTooDeeplyNested`], and one holding an array
//! or kvlist of more than [`ravel_logseg::MAX_ATTR_ENTRIES`] entries with
//! [`LogRejection::AttributeTooManyEntries`], so it does not reach a flush
//! that would refuse it.
//!
//! Every entry point takes a [`TenantRules`](ravel_ipcrypt::rules::TenantRules)
//! (ADR-2993 decision 3). Logs match a rule by the raw attribute key as sent,
//! never a sanitized name: unlike metric labels, log attribute keys are
//! stored and matched verbatim. A matching string-valued resource, scope, or
//! record attribute is encrypted in [`convert_attr`] before the storage-shape
//! check, the value-length check, and (for resource and scope attributes)
//! before [`stream_attrs_bytes`] and [`log_stream_id_from_preimage`] compute the
//! stream's preimage and identity, so identity is derived from the ciphertext
//! actually stored. A tenant with no matching rule, or [`TenantRules::none()`], leaves
//! every value unchanged.

use std::sync::Arc;

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueVariant;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use ravel_ipcrypt::render::RenderOutcome;
use ravel_ipcrypt::rules::TenantRules;
use ravel_ipcrypt::tally::IpcryptTally;
use ravel_logseg::{
    LogRowRef, MAX_ATTR_DEPTH, MAX_ATTR_ENTRIES, attr_value_fits_storage, stream_attrs_bytes,
};
#[cfg(test)]
use ravel_types::logstream::log_stream_id;
use ravel_types::logstream::{AttrValue, LogStreamId, log_stream_id_from_preimage};

use crate::label_projection::{ProjectedLabelBytes, exact_capacity};
use crate::logs_limits::{LogIngestLimits, LogRejection};
use crate::promcompat::format_float;

/// One admitted OTLP log record, normalized to Ravel's canonical shape.
/// Not yet a [`ravel_logseg::LogRecord`] (that needs a stream reference,
/// assigned only at flush time by the writer); this is the OTLP-independent
/// shape the ingest router and shard actor buffer.
#[derive(Debug, Clone, PartialEq)]
pub struct NormalizedLogRecord {
    pub stream_id: LogStreamId,
    /// The exact bytes [`ravel_logseg::stream_attrs_bytes`] produced for this
    /// record's resource+scope: `stream_id ==
    /// blake3("ravel-logstream-v1" || stream_attrs)[..16]`. Carried on every
    /// record, not just once per stream, because the shard buffer and
    /// `RlogWriter::finish()` are the only places positioned to detect a
    /// stream-id collision (two different resource+scope inputs hashing to
    /// the same `stream_id`): `finish()` does that by comparing this field
    /// across every record sharing a `stream_id`. Normalization builds one
    /// blob per `ScopeLogs` and every record under it holds a reference to it
    /// (ADR-3492 decision 3a).
    pub stream_attrs: Arc<[u8]>,
    pub ts_ns: i64,
    pub observed_ts_ns: i64,
    pub severity_num: u8,
    pub severity_text: String,
    pub body: String,
    pub trace_id: Option<[u8; 16]>,
    pub span_id: Option<[u8; 8]>,
    pub flags: u32,
    pub attrs: Vec<(String, AttrValue)>,
}

/// Lets the flush build its columnar batch from the buffered records
/// directly, reading the shared `stream_attrs` blob in place (ADR-3492
/// decision 2).
impl LogRowRef for NormalizedLogRecord {
    fn stream_id(&self) -> LogStreamId {
        self.stream_id
    }
    fn stream_attrs(&self) -> &[u8] {
        &self.stream_attrs
    }
    fn ts_ns(&self) -> i64 {
        self.ts_ns
    }
    fn observed_ts_ns(&self) -> i64 {
        self.observed_ts_ns
    }
    fn severity_num(&self) -> u8 {
        self.severity_num
    }
    fn flags(&self) -> u32 {
        self.flags
    }
    fn severity_text(&self) -> &str {
        &self.severity_text
    }
    fn body(&self) -> &str {
        &self.body
    }
    fn trace_id(&self) -> Option<&[u8; 16]> {
        self.trace_id.as_ref()
    }
    fn span_id(&self) -> Option<&[u8; 8]> {
        self.span_id.as_ref()
    }
    fn attrs(&self) -> &[(String, AttrValue)] {
        &self.attrs
    }
}

/// Result of normalizing one `ExportLogsServiceRequest`.
#[derive(Debug, Clone, PartialEq)]
pub struct LogNormalizeOutput {
    pub records: Vec<NormalizedLogRecord>,
    pub rejected: Vec<LogRejection>,
    /// How many admitted records carried a structured (array or kvlist) body
    /// that was converted to its canonical JSON form. Every one of these
    /// records is in `records`: the count is a conversion, never a rejection,
    /// so an operator alerting on rejection reasons sees nothing from it.
    pub body_conversions: usize,
    /// Per-variant, per-outcome counts of the rule-matched attribute values
    /// this call stores (ADR-2993 decision 3): a record's own attributes once
    /// per admitted record, and a resource's or scope's once if any record
    /// under it is admitted. A rejected record or a dropped attribute counts
    /// nothing. Empty when `rules` matched nothing, including
    /// [`TenantRules::none()`].
    pub ipcrypt_tally: IpcryptTally,
}

/// Decode and normalize log records from `req`.
///
/// `ingest_ts_ns` is the receiver's clock reading at admission time, used as
/// the last-resort timestamp for a record that carries neither an event nor
/// an observed timestamp (both are optional in OTLP). Mirrors
/// [`crate::normalize::normalize_metrics`]'s contract: nothing here panics
/// for malformed or oversized input, every problem becomes a
/// [`LogRejection`].
///
/// The request is walked once: the resolved-label projection
/// ([`crate::project_log_resolved_label_bytes`]) is summed during the same
/// pass that converts the attributes, each attribute charged in the loop that
/// converts it (a nested array or kvlist value is still recursed once to
/// measure and once to convert), and once the running sum passes
/// `max_resolved_label_bytes_per_request` nothing more is built; the rest of
/// the request is only counted, so the refusal reports the same total a
/// separate projection would.
pub fn normalize_logs(
    req: ExportLogsServiceRequest,
    limits: &LogIngestLimits,
    rules: &TenantRules,
    ingest_ts_ns: i64,
) -> LogNormalizeOutput {
    normalize_logs_walk(req, limits, rules, ingest_ts_ns, None)
}

/// [`normalize_logs`] for a caller that already projected `req` with
/// [`crate::project_log_resolved_label_bytes`] under the same `limits` and
/// `rules`, because it must act on the projection before any record is built
/// (the ingest byte budget charge, ADR-2708 D2). `projected` is checked
/// against `max_resolved_label_bytes_per_request` before the walk, and the
/// walk does not project again.
pub fn normalize_logs_projected(
    req: ExportLogsServiceRequest,
    limits: &LogIngestLimits,
    rules: &TenantRules,
    ingest_ts_ns: i64,
    projected: ProjectedLabelBytes,
) -> LogNormalizeOutput {
    normalize_logs_walk(req, limits, rules, ingest_ts_ns, Some(projected))
}

fn normalize_logs_walk(
    req: ExportLogsServiceRequest,
    limits: &LogIngestLimits,
    rules: &TenantRules,
    ingest_ts_ns: i64,
    projected: Option<ProjectedLabelBytes>,
) -> LogNormalizeOutput {
    let total_records: usize = req.resource_logs.iter().map(resource_record_count).sum();
    if total_records > limits.max_records_per_request {
        return LogNormalizeOutput {
            records: Vec::new(),
            rejected: vec![LogRejection::TooManyRecords {
                count: total_records,
                max: limits.max_records_per_request,
            }],
            body_conversions: 0,
            ipcrypt_tally: IpcryptTally::new(),
        };
    }

    // Every record copies its stream attributes, so attribute bytes grow
    // with records times stream width, which no per-record limit bounds
    // (ADR-2708 D2). A given projection is checked before any record is
    // built; a folded one stops the building as soon as it is exceeded.
    if let Some(projected) = projected
        && projected.get() > limits.max_resolved_label_bytes_per_request
    {
        return resolved_label_bytes_exceeded(projected.get(), limits, total_records);
    }

    let mut walk = LogWalk {
        limits,
        rules,
        ingest_ts_ns,
        projected: projected.is_none().then_some(0),
        records: Vec::new(),
        rejected: Vec::new(),
        body_conversions: 0,
        tally: IpcryptTally::new(),
    };
    let mut resources = req.resource_logs.into_iter();
    for rl in resources.by_ref() {
        walk.resource(rl);
        if walk.over_budget() {
            break;
        }
    }
    for rl in resources {
        walk.charge(crate::label_projection::project_log_resource(
            &rl, limits, rules,
        ));
    }
    if let Some(projected) = walk.projected
        && walk.over_budget()
    {
        return resolved_label_bytes_exceeded(projected, limits, total_records);
    }

    LogNormalizeOutput {
        records: walk.records,
        rejected: walk.rejected,
        body_conversions: walk.body_conversions,
        ipcrypt_tally: walk.tally,
    }
}

fn resolved_label_bytes_exceeded(
    projected: usize,
    limits: &LogIngestLimits,
    total_records: usize,
) -> LogNormalizeOutput {
    LogNormalizeOutput {
        records: Vec::new(),
        rejected: vec![LogRejection::ResolvedLabelBytesExceeded {
            projected,
            max: limits.max_resolved_label_bytes_per_request,
            count: total_records,
        }],
        body_conversions: 0,
        ipcrypt_tally: IpcryptTally::new(),
    }
}

fn resource_record_count(rl: &ResourceLogs) -> usize {
    rl.scope_logs.iter().map(|sl| sl.log_records.len()).sum()
}

/// One normalize pass over a request it consumes, moving every kept string
/// out of it. `projected` is `Some` while the pass also sums the request's
/// projection (each piece charged exactly as
/// [`crate::project_log_resolved_label_bytes`] charges it); once that sum is
/// over the limit the pass builds nothing more and only counts.
struct LogWalk<'a> {
    limits: &'a LogIngestLimits,
    rules: &'a TenantRules,
    ingest_ts_ns: i64,
    projected: Option<usize>,
    records: Vec<NormalizedLogRecord>,
    rejected: Vec<LogRejection>,
    body_conversions: usize,
    tally: IpcryptTally,
}

impl LogWalk<'_> {
    fn projecting(&self) -> bool {
        self.projected.is_some()
    }

    fn charge(&mut self, bytes: usize) {
        if let Some(total) = &mut self.projected {
            *total = total.saturating_add(bytes);
        }
    }

    fn over_budget(&self) -> bool {
        self.projected
            .is_some_and(|total| total > self.limits.max_resolved_label_bytes_per_request)
    }

    fn resource(&mut self, rl: ResourceLogs) {
        let resource_record_count = resource_record_count(&rl);
        if resource_record_count == 0 {
            if self.projecting() {
                self.charge(crate::label_projection::project_log_resource(
                    &rl,
                    self.limits,
                    self.rules,
                ));
            }
            return;
        }

        let ResourceLogs {
            resource,
            scope_logs,
            ..
        } = rl;
        let resource_attributes = resource.map(|r| r.attributes).unwrap_or_default();
        if resource_attributes.len() > self.limits.max_resource_attributes {
            self.rejected.push(LogRejection::Grouped {
                reason: Box::new(LogRejection::TooManyResourceAttributes {
                    count: resource_attributes.len(),
                    max: self.limits.max_resource_attributes,
                }),
                count: resource_record_count,
            });
            return;
        }

        // A resource attribute that cannot be converted rejects every record
        // under the resource: resource attributes are part of stream identity,
        // so admitting the records without it would file them under an
        // identity that silently differs from the one the sender described.
        // Encryption (ADR-2993 decision 3) runs inside `convert_attr`, before
        // this identity is computed below.
        // The resource's values count once, and only if a record under it is
        // stored.
        let mut resource_tally = IpcryptTally::new();
        let (converted, charges) = convert_attrs(
            resource_attributes,
            self.limits,
            self.rules,
            &mut resource_tally,
            self.projecting(),
        );
        self.charge(charges.stored);
        let resource_attrs = match converted {
            Ok(attrs) if !self.over_budget() => attrs,
            converted => {
                if let Err(reason) = converted {
                    self.rejected.push(LogRejection::Grouped {
                        reason: Box::new(reason),
                        count: resource_record_count,
                    });
                }
                self.count_scopes(&scope_logs, charges.encoded);
                return;
            }
        };

        let stored_before = self.records.len();
        let mut scopes = scope_logs.into_iter();
        for sl in scopes.by_ref() {
            self.scope(sl, &resource_attrs, charges.encoded);
            if self.over_budget() {
                break;
            }
        }
        self.count_scopes(scopes.as_slice(), charges.encoded);
        if self.records.len() > stored_before {
            self.tally.merge(&resource_tally);
        }
    }

    /// Charge scopes the pass does not build.
    fn count_scopes(&mut self, scopes: &[ScopeLogs], resource_encoded: usize) {
        if !self.projecting() {
            return;
        }
        for sl in scopes {
            self.charge(crate::label_projection::project_log_scope(
                sl,
                resource_encoded,
                self.limits,
                self.rules,
            ));
        }
    }

    /// Charge records the pass does not build.
    fn count_records(&mut self, records: &[LogRecord], stream_encoded: usize) {
        if !self.projecting() {
            return;
        }
        for record in records {
            self.charge(crate::label_projection::project_log_record(
                record,
                stream_encoded,
                self.limits,
                self.rules,
            ));
        }
    }

    fn scope(
        &mut self,
        sl: ScopeLogs,
        resource_attrs: &[(String, AttrValue)],
        resource_encoded: usize,
    ) {
        let scope_record_count = sl.log_records.len();
        if scope_record_count == 0 {
            self.count_scopes(std::slice::from_ref(&sl), resource_encoded);
            return;
        }

        let ScopeLogs {
            scope, log_records, ..
        } = sl;
        let (scope_name, scope_version, scope_attributes) = scope
            .map(|s| (s.name, s.version, s.attributes))
            .unwrap_or_default();
        if scope_attributes.len() > self.limits.max_scope_attributes {
            self.rejected.push(LogRejection::Grouped {
                reason: Box::new(LogRejection::TooManyScopeAttributes {
                    count: scope_attributes.len(),
                    max: self.limits.max_scope_attributes,
                }),
                count: scope_record_count,
            });
            return;
        }

        let mut scope_tally = IpcryptTally::new();
        let (converted, charges) = convert_attrs(
            scope_attributes,
            self.limits,
            self.rules,
            &mut scope_tally,
            self.projecting(),
        );
        let stream_encoded = crate::label_projection::log_stream_encoded_len(
            resource_encoded,
            scope_name.len(),
            scope_version.len(),
            charges.encoded,
        );
        self.charge(charges.stored.saturating_add(stream_encoded));
        let scope_attrs = match converted {
            Ok(attrs) if !self.over_budget() => attrs,
            converted => {
                if let Err(reason) = converted {
                    self.rejected.push(LogRejection::Grouped {
                        reason: Box::new(reason),
                        count: scope_record_count,
                    });
                }
                self.count_records(&log_records, stream_encoded);
                return;
            }
        };

        // Identity and its preimage are computed once per ScopeLogs, from the
        // same converted (and, where matched, encrypted) attribute vectors, and
        // reused for every record below.
        let preimage =
            stream_attrs_bytes(resource_attrs, &scope_name, &scope_version, &scope_attrs);
        let stream_id = log_stream_id_from_preimage(&preimage);
        let stream_attrs: Arc<[u8]> = preimage.into();

        let stored_before = self.records.len();
        let projecting = self.projecting();
        let mut records = log_records.into_iter();
        for record in records.by_ref() {
            let (normalized, charge) = normalize_record(
                record,
                stream_id,
                &stream_attrs,
                stream_encoded,
                self.limits,
                self.rules,
                self.ingest_ts_ns,
                &mut self.tally,
                projecting,
            );
            self.charge(charge);
            if self.over_budget() {
                break;
            }
            match normalized {
                Ok((normalized, dropped_attrs, converted_body)) => {
                    self.records.push(normalized);
                    self.rejected.extend(dropped_attrs);
                    if converted_body {
                        self.body_conversions += 1;
                    }
                }
                Err(reason) => self.rejected.push(reason),
            }
        }
        self.count_records(records.as_slice(), stream_encoded);
        if self.records.len() > stored_before {
            self.tally.merge(&scope_tally);
        }
    }
}

type RecordOutcome = Result<(NormalizedLogRecord, Vec<LogRejection>, bool), LogRejection>;

/// Normalize one record, moving its strings out. `Err` drops the whole
/// record; `Ok`'s second element carries per-attribute rejections for
/// attributes dropped from an otherwise admitted record, and its third says
/// whether a structured body was converted to canonical JSON to admit it.
/// The admitted record references the scope's `stream_attrs` blob.
///
/// The second result is the record's projection charge (its copy of the
/// `stream_encoded`-byte preimage plus its attributes, as
/// [`crate::label_projection::project_log_record`] counts it) when
/// `projecting`, else 0. Its attributes are charged in the loop that converts
/// them, so they are walked once either way.
#[allow(clippy::too_many_arguments)]
fn normalize_record(
    record: LogRecord,
    stream_id: LogStreamId,
    stream_attrs: &Arc<[u8]>,
    stream_encoded: usize,
    limits: &LogIngestLimits,
    rules: &TenantRules,
    ingest_ts_ns: i64,
    tally: &mut IpcryptTally,
    projecting: bool,
) -> (RecordOutcome, usize) {
    if record.attributes.len() > limits.max_attributes_per_record {
        return (
            Err(LogRejection::TooManyAttributes {
                count: record.attributes.len(),
                max: limits.max_attributes_per_record,
            }),
            0,
        );
    }

    let LogRecord {
        time_unix_nano,
        observed_time_unix_nano,
        severity_number,
        severity_text,
        body,
        attributes,
        flags,
        trace_id,
        span_id,
        ..
    } = record;
    let unbuilt = |attributes: &[KeyValue], reason: LogRejection| {
        let charge = if projecting {
            stream_encoded
                .saturating_add(crate::label_projection::log_attrs_bytes(attributes, rules))
        } else {
            0
        };
        (Err(reason), charge)
    };

    let NormalizedBody {
        text: body,
        converted: converted_body,
    } = match normalize_body(body, limits.max_body_len) {
        Ok(body) => body,
        Err(reason) => return unbuilt(&attributes, reason),
    };
    if body.len() > limits.max_body_len {
        return unbuilt(
            &attributes,
            LogRejection::BodyTooLong {
                len: body.len(),
                max: limits.max_body_len,
            },
        );
    }

    let observed_ts_ns = match to_i64_ns(observed_time_unix_nano) {
        0 => ingest_ts_ns,
        v => v,
    };
    // An OTLP record with neither timestamp set is legal. Fall back to the
    // observed time, then to ingest time, rather than storing a bare zero.
    let ts_ns = match checked_record_ts(
        match to_i64_ns(time_unix_nano) {
            0 => observed_ts_ns,
            v => v,
        },
        ingest_ts_ns,
        limits,
    ) {
        Ok(ts_ns) => ts_ns,
        Err(reason) => return unbuilt(&attributes, reason),
    };

    let mut charge = if projecting { stream_encoded } else { 0 };
    let mut attrs = Vec::with_capacity(attributes.len());
    let mut dropped = Vec::new();
    for kv in attributes {
        if projecting {
            charge = charge.saturating_add(crate::label_projection::log_kv_bytes(&kv, rules));
        }
        match convert_attr(kv, limits, rules, tally) {
            Ok(attr) => attrs.push(attr),
            Err(reason) => dropped.push(reason),
        }
    }

    (
        Ok((
            NormalizedLogRecord {
                stream_id,
                stream_attrs: Arc::clone(stream_attrs),
                ts_ns,
                observed_ts_ns,
                // OTLP defines severity_number over 0..=24. A value outside u8
                // is a protocol violation with no meaningful severity; it
                // normalizes to 0 (UNSPECIFIED) rather than truncating into an
                // unrelated severity the sender never sent.
                severity_num: u8::try_from(severity_number).unwrap_or(0),
                severity_text,
                body,
                // A trace or span id whose length does not match exactly is
                // dropped, never padded or truncated: padding would fabricate
                // an id that never existed.
                trace_id: <[u8; 16]>::try_from(trace_id.as_slice()).ok(),
                span_id: <[u8; 8]>::try_from(span_id.as_slice()).ok(),
                flags,
                attrs,
            },
            dropped,
            converted_body,
        )),
        charge,
    )
}

/// OTLP timestamps are `u64` nanoseconds; real ones fit comfortably in `i64`,
/// and a value that does not is far outside any admissible window, so it
/// saturates rather than wrapping negative.
pub(crate) fn to_i64_ns(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// Bound a record's resolved event time to `[ingest_ts_ns -
/// max_ingest_lag_ns, ingest_ts_ns + max_future_skew_ns]` (ADR-0051 §4),
/// mirroring the metrics path's `checked_event_ts`. The bound itself passes;
/// only strictly exceeding it rejects: `ts == ingest_ts + max_future_skew`
/// is accepted, `ts == ingest_ts + max_future_skew + 1` is not. Applied to
/// the *resolved* timestamp, after the observed-time and ingest-time
/// fallbacks, so a record whose only timestamp is a skewed observed time is
/// bounded too; the metrics path's zero-rejection arm has no counterpart
/// here because a zero already fell back to an in-bounds ingest time.
///
/// The catalog listing window is provably complete only under these bounds
/// (docs/consistency-model.md "Late and skewed data"): an out-of-window
/// record would be stored and acked but invisible to every listing-window
/// query, and retention anchors expiry on max event time, so one far-future
/// record would make its hour bucket unexpirable. Rejecting, never clamping:
/// rewriting a sender's event time is silent corruption of the
/// plausible-wrong-result class; a typed rejection is visible and countable.
pub(crate) fn checked_record_ts(
    ts_ns: i64,
    ingest_ts_ns: i64,
    limits: &LogIngestLimits,
) -> Result<i64, LogRejection> {
    let skew_ns = ts_ns.saturating_sub(ingest_ts_ns);
    if skew_ns > limits.max_future_skew_ns {
        return Err(LogRejection::FutureSkew {
            skew_ns,
            max_ns: limits.max_future_skew_ns,
        });
    }
    let lag_ns = ingest_ts_ns.saturating_sub(ts_ns);
    if lag_ns > limits.max_ingest_lag_ns {
        return Err(LogRejection::TooOld {
            lag_ns,
            max_ns: limits.max_ingest_lag_ns,
        });
    }
    Ok(ts_ns)
}

/// A normalized record body plus whether producing it converted a structured
/// value. The flag is what the ingest surface counts as a body conversion,
/// separately from every rejection reason: the record was stored, so an
/// operator alerting on rejections must not see this traffic.
struct NormalizedBody {
    text: String,
    converted: bool,
}

/// The key `convert_value` is given for a structured body. It never reaches
/// a stored attribute name; it appears only in the rejection message for a
/// body that could not be converted, which this function replaces with
/// [`LogRejection::UnsupportedBodyKind`] anyway.
const BODY_KEY: &str = "body";

/// Normalize a record body to the string RLOG stores. A string body maps
/// directly; scalar bodies take their canonical string form; a bytes body
/// becomes lowercase hex. An array or kvlist body is converted to its
/// canonical JSON form (see [`canonical_json`]) and the record is stored:
/// its attributes, trace id, span id, and timestamp all have lossless
/// representations, and rejecting the record discarded those too.
/// An absent body (or an `AnyValue` with no variant set) is the empty string,
/// which is what `ravel_logseg::LogRecord` uses for an absent field.
///
/// `StringValueStrindex` stays rejected. It is an index into the sender's
/// shared string table, and no table travels with an
/// `ExportLogsServiceRequest`: the value it names is not reachable here, so
/// storing anything at all would fabricate content the sender never sent.
///
/// A structured body that `convert_value` refuses (nested past
/// [`MAX_ATTRIBUTE_NESTING_DEPTH`], carrying an unset value, or carrying a
/// nested string-table reference) is reported as
/// [`LogRejection::UnsupportedBodyKind`] rather than as the attribute-shaped
/// rejection the converter returns, because the thing the sender lost is the
/// body, not an attribute.
///
/// `max_body_len` is passed down rather than checked only on the result: a
/// structured body's canonical text is built under that budget (see
/// [`canonical_json`]), so a body far larger than any storable record is
/// refused without being materialized first. The caller still checks the
/// returned text against the same limit, which is what bounds the
/// pass-through arms above.
fn normalize_body(
    body: Option<AnyValue>,
    max_body_len: usize,
) -> Result<NormalizedBody, LogRejection> {
    let plain = |text: String| {
        Ok(NormalizedBody {
            text,
            converted: false,
        })
    };
    match body.and_then(|v| v.value) {
        None => plain(String::new()),
        Some(AnyValueVariant::StringValue(s)) => plain(s),
        Some(AnyValueVariant::BoolValue(b)) => plain(b.to_string()),
        Some(AnyValueVariant::IntValue(i)) => plain(i.to_string()),
        Some(AnyValueVariant::DoubleValue(d)) => plain(format_float(d)),
        Some(AnyValueVariant::BytesValue(b)) => plain(hex::encode(b)),
        Some(value @ (AnyValueVariant::ArrayValue(_) | AnyValueVariant::KvlistValue(_))) => {
            let value = convert_variant(BODY_KEY, Some(value), 1)
                .map_err(|_| LogRejection::UnsupportedBodyKind)?;
            Ok(NormalizedBody {
                text: canonical_json(&value, max_body_len)?,
                converted: true,
            })
        }
        Some(AnyValueVariant::StringValueStrindex(_)) => Err(LogRejection::UnsupportedBodyKind),
    }
}

/// The canonical JSON text for a structured body value.
///
/// The value model is [`AttrValue`], the same one
/// [`ravel_types::logstream`] canonicalizes for stream identity, so a body and
/// an attribute holding the identical OTLP value convert through one mapping.
/// The rendering rules:
///
/// * a map is a JSON object whose entries are ordered exactly as
///   `ravel_types::logstream` orders an attribute set: by key bytes, ties
///   broken by the canonical encoding of the value. Two senders that emit the
///   same kvlist in different orders therefore store byte-identical bodies.
///   Duplicate keys are kept, not merged: OTLP permits them and dropping one
///   would lose data.
/// * a list is a JSON array in input order (list order is significant).
/// * bytes are lowercase hex in a JSON string, the same rendering a top-level
///   bytes body gets.
/// * a non-finite double has no JSON number form, so it renders as the string
///   `"NaN"`, `"+Inf"`, or `"-Inf"`, matching how a top-level double body of
///   the same value renders.
///
/// The text is built under a hard byte budget. `max_body_len` is the length
/// the finished text may not exceed, and construction stops with
/// [`LogRejection::BodyTooLong`] at the first byte that would carry it past
/// that. The sender controls how much text its value produces (a kvlist tree
/// nests up to [`MAX_ATTRIBUTE_NESTING_DEPTH`] and fans out freely), so the
/// bound is enforced while the text is produced rather than on a finished
/// string: a body that cannot be stored is refused without ever being
/// materialized. Every byte of the finished text is counted exactly once, so
/// a value whose text fits within the budget is rendered byte for byte as it
/// would be with no budget at all.
fn canonical_json(value: &AttrValue, max_body_len: usize) -> Result<String, LogRejection> {
    let mut budget = JsonBudget {
        produced: 0,
        max: max_body_len,
    };
    Ok(build_canonical(value, &mut budget)?.json)
}

/// Running byte budget for the canonical JSON under construction.
///
/// `produced` is the number of bytes of the finished text emitted so far,
/// each counted exactly once: a nested value's text is counted when it is
/// written, not again when it is moved into the text of the value enclosing
/// it. So `produced` never exceeds `max`, and the `String`s alive at any
/// point during the build hold disjoint pieces of the finished text; the peak
/// is `max` bytes, not the size of whatever the sender sent.
struct JsonBudget {
    produced: usize,
    max: usize,
}

impl JsonBudget {
    /// Append `piece`, or reject when it would carry the text past the
    /// budget. The rejection's `len` is the length the text would have
    /// reached at that point, which is the smallest length that is known to
    /// be over the limit; it is not the length of the sender's value rendered
    /// in full, because that text is deliberately never built.
    fn emit(&mut self, out: &mut String, piece: &str) -> Result<(), LogRejection> {
        let len = self.produced + piece.len();
        if len > self.max {
            return Err(LogRejection::BodyTooLong { len, max: self.max });
        }
        out.push_str(piece);
        self.produced = len;
        Ok(())
    }

    /// Append `s` as a JSON string literal (RFC 8259 section 7): the two
    /// mandatory escapes, the five short escapes, and `\u00XX` for the
    /// remaining control characters. Rust strings are UTF-8, so nothing else
    /// needs escaping. Emitted one escape at a time so that an oversized
    /// string is cut off at the budget instead of being escaped in full
    /// first.
    fn emit_json_string(&mut self, out: &mut String, s: &str) -> Result<(), LogRejection> {
        self.emit(out, "\"")?;
        let mut utf8 = [0u8; 4];
        for ch in s.chars() {
            match ch {
                '"' => self.emit(out, "\\\"")?,
                '\\' => self.emit(out, "\\\\")?,
                '\n' => self.emit(out, "\\n")?,
                '\r' => self.emit(out, "\\r")?,
                '\t' => self.emit(out, "\\t")?,
                '\u{08}' => self.emit(out, "\\b")?,
                '\u{0c}' => self.emit(out, "\\f")?,
                c if (c as u32) < 0x20 => self.emit(out, &format!("\\u{:04x}", c as u32))?,
                c => self.emit(out, c.encode_utf8(&mut utf8))?,
            }
        }
        self.emit(out, "\"")
    }
}

/// One value's canonical JSON text together with its canonical byte
/// encoding, produced by the same bottom-up pass.
///
/// The encoding is what orders a map's entries, and it is carried up rather
/// than recomputed because a map's entry order depends on its children's
/// encodings and a child map's encoding depends on its own children's: asking
/// for a whole subtree's encoding from inside a comparator re-encodes that
/// subtree once per enclosing level.
#[derive(Debug)]
struct CanonicalNode {
    json: String,
    encoded: Vec<u8>,
}

/// Type tags and framing of the frozen `ravel-logstream-v1` value encoding,
/// mirrored from `ravel_types::logstream`'s `encode_value` and
/// `encode_attrs`.
///
/// `ravel_types::logstream` exposes that encoding only for a whole attribute
/// set, which encodes every nested value under it, so it cannot be used to
/// build one value's encoding from its children's already-built ones. The
/// framing is therefore assembled here, and
/// `bottom_up_encoding_matches_ravel_types` pins it against
/// [`ravel_types::logstream::canonical_attr_bytes`], which stays the only
/// definition of the contract.
const TAG_STR: u8 = 1;
const TAG_I64: u8 = 2;
const TAG_F64: u8 = 3;
const TAG_BOOL: u8 = 4;
const TAG_BYTES: u8 = 5;
const TAG_LIST: u8 = 6;
const TAG_MAP: u8 = 7;

/// Unsigned LEB128, the length and count prefix of the encoding above.
fn put_uvarint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            break;
        }
        out.push(byte | 0x80);
    }
}

/// Zigzag maps a signed value to an unsigned one (protobuf convention).
fn zigzag(value: i64) -> u64 {
    ((value as u64) << 1) ^ ((value >> 63) as u64)
}

/// Render one value's canonical JSON and canonical encoding in a single
/// bottom-up pass, under `budget`.
///
/// A map's entries are ordered by key bytes, ties broken by the canonical
/// encoding of the value, which is exactly how
/// `ravel_types::logstream::encode_attrs` orders an attribute set. The
/// tiebreak matters only for duplicate keys, which OTLP permits and which are
/// kept rather than merged.
///
/// Recursion is bounded by [`MAX_ATTRIBUTE_NESTING_DEPTH`]: every value
/// reaching here came through `convert_value`, which rejects anything
/// nested deeper.
fn build_canonical(
    value: &AttrValue,
    budget: &mut JsonBudget,
) -> Result<CanonicalNode, LogRejection> {
    let mut json = String::new();
    let mut encoded = Vec::new();
    match value {
        AttrValue::Str(s) => {
            budget.emit_json_string(&mut json, s)?;
            encoded.push(TAG_STR);
            put_uvarint(&mut encoded, s.len() as u64);
            encoded.extend_from_slice(s.as_bytes());
        }
        AttrValue::I64(i) => {
            budget.emit(&mut json, &i.to_string())?;
            encoded.push(TAG_I64);
            put_uvarint(&mut encoded, zigzag(*i));
        }
        AttrValue::F64(f) => {
            let text = format_float(*f);
            if f.is_finite() {
                budget.emit(&mut json, &text)?;
            } else {
                budget.emit_json_string(&mut json, &text)?;
            }
            encoded.push(TAG_F64);
            encoded.extend_from_slice(&f.to_bits().to_le_bytes());
        }
        AttrValue::Bool(b) => {
            budget.emit(&mut json, if *b { "true" } else { "false" })?;
            encoded.push(TAG_BOOL);
            encoded.push(u8::from(*b));
        }
        AttrValue::Bytes(b) => {
            budget.emit_json_string(&mut json, &hex::encode(b))?;
            encoded.push(TAG_BYTES);
            put_uvarint(&mut encoded, b.len() as u64);
            encoded.extend_from_slice(b);
        }
        AttrValue::List(items) => {
            encoded.push(TAG_LIST);
            put_uvarint(&mut encoded, items.len() as u64);
            budget.emit(&mut json, "[")?;
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    budget.emit(&mut json, ",")?;
                }
                let node = build_canonical(item, budget)?;
                json.push_str(&node.json);
                encoded.extend_from_slice(&node.encoded);
            }
            budget.emit(&mut json, "]")?;
        }
        AttrValue::Map(entries) => {
            let mut built: Vec<(&str, CanonicalNode)> = Vec::with_capacity(entries.len());
            for (key, value) in entries {
                built.push((key.as_str(), build_canonical(value, budget)?));
            }
            built.sort_by(|a, b| {
                a.0.as_bytes()
                    .cmp(b.0.as_bytes())
                    .then_with(|| a.1.encoded.cmp(&b.1.encoded))
            });
            encoded.push(TAG_MAP);
            put_uvarint(&mut encoded, built.len() as u64);
            budget.emit(&mut json, "{")?;
            for (i, (key, node)) in built.into_iter().enumerate() {
                if i > 0 {
                    budget.emit(&mut json, ",")?;
                }
                budget.emit_json_string(&mut json, key)?;
                budget.emit(&mut json, ":")?;
                json.push_str(&node.json);
                put_uvarint(&mut encoded, key.len() as u64);
                encoded.extend_from_slice(key.as_bytes());
                encoded.extend_from_slice(&node.encoded);
            }
            budget.emit(&mut json, "}")?;
        }
    }
    Ok(CanonicalNode { json, encoded })
}

/// Convert an attribute set whole: the first failure rejects the set. Used
/// for resource and scope attributes, where a dropped attribute would change
/// stream identity; per-record attributes use [`convert_attr`] directly and
/// drop only the offending attribute.
///
/// When `projecting`, the second result carries the set's two projection
/// charges, over every attribute including those after a failure, which are
/// then counted but not converted.
fn convert_attrs(
    attributes: Vec<KeyValue>,
    limits: &LogIngestLimits,
    rules: &TenantRules,
    tally: &mut IpcryptTally,
    projecting: bool,
) -> (
    Result<Vec<(String, AttrValue)>, LogRejection>,
    AttrSetCharges,
) {
    let mut charges = AttrSetCharges {
        stored: 0,
        encoded: crate::label_projection::encoded_count_len(attributes.len()),
    };
    // Kept for every record in the group and charged once by the projection
    // at the per-attribute rate.
    let mut attrs = Vec::with_capacity(attributes.len());
    let mut failed = None;
    for kv in attributes {
        if projecting {
            let (stored, encoded) = crate::label_projection::log_kv_charges(&kv, rules);
            charges.stored = charges.stored.saturating_add(stored);
            charges.encoded = charges.encoded.saturating_add(encoded);
        } else if failed.is_some() {
            break;
        }
        if failed.is_none() {
            match convert_attr(kv, limits, rules, tally) {
                Ok(attr) => attrs.push(attr),
                Err(reason) => failed = Some(reason),
            }
        }
    }
    let converted = match failed {
        Some(reason) => Err(reason),
        None => Ok(attrs),
    };
    (converted, charges)
}

/// A resource's or scope's attribute set as the projection charges it: the
/// stored copy ([`crate::label_projection::log_attrs_bytes`]) and the
/// preimage encoding ([`crate::label_projection::encoded_attrs_len`]). Only
/// summed when the walk is projecting.
struct AttrSetCharges {
    stored: usize,
    encoded: usize,
}

/// Encrypt a string-valued attribute in place under `rules`' rule for `key`
/// (raw key, not sanitized), recording the outcome in `tally`. A non-string
/// value under a rule is left unchanged and counted as
/// [`RenderOutcome::Unparsed`]: only a string can hold an address. A key with
/// no matching rule is left unchanged and uncounted; so is an empty string,
/// which carries nothing to encrypt. ADR-2993 decision 3: this runs
/// inside [`convert_attr`], before the storage-shape check, the
/// value-length check, and, for a resource or scope attribute, before the
/// stream identity and preimage that attribute feeds into are computed.
fn apply_ipcrypt_attr(
    rules: &TenantRules,
    tally: &mut IpcryptTally,
    key: &str,
    value: &mut AttrValue,
) {
    let Some(info) = rules.lookup_raw(key) else {
        return;
    };
    let AttrValue::Str(s) = value else {
        tally.record(info.variant, RenderOutcome::Unparsed);
        return;
    };
    if s.is_empty() {
        return;
    }
    let Some((rendered, outcome)) = rules.apply(info.raw_key, s) else {
        return;
    };
    tally.record(info.variant, outcome);
    *s = exact_capacity(rendered);
}

/// Convert one attribute. `tally` gets its rule-matched value only on `Ok`:
/// a dropped attribute stores nothing and counts nothing.
fn convert_attr(
    kv: KeyValue,
    limits: &LogIngestLimits,
    rules: &TenantRules,
    tally: &mut IpcryptTally,
) -> Result<(String, AttrValue), LogRejection> {
    let KeyValue { key, value, .. } = kv;
    if key.len() > limits.max_attribute_key_len {
        return Err(LogRejection::AttributeKeyTooLong {
            len: key.len(),
            max: limits.max_attribute_key_len,
        });
    }
    let mut value = convert_value(&key, value, 1)?;
    let mut attr_tally = IpcryptTally::new();
    apply_ipcrypt_attr(rules, &mut attr_tally, &key, &mut value);
    if !attr_value_fits_storage(&value) {
        return Err(if has_container_past_entry_cap(&value) {
            LogRejection::AttributeTooManyEntries {
                key,
                max: MAX_ATTR_ENTRIES as usize,
            }
        } else {
            too_deeply_nested(&key)
        });
    }
    let len = attr_value_len(&value);
    if len > limits.max_attribute_value_len {
        return Err(LogRejection::AttributeValueTooLong {
            len,
            max: limits.max_attribute_value_len,
        });
    }
    tally.merge(&attr_tally);
    Ok((exact_capacity(key), value))
}

/// Maximum nesting depth `convert_value` will follow through array and
/// kvlist attribute values before rejecting, counting the top-level attribute
/// value as level 1 and each enclosing array or kvlist as one more level.
///
/// Set to 100 to match prost's default message-decode recursion limit
/// (`prost::Message::decode` caps nested-message depth at 100), which is the
/// only thing that bounds this converter today: a decoded `AnyValue` cannot
/// arrive nested past that limit, so no legitimate input reaches this depth.
/// Asserting the same bound here makes the "nothing here overflows the stack"
/// guarantee stand on this crate's own check rather than on an upstream
/// default it neither sets nor controls; a value nested deeper has no
/// meaningful attribute semantics and is rejected rather than recursed
/// through. This mirrors ravel-promql's parser complexity guard (#529), which
/// likewise refuses to depend on an upstream library surviving unbounded
/// recursion.
///
/// This is the converter's own stack guard, and it is the only depth bound a
/// structured body meets. The storage rule an attribute must also satisfy is
/// stricter and lives in ravel-logseg ([`ravel_logseg::attr_value_fits_storage`],
/// reported here as [`MAX_STORED_ATTRIBUTE_LEVELS`]).
pub const MAX_ATTRIBUTE_NESTING_DEPTH: usize = 100;

/// The deepest nesting an attribute value may reach and still be stored, the
/// `max` that [`LogRejection::AttributeTooDeeplyNested`] reports. It counts
/// levels below the attribute itself: an array adds one level for its
/// elements, a kvlist one for its entries and one more for their values. So
/// 15 kvlists or 31 arrays nested around a scalar fit, and one more does not.
/// Derived from [`ravel_logseg::MAX_ATTR_DEPTH`], whose accounting
/// [`ravel_logseg::attr_value_fits_storage`] states, so it cannot drift from
/// the rule admission enforces.
pub const MAX_STORED_ATTRIBUTE_LEVELS: usize = MAX_ATTR_DEPTH as usize - 1;

/// The rejection for an attribute nested past the storage rule. The converter's
/// own guard reports the same limit: a value nested past
/// [`MAX_ATTRIBUTE_NESTING_DEPTH`] is past [`MAX_STORED_ATTRIBUTE_LEVELS`] too,
/// and the storage limit is the one a client can act on.
fn too_deeply_nested(key: &str) -> LogRejection {
    LogRejection::AttributeTooDeeplyNested {
        key: key.to_string(),
        max: MAX_STORED_ATTRIBUTE_LEVELS,
    }
}

/// Whether any array or kvlist in `value` holds more than
/// [`MAX_ATTR_ENTRIES`] entries. It only names the reason for a value
/// [`attr_value_fits_storage`] already refused: one that trips the entry cap
/// is reported as [`LogRejection::AttributeTooManyEntries`], any other as too
/// deeply nested. It counts depth as `convert_value` does and does not look
/// past [`MAX_ATTRIBUTE_NESTING_DEPTH`], answering false for anything nested
/// deeper: such a value is too deeply nested whatever it holds, and the bound
/// keeps this recursion bounded for any value, not only one `convert_value`
/// produced.
fn has_container_past_entry_cap(value: &AttrValue) -> bool {
    has_container_past_entry_cap_at(value, 1)
}

fn has_container_past_entry_cap_at(value: &AttrValue, depth: usize) -> bool {
    if depth > MAX_ATTRIBUTE_NESTING_DEPTH {
        return false;
    }
    match value {
        AttrValue::List(items) => {
            items.len() as u64 > MAX_ATTR_ENTRIES
                || items
                    .iter()
                    .any(|v| has_container_past_entry_cap_at(v, depth + 1))
        }
        AttrValue::Map(entries) => {
            entries.len() as u64 > MAX_ATTR_ENTRIES
                || entries
                    .iter()
                    .any(|(_, v)| has_container_past_entry_cap_at(v, depth + 1))
        }
        _ => false,
    }
}

/// Map one OTLP `AnyValue` to the canonical [`AttrValue`]. Lists and maps
/// recurse through the same mapping. `key` is carried only for the rejection
/// message, and it is always the enclosing top-level attribute's key, never
/// the innermost list index or map entry key: the converter drops the whole
/// attribute either way, so the rejection needs the name of the thing that
/// was dropped, not an inner map entry that no longer exists as an
/// independent value. Both recursive arms pass `key` through unchanged
/// (issue #808).
///
/// `depth` is the current nesting level (1 for a top-level attribute value,
/// one more per enclosing array or kvlist). Exceeding
/// [`MAX_ATTRIBUTE_NESTING_DEPTH`] rejects the value rather than recursing
/// further, so a malformed or hostile payload cannot drive this recursion
/// past a bounded depth. A value that converts may still be past the storage
/// rule; [`convert_attr`] checks that.
fn convert_value(
    key: &str,
    value: Option<AnyValue>,
    depth: usize,
) -> Result<AttrValue, LogRejection> {
    convert_variant(key, value.and_then(|v| v.value), depth)
}

/// [`convert_value`] on the value's variant, which it moves strings and bytes
/// out of.
fn convert_variant(
    key: &str,
    value: Option<AnyValueVariant>,
    depth: usize,
) -> Result<AttrValue, LogRejection> {
    if depth > MAX_ATTRIBUTE_NESTING_DEPTH {
        return Err(too_deeply_nested(key));
    }
    match value {
        None => Err(LogRejection::MissingAttributeValue {
            key: key.to_string(),
        }),
        Some(AnyValueVariant::StringValue(s)) => Ok(AttrValue::Str(exact_capacity(s))),
        Some(AnyValueVariant::BoolValue(b)) => Ok(AttrValue::Bool(b)),
        Some(AnyValueVariant::IntValue(i)) => Ok(AttrValue::I64(i)),
        Some(AnyValueVariant::DoubleValue(d)) => Ok(AttrValue::F64(d)),
        // Shrunk for the same reason `exact_capacity` shrinks a string: the
        // projection charges the length.
        Some(AnyValueVariant::BytesValue(mut b)) => {
            b.shrink_to_fit();
            Ok(AttrValue::Bytes(b))
        }
        // Collecting through `Result` grows the `Vec`; the projection charges
        // each element one slot, so the spare ones are dropped.
        Some(AnyValueVariant::ArrayValue(array)) => {
            let mut items = array
                .values
                .into_iter()
                .map(|v| convert_variant(key, v.value, depth + 1))
                .collect::<Result<Vec<_>, _>>()?;
            items.shrink_to_fit();
            Ok(AttrValue::List(items))
        }
        Some(AnyValueVariant::KvlistValue(kvlist)) => {
            let mut entries = kvlist
                .values
                .into_iter()
                .map(|kv| {
                    convert_value(key, kv.value, depth + 1).map(|v| (exact_capacity(kv.key), v))
                })
                .collect::<Result<Vec<_>, _>>()?;
            entries.shrink_to_fit();
            Ok(AttrValue::Map(entries))
        }
        Some(AnyValueVariant::StringValueStrindex(_)) => {
            Err(LogRejection::UnsupportedAttributeValue {
                key: key.to_string(),
            })
        }
    }
}

/// The size `max_attribute_value_len` bounds. A string or bytes value counts
/// its payload length, an integer or float 8, a bool 1. A list counts 1 for
/// itself plus its items; a map counts 1 for itself plus, per entry, 1 for
/// the entry, its key length and its value. So no value, however it is built,
/// measures less than the number of containers and map entries it holds. The
/// measure is a lower bound on the length of the canonical encoding, not that
/// length: the encoding carries a type tag and a count or length prefix for
/// every value as well.
fn attr_value_len(value: &AttrValue) -> usize {
    match value {
        AttrValue::Str(s) => s.len(),
        AttrValue::Bytes(b) => b.len(),
        AttrValue::I64(_) | AttrValue::F64(_) => 8,
        AttrValue::Bool(_) => 1,
        AttrValue::List(items) => items
            .iter()
            .fold(1usize, |acc, v| acc.saturating_add(attr_value_len(v))),
        AttrValue::Map(entries) => entries.iter().fold(1usize, |acc, (k, v)| {
            acc.saturating_add(1)
                .saturating_add(k.len())
                .saturating_add(attr_value_len(v))
        }),
    }
}

#[cfg(test)]
mod oracle;

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::{ArrayValue, InstrumentationScope, KeyValueList};
    use opentelemetry_proto::tonic::resource::v1::Resource;

    fn any(value: AnyValueVariant) -> AnyValue {
        AnyValue { value: Some(value) }
    }

    fn kv(key: &str, value: AnyValueVariant) -> KeyValue {
        KeyValue {
            key: key.to_string(),
            value: Some(any(value)),
            ..Default::default()
        }
    }

    fn string_kv(key: &str, value: &str) -> KeyValue {
        kv(key, AnyValueVariant::StringValue(value.to_string()))
    }

    fn record(body: Option<AnyValue>, attrs: Vec<KeyValue>, ts_ns: u64) -> LogRecord {
        LogRecord {
            time_unix_nano: ts_ns,
            observed_time_unix_nano: ts_ns,
            severity_number: 9,
            severity_text: "INFO".to_string(),
            body,
            attributes: attrs,
            flags: 0,
            ..Default::default()
        }
    }

    fn scope_logs(name: &str, version: &str, records: Vec<LogRecord>) -> ScopeLogs {
        ScopeLogs {
            scope: Some(InstrumentationScope {
                name: name.to_string(),
                version: version.to_string(),
                ..Default::default()
            }),
            log_records: records,
            ..Default::default()
        }
    }

    fn resource_logs(resource_attrs: Vec<KeyValue>, scopes: Vec<ScopeLogs>) -> ResourceLogs {
        ResourceLogs {
            resource: Some(Resource {
                attributes: resource_attrs,
                ..Default::default()
            }),
            scope_logs: scopes,
            ..Default::default()
        }
    }

    fn request(resources: Vec<ResourceLogs>) -> ExportLogsServiceRequest {
        ExportLogsServiceRequest {
            resource_logs: resources,
        }
    }

    fn normalize(req: ExportLogsServiceRequest) -> LogNormalizeOutput {
        normalize_logs(
            req,
            &LogIngestLimits::default(),
            &TenantRules::none(),
            5_000,
        )
    }

    #[test]
    fn empty_request_yields_empty_output() {
        let out = normalize(request(vec![]));
        assert!(out.records.is_empty());
        assert!(out.rejected.is_empty());
    }

    #[test]
    fn string_body_record_normalizes_field_for_field() {
        let mut rec = record(
            Some(any(AnyValueVariant::StringValue("hello".into()))),
            vec![
                string_kv("http.method", "GET"),
                kv("http.status", AnyValueVariant::IntValue(200)),
            ],
            1_700,
        );
        rec.trace_id = vec![7u8; 16];
        rec.span_id = vec![3u8; 8];
        rec.flags = 1;
        let out = normalize(request(vec![resource_logs(
            vec![string_kv("service.name", "api")],
            vec![scope_logs("lib", "1.0", vec![rec])],
        )]));

        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.records.len(), 1);
        let r = &out.records[0];
        assert_eq!(r.body, "hello");
        assert_eq!(r.ts_ns, 1_700);
        assert_eq!(r.observed_ts_ns, 1_700);
        assert_eq!(r.severity_num, 9);
        assert_eq!(r.severity_text, "INFO");
        assert_eq!(r.trace_id, Some([7u8; 16]));
        assert_eq!(r.span_id, Some([3u8; 8]));
        assert_eq!(r.flags, 1);
        assert_eq!(
            r.attrs,
            vec![
                ("http.method".to_string(), AttrValue::Str("GET".into())),
                ("http.status".to_string(), AttrValue::I64(200)),
            ]
        );
        assert_eq!(
            r.stream_id,
            log_stream_id(
                &[("service.name".to_string(), AttrValue::Str("api".into()))],
                "lib",
                "1.0",
                &[]
            )
        );
    }

    #[test]
    fn records_under_one_scope_share_a_stream_id() {
        let out = normalize(request(vec![resource_logs(
            vec![string_kv("service.name", "api")],
            vec![scope_logs(
                "lib",
                "1.0",
                vec![
                    record(
                        Some(any(AnyValueVariant::StringValue("a".into()))),
                        vec![],
                        1,
                    ),
                    record(
                        Some(any(AnyValueVariant::StringValue("b".into()))),
                        vec![],
                        2,
                    ),
                ],
            )],
        )]));
        assert_eq!(out.records.len(), 2);
        assert_eq!(out.records[0].stream_id, out.records[1].stream_id);
        assert_eq!(out.records[0].stream_attrs, out.records[1].stream_attrs);
        // ADR-3492 decision 3a: one blob per scope, referenced by each record.
        assert!(Arc::ptr_eq(
            &out.records[0].stream_attrs,
            &out.records[1].stream_attrs
        ));
    }

    /// ADR-3492 decision 2 (#3557): the columnar batch the OTLP flush builds
    /// from normalized records in place, through this crate's `LogRowRef`
    /// impl, writes the row writer's object byte for byte, here for a request
    /// whose two `ScopeLogs` share a stream through two separate blobs.
    #[test]
    fn normalized_records_write_the_row_writers_object_through_try_from_rows() {
        use ravel_logseg::{ColumnarLogBatch, ObjectIdentity, RlogConfig, RlogWriter};

        let traced = |mut r: LogRecord, n: u8| {
            r.trace_id = vec![n; 16];
            r.span_id = vec![n; 8];
            r
        };
        let rec = |attrs: Vec<KeyValue>, ts: u64| {
            record(
                Some(any(AnyValueVariant::StringValue(format!("line {ts}")))),
                attrs,
                ts,
            )
        };
        let code = |n: i64| kv("code", AnyValueVariant::IntValue(n));
        let out = normalize(request(vec![
            resource_logs(
                vec![string_kv("service.name", "api")],
                vec![
                    scope_logs(
                        "lib",
                        "1.0",
                        vec![
                            traced(rec(vec![string_kv("route", "/a"), code(200)], 1), 1),
                            rec(vec![code(404), string_kv("route", "/b")], 2),
                        ],
                    ),
                    scope_logs(
                        "lib",
                        "1.0",
                        vec![
                            rec(vec![string_kv("code", "x"), code(500), code(501)], 3),
                            traced(rec(vec![], 4), 2),
                        ],
                    ),
                ],
            ),
            resource_logs(
                vec![string_kv("service.name", "db")],
                vec![scope_logs(
                    "lib",
                    "1.0",
                    vec![rec(vec![string_kv("zone", "eu")], 5)],
                )],
            ),
        ]));
        let records = out.records;
        assert_eq!(records.len(), 5);
        assert_eq!(records[0].stream_id, records[2].stream_id);
        assert!(!Arc::ptr_eq(
            &records[0].stream_attrs,
            &records[2].stream_attrs
        ));
        assert_ne!(records[0].stream_id, records[4].stream_id);

        let identity = ObjectIdentity {
            tenant_hash: [3; 16],
            shard: 1,
            writer_id: [7; 16],
            writer_epoch: 2,
            writer_seq: 11,
        };
        let owned: Vec<ravel_logseg::LogRecord> = records
            .iter()
            .map(|r| ravel_logseg::LogRecord {
                stream_id: r.stream_id,
                stream_attrs: r.stream_attrs.to_vec(),
                ts_ns: r.ts_ns,
                observed_ts_ns: r.observed_ts_ns,
                severity_num: r.severity_num,
                severity_text: r.severity_text.clone(),
                body: r.body.clone(),
                trace_id: r.trace_id,
                span_id: r.span_id,
                flags: r.flags,
                attrs: r.attrs.clone(),
            })
            .collect();
        let mut row_writer = RlogWriter::new(RlogConfig::default(), identity);
        for r in owned.clone() {
            row_writer.push(r).expect("row push");
        }
        let row = row_writer.finish().expect("row finish");

        let batch = ColumnarLogBatch::try_from_rows(&records).expect("batch");
        assert_eq!(
            batch,
            ColumnarLogBatch::try_from_records(&owned).expect("records batch")
        );
        assert_eq!(batch.residual_attrs[2].len(), 1, "the second code=501");
        let mut columnar_writer = RlogWriter::new(RlogConfig::default(), identity);
        columnar_writer.push_columnar(batch).expect("columnar push");
        let columnar = columnar_writer.finish().expect("columnar finish");
        assert!(
            row == columnar,
            "the columnar object differs from the row writer's ({} and {} bytes)",
            columnar.len(),
            row.len()
        );
    }

    #[test]
    fn different_scope_names_produce_different_stream_ids() {
        let rec = || {
            record(
                Some(any(AnyValueVariant::StringValue("x".into()))),
                vec![],
                1,
            )
        };
        let out = normalize(request(vec![resource_logs(
            vec![string_kv("service.name", "api")],
            vec![
                scope_logs("lib-a", "1.0", vec![rec()]),
                scope_logs("lib-b", "1.0", vec![rec()]),
            ],
        )]));
        assert_eq!(out.records.len(), 2);
        assert_ne!(out.records[0].stream_id, out.records[1].stream_id);
    }

    #[test]
    fn stream_attrs_is_the_stream_id_preimage_for_every_record() {
        // Proves stream_attrs comes from the same inputs log_stream_id used,
        // not from a coincidentally-similar computation: the domain-prefixed
        // hash of the carried preimage must reproduce the carried id.
        let out = normalize(request(vec![
            resource_logs(
                vec![
                    string_kv("service.name", "api"),
                    kv("replicas", AnyValueVariant::IntValue(3)),
                ],
                vec![scope_logs(
                    "lib",
                    "1.0",
                    vec![record(
                        Some(any(AnyValueVariant::StringValue("a".into()))),
                        vec![],
                        1,
                    )],
                )],
            ),
            resource_logs(
                vec![],
                vec![scope_logs(
                    "",
                    "",
                    vec![record(
                        Some(any(AnyValueVariant::StringValue("b".into()))),
                        vec![],
                        2,
                    )],
                )],
            ),
        ]));
        assert_eq!(out.records.len(), 2);
        for r in &out.records {
            let mut hasher = blake3::Hasher::new();
            hasher.update(b"ravel-logstream-v1");
            hasher.update(&r.stream_attrs);
            assert_eq!(&hasher.finalize().as_bytes()[..16], &r.stream_id.0[..]);
        }
    }

    #[test]
    fn absent_body_normalizes_to_empty_string() {
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs("lib", "1", vec![record(None, vec![], 1)])],
        )]));
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.records[0].body, "");
    }

    #[test]
    fn double_body_normalizes_via_format_float() {
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![
                    record(Some(any(AnyValueVariant::DoubleValue(1.5))), vec![], 1),
                    record(
                        Some(any(AnyValueVariant::DoubleValue(f64::INFINITY))),
                        vec![],
                        2,
                    ),
                ],
            )],
        )]));
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.records[0].body, format_float(1.5));
        assert_eq!(out.records[1].body, "+Inf");
    }

    #[test]
    fn bytes_body_normalizes_to_hex() {
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::BytesValue(vec![0xde, 0xad]))),
                    vec![],
                    1,
                )],
            )],
        )]));
        assert_eq!(out.records[0].body, "dead");
    }

    #[test]
    fn array_body_is_stored_as_canonical_json() {
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![
                    record(
                        Some(any(AnyValueVariant::ArrayValue(ArrayValue {
                            values: vec![
                                any(AnyValueVariant::IntValue(1)),
                                any(AnyValueVariant::StringValue("two".into())),
                                any(AnyValueVariant::BoolValue(true)),
                            ],
                        }))),
                        vec![],
                        1,
                    ),
                    record(
                        Some(any(AnyValueVariant::StringValue("ok".into()))),
                        vec![],
                        2,
                    ),
                ],
            )],
        )]));
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.records.len(), 2);
        assert_eq!(out.records[0].body, r#"[1,"two",true]"#);
        assert_eq!(out.records[1].body, "ok");
        assert_eq!(out.body_conversions, 1);
    }

    #[test]
    fn kvlist_body_is_stored_in_canonical_key_order() {
        // Two records carrying the same entries in opposite input order must
        // store byte-identical bodies: the object is ordered the way
        // ravel_types::logstream orders an attribute set, not the way the
        // sender happened to serialize it.
        let entries = vec![
            string_kv("zeta", "z"),
            kv("alpha", AnyValueVariant::IntValue(7)),
        ];
        let reversed: Vec<KeyValue> = entries.iter().rev().cloned().collect();
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![
                    record(
                        Some(any(AnyValueVariant::KvlistValue(KeyValueList {
                            values: entries,
                        }))),
                        vec![],
                        1,
                    ),
                    record(
                        Some(any(AnyValueVariant::KvlistValue(KeyValueList {
                            values: reversed,
                        }))),
                        vec![],
                        2,
                    ),
                ],
            )],
        )]));
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.records.len(), 2);
        assert_eq!(out.records[0].body, r#"{"alpha":7,"zeta":"z"}"#);
        assert_eq!(out.records[1].body, out.records[0].body);
        assert_eq!(out.body_conversions, 2);
    }

    #[test]
    fn duplicate_kvlist_body_keys_are_kept_and_ordered_by_value() {
        // OTLP permits a repeated key. Both entries survive, tie-broken by
        // the canonical encoding of the value, so the rendering is stable.
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::KvlistValue(KeyValueList {
                        values: vec![
                            kv("k", AnyValueVariant::IntValue(2)),
                            kv("k", AnyValueVariant::IntValue(1)),
                        ],
                    }))),
                    vec![],
                    1,
                )],
            )],
        )]));
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.records[0].body, r#"{"k":1,"k":2}"#);
        assert_eq!(out.body_conversions, 1);
    }

    /// A kvlist tree whose every level is a pair of entries under one
    /// repeated key: the duplicate-key tiebreak in [`build_canonical`]
    /// applies at every node, which is the only shape in which the tiebreak
    /// runs at all (a map with distinct keys never compares two values).
    /// Leaves are 8-byte strings. `depth` levels give `2 ^ depth` leaves and
    /// a canonical text of `21 * 2 ^ depth - 11` bytes: 10 per leaf
    /// (`"abcdefgh"`) plus 11 of framing per internal node
    /// (`{"k":`, `,"k":`, `}`).
    fn duplicate_key_kvlist_tree(depth: usize) -> AnyValue {
        if depth == 0 {
            return any(AnyValueVariant::StringValue("abcdefgh".to_string()));
        }
        let child = duplicate_key_kvlist_tree(depth - 1);
        any(AnyValueVariant::KvlistValue(KeyValueList {
            values: vec![kv_with_value("k", child.clone()), kv_with_value("k", child)],
        }))
    }

    fn kv_with_value(key: &str, value: AnyValue) -> KeyValue {
        KeyValue {
            key: key.to_string(),
            value: Some(value),
            ..Default::default()
        }
    }

    /// The canonical text of a body the sender sized is bounded while it is
    /// produced, not after: a nested duplicate-key body whose text would run
    /// to megabytes is refused at `max_body_len`, and the `String` under
    /// construction never grows past `max_body_len` at all.
    ///
    /// Depth 16 gives 65 536 leaves and a full text of
    /// `21 * 2 ^ 16 - 11 = 1_376_245` bytes, so the 65 536-byte budget is
    /// reached inside the leftmost 4.8% of it. Depth 12 (`21 * 2 ^ 12 - 11 =
    /// 86_005`) is the shallowest tree of this shape whose text exceeds the
    /// default budget, so every depth from 12 up aborts; 16 is used for
    /// margin while staying cheap to build.
    ///
    /// The two assertions are the mechanical form of "the work was bounded
    /// before it was done". Without the budget the text is built in full and
    /// the record is still rejected, by the length check on the finished
    /// string, so the rejection alone proves nothing: the reported length
    /// and `JsonBudget::produced` are what distinguish the two.
    #[test]
    fn nested_duplicate_key_body_stops_at_the_budget() {
        let limits = LogIngestLimits::default();
        let body = duplicate_key_kvlist_tree(16);

        let out = normalize_logs(
            request(vec![resource_logs(
                vec![],
                vec![scope_logs(
                    "lib",
                    "1",
                    vec![record(Some(body.clone()), vec![], 1)],
                )],
            )]),
            &limits,
            &TenantRules::none(),
            5_000,
        );
        assert!(out.records.is_empty());
        // Every piece this body emits is one byte wide (`{`, `"`, `k`, `:`,
        // `,`, `}`, and each leaf character), so the text reached exactly
        // `max_body_len` and the length the next byte would have taken it to
        // is one past that. Not a generous upper bound: this is the whole
        // slack the budget allows on this input.
        assert_eq!(
            out.rejected,
            vec![LogRejection::BodyTooLong {
                len: limits.max_body_len + 1,
                max: limits.max_body_len,
            }]
        );
        assert_eq!(out.body_conversions, 0);

        // Same body, straight at the builder, so the bound is asserted on the
        // text that was actually built rather than inferred from the
        // rejection.
        let value = convert_value(BODY_KEY, Some(body), 1).expect("body converts");
        let mut budget = JsonBudget {
            produced: 0,
            max: limits.max_body_len,
        };
        let rejection = build_canonical(&value, &mut budget).expect_err("over budget");
        assert_eq!(
            rejection,
            LogRejection::BodyTooLong {
                len: limits.max_body_len + 1,
                max: limits.max_body_len,
            }
        );
        assert_eq!(budget.produced, limits.max_body_len);
    }

    /// The renderer this file carried before the budget and the bottom-up
    /// encoding: the duplicate-key tiebreak asks `ravel_types` for a whole
    /// subtree's encoding from inside the comparator, and clones the subtree
    /// to ask. Kept as the differential oracle for
    /// `canonical_json_matches_the_reference_renderer`, so the rewrite is
    /// pinned to produce the same stored bytes rather than to look
    /// equivalent.
    fn reference_canonical_json(value: &AttrValue) -> String {
        fn reference_value_bytes(value: &AttrValue) -> Vec<u8> {
            ravel_types::logstream::canonical_attr_bytes(std::slice::from_ref(&(
                String::new(),
                value.clone(),
            )))
        }
        fn write_json_string(out: &mut String, s: &str) {
            out.push('"');
            for ch in s.chars() {
                match ch {
                    '"' => out.push_str("\\\""),
                    '\\' => out.push_str("\\\\"),
                    '\n' => out.push_str("\\n"),
                    '\r' => out.push_str("\\r"),
                    '\t' => out.push_str("\\t"),
                    '\u{08}' => out.push_str("\\b"),
                    '\u{0c}' => out.push_str("\\f"),
                    c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
                    c => out.push(c),
                }
            }
            out.push('"');
        }
        fn write(out: &mut String, value: &AttrValue) {
            match value {
                AttrValue::Str(s) => write_json_string(out, s),
                AttrValue::I64(i) => out.push_str(&i.to_string()),
                AttrValue::F64(f) => {
                    if f.is_finite() {
                        out.push_str(&format_float(*f));
                    } else {
                        write_json_string(out, &format_float(*f));
                    }
                }
                AttrValue::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
                AttrValue::Bytes(b) => write_json_string(out, &hex::encode(b)),
                AttrValue::List(items) => {
                    out.push('[');
                    for (i, item) in items.iter().enumerate() {
                        if i > 0 {
                            out.push(',');
                        }
                        write(out, item);
                    }
                    out.push(']');
                }
                AttrValue::Map(entries) => {
                    let mut ordered: Vec<&(String, AttrValue)> = entries.iter().collect();
                    ordered.sort_by(|a, b| {
                        a.0.as_bytes().cmp(b.0.as_bytes()).then_with(|| {
                            reference_value_bytes(&a.1).cmp(&reference_value_bytes(&b.1))
                        })
                    });
                    out.push('{');
                    for (i, (key, value)) in ordered.into_iter().enumerate() {
                        if i > 0 {
                            out.push(',');
                        }
                        write_json_string(out, key);
                        out.push(':');
                        write(out, value);
                    }
                    out.push('}');
                }
            }
        }
        let mut out = String::new();
        write(&mut out, value);
        out
    }

    /// Arbitrary nested attribute values, with keys drawn from a two-symbol
    /// alphabet so duplicate sibling keys (the only input that exercises the
    /// tiebreak) are common rather than vanishingly rare.
    fn arbitrary_attr_value() -> impl proptest::strategy::Strategy<Value = AttrValue> {
        use proptest::prelude::*;
        let leaf = prop_oneof![
            proptest::collection::vec(any::<char>(), 0..4)
                .prop_map(|cs| AttrValue::Str(cs.into_iter().collect())),
            any::<i64>().prop_map(AttrValue::I64),
            any::<f64>().prop_map(AttrValue::F64),
            any::<bool>().prop_map(AttrValue::Bool),
            proptest::collection::vec(any::<u8>(), 0..4).prop_map(AttrValue::Bytes),
        ];
        leaf.prop_recursive(4, 48, 3, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..4).prop_map(AttrValue::List),
                proptest::collection::vec(("[ab]", inner), 0..4).prop_map(AttrValue::Map),
            ]
        })
    }

    proptest::proptest! {
        /// The rewrite is byte-identical to the renderer it replaces, for
        /// every value whose text fits the budget. A stored body is a
        /// contract query predicates are written against, so "same order,
        /// same escapes, same duplicate keys kept" is asserted as byte
        /// equality against the old code, not re-derived from the rules.
        #[test]
        fn canonical_json_matches_the_reference_renderer(value in arbitrary_attr_value()) {
            let rendered = canonical_json(&value, 1 << 20).expect("fits the budget");
            proptest::prop_assert_eq!(rendered, reference_canonical_json(&value));
        }

        /// The bottom-up encoding assembled in [`build_canonical`] is the
        /// same frozen `ravel-logstream-v1` encoding
        /// [`ravel_types::logstream`] defines. That crate exposes it only for
        /// a whole attribute set, whose every encoding carries the same
        /// two-byte prefix (entry count 1, key length 0) for a one-entry set
        /// under an empty key, so the comparison strips those two bytes. This
        /// is what keeps the framing mirrored here from drifting from its
        /// definition.
        #[test]
        fn bottom_up_encoding_matches_ravel_types(value in arbitrary_attr_value()) {
            let mut budget = JsonBudget { produced: 0, max: 1 << 20 };
            let node = build_canonical(&value, &mut budget).expect("fits the budget");
            let whole_set = ravel_types::logstream::canonical_attr_bytes(
                std::slice::from_ref(&(String::new(), value)),
            );
            proptest::prop_assert_eq!(&whole_set[..2], &[1u8, 0u8][..]);
            proptest::prop_assert_eq!(node.encoded, whole_set[2..].to_vec());
        }

        /// No value measures less than its containers, its map entries and
        /// its scalar payload bytes together, so a value built from empty
        /// containers cannot pass the size limit at any size.
        #[test]
        fn attr_value_len_is_at_least_containers_entries_and_scalars(
            value in arbitrary_attr_value()
        ) {
            let parts = SizeParts::of(&value);
            let len = attr_value_len(&value);
            proptest::prop_assert!(
                len >= parts.containers + parts.entries + parts.scalar_bytes,
                "{len} for {parts:?}"
            );
            proptest::prop_assert_eq!(
                len,
                parts.containers + parts.entries + parts.scalar_bytes + parts.key_bytes
            );
        }
    }

    /// The pieces of a value counted independently of [`attr_value_len`].
    #[derive(Debug, Default)]
    struct SizeParts {
        containers: usize,
        entries: usize,
        scalar_bytes: usize,
        key_bytes: usize,
    }

    impl SizeParts {
        fn of(value: &AttrValue) -> Self {
            let mut parts = Self::default();
            parts.add(value);
            parts
        }

        fn add(&mut self, value: &AttrValue) {
            match value {
                AttrValue::Str(s) => self.scalar_bytes += s.len(),
                AttrValue::Bytes(b) => self.scalar_bytes += b.len(),
                AttrValue::I64(_) | AttrValue::F64(_) => self.scalar_bytes += 8,
                AttrValue::Bool(_) => self.scalar_bytes += 1,
                AttrValue::List(items) => {
                    self.containers += 1;
                    items.iter().for_each(|v| self.add(v));
                }
                AttrValue::Map(entries) => {
                    self.containers += 1;
                    self.entries += entries.len();
                    for (k, v) in entries {
                        self.key_bytes += k.len();
                        self.add(v);
                    }
                }
            }
        }
    }

    #[test]
    fn structured_body_renders_nested_scalars_and_escapes() {
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::KvlistValue(KeyValueList {
                        values: vec![
                            kv("bytes", AnyValueVariant::BytesValue(vec![0xde, 0xad])),
                            kv("nan", AnyValueVariant::DoubleValue(f64::NAN)),
                            kv("real", AnyValueVariant::DoubleValue(1.5)),
                            string_kv("quote\"and\\slash", "line\nbreak\u{1}"),
                            kv(
                                "nested",
                                AnyValueVariant::ArrayValue(ArrayValue {
                                    values: vec![any(AnyValueVariant::KvlistValue(KeyValueList {
                                        values: vec![],
                                    }))],
                                }),
                            ),
                        ],
                    }))),
                    vec![],
                    1,
                )],
            )],
        )]));
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(
            out.records[0].body,
            format!(
                r#"{{"bytes":"dead","nan":"{}","nested":[{{}}],"quote\"and\\slash":"line\nbreak\u0001","real":{}}}"#,
                format_float(f64::NAN),
                format_float(1.5),
            )
        );
        assert_eq!(out.body_conversions, 1);
    }

    #[test]
    fn structured_body_past_the_nesting_bound_is_still_rejected() {
        let mut value = any(AnyValueVariant::IntValue(1));
        for _ in 0..MAX_ATTRIBUTE_NESTING_DEPTH {
            value = any(AnyValueVariant::ArrayValue(ArrayValue {
                values: vec![value],
            }));
        }
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs("lib", "1", vec![record(Some(value), vec![], 1)])],
        )]));
        assert!(out.records.is_empty());
        assert_eq!(out.rejected, vec![LogRejection::UnsupportedBodyKind]);
        assert_eq!(out.rejected[0].rejected_count(), 1);
        assert_eq!(out.body_conversions, 0);
    }

    #[test]
    fn string_table_reference_body_is_still_rejected() {
        // No string table travels with an ExportLogsServiceRequest, so the
        // referenced text is not reachable here.
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::StringValueStrindex(3))),
                    vec![],
                    1,
                )],
            )],
        )]));
        assert!(out.records.is_empty());
        assert_eq!(out.rejected, vec![LogRejection::UnsupportedBodyKind]);
        assert_eq!(out.body_conversions, 0);
    }

    #[test]
    fn oversized_converted_body_is_rejected_as_too_long() {
        let limits = LogIngestLimits::default();
        let out = normalize_logs(
            request(vec![resource_logs(
                vec![],
                vec![scope_logs(
                    "lib",
                    "1",
                    vec![record(
                        Some(any(AnyValueVariant::ArrayValue(ArrayValue {
                            values: vec![any(AnyValueVariant::StringValue(
                                "x".repeat(limits.max_body_len),
                            ))],
                        }))),
                        vec![],
                        1,
                    )],
                )],
            )]),
            &limits,
            &TenantRules::none(),
            5_000,
        );
        assert!(out.records.is_empty());
        assert!(
            matches!(out.rejected.as_slice(), [LogRejection::BodyTooLong { .. }]),
            "{:?}",
            out.rejected
        );
        // The record was rejected, so no conversion is counted for it.
        assert_eq!(out.body_conversions, 0);
    }

    #[test]
    fn oversized_attribute_value_drops_the_attribute_not_the_record() {
        let limits = LogIngestLimits::default();
        let big = "x".repeat(limits.max_attribute_value_len + 1);
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::StringValue("body".into()))),
                    vec![string_kv("small", "v"), string_kv("big", &big)],
                    1,
                )],
            )],
        )]));
        assert_eq!(out.records.len(), 1);
        assert_eq!(
            out.records[0].attrs,
            vec![("small".to_string(), AttrValue::Str("v".into()))]
        );
        assert_eq!(
            out.rejected,
            vec![LogRejection::AttributeValueTooLong {
                len: limits.max_attribute_value_len + 1,
                max: limits.max_attribute_value_len,
            }]
        );
    }

    /// Normalize one record carrying a small string attribute and `value`
    /// under the key "big".
    fn normalize_with_big_attribute(value: AnyValueVariant) -> LogNormalizeOutput {
        normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::StringValue("body".into()))),
                    vec![string_kv("small", "v"), kv("big", value)],
                    1,
                )],
            )],
        )]))
    }

    /// A list of `n` empty lists measures 1 + n.
    fn list_of_empty_lists(n: usize) -> AnyValueVariant {
        AnyValueVariant::ArrayValue(ArrayValue {
            values: vec![any(AnyValueVariant::ArrayValue(ArrayValue { values: vec![] })); n],
        })
    }

    /// A map of `n` entries, each with an empty key and an empty map value,
    /// measures 1 + 2n: the map, then per entry 1 for the entry and 1 for the
    /// empty map.
    fn map_of_empty_maps(n: usize) -> AnyValueVariant {
        AnyValueVariant::KvlistValue(KeyValueList {
            values: vec![
                kv(
                    "",
                    AnyValueVariant::KvlistValue(KeyValueList { values: vec![] })
                );
                n
            ],
        })
    }

    fn assert_big_attribute_dropped(out: &LogNormalizeOutput, len: usize, max: usize) {
        assert_eq!(out.records.len(), 1);
        assert_eq!(
            out.records[0].attrs,
            vec![("small".to_string(), AttrValue::Str("v".into()))]
        );
        assert_eq!(
            out.rejected,
            vec![LogRejection::AttributeValueTooLong { len, max }]
        );
    }

    fn assert_big_attribute_kept(out: &LogNormalizeOutput) {
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.records.len(), 1);
        let keys: Vec<&str> = out.records[0]
            .attrs
            .iter()
            .map(|(k, _)| k.as_str())
            .collect();
        assert!(keys.contains(&"big"), "{keys:?}");
    }

    #[test]
    fn list_of_empty_lists_past_the_value_limit_drops_the_attribute() {
        let max = LogIngestLimits::default().max_attribute_value_len;
        let out = normalize_with_big_attribute(list_of_empty_lists(max));
        assert_big_attribute_dropped(&out, max + 1, max);
    }

    #[test]
    fn list_of_empty_lists_at_the_value_limit_is_kept() {
        let max = LogIngestLimits::default().max_attribute_value_len;
        assert_eq!(
            attr_value_len(&AttrValue::List(vec![AttrValue::List(vec![]); max - 1])),
            max
        );
        let out = normalize_with_big_attribute(list_of_empty_lists(max - 1));
        assert_big_attribute_kept(&out);
    }

    /// With the default limit of 8192 a map of empty maps cannot land on the
    /// limit exactly (1 + 2n is odd): 4096 entries measure 8193, one past it.
    #[test]
    fn map_of_empty_maps_past_the_value_limit_drops_the_attribute() {
        let max = LogIngestLimits::default().max_attribute_value_len;
        assert_eq!(max, 8192);
        let out = normalize_with_big_attribute(map_of_empty_maps(4096));
        assert_big_attribute_dropped(&out, max + 1, max);
    }

    /// 4095 entries measure 8191, the largest such map within the limit.
    #[test]
    fn map_of_empty_maps_under_the_value_limit_is_kept() {
        let max = LogIngestLimits::default().max_attribute_value_len;
        let value = AttrValue::Map(vec![(String::new(), AttrValue::Map(vec![])); 4095]);
        assert_eq!(attr_value_len(&value), max - 1);
        let out = normalize_with_big_attribute(map_of_empty_maps(4095));
        assert_big_attribute_kept(&out);
    }

    #[test]
    fn attr_value_len_counts_every_container_and_map_entry() {
        let cases = [
            (AttrValue::List(vec![]), 1),
            (AttrValue::Map(vec![]), 1),
            (AttrValue::List(vec![AttrValue::List(vec![]); 3]), 4),
            (
                AttrValue::Map(vec![("ab".to_string(), AttrValue::Bool(true))]),
                5,
            ),
            (
                AttrValue::List(vec![AttrValue::List(vec![AttrValue::Str("xyz".into())])]),
                5,
            ),
            (AttrValue::Str("abcdefg".into()), 7),
        ];
        for (value, want) in cases {
            assert_eq!(attr_value_len(&value), want, "{value:?}");
        }
    }

    /// One list past the entry cap, built from bools so it stays cheap.
    fn list_past_entry_cap() -> AttrValue {
        let n = usize::try_from(MAX_ATTR_ENTRIES).expect("entry cap fits usize") + 1;
        AttrValue::List(vec![AttrValue::Bool(true); n])
    }

    fn wrap_in_lists(mut value: AttrValue, levels: usize) -> AttrValue {
        for _ in 0..levels {
            value = AttrValue::List(vec![value]);
        }
        value
    }

    #[test]
    fn entry_cap_check_stops_at_the_nesting_bound() {
        let value = wrap_in_lists(AttrValue::Bool(true), MAX_ATTRIBUTE_NESTING_DEPTH + 50);
        assert!(!has_container_past_entry_cap(&value));
    }

    #[test]
    fn entry_cap_check_finds_an_over_cap_container_at_depth_1() {
        assert!(has_container_past_entry_cap(&list_past_entry_cap()));
    }

    #[test]
    fn entry_cap_check_finds_an_over_cap_container_at_depth_3() {
        let value = wrap_in_lists(list_past_entry_cap(), 2);
        assert!(has_container_past_entry_cap(&value));
    }

    /// The deepest level `convert_value` admits is still searched; one level
    /// past it is not.
    #[test]
    fn entry_cap_check_ignores_an_over_cap_container_past_the_bound() {
        let at_bound = wrap_in_lists(list_past_entry_cap(), MAX_ATTRIBUTE_NESTING_DEPTH - 1);
        assert!(has_container_past_entry_cap(&at_bound));
        let past_bound = wrap_in_lists(at_bound, 1);
        assert!(!has_container_past_entry_cap(&past_bound));
        let far_past = wrap_in_lists(past_bound, 49);
        assert!(!has_container_past_entry_cap(&far_past));
    }

    #[test]
    fn attribute_without_a_value_is_reported_and_the_record_kept() {
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::StringValue("body".into()))),
                    vec![KeyValue {
                        key: "novalue".to_string(),
                        value: None,
                        ..Default::default()
                    }],
                    1,
                )],
            )],
        )]));
        assert_eq!(out.records.len(), 1);
        assert!(out.records[0].attrs.is_empty());
        assert_eq!(
            out.rejected,
            vec![LogRejection::MissingAttributeValue {
                key: "novalue".to_string()
            }]
        );
    }

    #[test]
    fn nested_list_and_map_attributes_map_through_the_same_variants() {
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::StringValue("body".into()))),
                    vec![
                        kv(
                            "list",
                            AnyValueVariant::ArrayValue(ArrayValue {
                                values: vec![
                                    any(AnyValueVariant::StringValue("a".into())),
                                    any(AnyValueVariant::BoolValue(true)),
                                ],
                            }),
                        ),
                        kv(
                            "map",
                            AnyValueVariant::KvlistValue(KeyValueList {
                                values: vec![kv("inner", AnyValueVariant::DoubleValue(2.5))],
                            }),
                        ),
                    ],
                    1,
                )],
            )],
        )]));
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(
            out.records[0].attrs,
            vec![
                (
                    "list".to_string(),
                    AttrValue::List(vec![AttrValue::Str("a".into()), AttrValue::Bool(true)])
                ),
                (
                    "map".to_string(),
                    AttrValue::Map(vec![("inner".to_string(), AttrValue::F64(2.5))])
                ),
            ]
        );
    }

    /// Wrap `leaf` in `layers` nested single-element `ArrayValue`s. The leaf
    /// then sits at `convert_value` nesting level `layers + 1` (the
    /// outermost array is level 1).
    fn nested_array(layers: usize, leaf: AnyValueVariant) -> AnyValue {
        let mut value = any(leaf);
        for _ in 0..layers {
            value = any(AnyValueVariant::ArrayValue(ArrayValue {
                values: vec![value],
            }));
        }
        value
    }

    fn attr_kv(key: &str, value: AnyValue) -> KeyValue {
        KeyValue {
            key: key.to_string(),
            value: Some(value),
            ..Default::default()
        }
    }

    /// Wrap `leaf` in `layers` nested single-entry `KvlistValue`s, each entry
    /// keyed `m`.
    fn nested_kvlist(layers: usize, leaf: AnyValueVariant) -> AnyValue {
        let mut value = any(leaf);
        for _ in 0..layers {
            value = any(AnyValueVariant::KvlistValue(KeyValueList {
                values: vec![attr_kv("m", value)],
            }));
        }
        value
    }

    /// The deepest array nest the storage rule admits around a scalar: an
    /// array adds one level, so `MAX_STORED_ATTRIBUTE_LEVELS` of them fit.
    const FITTING_ARRAYS: usize = MAX_STORED_ATTRIBUTE_LEVELS;
    /// The deepest kvlist nest the storage rule admits around a scalar: a
    /// kvlist adds two levels.
    const FITTING_KVLISTS: usize = MAX_STORED_ATTRIBUTE_LEVELS / 2;

    #[test]
    fn storage_limits_in_nesting_terms() {
        assert_eq!(MAX_STORED_ATTRIBUTE_LEVELS, 31);
        assert_eq!(FITTING_ARRAYS, 31);
        assert_eq!(FITTING_KVLISTS, 15);
    }

    #[test]
    fn attribute_nested_exactly_at_the_depth_limit_converts() {
        // FITTING_KVLISTS kvlist layers around a scalar: the deepest kvlist
        // nest the segment format holds.
        let kvlists = nested_kvlist(FITTING_KVLISTS, AnyValueVariant::IntValue(7));
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::StringValue("body".into()))),
                    vec![attr_kv("maps", kvlists)],
                    1,
                )],
            )],
        )]));
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        let mut cur = &out.records[0].attrs[0].1;
        for _ in 0..FITTING_KVLISTS {
            match cur {
                AttrValue::Map(entries) => {
                    assert_eq!(entries.len(), 1);
                    cur = &entries[0].1;
                }
                other => panic!("expected Map layer, got {other:?}"),
            }
        }
        assert_eq!(cur, &AttrValue::I64(7));

        // FITTING_ARRAYS array layers: the deepest array nest it holds.
        let deep = nested_array(FITTING_ARRAYS, AnyValueVariant::IntValue(7));
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::StringValue("body".into()))),
                    vec![attr_kv("deep", deep)],
                    1,
                )],
            )],
        )]));
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.records.len(), 1);
        let (key, value) = &out.records[0].attrs[0];
        assert_eq!(key, "deep");
        // FITTING_ARRAYS single-element List layers around the I64(7) leaf.
        let mut cur = value;
        for _ in 0..FITTING_ARRAYS {
            match cur {
                AttrValue::List(items) => {
                    assert_eq!(items.len(), 1);
                    cur = &items[0];
                }
                other => panic!("expected List layer, got {other:?}"),
            }
        }
        assert_eq!(cur, &AttrValue::I64(7));
    }

    #[test]
    fn attribute_nested_one_past_the_limit_is_rejected_with_typed_error() {
        // One kvlist or one array layer past the deepest nest the segment
        // format holds. The over-nested attribute is dropped and reported; the
        // record and its sibling attribute survive (per-record
        // partial-failure contract).
        for deep in [
            nested_kvlist(FITTING_KVLISTS + 1, AnyValueVariant::IntValue(7)),
            nested_array(FITTING_ARRAYS + 1, AnyValueVariant::IntValue(7)),
        ] {
            let out = normalize(request(vec![resource_logs(
                vec![],
                vec![scope_logs(
                    "lib",
                    "1",
                    vec![record(
                        Some(any(AnyValueVariant::StringValue("body".into()))),
                        vec![attr_kv("deep", deep), string_kv("ok", "1")],
                        1,
                    )],
                )],
            )]));
            assert_eq!(out.records.len(), 1);
            assert_eq!(
                out.records[0].attrs,
                vec![("ok".to_string(), AttrValue::Str("1".into()))]
            );
            assert_eq!(
                out.rejected,
                vec![LogRejection::AttributeTooDeeplyNested {
                    key: "deep".to_string(),
                    max: MAX_STORED_ATTRIBUTE_LEVELS,
                }]
            );
            assert_eq!(
                out.rejected[0].to_string(),
                "attribute deep nests more than 31 levels deep (counting one level for an array's elements, one for a kvlist's entries even when empty, and one more for their values)"
            );
        }
    }

    /// The empty-kvlist case the rejection message names: 30 arrays around an
    /// empty kvlist are admitted, 31 are dropped as too deeply nested.
    #[test]
    fn an_empty_kvlist_counts_one_level_for_its_entries() {
        let empty_kvlist = AnyValueVariant::KvlistValue(KeyValueList { values: vec![] });
        for (arrays, admitted) in [(30usize, true), (31, false)] {
            let out = normalize(request(vec![resource_logs(
                vec![],
                vec![scope_logs(
                    "lib",
                    "1",
                    vec![record(
                        Some(any(AnyValueVariant::StringValue("body".into()))),
                        vec![attr_kv("deep", nested_array(arrays, empty_kvlist.clone()))],
                        1,
                    )],
                )],
            )]));
            assert_eq!(out.records.len(), 1);
            assert_eq!(
                out.records[0].attrs.len(),
                usize::from(admitted),
                "{arrays}"
            );
            assert_eq!(
                out.rejected.is_empty(),
                admitted,
                "{arrays}: {:?}",
                out.rejected
            );
        }
    }

    /// An array of `n` empty arrays: 1 + n bytes under the value-length limit.
    /// Built with one `vec!`, so linear in `n`.
    fn wide_array(n: usize) -> AnyValue {
        let empty = any(AnyValueVariant::ArrayValue(ArrayValue { values: vec![] }));
        any(AnyValueVariant::ArrayValue(ArrayValue {
            values: vec![empty; n],
        }))
    }

    /// The entry cap as a count of `wide_array` elements.
    const ENTRY_CAP: usize = MAX_ATTR_ENTRIES as usize;

    /// Limits under which `wide_array(ENTRY_CAP)` exactly fits the
    /// value-length limit, so only the entry cap decides it.
    fn entry_cap_limits() -> LogIngestLimits {
        LogIngestLimits {
            max_attribute_value_len: ENTRY_CAP + 1,
            ..LogIngestLimits::default()
        }
    }

    fn too_many_entries(key: &str) -> LogRejection {
        LogRejection::AttributeTooManyEntries {
            key: key.to_string(),
            max: ENTRY_CAP,
        }
    }

    /// A resource attribute holding one entry past the segment decoders'
    /// entry cap rejects every record under its resource and leaves a sibling
    /// resource admitted; at the cap it is admitted and its `stream_attrs`
    /// blob decodes under the segment format's own decoder.
    #[test]
    fn resource_attribute_past_the_entry_cap_rejects_its_group() {
        let body = |s: &str| Some(any(AnyValueVariant::StringValue(s.into())));
        let wide = resource_logs(
            vec![attr_kv("wide", wide_array(ENTRY_CAP + 1))],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(body("a"), vec![], 1), record(body("b"), vec![], 2)],
            )],
        );
        let sibling = resource_logs(
            vec![string_kv("service.name", "ok")],
            vec![scope_logs("lib", "1", vec![record(body("c"), vec![], 3)])],
        );
        let out = normalize(request(vec![wide, sibling]));
        assert_eq!(out.records.len(), 1);
        assert_eq!(out.records[0].body, "c");
        assert_eq!(
            out.rejected,
            vec![LogRejection::Grouped {
                reason: Box::new(too_many_entries("wide")),
                count: 2,
            }]
        );
        assert_eq!(out.rejected[0].rejected_count(), 2);
        assert_eq!(
            out.rejected[0].to_string(),
            "attribute wide holds an array or kvlist of more than 1048576 entries \
             (rejecting 2 log records under it)"
        );

        let at = resource_logs(
            vec![attr_kv("wide", wide_array(ENTRY_CAP))],
            vec![scope_logs("lib", "1", vec![record(body("a"), vec![], 1)])],
        );
        let out = normalize_logs(
            request(vec![at]),
            &entry_cap_limits(),
            &TenantRules::none(),
            5_000,
        );
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.records.len(), 1);
        let decoded = ravel_logseg::record::decode_stream_attrs(&out.records[0].stream_attrs)
            .expect("a resource attribute at the entry cap decodes");
        match &decoded.resource[..] {
            [(key, AttrValue::List(items))] => {
                assert_eq!(key, "wide");
                assert_eq!(items.len(), ENTRY_CAP);
            }
            other => panic!("expected the one wide list, got {} entries", other.len()),
        }
    }

    /// A scope attribute one entry past the cap rejects every record under
    /// that scope and leaves a sibling scope admitted.
    #[test]
    fn scope_attribute_past_the_entry_cap_rejects_its_group() {
        let mut bad = scope_logs(
            "bad",
            "1",
            vec![record(
                Some(any(AnyValueVariant::StringValue("a".into()))),
                vec![],
                1,
            )],
        );
        if let Some(scope) = bad.scope.as_mut() {
            scope.attributes = vec![attr_kv("wide", wide_array(ENTRY_CAP + 1))];
        }
        let good = scope_logs(
            "good",
            "1",
            vec![record(
                Some(any(AnyValueVariant::StringValue("b".into()))),
                vec![],
                2,
            )],
        );
        let out = normalize(request(vec![resource_logs(vec![], vec![bad, good])]));
        assert_eq!(out.records.len(), 1);
        assert_eq!(out.records[0].body, "b");
        assert_eq!(
            out.rejected,
            vec![LogRejection::Grouped {
                reason: Box::new(too_many_entries("wide")),
                count: 1,
            }]
        );
    }

    /// A record attribute one entry past the cap is dropped on its own: the
    /// record and its sibling attribute are kept, and the drop costs no
    /// record. At the cap the attribute is kept.
    #[test]
    fn record_attribute_past_the_entry_cap_is_dropped_and_its_record_kept() {
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::StringValue("body".into()))),
                    vec![
                        attr_kv("wide", wide_array(ENTRY_CAP + 1)),
                        string_kv("ok", "1"),
                    ],
                    1,
                )],
            )],
        )]));
        assert_eq!(out.records.len(), 1);
        // Keys first, so a failure does not print a million-entry value.
        let keys: Vec<&str> = out.records[0]
            .attrs
            .iter()
            .map(|(k, _)| k.as_str())
            .collect();
        assert_eq!(keys, ["ok"]);
        assert_eq!(
            out.records[0].attrs,
            vec![("ok".to_string(), AttrValue::Str("1".into()))]
        );
        assert_eq!(out.rejected, vec![too_many_entries("wide")]);
        assert_eq!(out.rejected[0].rejected_count(), 0);

        let out = normalize_logs(
            request(vec![resource_logs(
                vec![],
                vec![scope_logs(
                    "lib",
                    "1",
                    vec![record(
                        Some(any(AnyValueVariant::StringValue("body".into()))),
                        vec![attr_kv("wide", wide_array(ENTRY_CAP))],
                        1,
                    )],
                )],
            )]),
            &entry_cap_limits(),
            &TenantRules::none(),
            5_000,
        );
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        match &out.records[0].attrs[..] {
            [(key, AttrValue::List(items))] => {
                assert_eq!(key, "wide");
                assert_eq!(items.len(), ENTRY_CAP);
            }
            other => panic!("expected the one wide list, got {} attributes", other.len()),
        }
    }

    /// A resource attribute one level past the storage rule rejects every
    /// record under that resource, since dropping it would change stream
    /// identity; one at the limit is admitted and its `stream_attrs` blob
    /// decodes under the segment format's own decoder.
    #[test]
    fn resource_attribute_past_the_storage_rule_rejects_its_group() {
        let records = || {
            vec![
                record(
                    Some(any(AnyValueVariant::StringValue("a".into()))),
                    vec![],
                    1,
                ),
                record(
                    Some(any(AnyValueVariant::StringValue("b".into()))),
                    vec![],
                    2,
                ),
            ]
        };
        let at = nested_kvlist(FITTING_KVLISTS, AnyValueVariant::IntValue(7));
        let out = normalize(request(vec![resource_logs(
            vec![attr_kv("deep", at)],
            vec![scope_logs("lib", "1", records())],
        )]));
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.records.len(), 2);
        let decoded = ravel_logseg::record::decode_stream_attrs(&out.records[0].stream_attrs)
            .expect("an admitted resource attribute decodes");
        assert_eq!(decoded.resource.len(), 1);

        let past = nested_kvlist(FITTING_KVLISTS + 1, AnyValueVariant::IntValue(7));
        let out = normalize(request(vec![resource_logs(
            vec![attr_kv("deep", past)],
            vec![scope_logs("lib", "1", records())],
        )]));
        assert!(out.records.is_empty());
        assert_eq!(
            out.rejected,
            vec![LogRejection::Grouped {
                reason: Box::new(LogRejection::AttributeTooDeeplyNested {
                    key: "deep".to_string(),
                    max: MAX_STORED_ATTRIBUTE_LEVELS,
                }),
                count: 2,
            }]
        );
        assert_eq!(out.rejected[0].rejected_count(), 2);
    }

    /// A scope attribute one array level past the storage rule rejects every
    /// record under that scope and leaves a sibling scope admitted.
    #[test]
    fn scope_attribute_past_the_storage_rule_rejects_its_group() {
        let mut bad = scope_logs(
            "bad",
            "1",
            vec![record(
                Some(any(AnyValueVariant::StringValue("a".into()))),
                vec![],
                1,
            )],
        );
        if let Some(scope) = bad.scope.as_mut() {
            scope.attributes = vec![attr_kv(
                "deep",
                nested_array(FITTING_ARRAYS + 1, AnyValueVariant::IntValue(7)),
            )];
        }
        let good = scope_logs(
            "good",
            "1",
            vec![record(
                Some(any(AnyValueVariant::StringValue("b".into()))),
                vec![],
                2,
            )],
        );
        let out = normalize(request(vec![resource_logs(vec![], vec![bad, good])]));
        assert_eq!(out.records.len(), 1);
        assert_eq!(out.records[0].body, "b");
        assert_eq!(
            out.rejected,
            vec![LogRejection::Grouped {
                reason: Box::new(LogRejection::AttributeTooDeeplyNested {
                    key: "deep".to_string(),
                    max: MAX_STORED_ATTRIBUTE_LEVELS,
                }),
                count: 1,
            }]
        );
    }

    /// The rejection is per record: a batch with one over-nested record and
    /// one clean record admits both. The module's rejection-granularity
    /// contract (see the file-level doc) says an attribute problem inside an
    /// admitted record drops that one attribute and reports it, never the
    /// whole record and never a sibling.
    #[test]
    fn over_nested_attribute_rejection_does_not_spread_to_a_sibling_record() {
        let deep = nested_array(FITTING_ARRAYS + 1, AnyValueVariant::IntValue(7));
        let bad = record(
            Some(any(AnyValueVariant::StringValue("a".into()))),
            vec![attr_kv("deep", deep)],
            1,
        );
        let good = record(
            Some(any(AnyValueVariant::StringValue("b".into()))),
            vec![string_kv("x", "y")],
            2,
        );
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs("lib", "1", vec![bad, good])],
        )]));
        assert_eq!(out.records.len(), 2);
        assert_eq!(out.records[0].body, "a");
        assert!(out.records[0].attrs.is_empty());
        assert_eq!(out.records[1].body, "b");
        assert_eq!(
            out.records[1].attrs,
            vec![("x".to_string(), AttrValue::Str("y".into()))]
        );
        assert_eq!(
            out.rejected,
            vec![LogRejection::AttributeTooDeeplyNested {
                key: "deep".to_string(),
                max: MAX_STORED_ATTRIBUTE_LEVELS,
            }]
        );
        // The over-nested attribute dropped, but its record was stored, so it
        // costs the sender no record and its rejected_count is 0.
        assert_eq!(out.rejected[0].rejected_count(), 0);
    }

    // --- convert_value key identity (#808): both recursive arms must report
    // the enclosing top-level attribute's key, never an inner list index or
    // map entry key, since the converter drops the whole attribute either
    // way and an inner key may not even be unique.

    #[test]
    fn value_rejected_inside_a_list_reports_the_enclosing_attribute_key() {
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::StringValue("body".into()))),
                    vec![attr_kv(
                        "outer",
                        any(AnyValueVariant::ArrayValue(ArrayValue {
                            values: vec![AnyValue { value: None }],
                        })),
                    )],
                    1,
                )],
            )],
        )]));
        assert_eq!(
            out.rejected,
            vec![LogRejection::MissingAttributeValue {
                key: "outer".to_string()
            }]
        );
    }

    #[test]
    fn value_rejected_inside_a_kvlist_reports_the_enclosing_attribute_key() {
        // The changing case: before #808 this arm rebound `key` to the map
        // entry's own key ("inner") instead of the enclosing attribute's.
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::StringValue("body".into()))),
                    vec![attr_kv(
                        "outer",
                        any(AnyValueVariant::KvlistValue(KeyValueList {
                            values: vec![KeyValue {
                                key: "inner".to_string(),
                                value: None,
                                ..Default::default()
                            }],
                        })),
                    )],
                    1,
                )],
            )],
        )]));
        assert_eq!(
            out.rejected,
            vec![LogRejection::MissingAttributeValue {
                key: "outer".to_string()
            }]
        );
    }

    #[test]
    fn value_rejected_inside_a_kvlist_nested_in_a_list_reports_the_enclosing_attribute_key() {
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::StringValue("body".into()))),
                    vec![attr_kv(
                        "outer",
                        any(AnyValueVariant::ArrayValue(ArrayValue {
                            values: vec![any(AnyValueVariant::KvlistValue(KeyValueList {
                                values: vec![KeyValue {
                                    key: "inner".to_string(),
                                    value: None,
                                    ..Default::default()
                                }],
                            }))],
                        })),
                    )],
                    1,
                )],
            )],
        )]));
        assert_eq!(
            out.rejected,
            vec![LogRejection::MissingAttributeValue {
                key: "outer".to_string()
            }]
        );
    }

    #[test]
    fn value_rejected_inside_a_list_nested_in_a_kvlist_reports_the_enclosing_attribute_key() {
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::StringValue("body".into()))),
                    vec![attr_kv(
                        "outer",
                        any(AnyValueVariant::KvlistValue(KeyValueList {
                            values: vec![KeyValue {
                                key: "inner".to_string(),
                                value: Some(any(AnyValueVariant::ArrayValue(ArrayValue {
                                    values: vec![AnyValue { value: None }],
                                }))),
                                ..Default::default()
                            }],
                        })),
                    )],
                    1,
                )],
            )],
        )]));
        assert_eq!(
            out.rejected,
            vec![LogRejection::MissingAttributeValue {
                key: "outer".to_string()
            }]
        );
    }

    #[test]
    fn unsupported_attribute_value_inside_a_kvlist_reports_the_enclosing_attribute_key() {
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::StringValue("body".into()))),
                    vec![attr_kv(
                        "outer",
                        any(AnyValueVariant::KvlistValue(KeyValueList {
                            values: vec![KeyValue {
                                key: "inner".to_string(),
                                value: Some(any(AnyValueVariant::StringValueStrindex(5))),
                                ..Default::default()
                            }],
                        })),
                    )],
                    1,
                )],
            )],
        )]));
        assert_eq!(
            out.rejected,
            vec![LogRejection::UnsupportedAttributeValue {
                key: "outer".to_string()
            }]
        );
    }

    #[test]
    fn attribute_too_deeply_nested_inside_a_kvlist_reports_the_enclosing_attribute_key() {
        // Two routes reach this rejection, each different from the
        // Missing/Unsupported arms, so each needs its own coverage of the same
        // key-identity claim: the storage rule checked after conversion (the
        // outer kvlist's two levels plus FITTING_ARRAYS - 1 arrays is one past
        // the limit), and the converter's own `depth > MAX` stack guard at the
        // top of convert_value.
        for deep in [
            nested_array(FITTING_ARRAYS - 1, AnyValueVariant::IntValue(7)),
            nested_array(MAX_ATTRIBUTE_NESTING_DEPTH, AnyValueVariant::IntValue(7)),
        ] {
            let out = normalize(request(vec![resource_logs(
                vec![],
                vec![scope_logs(
                    "lib",
                    "1",
                    vec![record(
                        Some(any(AnyValueVariant::StringValue("body".into()))),
                        vec![attr_kv(
                            "outer",
                            any(AnyValueVariant::KvlistValue(KeyValueList {
                                values: vec![KeyValue {
                                    key: "inner".to_string(),
                                    value: Some(deep),
                                    ..Default::default()
                                }],
                            })),
                        )],
                        1,
                    )],
                )],
            )]));
            assert_eq!(
                out.rejected,
                vec![LogRejection::AttributeTooDeeplyNested {
                    key: "outer".to_string(),
                    max: MAX_STORED_ATTRIBUTE_LEVELS,
                }]
            );
        }
    }

    #[test]
    fn too_many_records_short_circuits_the_whole_request() {
        let limits = LogIngestLimits {
            max_records_per_request: 2,
            ..LogIngestLimits::default()
        };
        let recs = (0..3)
            .map(|i| {
                record(
                    Some(any(AnyValueVariant::StringValue("x".into()))),
                    vec![],
                    i + 1,
                )
            })
            .collect();
        let out = normalize_logs(
            request(vec![resource_logs(
                vec![],
                vec![scope_logs("lib", "1", recs)],
            )]),
            &limits,
            &TenantRules::none(),
            5_000,
        );
        assert!(out.records.is_empty());
        assert_eq!(
            out.rejected,
            vec![LogRejection::TooManyRecords { count: 3, max: 2 }]
        );
        assert_eq!(out.rejected[0].rejected_count(), 3);
    }

    #[test]
    fn malformed_trace_id_length_normalizes_to_none() {
        let mut rec = record(
            Some(any(AnyValueVariant::StringValue("x".into()))),
            vec![],
            1,
        );
        rec.trace_id = vec![1, 2, 3];
        rec.span_id = vec![1; 7];
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs("lib", "1", vec![rec])],
        )]));
        assert_eq!(out.records[0].trace_id, None);
        assert_eq!(out.records[0].span_id, None);
    }

    #[test]
    fn missing_timestamps_fall_back_to_observed_then_ingest_time() {
        let mut only_observed = record(
            Some(any(AnyValueVariant::StringValue("a".into()))),
            vec![],
            0,
        );
        only_observed.observed_time_unix_nano = 900;
        let neither = record(
            Some(any(AnyValueVariant::StringValue("b".into()))),
            vec![],
            0,
        );
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs("lib", "1", vec![only_observed, neither])],
        )]));
        assert_eq!(out.records[0].ts_ns, 900);
        assert_eq!(out.records[0].observed_ts_ns, 900);
        assert_eq!(out.records[1].ts_ns, 5_000);
        assert_eq!(out.records[1].observed_ts_ns, 5_000);
    }

    #[test]
    fn oversized_resource_attributes_reject_every_record_under_the_resource() {
        let limits = LogIngestLimits {
            max_resource_attributes: 1,
            ..LogIngestLimits::default()
        };
        let recs: Vec<LogRecord> = (0..4)
            .map(|i| {
                record(
                    Some(any(AnyValueVariant::StringValue("x".into()))),
                    vec![],
                    i + 1,
                )
            })
            .collect();
        let out = normalize_logs(
            request(vec![resource_logs(
                vec![string_kv("a", "1"), string_kv("b", "2")],
                vec![scope_logs("lib", "1", recs)],
            )]),
            &limits,
            &TenantRules::none(),
            5_000,
        );
        assert!(out.records.is_empty());
        assert_eq!(
            out.rejected,
            vec![LogRejection::Grouped {
                reason: Box::new(LogRejection::TooManyResourceAttributes { count: 2, max: 1 }),
                count: 4,
            }]
        );
        assert_eq!(out.rejected[0].rejected_count(), 4);
    }

    #[test]
    fn oversized_scope_attributes_reject_only_that_scope() {
        let limits = LogIngestLimits {
            max_scope_attributes: 0,
            ..LogIngestLimits::default()
        };
        let rec = || {
            record(
                Some(any(AnyValueVariant::StringValue("x".into()))),
                vec![],
                1,
            )
        };
        let mut bad_scope = scope_logs("lib-b", "1", vec![rec(), rec()]);
        if let Some(scope) = bad_scope.scope.as_mut() {
            scope.attributes = vec![string_kv("k", "v")];
        }
        let out = normalize_logs(
            request(vec![resource_logs(
                vec![],
                vec![scope_logs("lib-a", "1", vec![rec()]), bad_scope],
            )]),
            &limits,
            &TenantRules::none(),
            5_000,
        );
        assert_eq!(out.records.len(), 1);
        assert_eq!(
            out.rejected,
            vec![LogRejection::Grouped {
                reason: Box::new(LogRejection::TooManyScopeAttributes { count: 1, max: 0 }),
                count: 2,
            }]
        );
    }

    #[test]
    fn unconvertible_resource_attribute_rejects_the_resource_as_one_group() {
        // A resource attribute with no value cannot be dropped like a record
        // attribute: it is part of stream identity, so the whole resource's
        // records are rejected through one Grouped entry rather than one
        // rejection per record.
        let out = normalize(request(vec![resource_logs(
            vec![KeyValue {
                key: "service.name".to_string(),
                value: None,
                ..Default::default()
            }],
            vec![scope_logs(
                "lib",
                "1",
                vec![
                    record(
                        Some(any(AnyValueVariant::StringValue("a".into()))),
                        vec![],
                        1,
                    ),
                    record(
                        Some(any(AnyValueVariant::StringValue("b".into()))),
                        vec![],
                        2,
                    ),
                ],
            )],
        )]));
        assert!(out.records.is_empty());
        assert_eq!(
            out.rejected,
            vec![LogRejection::Grouped {
                reason: Box::new(LogRejection::MissingAttributeValue {
                    key: "service.name".to_string()
                }),
                count: 2,
            }]
        );
        assert_eq!(out.rejected[0].rejected_count(), 2);
    }

    #[test]
    fn oversized_body_rejects_the_record() {
        let limits = LogIngestLimits {
            max_body_len: 4,
            ..LogIngestLimits::default()
        };
        let out = normalize_logs(
            request(vec![resource_logs(
                vec![],
                vec![scope_logs(
                    "lib",
                    "1",
                    vec![record(
                        Some(any(AnyValueVariant::StringValue("toolong".into()))),
                        vec![],
                        1,
                    )],
                )],
            )]),
            &limits,
            &TenantRules::none(),
            5_000,
        );
        assert!(out.records.is_empty());
        assert_eq!(
            out.rejected,
            vec![LogRejection::BodyTooLong { len: 7, max: 4 }]
        );
    }

    #[test]
    fn too_many_record_attributes_rejects_the_record() {
        let limits = LogIngestLimits {
            max_attributes_per_record: 1,
            ..LogIngestLimits::default()
        };
        let out = normalize_logs(
            request(vec![resource_logs(
                vec![],
                vec![scope_logs(
                    "lib",
                    "1",
                    vec![record(
                        Some(any(AnyValueVariant::StringValue("x".into()))),
                        vec![string_kv("a", "1"), string_kv("b", "2")],
                        1,
                    )],
                )],
            )]),
            &limits,
            &TenantRules::none(),
            5_000,
        );
        assert!(out.records.is_empty());
        assert_eq!(
            out.rejected,
            vec![LogRejection::TooManyAttributes { count: 2, max: 1 }]
        );
    }

    // --- event-time skew bounds (ADR-0051 §4) ---
    // Convention, shared with the metrics path: the bound itself passes; one
    // ns past it fails.

    /// A realistic ingest clock reading, so the skew arithmetic runs on
    /// full-size nanosecond timestamps rather than tiny test integers.
    const INGEST_TS: i64 = 1_754_000_000_000_000_000;

    fn one_record_at(ts_ns: u64) -> ExportLogsServiceRequest {
        request(vec![resource_logs(
            vec![string_kv("service.name", "api")],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::StringValue("x".into()))),
                    vec![],
                    ts_ns,
                )],
            )],
        )])
    }

    #[test]
    fn rejects_future_skewed_record() {
        let limits = LogIngestLimits::default();
        let ts = INGEST_TS + limits.max_future_skew_ns + 1;
        let out = normalize_logs(
            one_record_at(ts as u64),
            &limits,
            &TenantRules::none(),
            INGEST_TS,
        );
        assert!(out.records.is_empty());
        assert_eq!(
            out.rejected,
            vec![LogRejection::FutureSkew {
                skew_ns: limits.max_future_skew_ns + 1,
                max_ns: limits.max_future_skew_ns,
            }]
        );
        assert_eq!(out.rejected[0].rejected_count(), 1);
    }

    #[test]
    fn rejects_record_older_than_max_ingest_lag() {
        let limits = LogIngestLimits::default();
        let ts = INGEST_TS - limits.max_ingest_lag_ns - 1;
        let out = normalize_logs(
            one_record_at(ts as u64),
            &limits,
            &TenantRules::none(),
            INGEST_TS,
        );
        assert!(out.records.is_empty());
        assert_eq!(
            out.rejected,
            vec![LogRejection::TooOld {
                lag_ns: limits.max_ingest_lag_ns + 1,
                max_ns: limits.max_ingest_lag_ns,
            }]
        );
    }

    #[test]
    fn record_exactly_at_either_bound_is_accepted() {
        let limits = LogIngestLimits::default();
        for ts in [
            INGEST_TS + limits.max_future_skew_ns,
            INGEST_TS - limits.max_ingest_lag_ns,
        ] {
            let out = normalize_logs(
                one_record_at(ts as u64),
                &limits,
                &TenantRules::none(),
                INGEST_TS,
            );
            assert!(out.rejected.is_empty(), "{:?}", out.rejected);
            assert_eq!(out.records.len(), 1);
            assert_eq!(out.records[0].ts_ns, ts);
        }
    }

    /// The bound applies to the *resolved* timestamp: a record with no event
    /// time falls back to its observed time, and a skewed observed time must
    /// not smuggle an out-of-window timestamp past the check.
    #[test]
    fn skewed_observed_time_fallback_is_rejected_too() {
        let limits = LogIngestLimits::default();
        let mut rec = record(
            Some(any(AnyValueVariant::StringValue("x".into()))),
            vec![],
            0,
        );
        rec.observed_time_unix_nano = (INGEST_TS + limits.max_future_skew_ns + 1) as u64;
        let out = normalize_logs(
            request(vec![resource_logs(
                vec![],
                vec![scope_logs("lib", "1", vec![rec])],
            )]),
            &limits,
            &TenantRules::none(),
            INGEST_TS,
        );
        assert!(out.records.is_empty());
        assert_eq!(
            out.rejected,
            vec![LogRejection::FutureSkew {
                skew_ns: limits.max_future_skew_ns + 1,
                max_ns: limits.max_future_skew_ns,
            }]
        );
    }

    /// A u64 timestamp past i64::MAX saturates and is rejected as future
    /// skew rather than wrapping negative into the admissible window.
    #[test]
    fn timestamp_past_i64_max_is_rejected_not_wrapped() {
        let out = normalize_logs(
            one_record_at(u64::MAX),
            &LogIngestLimits::default(),
            &TenantRules::none(),
            INGEST_TS,
        );
        assert!(out.records.is_empty());
        assert!(
            matches!(out.rejected.as_slice(), [LogRejection::FutureSkew { .. }]),
            "{:?}",
            out.rejected
        );
    }

    proptest::proptest! {
        /// Over arbitrary timestamps, a record is admitted exactly when its
        /// resolved event time lies in
        /// `[ingest - max_ingest_lag, ingest + max_future_skew]`; nothing is
        /// ever both admitted and rejected, and nothing panics.
        #[test]
        fn skew_bounds_partition_admission(
            ts_ns in 1u64..=u64::MAX,
            offset_ns in -4_000_000_000_000i64..=4_000_000_000_000i64,
        ) {
            let limits = LogIngestLimits::default();
            let ingest_ts = INGEST_TS + offset_ns;
            let out = normalize_logs(one_record_at(ts_ns), &limits, &TenantRules::none(), ingest_ts);
            let resolved = i64::try_from(ts_ns).unwrap_or(i64::MAX);
            let in_bounds = resolved >= ingest_ts - limits.max_ingest_lag_ns
                && resolved <= ingest_ts + limits.max_future_skew_ns;
            if in_bounds {
                proptest::prop_assert_eq!(out.records.len(), 1);
                proptest::prop_assert!(out.rejected.is_empty());
                proptest::prop_assert_eq!(out.records[0].ts_ns, resolved);
            } else {
                proptest::prop_assert!(out.records.is_empty());
                proptest::prop_assert_eq!(out.rejected.len(), 1);
                let is_skew_rejection = matches!(
                    out.rejected[0],
                    LogRejection::FutureSkew { .. } | LogRejection::TooOld { .. }
                );
                proptest::prop_assert!(is_skew_rejection, "{:?}", out.rejected);
            }
        }
    }

    /// A stored record whose attributes were dropped must move neither the
    /// skew nor the structural rejected counter: the record landed, so its
    /// dropped attributes cost the sender no record. This is the blocker the
    /// per-context fix closes.
    #[test]
    fn stored_record_dropped_attrs_move_no_rejected_counter() {
        use crate::limits::NormalizeRejectCounts;
        let limits = LogIngestLimits::default();
        let big = "x".repeat(limits.max_attribute_value_len + 1);
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs(
                "lib",
                "1",
                vec![record(
                    Some(any(AnyValueVariant::StringValue("body".into()))),
                    vec![
                        string_kv("a", &big),
                        string_kv("b", &big),
                        string_kv("c", &big),
                    ],
                    1,
                )],
            )],
        )]));
        // records_stored=1, records_lost=0, structural=0 (was 3 before the fix).
        assert_eq!(out.records.len(), 1);
        assert!(out.records[0].attrs.is_empty());
        assert_eq!(out.rejected.len(), 3);
        let counts = NormalizeRejectCounts::from_log_rejections(&out.rejected);
        assert_eq!(counts.structural, 0, "{:?}", out.rejected);
        assert_eq!(counts.skew, 0);
        // Partial-success rejected_log_records for the record is 0: it landed.
        let rejected_records: usize = out.rejected.iter().map(|r| r.rejected_count()).sum();
        assert_eq!(rejected_records, 0);
    }

    /// A whole resource lost to an attribute that cannot be converted still
    /// counts `structural` for its full record count. The `Grouped` carries
    /// the loss even though its inner reason costs nothing on its own; this
    /// pins the case the naive enum-level fix breaks.
    #[test]
    fn whole_resource_conversion_failure_counts_every_record_structural() {
        use crate::limits::NormalizeRejectCounts;
        let out = normalize(request(vec![resource_logs(
            vec![KeyValue {
                key: "service.name".to_string(),
                value: None,
                ..Default::default()
            }],
            vec![scope_logs(
                "lib",
                "1",
                vec![
                    record(
                        Some(any(AnyValueVariant::StringValue("a".into()))),
                        vec![],
                        1,
                    ),
                    record(
                        Some(any(AnyValueVariant::StringValue("b".into()))),
                        vec![],
                        2,
                    ),
                ],
            )],
        )]));
        assert!(out.records.is_empty());
        let counts = NormalizeRejectCounts::from_log_rejections(&out.rejected);
        assert_eq!(counts.structural, 2, "{:?}", out.rejected);
        assert_eq!(counts.skew, 0);
    }

    #[test]
    fn out_of_range_severity_number_normalizes_to_unspecified() {
        let mut rec = record(
            Some(any(AnyValueVariant::StringValue("x".into()))),
            vec![],
            1,
        );
        rec.severity_number = 300;
        let out = normalize(request(vec![resource_logs(
            vec![],
            vec![scope_logs("lib", "1", vec![rec])],
        )]));
        assert_eq!(out.records[0].severity_num, 0);
    }

    // --- resolved-label byte bound (ADR-2708 D2) ---

    /// `n` attribute-free records under one resource carrying a single
    /// `width`-byte attribute, so every byte of the projection past the
    /// once-per-resource copies comes from the per-record stream copy.
    fn wide_stream_request(n: usize, width: usize) -> ExportLogsServiceRequest {
        request(vec![resource_logs(
            vec![string_kv("svc", &"x".repeat(width))],
            vec![scope_logs(
                "lib",
                "1",
                (0..n)
                    .map(|i| {
                        record(
                            Some(any(AnyValueVariant::StringValue("m".into()))),
                            vec![],
                            1_000 + i as u64,
                        )
                    })
                    .collect(),
            )],
        )])
    }

    #[test]
    fn log_records_rejected_by_label_bytes() {
        const N: usize = 50;
        // The converted `svc=<1000 bytes>` is 1067. The encoded stream
        // preimage is 1015 (count 1, key 1+3, value 1+2+1000, scope name
        // 1+3, version 1+1, empty scope set 1), built once per scope and
        // copied once per record.
        let req = wide_stream_request(N, 1_000);
        let projected = crate::project_log_resolved_label_bytes(
            &req,
            &LogIngestLimits::default(),
            &TenantRules::none(),
        )
        .get();
        assert_eq!(projected, 1_067 + 1_015 * (N + 1));

        let limits = LogIngestLimits {
            max_resolved_label_bytes_per_request: 10_000,
            ..LogIngestLimits::default()
        };
        let out = normalize_logs(req, &limits, &TenantRules::none(), 5_000);
        assert!(out.records.is_empty());
        assert_eq!(
            out.rejected,
            vec![LogRejection::ResolvedLabelBytesExceeded {
                projected,
                max: 10_000,
                count: N,
            }]
        );
        let counts = crate::NormalizeRejectCounts::from_log_rejections(&out.rejected);
        assert_eq!(counts.resolved_label_bytes, N);
        assert_eq!(counts.structural, 0);

        // Under the default bound every record is admitted.
        let out = normalize(wide_stream_request(N, 1_000));
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.records.len(), N);
        assert!(out.records.iter().all(|r| r.stream_attrs.len() == 1_015));
    }

    #[test]
    fn a_passed_projection_under_the_bound_is_admitted_without_a_second_walk() {
        const N: usize = 50;
        let limits = LogIngestLimits {
            max_resolved_label_bytes_per_request: 10_000,
            ..LogIngestLimits::default()
        };
        let req = wide_stream_request(N, 1_000);
        assert!(
            crate::project_log_resolved_label_bytes(&req, &limits, &TenantRules::none()).get()
                > 10_000
        );

        let out = normalize_logs_projected(
            req,
            &limits,
            &TenantRules::none(),
            5_000,
            ProjectedLabelBytes::for_test(0),
        );
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.records.len(), N);
    }

    #[test]
    fn a_passed_projection_over_the_bound_is_rejected_with_that_value() {
        const MAX: usize = 10_000;
        let limits = LogIngestLimits {
            max_resolved_label_bytes_per_request: MAX,
            ..LogIngestLimits::default()
        };
        let req = wide_stream_request(1, 1);
        assert!(
            crate::project_log_resolved_label_bytes(&req, &limits, &TenantRules::none()).get()
                <= MAX
        );

        let out = normalize_logs_projected(
            req,
            &limits,
            &TenantRules::none(),
            5_000,
            ProjectedLabelBytes::for_test(MAX + 1),
        );
        assert!(out.records.is_empty());
        assert_eq!(
            out.rejected,
            vec![LogRejection::ResolvedLabelBytesExceeded {
                projected: MAX + 1,
                max: MAX,
                count: 1,
            }]
        );
    }

    /// Heap bytes a converted value actually allocated: string and byte
    /// capacities, and each nested `Vec`'s element capacity.
    fn attr_value_heap_bytes(value: &AttrValue) -> usize {
        match value {
            AttrValue::Str(s) => s.capacity(),
            AttrValue::Bytes(b) => b.capacity(),
            AttrValue::I64(_) | AttrValue::F64(_) | AttrValue::Bool(_) => 0,
            AttrValue::List(items) => {
                items.capacity() * std::mem::size_of::<AttrValue>()
                    + items.iter().map(attr_value_heap_bytes).sum::<usize>()
            }
            AttrValue::Map(entries) => {
                entries.capacity() * std::mem::size_of::<(String, AttrValue)>()
                    + entries
                        .iter()
                        .map(|(k, v)| k.capacity() + attr_value_heap_bytes(v))
                        .sum::<usize>()
            }
        }
    }

    #[test]
    fn projection_is_not_below_the_built_bytes() {
        let nested = AnyValueVariant::KvlistValue(KeyValueList {
            values: vec![
                string_kv("a", "1"),
                kv(
                    "b",
                    AnyValueVariant::ArrayValue(ArrayValue {
                        values: vec![
                            any(AnyValueVariant::StringValue("xy".into())),
                            any(AnyValueVariant::IntValue(7)),
                        ],
                    }),
                ),
            ],
        });
        let records = |base: u64| {
            (0..5)
                .map(|i| {
                    record(
                        Some(any(AnyValueVariant::StringValue("body".into()))),
                        vec![
                            // Repeated for two records, then a change.
                            string_kv("http.route", &format!("/r/{}", i / 2)),
                            string_kv("empty", ""),
                            string_kv("alt", if i % 2 == 0 { "x" } else { "yy" }),
                            kv("code", AnyValueVariant::IntValue(200)),
                            kv("ok", AnyValueVariant::BoolValue(true)),
                            kv("raw", AnyValueVariant::BytesValue(vec![1, 2, 3])),
                            kv("nested", nested.clone()),
                        ],
                        base + i,
                    )
                })
                .collect::<Vec<_>>()
        };
        let mut scoped = scope_logs("lib", "1.0", records(1_000));
        if let Some(scope) = scoped.scope.as_mut() {
            scope.attributes = vec![string_kv("scope.attr", "s"), kv("n", nested.clone())];
        }
        let req = request(vec![
            resource_logs(
                vec![
                    string_kv("service.name", "api"),
                    kv("replicas", AnyValueVariant::IntValue(3)),
                ],
                vec![scoped, scope_logs("", "", records(2_000))],
            ),
            resource_logs(vec![], vec![scope_logs("other", "", records(3_000))]),
        ]);
        let limits = LogIngestLimits::default();
        let projected =
            crate::project_log_resolved_label_bytes(&req, &limits, &TenantRules::none()).get();
        let out = normalize_logs(req, &limits, &TenantRules::none(), 5_000);
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.records.len(), 15);
        // What each record holds: the stream-attribute blob it references
        // (counted whole, though a scope's records share one), its attribute
        // `Vec`'s element capacity, and every key and value.
        let built: usize = out
            .records
            .iter()
            .map(|r| {
                r.stream_attrs.len()
                    + r.attrs.capacity() * std::mem::size_of::<(String, AttrValue)>()
                    + r.attrs
                        .iter()
                        .map(|(k, v)| k.capacity() + attr_value_heap_bytes(v))
                        .sum::<usize>()
            })
            .sum();
        assert!(projected >= built, "projected {projected} < built {built}");
    }

    /// Whether every string a converted value holds, map keys included, sits
    /// at exact capacity.
    fn attr_value_is_exact(value: &AttrValue) -> bool {
        match value {
            AttrValue::Str(s) => s.capacity() == s.len(),
            AttrValue::Bytes(_) | AttrValue::I64(_) | AttrValue::F64(_) | AttrValue::Bool(_) => {
                true
            }
            AttrValue::List(items) => items.iter().all(attr_value_is_exact),
            AttrValue::Map(entries) => entries
                .iter()
                .all(|(k, v)| k.capacity() == k.len() && attr_value_is_exact(v)),
        }
    }

    /// Normalize one record carrying `attributes` under `resource` and
    /// `rules`, check that every kept key and value sits at exact capacity,
    /// and that the projection's per-record term (two records less one, so
    /// the once-per-resource and once-per-scope copies give no slack) is at
    /// least what the record holds, its shared stream blob counted whole.
    /// Returns the number of kept records.
    fn check_record_capacity(
        resource: &[KeyValue],
        attributes: &[KeyValue],
        rules: &TenantRules,
    ) -> Result<usize, proptest::test_runner::TestCaseError> {
        let limits = LogIngestLimits::default();
        let req = |n: u64| {
            request(vec![resource_logs(
                resource.to_vec(),
                vec![scope_logs(
                    "lib",
                    "1",
                    (0..n)
                        .map(|i| {
                            record(
                                Some(any(AnyValueVariant::StringValue("m".into()))),
                                attributes.to_vec(),
                                1_000 + i,
                            )
                        })
                        .collect(),
                )],
            )])
        };
        let per_record = crate::project_log_resolved_label_bytes(&req(2), &limits, rules).get()
            - crate::project_log_resolved_label_bytes(&req(1), &limits, rules).get();
        let out = normalize_logs(req(1), &limits, rules, 5_000);
        for r in &out.records {
            for (k, v) in &r.attrs {
                proptest::prop_assert_eq!(k.capacity(), k.len(), "{:?}", k);
                proptest::prop_assert!(attr_value_is_exact(v), "{}: {:?}", k, v);
            }
            let built = r.stream_attrs.len()
                + r.attrs.capacity() * std::mem::size_of::<(String, AttrValue)>()
                + r.attrs
                    .iter()
                    .map(|(k, v)| k.capacity() + attr_value_heap_bytes(v))
                    .sum::<usize>();
            proptest::prop_assert!(
                per_record >= built,
                "per-record projection {} < built {}",
                per_record,
                built
            );
        }
        Ok(out.records.len())
    }

    /// Scalar attributes plus, now and then, a list or a one-entry map, whose
    /// converted `Vec`s are collected through `Result`.
    fn log_attribute_sets() -> impl proptest::strategy::Strategy<Value = Vec<KeyValue>> {
        use crate::label_projection::capacity_cases;
        use proptest::prelude::*;
        let nested = prop_oneof![
            prop::collection::vec(capacity_cases::value(), 0..3).prop_map(|values| {
                AnyValueVariant::ArrayValue(ArrayValue {
                    values: values.into_iter().map(|value| AnyValue { value }).collect(),
                })
            }),
            (capacity_cases::key(), capacity_cases::value()).prop_map(|(k, v)| {
                AnyValueVariant::KvlistValue(KeyValueList {
                    values: vec![capacity_cases::kv(&k, v)],
                })
            }),
        ];
        (capacity_cases::attribute_sets(6), prop::option::of(nested)).prop_map(
            |(mut attributes, nested)| {
                if let Some(nested) = nested {
                    attributes.push(capacity_cases::kv("nested_attr", Some(nested)));
                }
                attributes
            },
        )
    }

    proptest::proptest! {
        #[test]
        fn kept_attributes_are_exact_and_projected(
            resource in crate::label_projection::capacity_cases::attributes(4),
            attributes in log_attribute_sets(),
        ) {
            check_record_capacity(&resource, &attributes, &TenantRules::none())?;
        }
    }

    #[test]
    fn kept_attributes_are_exact_and_projected_on_fixed_cases() {
        use crate::label_projection::capacity_cases::{double, int, kv};
        for attribute in [kv("k", int(0)), kv("k", double(1e260))] {
            let kept =
                check_record_capacity(&[], std::slice::from_ref(&attribute), &TenantRules::none())
                    .expect("fixed case holds");
            assert_eq!(kept, 1, "{attribute:?}");
        }
    }

    /// A ciphertext replaces a ruled value in place, so it is held to the
    /// same exact capacity and projection bound as any other kept value: an
    /// IPv4 and an IPv6 address on the record and on the resource, under
    /// both variants.
    #[test]
    fn ruled_attributes_are_exact_and_projected() {
        use crate::label_projection::capacity_cases::{kv, rules_with};
        let string = |s: &str| Some(AnyValueVariant::StringValue(s.to_string()));
        for variant in ["deterministic", "prefix"] {
            let rules = rules_with(&["client.ip", "host.ip"], variant);
            let resource = [kv("host.ip", string("2001:db8::1"))];
            let attributes = [
                kv("client.ip", string("192.0.2.1")),
                kv("other", string("192.0.2.2")),
            ];
            let kept =
                check_record_capacity(&resource, &attributes, &rules).expect("ruled case holds");
            assert_eq!(kept, 1, "{variant}");
        }
    }
}
