//! Selective-erasure rewrite pass for the metrics (RSEG), logs (RLOG), and
//! spans (RSPAN) signals (ADR-0064 decision 3).
//! [`build_rewrite`] is the metrics (RSEG) driver; [`build_rewrite_logs`] and
//! [`build_rewrite_spans`] are its logs/spans siblings, working from whole
//! object keys rather than RSEG's per-run catalogs. Logs and spans stream those
//! objects block by block through the compactor's own merge
//! ([`build_rewrite_logs`], [`build_rewrite_spans`]). [`erasure_rewrite_bucket`] dispatches
//! to whichever of the three applies by `bucket.signal` and, on a successful
//! publish, calls [`crate::scan::MaintainMemo::invalidate`] for the rewritten
//! bucket's hour so the interior zone re-verifies immediately instead of
//! waiting for the next re-verify cadence -- for all three signals, closing
//! the gap for metrics too.
//!
//! ## Why this is not [`crate::rewrite::rewrite_and_publish`]
//!
//! [`crate::rewrite`]'s module doc and this function's sibling
//! [`crate::rewrite::rewrite_and_publish`] both say EJ should reuse that
//! primitive by supplying a drop-aware [`crate::publish::ConservationPredicate`]
//! and nothing else. That is no longer possible without a code change this
//! task does not make: [`crate::publish::publish_record_with_conservation`]
//! unconditionally builds and publishes a `CompactionRecord` (`l1.<hash>.cmt`)
//! and has no path to a `RewriteRecord`'s `drops`/`superseded_record_key`
//! fields at all. That doc comment predates the 2026-08-08 ADR-0064
//! amendment that added `superseded_record_key` and the drops-based
//! structure; it was true of an older shape of `RewriteRecord` that this
//! amendment replaced. This module therefore publishes through its own
//! [`publish_rewrite_record`], structurally mirroring
//! `publish_record_with_conservation`'s shape (abandonment deadline,
//! conservation gate, `CreateIfAbsent`, `AlreadyExists` convergence) rather
//! than calling it. Flagged here and in the task's final report rather than
//! silently patched, per this repo's contradiction-reporting rule; fixing the
//! stale doc comment and/or generalizing the shared primitive to cover both
//! record shapes is left to a follow-up so as not to risk `rewrite.rs`'s
//! existing, well-tested format-migration callers in this change.
//!
//! ## Why this does not reuse [`crate::build::build_parts`] either
//!
//! `build_parts` copies compaction's verbatim page bytes without decoding
//! samples, which is correct for compaction (nothing is dropped) but cannot
//! drop individual erased records. This module decodes every surviving and
//! erased sample via [`ravel_segment::decode_run_pages_soa`] /
//! [`ravel_segment::decode_run_histogram_pages`], filters, and re-encodes
//! survivors via [`ravel_segment::encode_run_v4`]. It also does not replicate
//! `build_parts`'s size-capped multi-part splitting or its coalesced ranged
//! fetch: every live metrics input/part is read with one whole-object GET and
//! a metrics bucket's survivors are written as a single output part, except
//! that a series surviving in two value kinds puts the second one in a second
//! part (ADR-0716 decision 2). Both are deliberate, transparent scope
//! reductions for a first correct implementation (erasure rewrites are rare
//! maintenance passes, not a request-hot path); a follow-up can adopt
//! `build.rs`'s batching machinery without changing this module's public shape.
//!
//! That scope reduction no longer covers logs or spans. [`build_rewrite_logs`]
//! (issue #725) and [`build_rewrite_spans`] (issue #742) run their signal's own
//! streaming compaction merge and split survivors into parts at the memory
//! split target (for logs the RLOG target, `CompactorConfig::rlog_memory_target_bytes`,
//! and the stored-size target, `CompactorConfig::rlog_stored_target_bytes`,
//! issue #872; for spans `l1_part_memory_target_bytes`); only metrics still has the
//! whole-object shape without size-driven splitting described above.
//! The logs merge numbers its parts 0, 1, 2, ... and does not cut them into
//! compaction's record ranges, because its keep drops erased records and the
//! range cut's record count is the inputs' footer sum, not its output.
//!
//! ## The count index of a logs output
//!
//! With `count_index_build` on, the logs merge builds the count index of the
//! rewritten output over the records it kept (ADR-5255 decision 8), so an
//! erased row is never counted. [`publish_rewrite_record`] PUTs it
//! `CreateIfAbsent` before the record, which names it in field 12 at
//! `format_version` 2, under the gates compaction's publish uses with the
//! `rewrite-record` ceiling in place of `compaction-record`'s. An index any
//! gate or fault leaves out publishes the record at version 1 without it, and
//! the rewrite goes on. Metrics and spans outputs carry none.
//!
//! ## Exemplars are filtered by the erasure predicate
//!
//! An erasure rewrite must drop matching exemplars along with matching
//! samples (ADR-0064 §4, :359), not carry them forward whole -- see
//! [`build_rewrite`]'s exemplar carry-forward comment for the full per-record
//! filtering rule and why a series-level survival test would leak. The
//! `series_index` remap on write is the writer's own: it resolves each
//! `ExemplarInput::series_id` against the output's SERIES_IDS ordering, the
//! same resolution `build_parts` relies on, so this module carries no second
//! resolution path and adopts none of `build_parts`'s per-batch
//! exemplar-assignment batching: a flat filter decides what survives, and each
//! survivor goes to the part that carries its series in the exemplar's source
//! kind, or in the lowest kind that survives when that one does not.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex, PoisonError};

use bytes::Bytes;
use futures::stream::{StreamExt, TryStreamExt, iter as stream_iter};
use prost::Message;
use ravel_commit::erasure;
use ravel_commit::keys;
use ravel_logseg::AttrValue as LogAttrValue;
use ravel_object_store::{
    GetRange, ObjectStoreBackend, PutOptions, StoreError, UploadChecksum, Version, list_all,
};
use ravel_proto::commit::v1::{
    CompactionInputIdentity, CompactionPart, CompactionRecord, ErasurePredicateMatcher,
    ErasureRequest, RewriteDrop, RewriteRecord,
};
use ravel_segment::{
    CompactionMetaV4, ExemplarInput, IngestBounds, ReaderLimits, RunEntry, RunInputV4, RunInputV7,
    RunValuePageV4, SampleProvenance, SegmentIdentity, SegmentWriter, SeriesInputV7, SeriesValues,
    ValueKind, decode_catalog_v5, decode_run_histogram_pages, decode_run_pages_soa, encode_run_v4,
    open_from_full,
};
use ravel_types::{LabelSet, Sample, Signal, TenantHash};

use crate::bucket::Bucket;
use crate::build::BuiltPart;
use crate::claim_guard::{BucketClaim, Checkpoint, ClaimSkipReason, claim_bucket};
use crate::clock::Clock;
use crate::compact::{ClaimAcquisition, CompactionInputSkipReason};
use crate::config::{CompactorConfig, NS_PER_HOUR};
use crate::error::{MaintainError, Result};
use crate::publish::{self, IndexCarrier, PublishOutcome};
use crate::reachability::{
    HeadRead, RollupHoldReport, SnapshotBlock, SnapshotGate, SnapshotObject, SnapshotReachability,
};
use crate::read::{
    BucketListing, InputCatalog, RunPlan, SeriesKindKey, group_by_series_and_kind, order_by_layer,
};
use crate::rewrite::relist_changed;
use crate::rlog::count_index::{CountIndexPublication, NOT_PUBLISHED_DEADLINE, OutputCountIndex};
use crate::rollup_reference::{RollupHold, RollupScope};
use crate::scan::MaintainMemo;
use crate::sweep::{LeaseCheck, SweepMode, canonical_request_id, gather_superseded_groups};
use crate::{rlog, rspan_codec};

/// One pending selective-erasure request: its `.dreq` key and decoded body.
#[derive(Debug, Clone)]
pub struct PendingErasureRequest {
    pub request_key: String,
    pub request: ErasureRequest,
}

/// List every erasure request on `(tenant_hash, signal)` that is still
/// pending -- a `.dreq` object exists and no matching `.done` completion has
/// been written yet (ADR-0064 decision 1/5). Both suffixes share
/// [`keys::del_prefix`], so this is one LIST.
///
/// An entry under the prefix that is neither a `.dreq` nor a `.done` is
/// layout drift, not silently skipped (matches [`crate::read::list_bucket`]'s
/// fail-loud discipline for unrecognized shapes).
pub async fn pending_erasure_requests(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
    signal: Signal,
) -> Result<Vec<PendingErasureRequest>> {
    let prefix = keys::del_prefix(tenant_hash, signal);
    let metas = list_all(store, &prefix).await?;

    let mut done_ids = HashSet::new();
    let mut dreq_keys = Vec::new();
    for meta in &metas {
        if meta.key.ends_with(".done") {
            let parsed = keys::parse_erasure_completion_key(&meta.key)?;
            done_ids.insert(parsed.request_id);
        } else if meta.key.ends_with(".dreq") {
            dreq_keys.push(meta.key.clone());
        } else {
            return Err(MaintainError::UnknownBucketEntry(meta.key.clone()));
        }
    }

    let mut out = Vec::with_capacity(dreq_keys.len());
    for key in dreq_keys {
        let parsed = keys::parse_erasure_request_key(&key)?;
        if done_ids.contains(&parsed.request_id) {
            continue;
        }
        let got = store.get(&key, GetRange::Full).await?;
        let request = erasure::decode_request(&got.data)?;
        keys::verify_erasure_request_key(&request, &key)?;
        out.push(PendingErasureRequest {
            request_key: key,
            request,
        });
    }
    out.sort_by(|a, b| a.request_key.cmp(&b.request_key));
    Ok(out)
}

/// A minimal, semantically-faithful duplicate of
/// `ravel_query::erasure::ErasurePredicate`'s metric-series matching rule,
/// reimplemented here because `ravel-maintain` cannot depend on
/// `ravel-query` (the dependency runs the other way: `ravel-query` depends
/// on `ravel-maintain`). This is a genuine cross-crate duplication forced by
/// that dependency direction, not a design choice -- flagged in the task's
/// final report as a required scope contradiction.
///
/// Semantics (mirroring `ravel_query::erasure::ErasurePredicate`, confirmed
/// against its test suite): a sample is dropped iff its series' labels
/// satisfy every matcher (conjunction; an empty matcher set matches nothing,
/// fail-safe) AND its timestamp falls in the half-open `[window_start_ns,
/// window_end_ns)` window. A "windowless" request has both bounds zero,
/// which the zero-as-unset convention below treats as unrestricted on that
/// side -- so a windowless predicate drops every sample of a matching
/// series, which is exactly "drop the whole series", with no separate code
/// path required.
#[derive(Debug, Clone)]
pub struct ErasureMatcher {
    matchers: Vec<(String, String)>,
    window_start_ns: i64,
    window_end_ns: i64,
}

impl ErasureMatcher {
    pub fn from_request(request: &ErasureRequest) -> Self {
        ErasureMatcher {
            matchers: request
                .predicate
                .iter()
                .map(|m: &ErasurePredicateMatcher| (m.key.clone(), m.value.clone()))
                .collect(),
            window_start_ns: request.window_start_ns,
            window_end_ns: request.window_end_ns,
        }
    }

    /// Whether this predicate carries an event-time restriction at all.
    /// Zero on both sides is the documented "no range restriction" sentinel
    /// (proto3 scalar no-presence, `ErasureRequest.window_start_ns` doc).
    pub fn has_window(&self) -> bool {
        self.window_start_ns != 0 || self.window_end_ns != 0
    }

    /// Conjunction of exact-match matchers against `labels`. Empty matchers
    /// matches nothing (fail-safe: `validate_request` also rejects an empty
    /// predicate, so this only guards a defensively-constructed matcher).
    pub fn matches_labels(&self, labels: &LabelSet) -> bool {
        if self.matchers.is_empty() {
            return false;
        }
        self.matchers
            .iter()
            .all(|(k, v)| labels.get(k).is_some_and(|found| found == v.as_str()))
    }

    /// Half-open `[window_start_ns, window_end_ns)`; zero on either side is
    /// unset (no restriction on that side).
    pub fn ts_in_window(&self, ts_ns: i64) -> bool {
        let after_start = self.window_start_ns == 0 || ts_ns >= self.window_start_ns;
        let before_end = self.window_end_ns == 0 || ts_ns < self.window_end_ns;
        after_start && before_end
    }

    /// Whether this predicate drops a sample at `ts_ns` belonging to a
    /// series with `labels`.
    pub fn drops_sample(&self, labels: &LabelSet, ts_ns: i64) -> bool {
        self.matches_labels(labels) && self.ts_in_window(ts_ns)
    }
}

/// A minimal, semantically-faithful duplicate of the query path's logs
/// erasure rule (`ravel_query::erasure::is_erased_log_row`), reimplemented
/// here for the same dependency-direction reason as [`ErasureMatcher`]. A
/// record is matched against its own `attrs` and against the merged
/// resource + scope + record view (`ravel_query::erasure::merged_log_attrs`),
/// so a subject named only in a resource or scope attribute is dropped by the
/// rewrite exactly as queries hide it (issue #4503). Only
/// [`LogAttrValue::Str`] values can satisfy a matcher -- any other
/// attribute-value variant never matches, mirroring `ravel-query`'s
/// `logs_non_string_attr_never_matches` test.
#[derive(Debug, Clone)]
pub struct LogErasureMatcher {
    matchers: Vec<(String, String)>,
    window_start_ns: i64,
    window_end_ns: i64,
}

impl LogErasureMatcher {
    pub fn from_request(request: &ErasureRequest) -> Self {
        LogErasureMatcher {
            matchers: request
                .predicate
                .iter()
                .map(|m: &ErasurePredicateMatcher| (m.key.clone(), m.value.clone()))
                .collect(),
            window_start_ns: request.window_start_ns,
            window_end_ns: request.window_end_ns,
        }
    }

    /// Half-open `[window_start_ns, window_end_ns)`; zero on either side is
    /// unset, identical to [`ErasureMatcher::ts_in_window`].
    pub fn ts_in_window(&self, ts_ns: i64) -> bool {
        let after_start = self.window_start_ns == 0 || ts_ns >= self.window_start_ns;
        let before_end = self.window_end_ns == 0 || ts_ns < self.window_end_ns;
        after_start && before_end
    }

    /// Conjunction of exact-match matchers against the merged view of a
    /// record whose own attributes are `record` and whose stream's scalar
    /// resource-then-scope attributes are `stream` ([`stream_view`]).
    pub fn matches_merged(
        &self,
        record: &[(String, LogAttrValue)],
        stream: &[(String, LogAttrValue)],
    ) -> bool {
        self.all_matchers(|k| merged_str_value(record, stream, k))
    }

    /// Whether this predicate drops a log record at `ts_ns`: the window holds
    /// and the conjunction matches either the record's own attributes or its
    /// merged view, the same union the query path hides. Each view is read
    /// as the query path reads it: the first string value under a key.
    pub fn drops_log_record(
        &self,
        record: &[(String, LogAttrValue)],
        stream: &[(String, LogAttrValue)],
        ts_ns: i64,
    ) -> bool {
        self.ts_in_window(ts_ns)
            && (self.all_matchers(|k| first_str_value(record, k))
                || self.matches_merged(record, stream))
    }

    fn all_matchers<'a>(&self, mut lookup: impl FnMut(&str) -> Option<&'a str>) -> bool {
        !self.matchers.is_empty()
            && self
                .matchers
                .iter()
                .all(|(k, v)| lookup(k) == Some(v.as_str()))
    }
}

fn first_str_value<'a>(attrs: &'a [(String, LogAttrValue)], key: &str) -> Option<&'a str> {
    attrs.iter().find_map(|(k, v)| match v {
        LogAttrValue::Str(s) if k == key => Some(s.as_str()),
        _ => None,
    })
}

/// A stream's scalar resource attributes followed by its scalar scope
/// attributes, the base `ravel_query::erasure::merged_log_attrs` overlays a
/// record's attributes onto. Nested `Map`/`List` values are left out, as
/// there.
pub fn stream_view(stream_attrs: &[u8]) -> Result<Vec<(String, LogAttrValue)>> {
    let attrs = ravel_logseg::record::decode_stream_attrs(stream_attrs)?;
    Ok(attrs
        .resource
        .into_iter()
        .chain(attrs.scope_attrs)
        .filter(|(_, v)| !matches!(v, LogAttrValue::Map(_) | LogAttrValue::List(_)))
        .collect())
}

/// The first string value under `key` in the merged view of `stream`
/// overlaid with `record`, without building that view. The overlay replaces
/// the first `stream` slot holding `key` with the record's last value for it
/// (or appends one slot when `stream` has none); a lookup then takes the
/// first slot under `key` whose value is a string.
fn merged_str_value<'a>(
    record: &'a [(String, LogAttrValue)],
    stream: &'a [(String, LogAttrValue)],
    key: &str,
) -> Option<&'a str> {
    let as_str = |v: &'a LogAttrValue| match v {
        LogAttrValue::Str(s) => Some(s.as_str()),
        _ => None,
    };
    let record_value = record.iter().rev().find(|(k, _)| k == key).map(|(_, v)| v);
    let mut stream_slots = stream.iter().filter(|(k, _)| k == key).map(|(_, v)| v);
    match record_value {
        None => stream_slots.find_map(as_str),
        Some(rv) => {
            // The first stream slot under `key` (if any) now holds `rv`.
            let _replaced = stream_slots.next();
            as_str(rv).or_else(|| stream_slots.find_map(as_str))
        }
    }
}

/// A minimal, semantically-faithful duplicate of
/// `ravel_query::erasure::ErasurePredicate::matches_str_attrs`/
/// `is_erased_span`, reimplemented here for the same dependency-direction
/// reason as [`ErasureMatcher`]. Spans carry no separate resource/scope
/// attribute set to exclude: [`ravel_rspan::merge_attrs`] already folds
/// resource+scope+span attributes into [`ravel_rspan::SpanRecord::attrs`] at
/// ingest time, so matching that one field is matching the same full merged set
/// the span query path matches.
#[derive(Debug, Clone)]
pub struct SpanErasureMatcher {
    matchers: Vec<(String, String)>,
    window_start_ns: i64,
    window_end_ns: i64,
}

impl SpanErasureMatcher {
    pub fn from_request(request: &ErasureRequest) -> Self {
        SpanErasureMatcher {
            matchers: request
                .predicate
                .iter()
                .map(|m: &ErasurePredicateMatcher| (m.key.clone(), m.value.clone()))
                .collect(),
            window_start_ns: request.window_start_ns,
            window_end_ns: request.window_end_ns,
        }
    }

    /// Conjunction of exact-match matchers against a span's merged string
    /// attributes. Empty matchers matches nothing (fail-safe).
    pub fn matches_attrs(&self, attrs: &[(String, String)]) -> bool {
        if self.matchers.is_empty() {
            return false;
        }
        self.matchers
            .iter()
            .all(|(k, v)| attrs.iter().any(|(ak, av)| ak == k && av == v))
    }

    /// Half-open `[window_start_ns, window_end_ns)`; zero on either side is
    /// unset, identical to [`ErasureMatcher::ts_in_window`].
    pub fn ts_in_window(&self, ts_ns: i64) -> bool {
        let after_start = self.window_start_ns == 0 || ts_ns >= self.window_start_ns;
        let before_end = self.window_end_ns == 0 || ts_ns < self.window_end_ns;
        after_start && before_end
    }

    /// Whether this predicate drops a span whose merged attributes are
    /// `attrs`, using its `start_ts_ns` as the event time (query-path parity: the
    /// span query surface passes `start_ts_ns` to `is_erased_span` as
    /// `event_ts_ns`).
    pub fn drops_record(&self, attrs: &[(String, String)], ts_ns: i64) -> bool {
        self.matches_attrs(attrs) && self.ts_in_window(ts_ns)
    }
}

/// Record-derived prefilter: could the bucket's *live* records' actual
/// event-time span, `[min_event_ts_ns, max_event_ts_ns]`, overlap
/// `request`'s event-time window at all? Rejects before the expensive
/// whole-object data GETs `build_rewrite` pays for, but -- unlike a
/// key-derived check -- only after the cheap record-level metadata
/// ([`live_input_event_bounds`]) is in hand, mirroring the sweep's own
/// age/horizon-gate prefilters (`object_age_ns` and friends in `sweep.rs`)
/// in spirit: reject on the cheapest metadata that can answer the question
/// correctly, not the cheapest metadata available at all.
///
/// This deliberately does NOT use `bucket.start_ns()/end_ns()` (the
/// bucket's *ingest*-hour range, derived from the flush-open clock): ingest
/// time and sample event time are decoupled for backfilled or
/// clock-skewed writes, so a windowed request's event-time window can miss
/// a bucket's ingest hour while still matching samples the bucket
/// physically stores. Using ingest bounds here previously produced
/// physical under-erasure that diverged from the query path's scan-time exclusion
/// (which always filters on the real sample `ts_ns`): the query path would
/// correctly hide the matching samples while this prefilter skipped the
/// bucket that should have erased them (a GDPR gap, ADR-0064).
///
/// A windowless request (`window_start_ns == 0 && window_end_ns == 0`) can
/// match a series regardless of when its samples were recorded, so it returns
/// `true` unconditionally, BEFORE the empty-range sentinel below: it overlaps
/// every bucket, including one whose live record set carries no samples at all.
/// That is why the empty-RawL0 case needs the separate caller-side
/// [`is_empty_raw_l0`] guard rather than relying on this prefilter to skip it.
/// The sentinel applies to windowed requests only: a bucket whose live record
/// set carries no samples (`min_event_ts_ns > max_event_ts_ns`, the
/// empty-parts sentinel [`live_input_event_bounds`] returns) has nothing left
/// to physically erase, so a windowed request always returns `false` in that
/// case regardless of the window.
pub fn bucket_may_overlap(
    min_event_ts_ns: i64,
    max_event_ts_ns: i64,
    request: &ErasureRequest,
) -> bool {
    window_overlaps(
        (request.window_start_ns, request.window_end_ns),
        min_event_ts_ns,
        max_event_ts_ns,
    )
}

/// [`bucket_may_overlap`] over a request's `(window_start_ns, window_end_ns)`.
pub(crate) fn window_overlaps(
    (window_start_ns, window_end_ns): (i64, i64),
    min_event_ts_ns: i64,
    max_event_ts_ns: i64,
) -> bool {
    let has_window = window_start_ns != 0 || window_end_ns != 0;
    if !has_window {
        return true;
    }
    if min_event_ts_ns > max_event_ts_ns {
        return false;
    }
    let starts_before_records_end = window_start_ns == 0 || window_start_ns <= max_event_ts_ns;
    let ends_after_records_start = window_end_ns == 0 || window_end_ns > min_event_ts_ns;
    starts_before_records_end && ends_after_records_start
}

/// GET, decode, and key-verify a compaction record (ADR-0010 §7). Duplicated
/// from `sweep.rs`'s private helper of the same shape: that one is not
/// `pub(crate)`, and this module's task scope excludes touching `sweep.rs`.
async fn get_compaction_record(
    store: &dyn ObjectStoreBackend,
    key: &str,
) -> Result<CompactionRecord> {
    let got = store.get(key, GetRange::Full).await?;
    let record = ravel_commit::record::decode_compaction(got.data.as_ref())
        .map_err(|e| MaintainError::Invariant(format!("compaction record decode failed: {e}")))?;
    keys::verify_compaction_record_key(&record, key)?;
    Ok(record)
}

/// GET, decode, validate, and key-verify a rewrite record (ADR-0064 decision
/// 3, ADR-0010 §7). `decode_rewrite` also re-verifies the record's own
/// `input_set_hash` and `superseded_record_key` bucket-match on decode.
/// Duplicated from `sweep.rs`'s private helper for the same reason as
/// [`get_compaction_record`].
async fn get_rewrite_record(store: &dyn ObjectStoreBackend, key: &str) -> Result<RewriteRecord> {
    let got = store.get(key, GetRange::Full).await?;
    let record = erasure::decode_rewrite(got.data.as_ref())
        .map_err(|e| MaintainError::Invariant(format!("rewrite record decode failed: {e}")))?;
    keys::verify_rewrite_record_key(&record, key)?;
    Ok(record)
}

/// One decoded compaction-or-rewrite record present in a bucket's listing,
/// tagged by which it is (the two share `parts`/`created_unix_ns` shape but
/// not a common proto type).
#[derive(Debug, Clone)]
enum LiveRecordBody {
    Compaction(Box<CompactionRecord>),
    Rewrite(Box<RewriteRecord>),
}

impl LiveRecordBody {
    fn parts(&self) -> &[ravel_proto::commit::v1::CompactionPart] {
        match self {
            LiveRecordBody::Compaction(r) => &r.parts,
            LiveRecordBody::Rewrite(r) => &r.parts,
        }
    }

    fn reconstruct_part_key(
        &self,
        part: &ravel_proto::commit::v1::CompactionPart,
    ) -> Result<String> {
        let key = match self {
            LiveRecordBody::Compaction(r) => keys::reconstruct_l1_part_key(r, part)?,
            LiveRecordBody::Rewrite(r) => keys::reconstruct_rewrite_part_key(r, part)?,
        };
        Ok(key)
    }
}

/// Which live generation currently owns a bucket's record set: the one
/// compaction/rewrite record present in the bucket's listing that no other
/// present record supersedes. A rewrite pass only ever needs that generation's
/// own parts to decode. Supersession is the resolver's: a record a rewrite
/// supersedes, directly or down its chain, a record a present version 2
/// compaction record supersedes, and a compaction record a rewrite dominates are
/// all out ([`select_live_record`]).
#[derive(Debug, Clone)]
enum LiveRecord {
    /// The bucket has never been compacted or rewritten: the live set is the
    /// raw L0 inputs in [`BucketListing::commit_keys`].
    RawL0,
    /// `key` is the live compaction/rewrite record, decoded as `body`.
    Existing { key: String, body: LiveRecordBody },
}

/// Resolve [`LiveRecord`] for one bucket listing. [`MaintainError::NoLiveRecord`]
/// / [`MaintainError::MultipleLiveRecords`] fire when the bucket's compaction
/// and rewrite records do not form the resolver's guaranteed
/// exactly-one-live-record chain -- a fatal invariant breach, never silently
/// picked around.
async fn resolve_live_record(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    listing: &BucketListing,
) -> Result<LiveRecord> {
    if listing.compaction_record_keys.is_empty() && listing.rewrite_record_keys.is_empty() {
        return Ok(LiveRecord::RawL0);
    }

    let mut decoded: Vec<(String, LiveRecordBody)> = Vec::new();
    for key in &listing.compaction_record_keys {
        let record = get_compaction_record(store, key).await?;
        decoded.push((key.clone(), LiveRecordBody::Compaction(Box::new(record))));
    }
    for key in &listing.rewrite_record_keys {
        let record = get_rewrite_record(store, key).await?;
        decoded.push((key.clone(), LiveRecordBody::Rewrite(Box::new(record))));
    }
    select_live_record(decoded, &bucket_prefix_for_error(bucket))
}

/// The live record among a bucket's decoded compaction and rewrite records,
/// by the same supersession rules a snapshot resolve applies, through the
/// catalog's shared functions: every record a rewrite supersedes, following
/// its chain through rewrite records and version 2 compaction records
/// ([`ravel_catalog::resolve_rewrite_supersession`]); every compaction record
/// a live rewrite dominates, a version 1 record whose inputs one live rewrite
/// covers or a version 2 record on a superseded or dominated predecessor
/// ([`ravel_catalog::erasure_dominated_compaction_records`]);
/// and every record a present version 2 record supersedes
/// ([`ravel_catalog::select_authoritative_compaction_records`]). A cycle, an
/// over-deep chain, or a version 2 record whose inputs differ from its
/// predecessor's is the catalog's typed error, reported as
/// [`MaintainError::Invariant`]. Overlap losers are not set aside: two
/// compaction records the selector would choose between are still
/// [`MaintainError::MultipleLiveRecords`], since a rewrite of one would leave
/// the other's inputs unerased.
fn select_live_record(
    decoded: Vec<(String, LiveRecordBody)>,
    bucket_prefix: &str,
) -> Result<LiveRecord> {
    let unresolvable = |e: ravel_catalog::CatalogError| {
        MaintainError::Invariant(format!(
            "erasure rewrite: catalog supersession resolution failed for {bucket_prefix}: {e}"
        ))
    };
    let compactions: Vec<(&str, &CompactionRecord)> = decoded
        .iter()
        .filter_map(|(key, body)| match body {
            LiveRecordBody::Compaction(r) => Some((key.as_str(), r.as_ref())),
            LiveRecordBody::Rewrite(_) => None,
        })
        .collect();
    let rewrites: Vec<(&str, &RewriteRecord)> = decoded
        .iter()
        .filter_map(|(key, body)| match body {
            LiveRecordBody::Rewrite(r) => Some((key.as_str(), r.as_ref())),
            LiveRecordBody::Compaction(_) => None,
        })
        .collect();

    let mut superseded: HashSet<String> = HashSet::new();
    let compaction_by_key: HashMap<&str, &CompactionRecord> = compactions.iter().copied().collect();
    let rewrite_by_key: HashMap<&str, &RewriteRecord> = rewrites.iter().copied().collect();
    let mut discard: HashSet<(String, u64, u64)> = HashSet::new();
    for (key, record) in &rewrites {
        ravel_catalog::resolve_rewrite_supersession(
            key,
            record,
            bucket_prefix,
            &compaction_by_key,
            &rewrite_by_key,
            &mut discard,
            &mut superseded,
        )
        .map_err(unresolvable)?;
    }
    let dominated =
        ravel_catalog::erasure_dominated_compaction_records(&compactions, &rewrites, bucket_prefix)
            .map_err(unresolvable)?;
    let candidates: Vec<(&str, &CompactionRecord)> = compactions
        .iter()
        .copied()
        .filter(|(key, _)| !dominated.contains(key))
        .collect();
    let selection = ravel_catalog::select_authoritative_compaction_records(&candidates)
        .map_err(unresolvable)?;
    superseded.extend(dominated.iter().map(|k| (*k).to_string()));
    superseded.extend(selection.superseded().iter().map(|k| (*k).to_string()));

    let mut live: Vec<(String, LiveRecordBody)> = decoded
        .into_iter()
        .filter(|(key, _)| !superseded.contains(key.as_str()))
        .collect();

    match live.len() {
        1 => {
            let (key, body) = live.remove(0);
            Ok(LiveRecord::Existing { key, body })
        }
        0 => Err(MaintainError::NoLiveRecord {
            bucket_prefix: bucket_prefix.to_string(),
            live_count: 0,
        }),
        _ => Err(MaintainError::MultipleLiveRecords {
            bucket_prefix: bucket_prefix.to_string(),
            live_keys: live.into_iter().map(|(k, _)| k).collect(),
        }),
    }
}

fn bucket_prefix_for_error(bucket: &Bucket) -> String {
    keys::commit_shard_hour_prefix(
        &bucket.tenant_hash,
        bucket.signal,
        bucket.shard,
        bucket.ingest_hour_bucket,
    )
    .unwrap_or_else(|_| "<unreconstructable bucket prefix>".to_string())
}

/// Every object key in a bucket's listing that legal hold might name: the L0
/// commit records and any existing compaction or rewrite record. It does not
/// test the tombstone slot: both callers, `erasure_rewrite_bucket` and
/// `served_set_answer`, return before it for a tombstoned bucket. A rewrite
/// pass must check all of those keys before its first GET of segment/part
/// bytes, not just the live record's own key, because
/// [`crate::legal_hold::LegalHoldCheck`] holds by *prefix* (ADR tenant/shard
/// scoping) rather than by a specific live-record key, and a
/// superseded-but-still-listed key is exactly the kind of leftover a hold is
/// meant to still catch during the hold window.
fn bucket_is_held(listing: &BucketListing, lease: &dyn LeaseCheck) -> bool {
    listing.commit_keys.iter().any(|k| lease.is_protected(k))
        || listing
            .compaction_record_keys
            .iter()
            .any(|k| lease.is_protected(k))
        || listing
            .rewrite_record_keys
            .iter()
            .any(|k| lease.is_protected(k))
}

/// A bucket's live record set, resolved (via [`resolve_live_record`]) down
/// to whatever cheap per-record metadata already carries real event-time
/// bounds -- stopping short of the per-input catalog fetch
/// [`load_live_catalogs_and_target`] pays for, so [`erasure_rewrite_bucket`]
/// can apply [`bucket_may_overlap`] and bail out before that heavier GET.
#[derive(Debug)]
enum LiveInputs {
    /// The bucket has never been compacted or rewritten: every raw L0
    /// input's own decoded [`ravel_commit::record`] (a small, already-GET
    /// metadata object, not the segment data object it names).
    RawL0(Vec<crate::read::InputRecord>),
    /// `key` is the live compaction/rewrite record, decoded as `body`; its
    /// `parts()` already carry each part's `min_event_ts_ns`/
    /// `max_event_ts_ns` (`ravel_proto::commit::v1::CompactionPart`).
    Existing { key: String, body: LiveRecordBody },
}

/// Resolve [`LiveInputs`], paying for the small per-record metadata GET
/// (raw L0 commit records, or the single already-required compaction/rewrite
/// record) but not yet the larger per-input catalog fetch.
async fn resolve_live_inputs(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    listing: &BucketListing,
    concurrency: usize,
) -> Result<LiveInputs> {
    match resolve_live_record(store, bucket, listing).await? {
        LiveRecord::RawL0 => {
            // ADR-4561 R4: a late commit record is not an input of the rewrite.
            let inputs = crate::read::load_inputs(
                store,
                bucket,
                &listing.planning_commit_keys(),
                concurrency,
            )
            .await?;
            Ok(LiveInputs::RawL0(inputs))
        }
        LiveRecord::Existing { key, body } => Ok(LiveInputs::Existing { key, body }),
    }
}

/// `[min_event_ts_ns, max_event_ts_ns]` spanning every record in `live` --
/// the real event-time bounds [`bucket_may_overlap`]'s GDPR fix needs,
/// since ingest hour and event time are decoupled for backfilled or
/// clock-skewed samples. An empty live record set (a bucket rewritten down
/// to zero parts) returns the `min > max` empty-range sentinel
/// [`bucket_may_overlap`] treats as "nothing here to overlap."
fn live_input_event_bounds(live: &LiveInputs) -> (i64, i64) {
    let mut min_event_ts_ns = i64::MAX;
    let mut max_event_ts_ns = i64::MIN;
    match live {
        LiveInputs::RawL0(inputs) => {
            for input in inputs {
                min_event_ts_ns = min_event_ts_ns.min(input.record.min_event_ts_ns);
                max_event_ts_ns = max_event_ts_ns.max(input.record.max_event_ts_ns);
            }
        }
        LiveInputs::Existing { body, .. } => {
            for part in body.parts() {
                min_event_ts_ns = min_event_ts_ns.min(part.min_event_ts_ns);
                max_event_ts_ns = max_event_ts_ns.max(part.max_event_ts_ns);
            }
        }
    }
    (min_event_ts_ns, max_event_ts_ns)
}

/// Whether the bucket's live input set is an empty RawL0 set: zero L0 commit
/// records and nothing ever compacted or rewritten. This is the one shape that
/// would feed an empty `inputs` with no `superseded_record_key` into
/// [`erasure::compute_rewrite_input_set_hash`], which panics on that caller
/// contract violation. A windowless request overlaps every bucket with any
/// live record ([`bucket_may_overlap`] short-circuits to `true` before its
/// `min > max` empty sentinel), so without this check such a request against an
/// empty RawL0 bucket reaches the hash with nothing to erase. A
/// [`LiveInputs::Existing`] set always supersedes a non-empty record key, so it
/// never hits that panic regardless of how many parts it carries.
fn is_empty_raw_l0(live: &LiveInputs) -> bool {
    matches!(live, LiveInputs::RawL0(inputs) if inputs.is_empty())
}

/// A bucket's live [`RewriteRecord`], its key, and the request ids its `drops`
/// name; `None` when the live record is raw L0 or a compaction record.
fn live_rewrite_record(live: &LiveInputs) -> Option<(&str, &RewriteRecord, HashSet<&str>)> {
    let LiveInputs::Existing {
        key,
        body: LiveRecordBody::Rewrite(record),
    } = live
    else {
        return None;
    };
    let named = record.drops.iter().map(|d| d.request_id.as_str()).collect();
    Some((key.as_str(), record.as_ref(), named))
}

/// HEAD the parts a bucket's live rewrite record names, in record order,
/// before [`erasure_rewrite_bucket`] filters the pending requests by overlap.
/// The first absent one is [`MaintainError::RewriteLiveRecordPartMissing`]; any
/// other HEAD error propagates as [`MaintainError::Store`].
///
/// Cost: one HEAD per part the record names when all are present, on each pass
/// that resolves a live rewrite record whose `drops` name at least one pending
/// request. Any other bucket pays nothing here.
async fn check_live_rewrite_parts_present(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    record_key: &str,
    record: &RewriteRecord,
) -> Result<()> {
    for part in &record.parts {
        let part_key = keys::reconstruct_rewrite_part_key(record, part)?;
        match store.head(&part_key).await {
            Ok(_) => {}
            Err(StoreError::NotFound) => {
                return Err(MaintainError::RewriteLiveRecordPartMissing {
                    bucket: bucket_prefix_for_error(bucket),
                    record_key: record_key.to_string(),
                    part_key,
                });
            }
            Err(e) => return Err(MaintainError::Store(e)),
        }
    }
    Ok(())
}

/// Resolve `live` down to both the [`InputCatalog`]s [`build_rewrite`]
/// decodes and the [`RewriteSupersession`] target the eventual
/// `RewriteRecord` names: the raw L0 inputs' own catalogs plus their
/// identities if the bucket was never compacted, or the live
/// compaction/rewrite record's own parts' catalogs plus its own key
/// otherwise. A part's runs are loaded with a zero triple: [`build_rewrite`]
/// restamps each from the part's own stored catalog
/// ([`RunProvenance::Stored`]), since a part's runs keep the provenance of the
/// writes they came from, not the record's.
async fn load_live_catalogs_and_target(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    live: LiveInputs,
) -> Result<(Vec<InputCatalog>, RewriteSupersession)> {
    match live {
        LiveInputs::RawL0(inputs) => {
            // `buffered`, not `buffer_unordered`: the catalogs stay aligned
            // one-to-one with `inputs` in canonical order (the merge's
            // tie-break depends on it) while `input_read_concurrency` loads
            // are in flight. Futures are built in a plain loop, not a
            // `.map()` closure, for the reason `crate::rewrite` documents.
            let mut pending = Vec::with_capacity(inputs.len());
            for input in &inputs {
                pending.push(crate::read::load_input_catalog(store, config, input));
            }
            let catalogs: Vec<InputCatalog> = stream_iter(pending)
                .buffered(config.input_read_concurrency.max(1))
                .try_collect()
                .await?;
            let identities = inputs
                .iter()
                .map(|i| CompactionInputIdentity {
                    writer_id: i.record.writer_id.clone(),
                    writer_epoch: i.record.writer_epoch,
                    writer_seq: i.record.writer_seq,
                })
                .collect();
            Ok((catalogs, RewriteSupersession::RawL0(identities)))
        }
        LiveInputs::Existing { key, body } => {
            let mut catalogs = Vec::with_capacity(body.parts().len());
            for part in body.parts() {
                let object_key = body.reconstruct_part_key(part)?;
                let catalog =
                    crate::read::load_catalog_from_object(store, config, object_key, 0, 0, 0)
                        .await?;
                catalogs.push(catalog);
            }
            Ok((catalogs, RewriteSupersession::Existing(key)))
        }
    }
}

/// Resolve `live` down to the object keys [`build_rewrite_logs`] /
/// [`build_rewrite_spans`] read and the [`RewriteSupersession`] target the
/// eventual `RewriteRecord` names -- the LOGS/SPANS sibling of
/// [`load_live_catalogs_and_target`], stopping short of that function's
/// per-run [`InputCatalog`] fetch because neither logs nor spans has an RSEG
/// per-run catalog to build. What each driver then does with the keys differs:
/// logs hand them to `rlog::load_catalogs_by_key` for a block-streaming merge,
/// spans still GET each object whole.
fn live_input_object_keys_and_target(
    live: LiveInputs,
) -> Result<(Vec<String>, RewriteSupersession)> {
    match live {
        LiveInputs::RawL0(inputs) => {
            let object_keys = inputs
                .iter()
                .map(|i| keys::reconstruct_data_key(&i.record).map_err(MaintainError::from))
                .collect::<Result<Vec<_>>>()?;
            let identities = inputs
                .iter()
                .map(|i| CompactionInputIdentity {
                    writer_id: i.record.writer_id.clone(),
                    writer_epoch: i.record.writer_epoch,
                    writer_seq: i.record.writer_seq,
                })
                .collect();
            Ok((object_keys, RewriteSupersession::RawL0(identities)))
        }
        LiveInputs::Existing { key, body } => {
            let object_keys = body
                .parts()
                .iter()
                .map(|p| body.reconstruct_part_key(p))
                .collect::<Result<Vec<_>>>()?;
            Ok((object_keys, RewriteSupersession::Existing(key)))
        }
    }
}

/// One pending erasure request whose prefilter overlaps the bucket being
/// rewritten, paired with the label/window matcher built from its predicate.
/// ADR-0064 §4's "sibling case" rule requires every request in this slice --
/// not just the one that triggered the rewrite -- to end up with a `drops[]`
/// entry in the resulting `RewriteRecord`, even `dropped_count: 0` if nothing
/// in this bucket happened to match that particular request. Callers (the
/// driver) are responsible for building this batch once per bucket,
/// covering every pending request whose [`bucket_may_overlap`] prefilter
/// passed, never one request at a time.
#[derive(Debug, Clone)]
pub struct ApplicableRequest {
    pub request_id: String,
    pub matcher: ErasureMatcher,
}

/// [`ApplicableRequest`]'s LOGS sibling: same batching contract (every
/// prefilter-overlapping pending request, never one call per request), paired
/// with a [`LogErasureMatcher`] instead.
#[derive(Debug, Clone)]
pub struct ApplicableLogRequest {
    pub request_id: String,
    pub matcher: LogErasureMatcher,
}

/// [`ApplicableRequest`]'s SPANS sibling: same batching contract, paired with
/// a [`SpanErasureMatcher`] instead.
#[derive(Debug, Clone)]
pub struct ApplicableSpanRequest {
    pub request_id: String,
    pub matcher: SpanErasureMatcher,
}

/// Fetch every distinct input object referenced by `catalogs` exactly once,
/// whole (`GetRange::Full`). A rewrite pass may need to decode any run of any
/// series against any matcher, so range-fetching individual pages
/// (`build.rs`'s coalesced-batch machinery) would save bytes but not GETs for
/// anything but a very wide bucket; the "single whole-object GET" scope
/// reduction documented at the top of this module is what keeps this
/// function this simple.
async fn fetch_whole_objects(
    store: &dyn ObjectStoreBackend,
    catalogs: &[InputCatalog],
) -> Result<HashMap<String, Bytes>> {
    let mut out = HashMap::new();
    for catalog in catalogs {
        if out.contains_key(&catalog.object_key) {
            continue;
        }
        let got = store.get(&catalog.object_key, GetRange::Full).await?;
        out.insert(catalog.object_key.clone(), got.data);
    }
    Ok(out)
}

/// Bounds-checked zero-copy slice of an absolute `(offset, len)` page range
/// out of a whole fetched object. Overflowing or overrunning range math is a
/// corrupt or truncated input, surfaced as a typed [`MaintainError::Segment`]
/// error -- never a panic (CLAUDE.md invariant), and never silently clamped.
fn slice_whole(whole: &Bytes, range: (u64, u64)) -> Result<Bytes> {
    let (offset, len) = range;
    let end = offset.checked_add(len).ok_or(MaintainError::Segment(
        ravel_segment::SegmentError::Truncated,
    ))?;
    let offset = usize::try_from(offset)
        .map_err(|_| MaintainError::Segment(ravel_segment::SegmentError::Truncated))?;
    let end_usize = usize::try_from(end)
        .map_err(|_| MaintainError::Segment(ravel_segment::SegmentError::Truncated))?;
    if end_usize > whole.len() {
        return Err(MaintainError::Segment(
            ravel_segment::SegmentError::Truncated,
        ));
    }
    Ok(whole.slice(offset..end_usize))
}

/// One run's dedup provenance as its part's own catalog stores it.
struct StoredRun {
    created_unix_ns: i64,
    writer_epoch: u64,
    writer_seq: u64,
    samples: Option<Vec<SampleProvenance>>,
}

/// Every run's stored dedup provenance in a whole fetched part, keyed by series
/// id, runs in catalog order ([`RunProvenance::Stored`]).
fn stored_run_provenance(object: &Bytes) -> Result<HashMap<[u8; 16], Vec<StoredRun>>> {
    let limits = ReaderLimits::default();
    let loc = open_from_full(object, limits)?;
    let entries = decode_catalog_v5(&loc.footer, loc.version, object, limits)?;
    Ok(entries
        .into_iter()
        .map(|entry| {
            let mut columns = entry.per_sample_provenance.into_iter();
            let runs = entry
                .runs
                .iter()
                .map(|run| StoredRun {
                    created_unix_ns: run.created_unix_ns,
                    writer_epoch: run.writer_epoch,
                    writer_seq: run.writer_seq,
                    samples: columns.next().flatten(),
                })
                .collect();
            (entry.entry.series_id.0, runs)
        })
        .collect())
}

/// The per-sample provenance column for the survivors of a filtered run, whose
/// original in-page indexes are `kept` out of `decoded` samples. A run with a
/// column keeps each survivor's entry. A run without one keeps none when
/// nothing was dropped, and otherwise gets a column of its run-wide triple
/// plus each survivor's original index: after a drop, array position no
/// longer reconstructs the fourth element of the dedup key.
fn survivor_provenance(
    run: &RunPlan,
    column: Option<&Vec<SampleProvenance>>,
    kept: &[usize],
    decoded: usize,
) -> Result<Option<Vec<SampleProvenance>>> {
    match column {
        Some(column) => {
            if column.len() != decoded {
                return Err(MaintainError::Invariant(format!(
                    "a run's provenance column holds {} entries for {decoded} samples",
                    column.len()
                )));
            }
            Ok(Some(kept.iter().map(|&i| column[i]).collect()))
        }
        None if kept.len() == decoded => Ok(None),
        None => kept
            .iter()
            .map(|&i| {
                Ok(SampleProvenance {
                    created_unix_ns: run.created_unix_ns,
                    writer_epoch: run.writer_epoch,
                    writer_seq: run.writer_seq,
                    in_page_index: u32::try_from(i).map_err(|_| {
                        MaintainError::Invariant("run sample index exceeds u32".into())
                    })?,
                })
            })
            .collect::<Result<Vec<_>>>()
            .map(Some),
    }
}

/// The run-wide triple of a filtered run: the minimum over its survivors' keys
/// when it carries a column, as `build.rs`'s `merged_run_prefix` stamps a
/// merged run, so a writer whose samples were all erased no longer names it.
/// A run without a column keeps its own.
fn survivor_run_prefix(
    run: &RunPlan,
    provenance: Option<&Vec<SampleProvenance>>,
) -> (i64, u64, u64) {
    provenance
        .and_then(|column| {
            column
                .iter()
                .map(|p| (p.created_unix_ns, p.writer_epoch, p.writer_seq))
                .min()
        })
        .unwrap_or((run.created_unix_ns, run.writer_epoch, run.writer_seq))
}

/// Copy one run's TS and VAL-or-HIST pages verbatim (no decode) out of its
/// whole fetched object. Used for a run whose series matches no applicable
/// request's labels at all: every sample survives, so there is nothing to
/// filter and no reason to pay for a decode/re-encode round trip.
fn copy_run_verbatim(object: &Bytes, run: &RunPlan) -> Result<RunInputV4> {
    let ts_page = slice_whole(object, run.ts_abs)?.to_vec();
    let page = slice_whole(object, run.page_abs)?.to_vec();
    let value_page = match run.kind {
        ValueKind::Scalar | ValueKind::DeltaScalar => RunValuePageV4::Scalar(page),
        ValueKind::Histogram | ValueKind::DeltaHistogram => RunValuePageV4::Histogram(page),
    };
    Ok(RunInputV4 {
        created_unix_ns: run.created_unix_ns,
        writer_epoch: run.writer_epoch,
        writer_seq: run.writer_seq,
        min_ts_ns: run.min_ts_ns,
        max_ts_ns: run.max_ts_ns,
        sample_count: run.sample_count,
        ts_page,
        value_page,
    })
}

/// The first applicable request (in `requests`' fixed order) whose matcher
/// drops the sample at `(labels, ts_ns)`, if any. First-match-wins: a sample
/// matched by more than one pending request is attributed to whichever
/// request comes first in the batch, which is an arbitrary but stable and
/// deterministic tie-break -- the sample is dropped from the output exactly
/// once either way, which is all the conservation gate checks.
fn first_dropping_request(
    applicable: &[usize],
    requests: &[ApplicableRequest],
    labels: &LabelSet,
    ts_ns: i64,
) -> Option<usize> {
    applicable
        .iter()
        .copied()
        .find(|&i| requests[i].matcher.drops_sample(labels, ts_ns))
}

/// Result of building one bucket's rewrite: the survivor parts (possibly none:
/// "parts may be empty" is explicitly legal per the `RewriteRecord` proto when
/// every live record was dropped in full), the
/// sample counts [`MaintainError::ErasureConservationViolation`]'s gate
/// checks, and the `drops[]` entries for every request in the input batch
/// (including `dropped_count: 0` ones, ADR-0064 §4).
///
/// `exemplars_kept`/`exemplars_dropped` are an additive exemplar-disposition
/// report, deliberately SEPARATE from the sample conservation gate: exemplars
/// are not samples, so they never enter that gate's arithmetic (ADR-0064
/// decision 3 point 4 counts samples only). They exist so a regression that
/// silently drops or silently retains exemplars moves a visible figure --
/// the round-one over-retention was silent precisely because nothing counted
/// exemplars. Always zero on the logs/spans build paths, which carry no
/// metrics-style exemplar section.
///
/// `count_index` is the logs output's built count index with its parts' block
/// counts, when the merge built one; metrics and spans builds carry none.
#[derive(Debug)]
pub struct RewriteBuild {
    pub parts: Vec<BuiltPart>,
    pub input_sample_count: u64,
    pub output_sample_count: u64,
    pub drops: Vec<RewriteDrop>,
    pub exemplars_kept: u64,
    pub exemplars_dropped: u64,
    pub count_index: Option<OutputCountIndex>,
}

/// Decode-filter-reencode one bucket's live record set against every
/// applicable request's matcher in one pass. `requests` MUST already be every
/// pending request whose prefilter overlaps this bucket (ADR-0064 §4's
/// "sibling case": batched once per bucket by the caller, never once per
/// request), so every one gets a `drops[]` entry from this single call, even
/// a zero one.
///
/// A run whose series matches no applicable request's labels is copied
/// verbatim ([`copy_run_verbatim`]), no decode needed. A run whose series
/// does match at least one request's labels is fully decoded via
/// [`ravel_segment::decode_run_pages_soa`] /
/// [`ravel_segment::decode_run_histogram_pages`], every sample is tested
/// against every applicable matcher, survivors are re-encoded via
/// [`ravel_segment::encode_run_v4`], and a run with zero survivors is
/// dropped from the output entirely (never emitted as an empty run). A
/// series with zero surviving runs is likewise dropped from the output
/// series list.
///
/// Series are grouped by id and value kind, as compaction groups them
/// (ADR-0716 decision 2). A request matches on labels, which a series' kinds
/// share, so it drops matching samples of every kind. The output is one part
/// per layer of the surviving builds ([`order_by_layer`]): one part, and one
/// more for each further kind some series survives in.
///
/// Every surviving sample keeps its dedup key, taken from where `provenance`
/// says: each output run carries its input run's triple and, when the input
/// run has one, the per-sample provenance column filtered to the survivors
/// ([`survivor_provenance`]). A filtered run with a column takes the minimum of
/// its survivors' keys as its triple ([`survivor_run_prefix`]).
pub async fn build_rewrite(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    config: &CompactorConfig,
    catalogs: &[InputCatalog],
    requests: &[ApplicableRequest],
    input_set_hash: &[u8; 32],
    provenance: RunProvenance,
) -> Result<RewriteBuild> {
    let whole = fetch_whole_objects(store, catalogs).await?;
    let limits = ReaderLimits::default();
    let stored = match provenance {
        RunProvenance::CommitRecord => catalogs.iter().map(|_| None).collect::<Vec<_>>(),
        RunProvenance::Stored => catalogs
            .iter()
            .map(|c| {
                let object = whole.get(&c.object_key).ok_or_else(|| {
                    MaintainError::Invariant(format!("no fetched object for {}", c.object_key))
                })?;
                stored_run_provenance(object).map(Some)
            })
            .collect::<Result<Vec<_>>>()?,
    };

    let mut input_sample_count: u64 = 0;
    let mut output_sample_count: u64 = 0;
    let mut dropped_counts = vec![0u64; requests.len()];

    // Group every series across every input catalog before encoding, with
    // build.rs::build_parts's own grouping (canonical input order, then each
    // object's own run order). A sealed bucket's live RawL0 input set is
    // normally >=2 commits sharing a series_id -- every metrics flush is its
    // own L0 commit repeating the same series -- so one output series per
    // (catalog, series) pair would repeat a series_id inside a part, which the
    // writer refuses with `DuplicateSeriesId`.
    let by_series = group_by_series_and_kind(catalogs)?;

    // The builds that keep at least one run.
    let mut survivors: Vec<(SeriesKindKey, SeriesInputV7)> = Vec::with_capacity(by_series.len());

    // Per-series labels and applicable-request set, keyed by series_id, so the
    // exemplar carry-forward below can run the SAME per-record matcher the
    // sample loop uses ([`first_dropping_request`]) against an exemplar's own
    // series labels. `ExemplarInput` carries only `series_id`, not labels, so
    // this is the resolution the exemplar filter reuses rather than deriving a
    // second matching path. Gated on the exemplars' own series ids (not a
    // whole-bucket "any exemplars" flag): a bucket can carry thousands of
    // series with one exemplar naming just one of them, and this map is
    // otherwise a `LabelSet`/applicable-set clone per series the exemplar
    // filter never consults.
    let exemplar_series: HashSet<[u8; 16]> = catalogs
        .iter()
        .flat_map(|c| c.exemplars.iter())
        .map(|e| e.series_id.0)
        .collect();
    let mut series_meta: HashMap<[u8; 16], (LabelSet, Vec<usize>)> = HashMap::new();

    for (key, contributions) in by_series {
        let Some(&(_, first)) = contributions.first() else {
            continue;
        };
        let series_id = first.series_id;
        let labels = LabelSet::clone(&first.labels);

        let applicable: Vec<usize> = requests
            .iter()
            .enumerate()
            .filter(|(_, r)| r.matcher.matches_labels(&labels))
            .map(|(i, _)| i)
            .collect();

        if exemplar_series.contains(&series_id.0) {
            series_meta.insert(series_id.0, (labels.clone(), applicable.clone()));
        }

        let mut runs_out = Vec::new();
        for (idx, series) in &contributions {
            let catalog = &catalogs[*idx];
            let object = whole.get(&catalog.object_key).ok_or_else(|| {
                MaintainError::Invariant(format!("no fetched object for {}", catalog.object_key))
            })?;
            let stored_runs = match &stored[*idx] {
                None => None,
                Some(by_series) => Some(
                    by_series
                        .get(&series_id.0)
                        .filter(|runs| runs.len() == series.runs.len())
                        .ok_or_else(|| {
                            MaintainError::Invariant(format!(
                                "stored catalog of {} disagrees with its loaded catalog \
                                 for series {}",
                                catalog.object_key,
                                hex::encode(series_id.0)
                            ))
                        })?,
                ),
            };
            for (run_index, run) in series.runs.iter().enumerate() {
                let (run, column) = match stored_runs {
                    None => (Cow::Borrowed(run), None),
                    Some(runs) => {
                        let s = &runs[run_index];
                        let restamped = RunPlan {
                            created_unix_ns: s.created_unix_ns,
                            writer_epoch: s.writer_epoch,
                            writer_seq: s.writer_seq,
                            ..run.clone()
                        };
                        (Cow::Owned(restamped), s.samples.as_ref())
                    }
                };
                let run = run.as_ref();
                input_sample_count = input_sample_count
                    .checked_add(u64::from(run.sample_count))
                    .ok_or_else(|| {
                        MaintainError::Invariant(
                            "input_sample_count sum overflowed u64".to_string(),
                        )
                    })?;

                if applicable.is_empty() {
                    output_sample_count = output_sample_count
                        .checked_add(u64::from(run.sample_count))
                        .ok_or_else(|| {
                            MaintainError::Invariant(
                                "output_sample_count sum overflowed u64".to_string(),
                            )
                        })?;
                    runs_out.push(RunInputV7 {
                        run: copy_run_verbatim(object, run)?,
                        provenance: column.cloned(),
                    });
                    continue;
                }

                let ts_page = slice_whole(object, run.ts_abs)?;
                let val_page = slice_whole(object, run.page_abs)?;
                let entry = RunEntry {
                    created_unix_ns: run.created_unix_ns,
                    writer_epoch: run.writer_epoch,
                    writer_seq: run.writer_seq,
                    sample_count: run.sample_count,
                    min_ts_ns: run.min_ts_ns,
                    max_ts_ns: run.max_ts_ns,
                    ts_page: (0, 0),
                    val_page: (0, 0),
                    hist_page: (0, 0),
                };

                match run.kind {
                    ValueKind::Scalar | ValueKind::DeltaScalar => {
                        let mut scratch = Vec::new();
                        let mut timestamps = Vec::new();
                        let mut values = Vec::new();
                        decode_run_pages_soa(
                            &series_id,
                            &entry,
                            ts_page.as_ref(),
                            val_page.as_ref(),
                            limits,
                            &mut scratch,
                            &mut timestamps,
                            &mut values,
                        )?;
                        let decoded = timestamps.len();
                        let mut survivors = Vec::with_capacity(decoded);
                        let mut kept = Vec::with_capacity(decoded);
                        for (in_page_index, (ts, value)) in
                            timestamps.into_iter().zip(values).enumerate()
                        {
                            match first_dropping_request(&applicable, requests, &labels, ts) {
                                // Mutant lifecycle/rewrite-keeps-erased-records
                                // (ADR-4326): keep the erased sample in the
                                // output instead of dropping it. The counts-only
                                // conservation gate still passes (nothing is
                                // dropped, so output == input); only the
                                // output-content invariant catches it.
                                Some(i)
                                    if !ravel_invariant::inv_mutant!(
                                        "lifecycle/rewrite-keeps-erased-records"
                                    ) =>
                                {
                                    dropped_counts[i] += 1
                                }
                                _ => {
                                    survivors.push(Sample { ts_ns: ts, value });
                                    kept.push(in_page_index);
                                }
                            }
                        }
                        if !survivors.is_empty() {
                            output_sample_count = output_sample_count
                                .checked_add(survivors.len() as u64)
                                .ok_or_else(|| {
                                    MaintainError::Invariant(
                                        "output_sample_count sum overflowed u64".to_string(),
                                    )
                                })?;
                            let provenance = survivor_provenance(run, column, &kept, decoded)?;
                            let (created, epoch, seq) =
                                survivor_run_prefix(run, provenance.as_ref());
                            runs_out.push(RunInputV7 {
                                run: encode_run_v4(
                                    &series_id,
                                    created,
                                    epoch,
                                    seq,
                                    &SeriesValues::Scalar(survivors),
                                )?,
                                provenance,
                            });
                        }
                    }
                    ValueKind::Histogram | ValueKind::DeltaHistogram => {
                        let samples = decode_run_histogram_pages(
                            &series_id,
                            &entry,
                            ts_page.as_ref(),
                            val_page.as_ref(),
                            limits,
                        )?;
                        let decoded = samples.len();
                        let mut survivors = Vec::with_capacity(decoded);
                        let mut kept = Vec::with_capacity(decoded);
                        for (in_page_index, s) in samples.into_iter().enumerate() {
                            match first_dropping_request(&applicable, requests, &labels, s.ts_ns) {
                                // Mutant lifecycle/rewrite-keeps-erased-records:
                                // keep the erased histogram sample in the output.
                                Some(i)
                                    if !ravel_invariant::inv_mutant!(
                                        "lifecycle/rewrite-keeps-erased-records"
                                    ) =>
                                {
                                    dropped_counts[i] += 1
                                }
                                _ => {
                                    survivors.push(s);
                                    kept.push(in_page_index);
                                }
                            }
                        }
                        if !survivors.is_empty() {
                            output_sample_count = output_sample_count
                                .checked_add(survivors.len() as u64)
                                .ok_or_else(|| {
                                    MaintainError::Invariant(
                                        "output_sample_count sum overflowed u64".to_string(),
                                    )
                                })?;
                            let provenance = survivor_provenance(run, column, &kept, decoded)?;
                            let (created, epoch, seq) =
                                survivor_run_prefix(run, provenance.as_ref());
                            runs_out.push(RunInputV7 {
                                run: encode_run_v4(
                                    &series_id,
                                    created,
                                    epoch,
                                    seq,
                                    &SeriesValues::Histogram(survivors),
                                )?,
                                provenance,
                            });
                        }
                    }
                }
            }
        }

        if !runs_out.is_empty() {
            survivors.push((
                key,
                SeriesInputV7 {
                    series_id,
                    labels,
                    value_kind: first.kind,
                    runs: runs_out,
                },
            ));
        }
    }

    // One output part per layer, and the part each surviving build is in.
    let layer_starts = order_by_layer(&mut survivors, |(key, _)| *key);
    let mut batches: Vec<RewriteBatch> = Vec::with_capacity(layer_starts.len() + 1);
    let mut surviving_builds: BTreeMap<SeriesKindKey, usize> = BTreeMap::new();
    for (index, (key, series)) in survivors.into_iter().enumerate() {
        if batches.is_empty() || layer_starts.binary_search(&index).is_ok() {
            batches.push(RewriteBatch::default());
        }
        surviving_builds.insert(key, batches.len() - 1);
        if let Some(batch) = batches.last_mut() {
            batch.series.push(series);
        }
    }

    // Carry exemplars forward, but subject to the SAME per-record erasure test
    // the sample loop applies (ADR-0064 §4: every live segment and derived
    // dataset must be free of matching records). An exemplar section rides
    // inside the segment and is rewritten with it (ADR-0064:359), so an
    // exemplar whose own `ts_ns` and series labels a request matches is an
    // erased record and MUST be dropped -- including an exemplar on a series
    // that only PARTIALLY survives (a windowed request drops only its in-window
    // samples, leaving the series in the output). A series-level survival
    // test would carry every such in-window exemplar forward verbatim, value,
    // trace_id, span_id and attrs, which is an unrecoverable leak: ADR-0064 §2's
    // query-time exclusion filter applies only while the request's `.dreq` is
    // pending, and §5 releases that `.dreq` once erasure completes (its `.done`
    // is written, the protection horizon has elapsed, and no superseded input
    // is still resolvable), after which nothing filters the carried-forward
    // record at query time.
    //
    // An exemplar is kept only when BOTH hold:
    //   1. its series survives into the output in some kind. The writer
    //      rejects an exemplar naming a series absent from its part
    //      (`WriteError::ExemplarUnknownSeries`), so it goes to a part that
    //      carries the series: the one with the build of the kind the
    //      exemplar's own input records for it, whose time bounds cover that
    //      kind's samples, and when that build is fully erased the one with the
    //      lowest surviving kind; and
    //   2. no request drops the exemplar itself, tested per-exemplar via
    //      [`first_dropping_request`] against the exemplar's own `ts_ns` and its
    //      own series labels resolved through `series_meta` (the same resolution
    //      driving the sample loop, never a re-derived window check).
    //
    // An exemplar of a series its own input does not list is a corrupt input
    // and fails the rewrite, as it fails a compaction: nothing is published, so
    // the record is neither retained as if it were checked nor counted as
    // erased. Records are cloned rather than moved because `catalogs`
    // is borrowed; read.rs bounds each input's exemplar set to the
    // catalog-metadata memory term, so one copy stays inside that bound.
    //
    // Tally kept vs dropped exemplars; see `RewriteBuild`'s doc for why this is
    // additive and separate from the sample conservation gate.
    let mut exemplars_kept: u64 = 0;
    let mut exemplars_dropped: u64 = 0;
    let input_exemplars = catalogs
        .iter()
        .flat_map(|catalog| catalog.exemplars.iter().map(move |e| (catalog, e)));
    for (catalog, e) in input_exemplars {
        let source = catalog.exemplar_merge_key(&e.series_id)?;
        let (labels, applicable) = series_meta.get(&e.series_id.0).ok_or_else(|| {
            MaintainError::Invariant(format!(
                "no labels resolved for exemplar series {}",
                e.series_id.to_hex()
            ))
        })?;
        let erased = first_dropping_request(applicable, requests, labels, e.ts_ns).is_some();
        let of_series = (source.0, u8::MIN)..=(source.0, u8::MAX);
        let batch = surviving_builds
            .get(&source)
            .or_else(|| {
                surviving_builds
                    .range(of_series)
                    .next()
                    .map(|(_, index)| index)
            })
            .and_then(|&index| batches.get_mut(index));
        match batch {
            Some(batch) if !erased => {
                exemplars_kept += 1;
                batch.exemplars_kept += 1;
                batch.exemplars.push(e.clone());
            }
            _ => exemplars_dropped += 1,
        }
    }

    let mut parts = Vec::with_capacity(batches.len());
    for batch in batches {
        let part_index = u32::try_from(parts.len())
            .map_err(|_| MaintainError::Invariant("RSEG part index exceeds u32".into()))?;
        parts.push(build_rewrite_part(
            bucket,
            config,
            input_set_hash,
            part_index,
            batch,
        )?);
    }

    let drops = requests
        .iter()
        .zip(dropped_counts)
        .map(|(r, dropped_count)| RewriteDrop {
            request_id: r.request_id.clone(),
            dropped_count,
        })
        .collect();

    Ok(RewriteBuild {
        parts,
        input_sample_count,
        output_sample_count,
        drops,
        exemplars_kept,
        exemplars_dropped,
        count_index: None,
    })
}

/// One metrics rewrite output part before it is encoded.
#[derive(Default)]
struct RewriteBatch {
    /// The surviving builds of one layer, in series-id order.
    series: Vec<SeriesInputV7>,
    /// The surviving exemplars placed on those builds.
    exemplars: Vec<ExemplarInput>,
    /// [`build_rewrite`]'s own tally of `exemplars`, which
    /// [`build_rewrite_part`] checks the vector against.
    exemplars_kept: u64,
}

/// Encode one batch of surviving series into an RSEG output part, mirroring
/// `build.rs`'s private `flush_part` (`level: 1`, the compaction convention).
/// Ingest bounds are zeroed: they describe the original *ingest-time* window
/// (`min_ingest_ts_ns`/`max_ingest_ts_ns`, carried only by raw L0 commit
/// records), which a rewrite's live input may not have at all when it is
/// itself an L1/rewrite part, and no query-correctness path reads a
/// compaction/rewrite part's ingest bounds (they gate ingest-time admission,
/// not query results) -- a transparent scope reduction covering ingest bounds
/// only.
///
/// The batch's exemplars are surviving input exemplars, already filtered by
/// [`build_rewrite`] against the erasure predicate (ADR-0064 §4) and to series
/// the batch carries; `write_v7_with_provenance` resolves each record's
/// `series_index` against this part's own SERIES_IDS ordering, and stores the
/// per-sample provenance column of every run that carries one.
///
/// `exemplars_kept` is tallied separately from `exemplars.len()` so a caller
/// that starts passing the wrong vector here (a hardcoded `Vec::new()`, a stale
/// clone) is caught before the write rather than reported as a correct
/// disposition it never produced -- the same shape as the sample-count encode
/// reconciliation in `publish_rewrite_record`.
fn build_rewrite_part(
    bucket: &Bucket,
    config: &CompactorConfig,
    input_set_hash: &[u8; 32],
    part_index: u32,
    batch: RewriteBatch,
) -> Result<BuiltPart> {
    let RewriteBatch {
        series: batch,
        exemplars,
        exemplars_kept,
    } = batch;
    if exemplars.len() as u64 != exemplars_kept {
        return Err(MaintainError::Invariant(format!(
            "erasure rewrite exemplar reconciliation failed: exemplars_kept {} does not \
             match exemplars.len() {} about to be written",
            exemplars_kept,
            exemplars.len()
        )));
    }
    let run_count: u64 = batch.iter().map(|s| s.runs.len() as u64).sum();
    let first_series_id = batch.iter().map(|s| s.series_id).min();
    let last_series_id = batch.iter().map(|s| s.series_id).max();

    let identity = SegmentIdentity {
        tenant_hash: bucket.tenant_hash.0,
        shard: bucket.shard,
        writer_id: config.compactor_writer_id.to_string(),
        writer_epoch: 0,
        writer_seq: 0,
    };
    let meta = CompactionMetaV4 {
        ingest_hour_bucket: bucket.ingest_hour_bucket,
        input_set_hash: *input_set_hash,
        part_index,
        level: 1,
    };
    let ingest = IngestBounds {
        min_ingest_ts_ns: 0,
        max_ingest_ts_ns: 0,
    };
    let version = crate::compat_policy::rseg_write_version(config)?;
    let written = SegmentWriter::write_v7_with_provenance_at(
        version, batch, identity, ingest, meta, exemplars,
    )?;
    let content_hash = written.summary.blake3;
    let hash16 = hex::encode(&content_hash[..8]);
    let input_set_hash16 = hex::encode(&input_set_hash[..8]);
    let key = keys::l1_part_key(
        &bucket.tenant_hash,
        bucket.signal,
        bucket.shard,
        bucket.ingest_hour_bucket,
        &input_set_hash16,
        part_index,
        &hash16,
    )?;

    let mut part = CompactionPart {
        part_index,
        first_series_id: first_series_id.map(|s| s.0.to_vec()).unwrap_or_default(),
        last_series_id: last_series_id.map(|s| s.0.to_vec()).unwrap_or_default(),
        content_hash: content_hash.to_vec(),
        object_size: written.bytes.len() as u64,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        run_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        segment_format_version: u32::from(version.number()),
        declared_column_stats: Vec::new(),
    };
    // Rewrite parts stamp nothing (the readers force rewrite-part stamps
    // empty, and an unstamped part can never resurrect an erased row's
    // extremum). Routed through the validated commit-side path like every
    // other unstamped producer.
    ravel_commit::declared_stats::stamp_compaction_part(&mut part, &[]);
    Ok(BuiltPart {
        key,
        // The erasure rewrite retains part bytes until its own publish path PUTs
        // them (ADR-0979 decision 3); it never routes through the drop-at-PUT
        // compaction path, so `put_already_existed` stays false.
        bytes: Some(written.bytes),
        part,
        put_already_existed: false,
    })
}

/// The first request in `requests` (fixed order, first-match-wins, same
/// tie-break rationale as [`first_dropping_request`]) whose matcher drops a
/// log record, if any. `last_view` holds the decoded [`stream_view`] of the
/// last stream seen, keyed by its stream id (derived from the same bytes), so
/// the merge's runs of one stream decode it once and the rewrite holds one
/// stream's attributes at a time.
fn first_dropping_log_request(
    requests: &[ApplicableLogRequest],
    record: &ravel_logseg::LogRecord,
    last_view: &mut Option<(ravel_logseg::LogStreamId, Vec<(String, LogAttrValue)>)>,
) -> Result<Option<usize>> {
    if last_view.as_ref().map(|(id, _)| *id) != Some(record.stream_id) {
        *last_view = Some((record.stream_id, stream_view(&record.stream_attrs)?));
    }
    let stream = last_view
        .as_ref()
        .map(|(_, view)| view.as_slice())
        .unwrap_or_default();
    Ok(requests.iter().position(|r| {
        r.matcher
            .drops_log_record(&record.attrs, stream, record.ts_ns)
    }))
}

/// Decode-filter-reencode one LOGS bucket's live record set against every
/// applicable request's matcher, mirroring [`build_rewrite`]'s batching
/// contract (every request in `requests` gets a `drops[]` entry, even a zero
/// one).
///
/// Survivors are written with no indexed fields at all -- POSTINGS is a
/// widen-only pruning index (ADR-0013), so a rewritten part carrying none loses
/// a rare maintenance pass some query pruning, never correctness. Regenerating
/// the index sections from survivors (rather than carrying an input's through)
/// is what makes an ADR-0064 `.done` claim true of the object itself, the same
/// discipline the metrics path applies when it filters exemplars by the erasure
/// predicate rather than carrying the input section through; so this is a floor,
/// not just a saving.
///
/// # Memory (issue #725)
///
/// This is [`rlog::merge_catalogs`], the same k-way block-streaming merge the
/// compactor runs, with the erasure predicate as its per-record filter. So it
/// inherits every property issue #711 gave compaction: each input is read one
/// block at a time by range (never whole), `input_read_concurrency` cursor
/// opens are in flight at once, and survivors land in a `PartSink` that closes
/// the in-progress part as soon as its decoded-heap estimate reaches the RLOG
/// memory split target ([`CompactorConfig::rlog_memory_target_bytes`]: the
/// derived target when the caller resolved one, else `l1_part_memory_target_bytes`)
/// or its object reaches the RLOG stored-size target
/// ([`CompactorConfig::rlog_stored_target_bytes`], issue #872), wherever in the
/// merged record sequence that falls. `ravel-server` resolves both from the one
/// `CompactorConfig` it hands this function, so the derived target reaches this
/// rewrite through the shared config, not through `l1_part_memory_target_bytes`.
/// On this path the check runs after every record, so the part exceeds the
/// target by at most one record. It also shares the merge's ADR-3819 read plan,
/// so its inputs' row groups are read once (or once per stream-range pass)
/// rather than once per stream they carry, apart from what a hot stream's
/// cursors fetch outside resident mode, and resident memory is the sum the `rlog`
/// module docs state under the resident ceiling.
///
/// It did NOT always work this way: this function used to GET every input whole
/// and push every survivor into ONE unbounded [`RlogWriter`], so a bucket
/// carrying one hot stream (3M wide ClickBench rows over ~270 inputs) held the
/// raw object bytes and every decoded survivor at once, past the 45.7 GB
/// resident the compactor peaked at before #711.
///
/// A rewrite therefore emits N parts. Nothing downstream assumed one: the
/// conservation gate in [`publish_rewrite_record`] already sums
/// `part.sample_count` over `build.parts` (ADR-0064 decision 3 point 4), the
/// publish loop already PUTs each part under its own `part_index`-keyed
/// content-addressed key, and the catalog already unions every part of a
/// `RewriteRecord` into its own `SegmentRef`.
///
/// The input-side footer cross-check now runs on
/// [`RlogInputCatalog::record_count`], read from the footer each catalog load
/// already fetched, instead of from a whole-object GET. It fires after the
/// merge rather than before the write, which changes nothing it protects: the
/// merge is a `dry_run` build, so an abort here is still an abort before the
/// first byte is written.
pub async fn build_rewrite_logs(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    config: &CompactorConfig,
    object_keys: &[String],
    requests: &[ApplicableLogRequest],
    input_set_hash: &[u8; 32],
) -> Result<RewriteBuild> {
    crate::config::validate_rlog_zstd_level(config.rlog_zstd_level)?;
    crate::config::validate_rlog_run_block_target_records(config.rlog_run_block_target_records)?;
    crate::config::validate_rlog_level2_settings(config.level2_workers, config.rlog_range_records)?;
    // `false`: this pass writes its parts with no indexed fields, so recovering
    // each input's POSTINGS field list would cost a ranged GET per input and be
    // discarded.
    let catalogs = rlog::load_catalogs_by_key(store, config, object_keys, false).await?;

    // A rewrite must carry every input it supersedes, so an input the writer
    // would refuse fails the build here, typed and before the merge, rather
    // than as the writer's `Corrupted` at finish.
    for catalog in &catalogs {
        if let Some((reason, detail)) =
            <rlog::RlogCodec as crate::codec::SegmentCodec>::unwritable_input(catalog)
        {
            return Err(MaintainError::UnwritableInput {
                object_key: catalog.object_key.clone(),
                reason,
                detail,
            });
        }
    }

    // Input-side record-count authority: each input object's RLOG footer
    // declares its own `record_count`, written at flush/compact time
    // independently of the decode path this pass runs. Summing it and
    // cross-checking against the merge tally below closes the silent data-loss
    // gap the conservation gate cannot: that gate proves survivors + drops ==
    // the merge's own count, so a decode that silently dropped input records
    // would satisfy it against a deflated input total and permanently supersede
    // the originals. Metrics catches the same class via the catalog
    // `run.sample_count` cross-check; logs/spans had no equivalent until here.
    let footer_record_count = checked_sample_sum(catalogs.iter().map(|c| c.record_count))?;

    let mut dropped_counts = vec![0u64; requests.len()];
    let mut last_view = None;
    // dry_run: true -- `publish_rewrite_record` PUTs `build.parts` itself, only
    // after its conservation gate passes, mirroring how `build_rewrite_part`
    // (metrics) also defers the PUT to that shared publish path.
    let merged = rlog::merge_catalogs(
        store,
        config,
        bucket,
        &catalogs,
        input_set_hash,
        Vec::new(),
        // declared: empty -- a rewrite drops rows, so a stamp computed over the
        // pre-drop set would be stale for the survivors. Rewrite parts stay
        // unstamped (ADR-0873 decision 3 staleness rule, the wave-3 fold also
        // forces empty); this task stamps compaction parts only.
        Vec::new(),
        true,
        // retain_bytes: true -- the erasure rewrite keeps each closed part's
        // bytes resident because `publish_rewrite_record` is what PUTs them,
        // after the conservation gate passes (ADR-0979 decision 3).
        true,
        rlog::RangeCut::Off,
        // The rewritten output's count index (ADR-5255 decision 8), built
        // over the kept records only.
        rlog::CountIndexChoice::Plan,
        &mut |record| match first_dropping_log_request(requests, record, &mut last_view)? {
            Some(i) => {
                dropped_counts[i] += 1;
                Ok(false)
            }
            None => Ok(true),
        },
    )
    .await?;

    input_footer_cross_check(bucket, merged.input_record_count, footer_record_count)?;

    let drops = requests
        .iter()
        .zip(dropped_counts)
        .map(|(r, dropped_count)| RewriteDrop {
            request_id: r.request_id.clone(),
            dropped_count,
        })
        .collect();

    let count_index =
        rlog::output_count_index(config, bucket, merged.count_index, merged.count_index_parts);
    Ok(RewriteBuild {
        parts: merged.parts,
        input_sample_count: merged.input_record_count,
        output_sample_count: merged.output_record_count,
        drops,
        // Logs/spans carry no metrics-style exemplar section on this path.
        exemplars_kept: 0,
        exemplars_dropped: 0,
        count_index,
    })
}

/// The first request in `requests` whose matcher drops a span with `attrs`
/// at `ts_ns`, if any -- the SPANS sibling of [`first_dropping_log_request`].
fn first_dropping_span_request(
    requests: &[ApplicableSpanRequest],
    attrs: &[(String, String)],
    ts_ns: i64,
) -> Option<usize> {
    requests
        .iter()
        .position(|r| r.matcher.drops_record(attrs, ts_ns))
}

/// Decode-filter-reencode one SPANS bucket's live record set against every
/// applicable request's matcher, mirroring [`build_rewrite_logs`]'s batching
/// contract (every request in `requests` gets a `drops[]` entry, even a zero
/// one). A span's whole [`ravel_rspan::SpanRecord`] (including any
/// links/events, which per that type's own field-shape and doc comment live
/// only as opaque blob entries inside `attrs`, never as separate columns) is
/// decoded, tested, and either kept intact or dropped intact -- there is no
/// per-field split that could leave a partial span behind.
///
/// # Memory (issue #742)
///
/// This is [`rspan_codec::merge`], the same flat k-way block-streaming merge
/// the compactor runs, with the erasure predicate as its per-record filter. So
/// it inherits every property issue #711 gave RSPAN compaction: each input is
/// read one block at a time by range (never whole) through one `BlockCursor`,
/// `input_read_concurrency` cursor opens are in flight at once, and survivors
/// land in a `PartBuilder` that closes the in-progress part at the first trace
/// boundary at or after its decoded-heap estimate reaches the memory split
/// target `l1_part_memory_target_bytes` (RSPAN carries only that target; the
/// RLOG stored-size target of issue #872 has no RSPAN counterpart yet).
/// Resident memory is therefore one part plus one decoded block per input,
/// never the bucket.
///
/// Only the trace boundary is checked, so the part runs past the target by up
/// to one whole trace, and one trace larger than the target is held whole. That
/// is the RSPAN split rule, inherited here with everything else
/// ([`CompactorConfig::l1_part_memory_target_bytes`]); "never the bucket" is
/// the claim, not "never more than the target".
///
/// It did NOT always work this way: this function used to GET every input whole
/// with `RspanReader::scan`, and push every survivor into ONE unbounded
/// `RspanWriter`, so a bucket carrying one hot trace held the raw object bytes
/// and every decoded survivor at once. This is the same shape #725 removed from
/// the logs erasure rewrite and #711 removed from the spans compactor.
///
/// A rewrite therefore emits N parts. Nothing downstream assumed one: the
/// conservation gate in [`publish_rewrite_record`] already sums
/// `part.sample_count` over `build.parts` (ADR-0064 decision 3 point 4), the
/// publish loop already PUTs each part under its own `part_index`-keyed
/// content-addressed key, and the catalog already unions every part of a
/// `RewriteRecord` into its own `SegmentRef`, so ADR-0064 needs no change.
///
/// The input-side footer cross-check now runs on
/// [`rspan_codec::SpanInputCatalog`]'s footer `record_count`, read from the
/// ranged footer each catalog load already fetched, instead of from a
/// whole-object GET. It fires after the merge rather than before the write,
/// which changes nothing it protects: the merge is a `dry_run` build, so an
/// abort here is still an abort before the first byte is written.
pub async fn build_rewrite_spans(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    config: &CompactorConfig,
    object_keys: &[String],
    requests: &[ApplicableSpanRequest],
    input_set_hash: &[u8; 32],
) -> Result<RewriteBuild> {
    let catalogs = rspan_codec::load_catalogs_by_key(store, config, object_keys).await?;

    // Input-side record-count authority: each input object's RSPAN footer
    // declares its own `record_count`, read from the ranged footer this load
    // already fetched (never a whole-object GET). Summing it and cross-checking
    // against the merge tally below closes the silent data-loss gap the
    // conservation gate cannot: that gate proves survivors + drops == the
    // merge's own count, so a decode that silently dropped input records would
    // satisfy it against a deflated input total and permanently supersede the
    // originals. Same rationale as the logs path in `build_rewrite_logs`.
    let footer_record_count = checked_sample_sum(catalogs.iter().map(|c| c.footer.record_count))?;

    let mut dropped_counts = vec![0u64; requests.len()];
    // dry_run: true -- `publish_rewrite_record` PUTs `build.parts` itself, only
    // after its conservation gate passes, mirroring `build_rewrite_logs` and how
    // `build_rewrite_part` (metrics) also defers the PUT to that shared path.
    let merged = rspan_codec::merge(
        store,
        config,
        bucket,
        &catalogs,
        input_set_hash,
        true,
        &mut |record| match first_dropping_span_request(requests, &record.attrs, record.start_ts_ns)
        {
            Some(i) => {
                dropped_counts[i] += 1;
                Ok(false)
            }
            None => Ok(true),
        },
    )
    .await?;

    input_footer_cross_check(bucket, merged.input_record_count, footer_record_count)?;

    let drops = requests
        .iter()
        .zip(dropped_counts)
        .map(|(r, dropped_count)| RewriteDrop {
            request_id: r.request_id.clone(),
            dropped_count,
        })
        .collect();

    Ok(RewriteBuild {
        parts: merged.parts,
        input_sample_count: merged.input_record_count,
        output_sample_count: merged.output_record_count,
        drops,
        // Logs/spans carry no metrics-style exemplar section on this path.
        exemplars_kept: 0,
        exemplars_dropped: 0,
        count_index: None,
    })
}

/// What one rewrite's `RewriteRecord` supersedes: either the raw L0 commit
/// records themselves (the bucket has never been compacted, mirroring
/// `CompactionRecord.inputs`), or a whole prior compaction/rewrite record
/// (the common case once a bucket has been compacted or previously
/// rewritten). Exactly one of `RewriteRecord.inputs` /
/// `.superseded_record_key` is ever set (`ravel_commit::erasure::validate_rewrite`),
/// and which one is a property of [`resolve_live_record`]'s result at the
/// point [`build_rewrite`] ran. [`build_rewrite`] needs only its
/// [`RewriteSupersession::run_provenance`], which says where each input run's
/// dedup key comes from.
#[derive(Debug, Clone)]
pub enum RewriteSupersession {
    RawL0(Vec<CompactionInputIdentity>),
    Existing(String),
}

impl RewriteSupersession {
    /// The dedup provenance source of the catalogs
    /// [`load_live_catalogs_and_target`] resolved alongside this target.
    pub fn run_provenance(&self) -> RunProvenance {
        match self {
            RewriteSupersession::RawL0(_) => RunProvenance::CommitRecord,
            RewriteSupersession::Existing(_) => RunProvenance::Stored,
        }
    }
}

/// Where [`build_rewrite`] takes each input run's dedup key
/// (docs/catalog-and-mvcc.md "Cross-segment duplicate samples") from. The
/// rewrite carries that key through unchanged for every surviving sample
/// (ADR-0064 decision 3): a query resolves a rewritten sample against the
/// bucket's other records, and any later commit, by that key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunProvenance {
    /// Raw L0 inputs: the catalog loader already stamped every run with its
    /// commit record's `(created_unix_ns, writer_epoch, writer_seq)`, which is
    /// what a query resolves an L0 object by.
    CommitRecord,
    /// The parts of a live compaction or rewrite record: each run keeps the
    /// run-wide triple its part's catalog stores and, for a run-merged run
    /// (ADR-0092 decision 1), its per-sample provenance column.
    Stored,
}

/// Input-side record-count conservation gate for logs/spans:
/// the scan tally `scanned_record_count` (what [`build_rewrite_logs`] /
/// [`build_rewrite_spans`] counted while decoding every live input object)
/// MUST equal `footer_record_count`, the sum of every input object's own
/// footer `record_count`. A mismatch means the decode silently lost (or
/// duplicated) input records: the output-side
/// [`MaintainError::ErasureConservationViolation`] gate cannot catch this
/// because it checks survivors + drops against that same deflated scan tally,
/// so a lossy decode balances against itself. Aborting here -- before
/// [`publish_rewrite_record`] writes any part or record -- keeps the originals
/// live and the `.dreq` pending, exactly as the output-side gate does. Metrics
/// needs no equivalent: [`build_rewrite`] cross-checks decoded runs against the
/// catalog `run.sample_count` already.
fn input_footer_cross_check(
    bucket: &Bucket,
    scanned_record_count: u64,
    footer_record_count: u64,
) -> Result<()> {
    if scanned_record_count != footer_record_count {
        return Err(MaintainError::ErasureInputConservationViolation {
            tenant_hash: hex::encode(bucket.tenant_hash.0),
            signal: bucket.signal.key_prefix().to_string(),
            shard: bucket.shard,
            ingest_hour_bucket: bucket.ingest_hour_bucket,
            scanned_record_count,
            footer_record_count,
        });
    }
    Ok(())
}

/// Sum `dropped_count`/`sample_count`s in u64 with checked addition,
/// mirroring `publish.rs`'s private `checked_sample_sum` (duplicated for the
/// same privacy reason as [`get_compaction_record`]): an overflowing sum is
/// itself an invariant breach, never a silent wrap that could fake or mask
/// the conservation gate below.
fn checked_sample_sum(counts: impl Iterator<Item = u64>) -> Result<u64> {
    let mut sum: u64 = 0;
    for count in counts {
        sum = sum.checked_add(count).ok_or_else(|| {
            MaintainError::Invariant("sample_count sum overflowed u64".to_string())
        })?;
    }
    Ok(sum)
}

/// Refuse a rewrite record whose content version is above the
/// `rewrite-record` ceiling the run fixed at its start. The run start already
/// refused an active version this build cannot write; this catches a record
/// that carries a count index while `rewrite-record` is active at 1, which the
/// `didx` activation order rules out. No run, or a run that does not cover
/// the family, checks nothing.
fn check_rewrite_record_ceiling(
    run: Option<&crate::compat_policy::CompatRun>,
    content_version: u32,
) -> Result<()> {
    let family = ravel_catalog::compat::FAMILY_REWRITE_RECORD;
    let Some(active) = run.and_then(|run| run.ceiling(family).or_else(|| run.version(family)))
    else {
        return Ok(());
    };
    if content_version > u32::from(active) {
        return Err(MaintainError::Invariant(format!(
            "a rewrite record of version {content_version} is above the {family} ceiling, \
             active at {active}"
        )));
    }
    Ok(())
}

/// Conservation gate ([`MaintainError::ErasureConservationViolation`],
/// ADR-0064 decision 3 point 4) plus assembly and `CreateIfAbsent` publish of
/// one bucket's `RewriteRecord`, structurally mirroring
/// `publish.rs::publish_record_with_conservation`'s shape (abandonment
/// deadline first, then the gate, then assembly, then the racing-loser
/// convergence/repair path on `AlreadyExists`) -- see the module doc's "Why
/// this is not `rewrite_and_publish`" note for why this is a sibling
/// function rather than a call into that shared primitive.
///
/// The gate: `sum(output sample_count) + sum(dropped sample_count) ==
/// sum(input sample_count)`. Any inequality -- a decode/re-encode bug losing
/// or duplicating survivors, a drop miscounted against the wrong request --
/// aborts before the first byte is written: no part, no record, nothing
/// converges on a lossy or inflated rewrite. The live L0/L1 inputs stay live
/// and queryable and the `.dreq` stays pending, exactly like an aborted
/// compaction.
pub async fn publish_rewrite_record(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    clock: &dyn Clock,
    bucket: &Bucket,
    supersession: RewriteSupersession,
    build: RewriteBuild,
    start_ns: i64,
) -> Result<PublishOutcome> {
    let now = clock.now_ns();
    if rewrite_past_deadline(config, now, start_ns) {
        return Ok(PublishOutcome::Abandoned);
    }

    let dropped_sample_count = checked_sample_sum(build.drops.iter().map(|d| d.dropped_count))?;
    let reconstructed = build
        .output_sample_count
        .checked_add(dropped_sample_count)
        .ok_or_else(|| {
            MaintainError::Invariant("output + dropped sample_count sum overflowed u64".to_string())
        })?;
    if reconstructed != build.input_sample_count {
        return Err(MaintainError::ErasureConservationViolation {
            tenant_hash: hex::encode(bucket.tenant_hash.0),
            signal: bucket.signal.key_prefix().to_string(),
            shard: bucket.shard,
            ingest_hour_bucket: bucket.ingest_hour_bucket,
            input_sample_count: build.input_sample_count,
            output_sample_count: build.output_sample_count,
            dropped_sample_count,
        });
    }

    // Encode reconciliation: the conservation gate above only proves the
    // decode/filter tally didn't lose or duplicate a sample -- it says
    // nothing about whether the bytes this run is about to publish actually
    // contain those `output_sample_count` survivors. Recount from the
    // *encoded* parts' own summaries and abort before the first byte is
    // written if they disagree, closing that gap.
    let encoded_sample_count = checked_sample_sum(build.parts.iter().map(|p| p.part.sample_count))?;
    if encoded_sample_count != build.output_sample_count {
        return Err(MaintainError::Invariant(format!(
            "erasure rewrite encode reconciliation failed: output_sample_count {} does not \
             match sum(part.sample_count) {} across {} written part(s)",
            build.output_sample_count,
            encoded_sample_count,
            build.parts.len()
        )));
    }

    // Exemplar disposition report; see `RewriteBuild`'s doc.
    tracing::debug!(
        tenant_hash = %hex::encode(bucket.tenant_hash.0),
        signal = bucket.signal.key_prefix(),
        shard = bucket.shard,
        ingest_hour_bucket = bucket.ingest_hour_bucket,
        exemplars_kept = build.exemplars_kept,
        exemplars_dropped = build.exemplars_dropped,
        "erasure rewrite exemplar disposition"
    );

    let (inputs, superseded_record_key) = match &supersession {
        RewriteSupersession::RawL0(identities) => (identities.clone(), String::new()),
        RewriteSupersession::Existing(key) => (Vec::new(), key.clone()),
    };

    // An empty input set with no superseded record key names nothing at all:
    // `erasure::compute_rewrite_input_set_hash` treats that as a caller
    // contract violation and panics, and `erasure::validate_rewrite` would
    // reject the record anyway. The in-crate driver cannot reach this
    // (`is_empty_raw_l0` skips the bucket before any part is built), but this
    // function is public, so an external caller passing
    // `RewriteSupersession::RawL0(vec![])` gets a typed error instead of a
    // panic in a library.
    if inputs.is_empty() && superseded_record_key.is_empty() {
        return Err(MaintainError::Invariant(format!(
            "erasure rewrite supersession names nothing: empty RawL0 input set with no \
             superseded record key for tenant {} signal {} shard {} hour {}",
            hex::encode(bucket.tenant_hash.0),
            bucket.signal.key_prefix(),
            bucket.shard,
            bucket.ingest_hour_bucket
        )));
    }

    let mut applied_request_ids: Vec<String> =
        build.drops.iter().map(|d| d.request_id.clone()).collect();
    applied_request_ids.sort();

    let input_set_hash = erasure::compute_rewrite_input_set_hash(
        &inputs,
        if superseded_record_key.is_empty() {
            None
        } else {
            Some(superseded_record_key.as_str())
        },
        &applied_request_ids,
    );

    let signal = ravel_commit::signal::to_proto(bucket.signal) as i32;
    let mut record = RewriteRecord {
        format_version: 0,
        tenant_hash: bucket.tenant_hash.0.to_vec(),
        signal,
        shard: bucket.shard,
        ingest_hour_bucket: bucket.ingest_hour_bucket,
        inputs,
        input_set_hash: input_set_hash.to_vec(),
        parts: build.parts.iter().map(|p| p.part.clone()).collect(),
        drops: build.drops,
        created_unix_ns: now,
        superseded_record_key,
        count_index: None,
    };
    erasure::stamp_rewrite_format_version(&mut record);
    check_rewrite_record_ceiling(config.compat_run.as_ref(), record.format_version)?;

    // Field 12 is outside the `input_set_hash` preimage (ADR-5255 decision
    // 5), so naming an index below leaves this key unchanged.
    let record_key = keys::rewrite_record_key_for(&record)?;

    // Dry-run: assembled identically, publishing PUT skipped, exactly like
    // `publish_record_with_conservation`'s dry-run short-circuit. Applies to
    // the parts too: `build.rs`'s own build path skips `put_part` under
    // `dry_run` for the same reason (a dry run reports what it would have
    // written, without writing it). The index is PUT only for a record that
    // is PUT, so a dry run assembles the record without it.
    if config.dry_run {
        return Ok(PublishOutcome::Published);
    }

    // Content-addressed parts are written before the record that names them
    // (mirrors `build.rs`'s build-time `put_part` calls): a crash or a lost
    // race between this write and the record `CreateIfAbsent` below can never
    // leave a published `RewriteRecord` pointing at a part object that does
    // not exist. `put_part` is idempotent (`AlreadyExists` is success), so
    // re-running this on a retry is safe. A part that answered `AlreadyExists`
    // is HEAD-verified once the record is published, and re-PUT if absent.
    let mut already_existed: Vec<&BuiltPart> = Vec::new();
    for part in &build.parts {
        let retry = crate::build::PartPutRetry::default().with_claim_checkpoint(config);
        match crate::build::put_part(store, part, config.compat_run.as_ref(), retry).await? {
            crate::build::PartPut::Created => {}
            crate::build::PartPut::AlreadyExisted => already_existed.push(part),
        }
    }

    // The logs output's count index, PUT `CreateIfAbsent` after its parts and
    // before the record that names it (ADR-5255 decision 8 and the
    // writer-scope amendment). Every gate or fault that leaves it out
    // publishes the record at version 1 without field 12.
    let staged_index = publish::stage_count_index(
        store,
        config,
        bucket,
        IndexCarrier::Rewrite,
        &input_set_hash,
        &build.parts,
        build.count_index.as_ref(),
    )
    .await?;
    // The index step runs after the deadline check above whatever its
    // outcome, so a rewrite that had an index checks again before the record
    // PUT. An index already PUT is left to the unreferenced sweep.
    if build.count_index.is_some() {
        let now = clock.now_ns();
        if rewrite_past_deadline(config, now, start_ns) {
            if staged_index.is_some() {
                publish::note_publication(
                    config,
                    bucket,
                    IndexCarrier::Rewrite,
                    CountIndexPublication::NotPublished {
                        reason: NOT_PUBLISHED_DEADLINE,
                    },
                );
            }
            return Ok(PublishOutcome::Abandoned);
        }
        record.created_unix_ns = now;
    }
    if let Some(staged) = &staged_index {
        record.count_index = Some(staged.reference.clone());
        // Version 2; the gate that staged the index required a
        // `rewrite-record` ceiling of 2, so this check passes.
        erasure::stamp_rewrite_format_version(&mut record);
        check_rewrite_record_ceiling(config.compat_run.as_ref(), record.format_version)?;
    }
    let payload = record.encode_to_vec();
    let checksum = UploadChecksum::Crc32c(crc32c::crc32c(&payload));
    let opts = PutOptions::create_if_absent().with_checksum(checksum);

    crate::compat_policy::before_put(config.compat_run.as_ref(), store).await?;
    match store.put(&record_key, payload.into(), opts).await {
        Ok(_) => {
            tracing::info!(
                key = %record_key,
                parts = record.parts.len(),
                drops = record.drops.len(),
                format_version = record.format_version,
                "erasure rewrite record published"
            );
            ravel_invariant::inv_reachable!(
                "erasure: a rewrite record published",
                std::collections::BTreeMap::from([("record_key", record_key.clone())])
            );
            // A part that answered `AlreadyExists` carries an abandoned run's
            // age, so the unreferenced-part sweep or a tenant tombstone can
            // delete it before the record lands (ADR-0979 decision 3).
            let verified = verify_already_existed_rewrite_parts(
                store,
                config,
                bucket,
                &record_key,
                &already_existed,
            )
            .await;
            // The record names the index whether or not every part verified.
            if let Some(staged) = staged_index {
                publish::finish_published_index(
                    store,
                    config,
                    bucket,
                    IndexCarrier::Rewrite,
                    staged,
                )
                .await;
            }
            verified?;
            Ok(PublishOutcome::Published)
        }
        Err(StoreError::AlreadyExists) => {
            resolve_already_exists_rewrite(
                store,
                &record_key,
                &input_set_hash,
                &build.parts,
                config,
                bucket,
                staged_index.map(|s| s.key),
            )
            .await
        }
        Err(e) => Err(MaintainError::Store(e)),
    }
}

/// The rewrite's `max_compaction_lifetime` deadline: past it at `now`, the
/// run must not publish, so the unreferenced sweep stays safe. Logs when it
/// is past.
fn rewrite_past_deadline(config: &CompactorConfig, now: i64, start_ns: i64) -> bool {
    if now.saturating_sub(start_ns) <= config.max_compaction_lifetime_ns {
        return false;
    }
    tracing::warn!(
        elapsed_ns = now.saturating_sub(start_ns),
        "erasure rewrite run exceeded max_compaction_lifetime; abandoning without publish"
    );
    true
}

/// HEAD every part of a just-published rewrite record whose PUT answered
/// `AlreadyExists`, the rewrite's form of
/// `publish.rs::verify_already_existed_parts`. A fresh-PUT part is age-zero
/// and out of the unreferenced-part sweep's reach for the run's duration, so
/// only these need the check. A missing one is re-PUT from the bytes this run
/// holds (rewrite parts are built with `retain_bytes`, and the key is
/// content-addressed, so the re-PUT writes exactly what the record names) and
/// HEAD-checked again. It is
/// [`MaintainError::RewriteAlreadyExistsPartVanished`] only when the re-PUT
/// fails or the part is still absent afterwards.
async fn verify_already_existed_rewrite_parts(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    bucket: &Bucket,
    record_key: &str,
    parts: &[&BuiltPart],
) -> Result<()> {
    let vanished =
        |part: &BuiltPart, reput_outcome: String| MaintainError::RewriteAlreadyExistsPartVanished {
            bucket: bucket_prefix_for_error(bucket),
            record_key: record_key.to_string(),
            part_key: part.key.clone(),
            reput_outcome,
        };
    for part in parts {
        match store.head(&part.key).await {
            Ok(_) => continue,
            Err(StoreError::NotFound) => {}
            Err(e) => return Err(MaintainError::Store(e)),
        }
        let retry = crate::build::PartPutRetry::default().with_claim_checkpoint(config);
        if let Err(e) = crate::build::put_part(store, part, config.compat_run.as_ref(), retry).await
        {
            return Err(vanished(part, format!("the re-PUT failed: {e}")));
        }
        match store.head(&part.key).await {
            Ok(_) => {
                tracing::warn!(
                    key = %part.key,
                    record_key,
                    "erasure rewrite part that answered AlreadyExists was gone after the \
                     record PUT; re-PUT it from this run's bytes"
                );
            }
            Err(StoreError::NotFound) => {
                return Err(vanished(
                    part,
                    "the re-PUT returned success but a HEAD after it still found the part \
                     absent"
                        .to_string(),
                ));
            }
            Err(e) => return Err(MaintainError::Store(e)),
        }
    }
    Ok(())
}

/// GET the rewrite record that beat us. Same `input_set_hash`: HEAD every
/// part it references and re-PUT any our-built part that is missing
/// (content-addressed keys make this safe -- same shape as
/// `publish.rs::resolve_already_exists`, generalized here to
/// `RewriteRecord`/`reconstruct_rewrite_part_key` since a rewrite's winner is
/// never a `CompactionRecord`). A missing part this run did not build is
/// [`MaintainError::RewriteConvergedWinnerPartMissing`], never a convergence,
/// and a missing part this run built but holds no bytes for is
/// [`MaintainError::Invariant`].
/// Different `input_set_hash`: a sealed bucket cannot legitimately hold two
/// rewrite generations at once, so alarm and stop without deleting anything.
///
/// Once converged, the index the winner names is HEAD-checked
/// ([`publish::check_winner_index`]). `own_index`, the key of the index this
/// run PUT, is never named or deleted here: when the winner names another
/// key it is left to the unreferenced sweep.
async fn resolve_already_exists_rewrite(
    store: &dyn ObjectStoreBackend,
    record_key: &str,
    our_hash: &[u8; 32],
    our_parts: &[BuiltPart],
    config: &CompactorConfig,
    bucket: &Bucket,
    own_index: Option<String>,
) -> Result<PublishOutcome> {
    let winner = get_rewrite_record(store, record_key).await?;

    if winner.input_set_hash.as_slice() != our_hash.as_slice() {
        return Err(MaintainError::InputSetHashDivergence {
            observed_key: record_key.to_string(),
            ours: hex::encode(our_hash),
            theirs: hex::encode(&winner.input_set_hash),
        });
    }

    let mut repaired = 0usize;
    for part in &winner.parts {
        let part_key = keys::reconstruct_rewrite_part_key(&winner, part)?;
        match store.head(&part_key).await {
            Ok(_) => {}
            Err(StoreError::NotFound) => match our_parts.iter().find(|p| p.key == part_key) {
                Some(ours) if ours.bytes.is_some() => {
                    let retry = crate::build::PartPutRetry::default().with_claim_checkpoint(config);
                    crate::build::put_part(store, ours, config.compat_run.as_ref(), retry).await?;
                    repaired += 1;
                }
                // Rewrite parts are built with `retain_bytes`, so a part this
                // run built without its bytes is a bug in the build.
                Some(_) => {
                    return Err(MaintainError::Invariant(format!(
                        "erasure rewrite of bucket {:?} converged on rewrite record \
                         {record_key:?}, which names absent part {part_key:?}; this run built \
                         that part but no longer holds its bytes, so it cannot re-PUT it",
                        bucket_prefix_for_error(bucket)
                    )));
                }
                // Converging here would let the erasure request complete while
                // the live rewrite record names an absent part.
                None => {
                    return Err(MaintainError::RewriteConvergedWinnerPartMissing {
                        bucket: bucket_prefix_for_error(bucket),
                        record_key: record_key.to_string(),
                        part_key,
                    });
                }
            },
            Err(e) => return Err(MaintainError::Store(e)),
        }
    }
    tracing::info!(
        parts_repaired = repaired,
        "converged on prior erasure rewrite record"
    );
    publish::check_winner_index(
        store,
        config,
        bucket,
        IndexCarrier::Rewrite,
        &winner.encode_to_vec(),
        own_index,
    )
    .await;
    Ok(PublishOutcome::Converged {
        parts_repaired: repaired,
    })
}

/// The result of an [`erasure_rewrite_bucket`] call. Every variant except
/// [`ErasureRewriteOutcome::Rewritten`] means the bucket was left untouched,
/// with the reason -- mirroring [`crate::compact::CompactionOutcome`]'s shape
/// so a driver scanning many buckets can treat them uniformly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErasureRewriteOutcome {
    /// Not yet sealed: mirrors [`crate::compact::CompactionOutcome::NotSealed`],
    /// the late-commit fence's store-clock wait included. Later hours are also
    /// unsealed.
    NotSealed,
    /// A retention tombstone is present: the bucket contributes nothing, so
    /// there is nothing left to erase from it.
    Tombstoned,
    /// No pending request's [`bucket_may_overlap`] prefilter overlapped this
    /// bucket, or the bucket is an empty RawL0 set (zero L0 commits, never
    /// compacted) that a windowless request would otherwise select with nothing
    /// to erase ([`is_empty_raw_l0`]); nothing to do. When the bucket's live
    /// record is a rewrite whose `drops` name a pending request, a HEAD of each
    /// part that record names found it present.
    NoApplicableRequests,
    /// The bucket (or some object still listed in it) is under legal hold
    /// ([`bucket_is_held`]); skipped, every applicable `.dreq` stays pending,
    /// and the query path's scan-time exclusion keeps hiding the held data from
    /// queries in the meantime.
    Held,
    /// Every pending request that overlaps this bucket is already named in the
    /// bucket's live [`RewriteRecord`]'s `drops`, and a HEAD of each part that
    /// record names found it present: the bucket has already been rewritten for
    /// all of them, so there is nothing new to erase. Skipped without any build or publish. Without this skip, a second
    /// pass over an already-rewritten bucket recomputes a *different*
    /// `input_set_hash` (its live record set is now the rewrite output -- the
    /// superseded target -- not the original L0 inputs) and lands a no-op
    /// `RewriteRecord` (`dropped_count: 0`) superseding the prior one,
    /// repeatable every pass, churning generations while erasing nothing.
    AlreadyApplied,
    /// The bucket's live set holds an input object the writer refuses to
    /// rewrite (`reason`: a log object whose `stream_attrs` blob does not
    /// decode, written before issue #2548's validation), so nothing was built
    /// or published (issue #2580). The object and every other live object of
    /// the bucket, healthy ones included, stay in storage and stay live, so
    /// [`bucket_erasure_completion`] keeps every request whose window reaches
    /// any of them pending. Counted and warned once per object per process
    /// ([`erasure_unwritable_objects_total`]). Every later pass reports the
    /// same object until it is removed or repaired. Unlike an `Err`, this
    /// says nothing about any other bucket, so a driver need not hold back
    /// the completion of requests this bucket does not block.
    ///
    /// `claim` is the bucket claim the pass took before it found the object,
    /// as on [`ErasureRewriteOutcome::Rewritten`], so a driver counts it the
    /// same way.
    BlockedByUnwritableObject {
        object_key: String,
        reason: CompactionInputSkipReason,
        claim: Option<ClaimAcquisition>,
    },
    /// Built and published (or converged / abandoned): `parts` output parts
    /// written, `publish` records how the `RewriteRecord` PUT resolved.
    ///
    /// [`PublishOutcome::Abandoned`] means nothing was published, and
    /// `abandoned` says why ([`ErasureAbandon`]); it is `Some` exactly when
    /// `publish` is `Abandoned`. A pass that published nothing under the bucket
    /// claim (ADR-1029, the 2026-10-03 amendment) reports `parts: 0`: refused
    /// the claim, cancelled at a claim checkpoint, or stopped by the pre-publish
    /// re-list. Every applicable `.dreq` stays pending and a later pass
    /// retries.
    ///
    /// `claim` is this pass's claim acquisition, when it took the bucket's
    /// claim: `None` for a caller that takes no claims and for a pass refused
    /// the claim.
    Rewritten {
        parts: usize,
        publish: PublishOutcome,
        abandoned: Option<ErasureAbandon>,
        claim: Option<ClaimAcquisition>,
    },
}

/// Why an erasure rewrite pass published nothing
/// ([`ErasureRewriteOutcome::Rewritten`] with [`PublishOutcome::Abandoned`]).
///
/// The reasons are kept apart because they mean different things to an
/// operator: the first two are the bucket claim at work (ADR-1029, the
/// 2026-10-03 amendment), the third is the pre-publish re-list, and the last is
/// the run's own `max_compaction_lifetime` deadline. Each leaves every
/// applicable `.dreq` pending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErasureAbandon {
    /// The pass could not take the bucket's claim: another process holds it,
    /// or `reason` names the other refusal ([`ClaimSkipReason`]). Nothing was
    /// built.
    ClaimHeld { reason: ClaimSkipReason },
    /// The pass took the claim and lost it before its record PUT (stolen after
    /// its lease expired, or the claim object is gone), and cancelled at `at`.
    ClaimLost { at: Checkpoint },
    /// The pre-publish re-list found a record set other than the one the pass
    /// planned from, such as a compaction record that landed meanwhile.
    RecordSetChanged,
    /// The run exceeded `max_compaction_lifetime` before its record PUT.
    Deadline,
}

impl ErasureAbandon {
    /// Stable snake_case name, for logs.
    pub fn name(self) -> &'static str {
        match self {
            ErasureAbandon::ClaimHeld { .. } => "claim_held",
            ErasureAbandon::ClaimLost { .. } => "claim_lost",
            ErasureAbandon::RecordSetChanged => "record_set_changed",
            ErasureAbandon::Deadline => "deadline",
        }
    }
}

/// The signals whose erasure rewrite can report
/// [`ErasureRewriteOutcome::BlockedByUnwritableObject`]: logs, the one erasure
/// signal whose codec overrides `SegmentCodec::unwritable_input`. `/metrics`
/// renders [`erasure_unwritable_objects_total`] for these signals only.
pub const ERASURE_UNWRITABLE_SIGNALS: [Signal; 1] = [Signal::Logs];

/// The objects this process's erasure rewrites found unwritable, and the
/// counts behind [`erasure_unwritable_objects_total`].
#[derive(Default)]
struct UnwritableErasureObjects {
    keys: HashSet<String>,
    counts: HashMap<(Signal, CompactionInputSkipReason), u64>,
}

static UNWRITABLE_ERASURE_OBJECTS: LazyLock<Mutex<UnwritableErasureObjects>> =
    LazyLock::new(|| Mutex::new(UnwritableErasureObjects::default()));

/// Distinct input objects of `signal` that blocked an erasure rewrite of their
/// bucket for `reason` since this process started, each object counted once
/// however many passes it blocks.
pub fn erasure_unwritable_objects_total(signal: Signal, reason: CompactionInputSkipReason) -> u64 {
    UNWRITABLE_ERASURE_OBJECTS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .counts
        .get(&(signal, reason))
        .copied()
        .unwrap_or(0)
}

/// Record that the erasure rewrite of `bucket` is blocked by the input object
/// `key`, `detail` being the decoder's refusal. The first time per object per
/// process it counts the object and warns with the key, escaped.
fn note_erasure_unwritable_object(
    bucket: &Bucket,
    key: &str,
    reason: CompactionInputSkipReason,
    detail: &str,
) {
    {
        let mut seen = UNWRITABLE_ERASURE_OBJECTS
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !seen.keys.insert(key.to_string()) {
            return;
        }
        *seen.counts.entry((bucket.signal, reason)).or_insert(0) += 1;
    }
    tracing::warn!(
        tenant = %bucket.tenant_hash.to_hex(),
        signal = ?bucket.signal,
        shard = bucket.shard,
        ingest_hour_bucket = bucket.ingest_hour_bucket,
        object_key = ?key,
        reason = reason.name(),
        error = detail,
        "erasure rewrite of a bucket is blocked by an input object it cannot rewrite; \
         the bucket is not rewritten, and every erasure request whose window reaches a \
         live object of the bucket stays pending while the object exists (issue #2580)"
    );
}

/// Rewrite one sealed bucket against every pending erasure request that
/// applies to it (ADR-0064 decision 3). `pending` MUST already be
/// every request pending on this bucket's `(tenant_hash, signal)`
/// ([`pending_erasure_requests`]); this function does the per-bucket
/// [`bucket_may_overlap`] prefiltering itself, so the same `pending` slice is
/// reusable across every bucket a scan visits without re-listing `.dreq`s per
/// bucket.
///
/// This is the ADR-0064 section 4 "sibling case" entry point: every request
/// that overlaps the bucket is batched into one [`build_rewrite`] /
/// [`publish_rewrite_record`] call, so a bucket is never rewritten once per
/// request -- one `RewriteRecord` per bucket per rewrite generation, with a
/// `drops[]` entry (possibly `dropped_count: 0`) for every applicable
/// request.
///
/// On a successful publish, invalidates [`MaintainMemo`]'s memoized terminal
/// state for the rewritten bucket's hour ([`MaintainMemo::invalidate`],
/// ADR-0065's "public invalidate seam"), so the interior zone re-evaluates on
/// the next tick instead of waiting for the re-verify cadence. This is the
/// The invalidation is applied uniformly after
/// every signal's publish, including metrics.
/// Scoped to [`PublishOutcome::Published`] only (not `Converged`/`Abandoned`):
/// a converged run observed a record that already existed, so whichever run
/// actually published it already invalidated the memo; an abandoned run wrote
/// nothing.
fn invalidate_after_publish(memo: &mut MaintainMemo, bucket: &Bucket, publish: &PublishOutcome) {
    if matches!(publish, PublishOutcome::Published) {
        memo.invalidate(
            bucket.tenant_hash,
            bucket.signal,
            bucket.shard,
            &[bucket.ingest_hour_bucket],
        );
    }
}

/// Rewrite one sealed bucket against every pending erasure request that
/// applies to it (ADR-0064 decision 3). `pending` MUST already be
/// every request pending on this bucket's `(tenant_hash, signal)`
/// ([`pending_erasure_requests`]); this function does the per-bucket
/// [`bucket_may_overlap`] prefiltering itself, so the same `pending` slice is
/// reusable across every bucket a scan visits without re-listing `.dreq`s per
/// bucket.
///
/// This is the ADR-0064 section 4 "sibling case" entry point: every request
/// that overlaps the bucket is batched into one build/publish call, so a
/// bucket is never rewritten once per request -- one `RewriteRecord` per
/// bucket per rewrite generation, with a `drops[]` entry (possibly
/// `dropped_count: 0`) for every applicable request.
///
/// Every step through `overlapping` is signal-generic; only the
/// matcher/build step below dispatches on `bucket.signal` to the metrics
/// ([`build_rewrite`]), logs ([`build_rewrite_logs`]), or spans
/// ([`build_rewrite_spans`]) driver. [`MaintainError::Invariant`] surfaces
/// for any other signal: this dispatch scopes erasure
/// rewrite to metrics/logs/spans only, and profiles/alerts/audit have no
/// driver here to dispatch to.
///
/// When `config` carries a claim participant with coordination on, the pass
/// takes the bucket's claim before it builds, the same claim a compaction
/// takes, and holds it through the record PUT; it re-lists the bucket before
/// that PUT either way (ADR-1029, the 2026-10-03 amendment). A pass that
/// cannot take the claim, loses it, or whose re-list finds the record set
/// changed publishes nothing and reports `Rewritten { parts: 0, publish:
/// Abandoned, .. }` with the reason in `abandoned`.
///
/// When the bucket's live record is a rewrite whose `drops` name at least one
/// pending request, the pass HEADs each part that record names once before the
/// overlap prefilter, whether or not that request still overlaps the surviving
/// parts. An absent part is [`MaintainError::RewriteLiveRecordPartMissing`] and
/// any other HEAD error is [`MaintainError::Store`]; the server's pass writes no
/// `.done` on either, so the request stays pending. A bucket whose live record
/// names no pending request does not pay those HEADs.
pub async fn erasure_rewrite_bucket(
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    config: &CompactorConfig,
    lease: &dyn LeaseCheck,
    bucket: &Bucket,
    pending: &[PendingErasureRequest],
    memo: &mut MaintainMemo,
) -> Result<ErasureRewriteOutcome> {
    crate::rlog::check_rlog_writer_config(config, bucket)?;
    let start_ns = clock.now_ns();
    if !crate::late_commit::may_list_to_plan(bucket, start_ns, config) {
        return Ok(ErasureRewriteOutcome::NotSealed);
    }
    if pending.is_empty() {
        return Ok(ErasureRewriteOutcome::NoApplicableRequests);
    }

    let mut listing = crate::read::list_bucket(store, bucket).await?;
    if listing.tombstone_key.is_some() {
        return Ok(ErasureRewriteOutcome::Tombstoned);
    }
    if bucket_is_held(&listing, lease) {
        return Ok(ErasureRewriteOutcome::Held);
    }
    if !crate::late_commit::fence_planning_listing(
        store,
        bucket,
        start_ns,
        config,
        &mut listing,
        "erasure rewrite",
    ) {
        return Ok(ErasureRewriteOutcome::NotSealed);
    }

    let live = resolve_live_inputs(store, bucket, &listing, config.input_read_concurrency).await?;

    // The completion gate reads records, not parts, and does not block a
    // request the live rewrite names, so the parts are checked here. This has
    // to precede the overlap filter: the bounds below come from the parts that
    // survived the drop, so a windowed request whose rows were all dropped may
    // no longer overlap them.
    let live_rewrite = live_rewrite_record(&live);
    if let Some((record_key, record, named)) = &live_rewrite
        && pending
            .iter()
            .any(|p| named.contains(p.request.request_id.as_str()))
    {
        check_live_rewrite_parts_present(store, bucket, record_key, record).await?;
    }

    // Record-derived overlap check (ADR-0064 GDPR fix): this needs the live
    // record set's actual event-time bounds, not the bucket's ingest-hour
    // key, so it can only run after `resolve_live_inputs`'s cheap metadata
    // GET, unlike the old purely key-derived prefilter this replaced.
    let (min_event_ts_ns, max_event_ts_ns) = live_input_event_bounds(&live);
    let overlapping: Vec<&PendingErasureRequest> = pending
        .iter()
        .filter(|p| bucket_may_overlap(min_event_ts_ns, max_event_ts_ns, &p.request))
        .collect();
    if overlapping.is_empty() {
        return Ok(ErasureRewriteOutcome::NoApplicableRequests);
    }

    // Empty-bucket guard: a windowless request's `bucket_may_overlap` returns
    // `true` before the `min > max` empty sentinel, so an empty RawL0 bucket
    // (zero L0 commits, never compacted) survives the overlap filter above with
    // no inputs to rewrite. Building a rewrite here would call
    // `compute_rewrite_input_set_hash` with an empty `inputs` and no superseded
    // key, which panics. There is nothing to erase, so report it as no
    // applicable request and write nothing.
    if is_empty_raw_l0(&live) {
        return Ok(ErasureRewriteOutcome::NoApplicableRequests);
    }

    // Idempotence/termination guard: if the bucket's live record
    // is already a RewriteRecord whose `drops` name every overlapping request,
    // this bucket has already been rewritten for all of them and there is
    // nothing new to erase. Re-publishing here would recompute a different
    // input_set_hash -- the live record set is now the rewrite output (the
    // superseded target), not the original L0 inputs -- and land a no-op
    // RewriteRecord (dropped_count 0) superseding the prior one, repeatable on
    // every maintenance pass. Skipping converges the generation instead. A
    // genuinely new request (one not yet named) still falls through to a
    // rewrite whose `drops` name every overlapping request, including the
    // already-applied ones with dropped_count 0, so the sibling-case
    // completion condition (ADR-0064 §4) stays satisfiable.
    if let Some((_, _, named)) = &live_rewrite
        && overlapping
            .iter()
            .all(|p| named.contains(p.request.request_id.as_str()))
    {
        return Ok(ErasureRewriteOutcome::AlreadyApplied);
    }

    // ADR-4233 decision 3: the part version and the rewrite-record ceiling are
    // fixed here, before the claim. A refusal leaves the request pending, as
    // any failed pass does. `rewrite-record` is a content-versioned ceiling
    // (ADR-5255 decision 6): the record is written at the version its content
    // needs, so its activation owes the bucket no fence.
    let compat_run = match crate::compat_policy::part_family(bucket.signal) {
        Some(part) => {
            crate::compat_policy::begin_bucket_run_with_ceilings(
                store,
                config,
                bucket,
                "erasure rewrite",
                &[part],
                &[ravel_catalog::compat::FAMILY_REWRITE_RECORD],
            )
            .await?
        }
        None => None,
    };
    // ADR-1746 decision 4: the run's part version, checked before the claim,
    // the build and every PUT. A refusal leaves the request pending too.
    crate::format_floor::check_output_floor(
        store,
        config,
        bucket,
        "erasure rewrite",
        compat_run.as_ref().or(config.compat_run.as_ref()),
    )
    .await?;

    // The bucket claim (ADR-1029, the 2026-10-03 amendment), the same one a
    // compaction of this bucket takes, held from before the build through the
    // record PUT. A compaction record and a rewrite record have different keys,
    // so neither's `CreateIfAbsent` refuses the other; without the claim a
    // compaction planned from the unerased inputs could publish after this
    // rewrite and serve the erased rows again. A pass refused the claim backs
    // off and publishes nothing; the `.dreq` stays pending and a later pass
    // retries.
    let (guard, claim) = match claim_bucket(store, config, bucket, "erasure_rewrite").await? {
        BucketClaim::Held { guard, stolen } => (Some(guard), Some(ClaimAcquisition { stolen })),
        BucketClaim::NotParticipating => (None, None),
        BucketClaim::Skipped(skip) => {
            return Ok(ErasureRewriteOutcome::Rewritten {
                parts: 0,
                publish: PublishOutcome::Abandoned,
                abandoned: Some(ErasureAbandon::ClaimHeld {
                    reason: skip.reason,
                }),
                claim: None,
            });
        }
    };
    // The guard rides on this run's own config clone, as compaction's does, so
    // the merge checkpoints inside the logs and spans builds renew it.
    let run_config = CompactorConfig {
        claim_guard: guard.clone().or_else(|| config.claim_guard.clone()),
        compat_run: compat_run.or_else(|| config.compat_run.clone()),
        ..config.clone()
    };
    let built = build_and_publish_rewrite(
        store,
        clock,
        &run_config,
        bucket,
        &listing,
        live,
        &overlapping,
        start_ns,
    )
    .await;
    let mut unwritable = None;
    let (parts, publish, abandoned) = match built {
        Err(MaintainError::ClaimLost { at }) => {
            tracing::info!(
                signal = ?bucket.signal,
                shard = bucket.shard,
                ingest_hour_bucket = bucket.ingest_hour_bucket,
                checkpoint = at,
                "erasure rewrite cancelled at a claim checkpoint; nothing published (ADR-1029)"
            );
            let cancelled_at = match guard.as_ref() {
                Some(guard) => guard.cancelled_at().await,
                None => None,
            };
            let Some(at) = cancelled_at else {
                return Err(MaintainError::Invariant(format!(
                    "an erasure rewrite reported its claim lost at {at} without a guard that \
                     recorded the cancellation"
                )));
            };
            (
                0,
                PublishOutcome::Abandoned,
                Some(ErasureAbandon::ClaimLost { at }),
            )
        }
        // Refused before the merge: nothing was built. Only this typed refusal
        // becomes an outcome; every other error still fails the pass.
        Err(MaintainError::UnwritableInput {
            object_key,
            reason,
            detail,
        }) => {
            unwritable = Some((object_key, reason, detail));
            (0, PublishOutcome::Abandoned, None)
        }
        other => other?,
    };
    if let Some(guard) = guard
        && guard.cancelled_at().await.is_none()
        && let Err(err) = guard.complete(store).await
    {
        tracing::warn!(
            signal = ?bucket.signal,
            shard = bucket.shard,
            ingest_hour_bucket = bucket.ingest_hour_bucket,
            work_id = %guard.work_id_hex(),
            error = %err,
            "erasure rewrite finished, but marking its claim completed failed; \
             the claim ages out under its lease (ADR-1029)"
        );
    }
    if let Some((object_key, reason, detail)) = unwritable {
        note_erasure_unwritable_object(bucket, &object_key, reason, &detail);
        return Ok(ErasureRewriteOutcome::BlockedByUnwritableObject {
            object_key,
            reason,
            claim,
        });
    }

    invalidate_after_publish(memo, bucket, &publish);
    Ok(ErasureRewriteOutcome::Rewritten {
        parts,
        publish,
        abandoned,
        claim,
    })
}

/// The signal-specific build and the shared publish tail of
/// [`erasure_rewrite_bucket`], run under the bucket claim when one is held.
///
/// After the build, the last claim checkpoint, and then the pre-publish
/// re-list: a record set that moved since `planned` (a compaction record that
/// landed meanwhile above all) means the build no longer covers the bucket's
/// live records, so nothing is published and the outcome is
/// [`PublishOutcome::Abandoned`] with zero parts and
/// [`ErasureAbandon::RecordSetChanged`]. A publish abandoned at the deadline
/// reports [`ErasureAbandon::Deadline`].
#[allow(clippy::too_many_arguments)]
async fn build_and_publish_rewrite(
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    config: &CompactorConfig,
    bucket: &Bucket,
    planned: &BucketListing,
    live: LiveInputs,
    overlapping: &[&PendingErasureRequest],
    start_ns: i64,
) -> Result<(usize, PublishOutcome, Option<ErasureAbandon>)> {
    let named_inputs: Vec<String> = match &live {
        LiveInputs::RawL0(inputs) => inputs.iter().map(|i| i.commit_key.clone()).collect(),
        LiveInputs::Existing { .. } => Vec::new(),
    };
    let (supersession, build) = match bucket.signal {
        Signal::Metrics => {
            let applicable: Vec<ApplicableRequest> = overlapping
                .iter()
                .map(|p| ApplicableRequest {
                    request_id: p.request.request_id.clone(),
                    matcher: ErasureMatcher::from_request(&p.request),
                })
                .collect();

            let (catalogs, supersession) =
                load_live_catalogs_and_target(store, config, live).await?;

            let mut applied_request_ids: Vec<String> =
                applicable.iter().map(|r| r.request_id.clone()).collect();
            applied_request_ids.sort();
            let input_set_hash = match &supersession {
                RewriteSupersession::RawL0(ids) => {
                    erasure::compute_rewrite_input_set_hash(ids, None, &applied_request_ids)
                }
                RewriteSupersession::Existing(key) => erasure::compute_rewrite_input_set_hash(
                    &[],
                    Some(key.as_str()),
                    &applied_request_ids,
                ),
            };

            let build = build_rewrite(
                store,
                bucket,
                config,
                &catalogs,
                &applicable,
                &input_set_hash,
                supersession.run_provenance(),
            )
            .await?;
            (supersession, build)
        }
        Signal::Logs => {
            let applicable: Vec<ApplicableLogRequest> = overlapping
                .iter()
                .map(|p| ApplicableLogRequest {
                    request_id: p.request.request_id.clone(),
                    matcher: LogErasureMatcher::from_request(&p.request),
                })
                .collect();

            let (object_keys, supersession) = live_input_object_keys_and_target(live)?;

            let mut applied_request_ids: Vec<String> =
                applicable.iter().map(|r| r.request_id.clone()).collect();
            applied_request_ids.sort();
            let input_set_hash = match &supersession {
                RewriteSupersession::RawL0(ids) => {
                    erasure::compute_rewrite_input_set_hash(ids, None, &applied_request_ids)
                }
                RewriteSupersession::Existing(key) => erasure::compute_rewrite_input_set_hash(
                    &[],
                    Some(key.as_str()),
                    &applied_request_ids,
                ),
            };

            let build = build_rewrite_logs(
                store,
                bucket,
                config,
                &object_keys,
                &applicable,
                &input_set_hash,
            )
            .await?;
            (supersession, build)
        }
        Signal::Spans => {
            let applicable: Vec<ApplicableSpanRequest> = overlapping
                .iter()
                .map(|p| ApplicableSpanRequest {
                    request_id: p.request.request_id.clone(),
                    matcher: SpanErasureMatcher::from_request(&p.request),
                })
                .collect();

            let (object_keys, supersession) = live_input_object_keys_and_target(live)?;

            let mut applied_request_ids: Vec<String> =
                applicable.iter().map(|r| r.request_id.clone()).collect();
            applied_request_ids.sort();
            let input_set_hash = match &supersession {
                RewriteSupersession::RawL0(ids) => {
                    erasure::compute_rewrite_input_set_hash(ids, None, &applied_request_ids)
                }
                RewriteSupersession::Existing(key) => erasure::compute_rewrite_input_set_hash(
                    &[],
                    Some(key.as_str()),
                    &applied_request_ids,
                ),
            };

            let build = build_rewrite_spans(
                store,
                bucket,
                config,
                &object_keys,
                &applicable,
                &input_set_hash,
            )
            .await?;
            (supersession, build)
        }
        other => {
            return Err(MaintainError::Invariant(format!(
                "erasure rewrite has no driver for signal {other:?} (erasure rewrite scopes metrics/logs/spans only)"
            )));
        }
    };

    crate::claim_guard::checkpoint(config, store, crate::claim_guard::Checkpoint::Publish).await?;
    if relist_changed(store, bucket, planned, config.request_ledger.as_ref())
        .await?
        .is_some()
    {
        return Ok((
            0,
            PublishOutcome::Abandoned,
            Some(ErasureAbandon::RecordSetChanged),
        ));
    }
    let named: Vec<&str> = named_inputs.iter().map(String::as_str).collect();
    crate::late_commit::assert_names_no_late_record(planned, &named, "erasure rewrite");
    let parts = build.parts.len();
    // The written output's part keys, captured before `build` is consumed, so
    // the output-content invariant below re-reads exactly the objects this
    // publish wrote. Empty where assertions compile out.
    let output_part_keys: Vec<String> = if ravel_invariant::EVALUATES {
        build.parts.iter().map(|p| p.key.clone()).collect()
    } else {
        Vec::new()
    };
    let publish =
        publish_rewrite_record(store, config, clock, bucket, supersession, build, start_ns).await?;
    // `publish_rewrite_record` abandons at its deadline check and nowhere else.
    let abandoned =
        matches!(publish, PublishOutcome::Abandoned).then_some(ErasureAbandon::Deadline);

    // RewriteOutputsAreInputsMinusErased (ADR-4326 lifecycle), metrics: re-read
    // the written output and confirm no surviving sample matches an applied
    // erasure request. Judged from the published part bytes, not the build-time
    // keep/drop decision, so the `rewrite-keeps-erased-records` mutant that
    // carried an erased sample into the output is caught here. A re-read or
    // decode that fails records nothing and leaves the publish's result as it
    // is.
    if ravel_invariant::EVALUATES
        && bucket.signal == Signal::Metrics
        && matches!(publish, PublishOutcome::Published)
    {
        let _clean =
            rewrite_output_minus_erased(store, config, &output_part_keys, overlapping).await;
        ravel_invariant::inv_always_if_known!(
            _clean,
            "erasure: a rewrite's output is its inputs minus the erased records",
            std::collections::BTreeMap::from([
                ("bucket", bucket_prefix_for_error(bucket)),
                // Content-addressed, so a test isolates its own evaluation by
                // part key even though every metrics rewrite shares the message
                // and bucket prefix.
                ("parts", output_part_keys.join(",")),
            ])
        );
    }

    Ok((parts, publish, abandoned))
}

/// Whether the metrics rewrite output parts named by `part_keys` hold no
/// surviving sample that any `overlapping` request's erasure predicate matches
/// (`RewriteOutputsAreInputsMinusErased`): `Some(true)` when the output is
/// clean, `Some(false)` when it carries an erased sample, `None` when a part
/// could not be re-read or decoded. The evidence is the decoded output bytes,
/// independent of the build's own keep/drop decision.
async fn rewrite_output_minus_erased(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    part_keys: &[String],
    overlapping: &[&PendingErasureRequest],
) -> Option<bool> {
    match output_erased_leak(store, config, part_keys, overlapping).await {
        Ok(leak) => {
            if let Some((series, ts_ns)) = &leak {
                tracing::error!(
                    parts = %part_keys.join(","),
                    series = %series,
                    ts_ns,
                    "erasure rewrite output still carries a sample an applied request erases"
                );
            }
            Some(leak.is_none())
        }
        Err(_) => None,
    }
}

/// The first `(series_id_hex, ts_ns)` in the written metrics output parts that
/// an applied erasure request still drops, or `None` when the output is clean.
/// The evidence for `rewrite_output_minus_erased`.
async fn output_erased_leak(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    part_keys: &[String],
    overlapping: &[&PendingErasureRequest],
) -> Result<Option<(String, i64)>> {
    let matchers: Vec<ErasureMatcher> = overlapping
        .iter()
        .map(|p| ErasureMatcher::from_request(&p.request))
        .collect();
    let limits = ReaderLimits::default();

    for key in part_keys {
        let catalog =
            crate::read::load_catalog_from_object(store, config, key.clone(), 0, 0, 0).await?;
        let whole = store.get(key, GetRange::Full).await?.data;
        for series in &catalog.series {
            let labels = series.labels.as_ref();
            if !matchers.iter().any(|m| m.matches_labels(labels)) {
                continue;
            }
            for run in &series.runs {
                let entry = RunEntry {
                    created_unix_ns: run.created_unix_ns,
                    writer_epoch: run.writer_epoch,
                    writer_seq: run.writer_seq,
                    sample_count: run.sample_count,
                    min_ts_ns: run.min_ts_ns,
                    max_ts_ns: run.max_ts_ns,
                    ts_page: (0, 0),
                    val_page: (0, 0),
                    hist_page: (0, 0),
                };
                let ts_page = slice_whole(&whole, run.ts_abs)?;
                let val_page = slice_whole(&whole, run.page_abs)?;
                let surviving_ts: Vec<i64> = match run.kind {
                    ValueKind::Scalar | ValueKind::DeltaScalar => {
                        let mut scratch = Vec::new();
                        let mut timestamps = Vec::new();
                        let mut values = Vec::new();
                        decode_run_pages_soa(
                            &series.series_id,
                            &entry,
                            ts_page.as_ref(),
                            val_page.as_ref(),
                            limits,
                            &mut scratch,
                            &mut timestamps,
                            &mut values,
                        )?;
                        timestamps
                    }
                    ValueKind::Histogram | ValueKind::DeltaHistogram => decode_run_histogram_pages(
                        &series.series_id,
                        &entry,
                        ts_page.as_ref(),
                        val_page.as_ref(),
                        limits,
                    )?
                    .into_iter()
                    .map(|s| s.ts_ns)
                    .collect(),
                };
                for ts in surviving_ts {
                    if matchers.iter().any(|m| m.drops_sample(labels, ts)) {
                        return Ok(Some((hex::encode(series.series_id.0), ts)));
                    }
                }
            }
        }
    }

    Ok(None)
}

/// The catalog-resolver completion verdict for one bucket (ADR-0064 §4 F1).
///
/// Every field is derived through [`ravel_catalog::resolve_rewrite_supersession`]
/// -- the exact supersession chase a snapshot resolve
/// (`ravel_catalog::Catalog::process_bucket`) and the index fold use -- never
/// through [`resolve_live_record`], which the rewrite path uses to pick its own
/// generation and which never computes the raw L0 inputs a query serves. That
/// is the whole point: completion cannot diverge from what a query serves,
/// because it is computed by the same code the query runs.
///
/// The served set is the first of two conditions (ADR-4747 decision (a)). The
/// second is the catalog: a request is also blocked while the HEAD of the
/// tenant and signal that the check read names a snapshot entry for an object
/// one of its rewrites superseded ([`Self::blocked_by_head`]).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct BucketErasureCompletion {
    /// `request_id`s whose `.done` must not be written. A request is here when
    /// it overlaps this bucket's live event range AND the catalog resolver's
    /// live view still serves a record that could carry the subject (a live
    /// raw L0 input, a live un-rewritten compaction part, or a live sibling
    /// rewrite whose `drops` do not name the request), or when the HEAD check
    /// blocked it ([`Self::blocked_by_head`]).
    ///
    /// An unsealed bucket blocks every request whose scope covered it at
    /// acknowledgement ([`bucket_in_scope_at_ack`]) without reading its
    /// contents: the rewrite pass defers that bucket to a later pass, and
    /// completion honors the deferral instead of overtaking it.
    pub blocked: HashSet<String>,
    /// The `request_id`s the HEAD check blocked, each also in
    /// [`Self::blocked`]; a request the served set already blocked is not
    /// repeated here. HEAD names a snapshot entry for an object superseded on
    /// a chain one of the request's own rewrites applied, or HEAD or a part it
    /// names could not be read, or the rollup manifest HEAD names holds the
    /// request ([`Self::held_by_rollup`]), or a chain in this bucket could not
    /// be walked to its end and HEAD still names an object on it (then every
    /// request the served set left open is here, since no surviving record
    /// says which requests the missing generation applied).
    pub blocked_by_head: HashSet<String>,
    /// The ingest hours of the chains the HEAD check found HEAD still naming.
    /// A fold that re-lists such an hour drops those entries. An unreadable
    /// HEAD or part adds no hour, since no refold clears that, and neither does
    /// a rollup hold, whose hour's entries are already the rewritten ones. This
    /// function only reports the hours; it sends them to no refold queue.
    pub refold_hours: BTreeSet<u32>,
    /// The requests the rollup manifest of the HEAD read held, each with the
    /// cause (ADR-4747, rollup scope correction); each is also in
    /// [`Self::blocked_by_head`]. The entry check left the request open, and the
    /// manifest lists a stale day that the request's scope covers and whose
    /// ingest-hour range holds the bucket, or the manifest, HEAD or a part HEAD
    /// names could not be read. No rewrite record has to name the request.
    /// Empty for every signal but metrics.
    pub held_by_rollup: HashMap<String, RollupHold>,
    /// The catalog view could not be established for a reason that must block
    /// completion for every pending request, not just the overlapping ones: the
    /// bucket is under legal hold (ADR-0064 §6 -- the request stays pending
    /// until the hold clears). A list/decode/resolve failure surfaces as an
    /// `Err` from [`bucket_erasure_completion`] instead, so the caller can log
    /// and defer it exactly as the rewrite pass defers its own failures.
    pub unresolved: bool,
    /// The `request_id`s [`judge_erasure_completion`] held on the first-sight
    /// condition (ADR-4747): the HEAD check left each open, but no HEAD read
    /// after the first sights of the bucket's rewrite heads was present,
    /// readable and at a version different from each of them. Each is also in
    /// [`Self::blocked`] and never in [`Self::blocked_by_head`]. Both older
    /// entry points, [`bucket_erasure_completion`] and
    /// [`bucket_erasure_completion_with_reach`], leave it empty.
    pub held_for_newer_head: HashSet<String>,
    /// The ingest hours of the chains whose targets are in
    /// [`Self::held_for_newer_head`]. The condition names no hour to refold:
    /// a HEAD at another version, read by a later pass, meets it whichever
    /// hours that HEAD covers. This hold adds nothing to
    /// [`Self::refold_hours`], though the same hour can be there because HEAD
    /// names another chain of the bucket. Both older entry points leave it
    /// empty.
    pub held_for_newer_head_hours: BTreeSet<u32>,
}

/// Whether `bucket` could hold records that already existed when `request` was
/// acknowledged, which is what puts it in the request's scope (ADR-0064
/// decision 1: the `CreateIfAbsent` ack is when every bound starts, so a record
/// ingested after the ack is not data the request can erase).
///
/// A bucket collects records by INGEST hour, so a bucket whose hour opened
/// after the ack holds post-ack records only, however old their event times
/// are. `clock_skew_allowance_ns` is the same margin the seal rule itself uses
/// ([`CompactorConfig::seal_margin_ns`]): without it a record ingested just
/// before the ack by a writer whose clock leads the pass's could land in the
/// next hour bucket and read as out of scope.
///
/// Scope here is deliberately NOT narrowed by the predicate's event-time
/// window, the way [`bucket_may_overlap`] narrows a sealed bucket's. An
/// unsealed bucket has no complete event range to prune against yet, and a
/// backfilled record carrying any event time can still be ingested into it. The
/// cost of that conservatism is one seal ([`erasure_seal_wait_bound_ns`]).
fn bucket_in_scope_at_ack(
    bucket: &Bucket,
    request: &ErasureRequest,
    config: &CompactorConfig,
) -> bool {
    bucket.start_ns()
        <= request
            .created_unix_ns
            .saturating_add(config.clock_skew_allowance_ns)
}

/// The ingest hour a unix-nanosecond instant falls in, matching
/// [`Bucket::start_ns`]/[`Bucket::end_ns`] (`ingest_hour_bucket` is unix hours,
/// covering `[hour * NS_PER_HOUR, (hour + 1) * NS_PER_HOUR)`). A negative or
/// out-of-`u32`-range instant clamps rather than wrapping; neither occurs for a
/// real acknowledgement, but the derivation must not silently produce a wrong
/// hour if one ever did.
fn ingest_hour_of(unix_ns: i64) -> u32 {
    u32::try_from(unix_ns.max(0) / NS_PER_HOUR).unwrap_or(u32::MAX)
}

/// The distinct ingest hours open at the acknowledgements in `pending`: the hour
/// each request's [`ErasureRequest::created_unix_ns`] falls in.
///
/// A pass discovers its buckets from the commit-prefix listing
/// (`list_erasure_scan_hours` in the server driver), which cannot return an hour
/// whose pre-acknowledgement flush has not published a commit record yet -- and
/// "nothing committed yet" is exactly the state a flush still buffering at the
/// ack leaves behind. That hour is nonetheless in the request's scope: it is
/// unsealed until its seal bound ([`erasure_seal_wait_bound_ns`]) elapses,
/// whether or not anything has been committed into it. A pass that examined only
/// the listed hours would never see the bucket, complete the request, and leave
/// the hour to seal carrying the subject's pre-ack records that no later pass
/// revisits -- the resurrection ADR-0064 section 4 exists to prevent, reached by
/// never discovering the bucket rather than by deferring an examined one. The
/// driver unions these hours into every shard's discovered hours so the
/// completion gate considers the bucket whether or not the listing returned it.
///
/// Locating the hour is a pure calendar computation, deliberately NOT a second
/// scope judgment: whether the bucket puts records in a request's scope is
/// decided in exactly one place, [`bucket_in_scope_at_ack`] inside
/// [`bucket_erasure_completion`], run over this hour's bucket exactly as over a
/// listed one. Because the ack falls inside its own hour, that gate always finds
/// the derived bucket in scope, so discovery and the gate cannot disagree. A
/// later hour that opened after the ack is neither derived here nor -- absent a
/// commit record -- listed, so it never holds completion open; that is what
/// keeps the wait bounded to the single hour open at the ack.
pub fn ack_open_ingest_hours(pending: &[PendingErasureRequest]) -> BTreeSet<u32> {
    pending
        .iter()
        .map(|entry| ingest_hour_of(entry.request.created_unix_ns))
        .collect()
}

/// The longest a `.done` can wait on an unsealed in-scope bucket: ADR-0064
/// decision 3 point 1's own bound, `max_ingest_lag` plus one bucket span, plus
/// the seal margin the code actually applies (`max_flush_lifetime +
/// clock_skew_allowance`, [`CompactorConfig::seal_margin_ns`]). With defaults
/// that is 2 h + 1 h + 1 h + 5 min = 4 h 5 min.
///
/// Only the hour open at acknowledgement can impose this wait: a later hour is
/// out of the request's scope ([`bucket_in_scope_at_ack`]), so ingest that
/// never stops does not extend the bound. Numerically this is the same
/// composition as [`CompactorConfig::retention_floor_ns`], which exists for the
/// same reason (a bucket must not be acted on before it is guaranteed sealed);
/// the crate's own test asserts the two agree.
///
/// `max_ingest_lag_ns` is the caller's (ravel-catalog's value, mirrored by
/// [`crate::config::DEFAULT_MAX_INGEST_LAG_NS`]) exactly as
/// `retention_floor_ns` takes it, because this crate deliberately holds no
/// ravel-catalog dependency.
pub fn erasure_seal_wait_bound_ns(config: &CompactorConfig, max_ingest_lag_ns: i64) -> i64 {
    max_ingest_lag_ns
        .saturating_add(NS_PER_HOUR)
        .saturating_add(config.seal_margin_ns())
}

/// `erasure_rewrite_deadline` (ADR-0064 §4): a request pending longer than this
/// raises an alarm. It is a fixed default with no knob: the server's erasure
/// pass counts each pending request older than it on the gauge
/// `ravel_maintain_erasure_requests_past_deadline`, which the alert
/// `RavelMaintainErasureRequestPastDeadline` reads. It must exceed
/// [`erasure_seal_wait_bound_ns`], or a completion wait that is working
/// exactly as designed would alarm as a stuck request.
pub const ERASURE_REWRITE_DEADLINE_NS: i64 = 72 * NS_PER_HOUR;

/// Whether one bucket, resolved through the SAME supersession logic the query
/// path uses, still serves any record that could contain the subject of any
/// pending erasure request (ADR-0064 §4, the 2026-08-08 F1 correction).
///
/// This is the completion gate the ADR requires the rewrite pass to derive
/// "through `resolve_rewrite_supersession` and `classify_bucket`, not a bucket
/// LIST in isolation." The rewrite pass classifies a bucket `AlreadyApplied`
/// off [`resolve_live_record`], which picks the live compaction/rewrite record
/// and never computes which raw L0 inputs a query still resolves. So a bucket
/// whose live rewrite names the request but whose chain fails to exclude an L0
/// input the query still serves (the absent-predecessor / partial-input case
/// §4 names, or a live sibling rewrite) reads "done" to the rewrite pass while
/// a snapshot keeps serving the subject.
/// This function closes that gap by reconstructing the query's exact served set:
///
/// 1. `excluded` (raw L0 identities) and `superseded_records` (whole
///    compaction/rewrite records whose parts are dropped) are built exactly as
///    [`ravel_catalog::Catalog::process_bucket`] builds them -- compaction
///    inputs, then [`ravel_catalog::resolve_rewrite_supersession`] over every
///    rewrite record.
/// 2. A request is `blocked` if, restricted to its event-time window, the live
///    (non-excluded / non-superseded) view still serves: a raw L0 record, a
///    compaction part, or a rewrite output part from a rewrite that does not
///    name the request. Each of those is a record a snapshot would resolve and
///    that could still carry the subject.
/// 3. A request the served set left unblocked is then `blocked` while the
///    catalog HEAD of the tenant and signal that the check read still names a
///    snapshot entry for an object one of its rewrites superseded (ADR-4747
///    decision (a)). The question is asked per supersession chain and per
///    request id, as the superseded-input sweep's observing pass asks it, so a
///    chain only another request's rewrite (or a compaction) superseded blocks
///    nothing.
///    A chain in this bucket that cannot be walked to its end blocks every
///    request the served set left open while HEAD still names an object on
///    it, and a chain whose walk was refused blocks every such request without
///    a HEAD read. When the check has to read HEAD or a HEAD-named snapshot
///    part and cannot, it blocks fail-closed; a HEAD or part GET that fails is
///    an `Err`. An absent HEAD names nothing and blocks nothing. The check
///    reads HEAD, the snapshot parts HEAD names and the rollup manifest HEAD
///    names (step 4), and no `.cstat`, `.kidx`, `.rday` or `maint/unn/`
///    object; it writes nothing. This step issues no request at all when
///    every pending request is already blocked or the bucket holds no rewrite
///    record. See [`BucketErasureCompletion::blocked_by_head`] and
///    [`BucketErasureCompletion::refold_hours`].
/// 4. For metrics, every pending request still open is then `blocked` while the
///    rollup manifest that same HEAD names lists a day that the request's scope
///    covers (its window, or every day without one), whose ingest-hour range
///    holds this bucket and one of whose hours has a coverage digest other than
///    the one that HEAD's own entries give, or while that manifest cannot be
///    read, a failed GET included (ADR-4747, rollup scope correction). It asks
///    no rewrite record which requests it applied and needs no superseded input
///    to be left. A HEAD that is absent or names no manifest blocks nothing
///    here, and one that cannot be read blocks. This step reads HEAD when step 3
///    did not. See [`BucketErasureCompletion::held_by_rollup`].
///
/// A request whose window overlaps nothing live here, none of whose rewrites'
/// superseded objects HEAD still names, and that step 4 does not hold, is not
/// blocked. A `.done` is safe for a request only when NO in-scope bucket blocks
/// it. So a request over an hour the fold's reconcile window no longer reaches
/// completes only after a fold re-lists that hour; with no fold of that hour it
/// stays pending.
///
/// A bucket the gate may not judge yet ([`crate::may_judge_completion`]: not
/// sealed, or under the late-commit fence not yet plannable) is handled before
/// any of that, and it blocks rather than passes. ADR-0064 decision 3 point 1
/// defers such a bucket to the NEXT pass, which is a deferral of the rewrite,
/// not a licence to complete: a
/// request marked `.done` is no longer pending, so no later pass revisits it,
/// and the records the bucket seals with are served again the moment the
/// `.dreq` is swept and the query-time filter stops applying. Completion
/// therefore waits for the seal. The wait is bounded, and bounded is what makes
/// it safe: a request's scope is fixed at acknowledgement, so a
/// continuously-ingesting tenant opening new hours forever does not extend it
/// -- the specific hour that was open at the ack seals within
/// [`erasure_seal_wait_bound_ns`], and a later hour is out of scope
/// ([`bucket_in_scope_at_ack`]). Decision 5's concern about a `.dreq` outliving
/// its purpose is not engaged by a wait that ends on its own.
///
/// The remaining front gates (tombstone, legal hold) mirror
/// [`erasure_rewrite_bucket`]: a tombstoned bucket serves nothing; a held
/// bucket keeps every request pending.
///
/// This entry point builds a fresh [`SnapshotReachability`] per call. So each
/// call that reaches the HEAD check, and each for metrics that leaves a request
/// open, issues one HEAD GET, up to one GET of every snapshot part HEAD names
/// (every one when a chain is gated and the answer is clear) and, for a metrics
/// request the entry check left open under a HEAD that names a rollup manifest,
/// one GET of it, and a pass over N such buckets of one tenant and signal reads
/// HEAD N times. The chain
/// gather adds, per call, one LIST of the bucket's commit prefix, one GET of
/// each compaction and rewrite record listed, one of each record a chain walk
/// reaches, and one of the commit record of each raw input those records
/// superseded, on top of the served set's own reads.
/// tests/erasure_catalog_completion.rs pins these figures, and
/// tests/erasure_rollup.rs the manifest's. A pass over many buckets of one
/// tenant and signal reads HEAD and each part once in all through
/// [`bucket_erasure_completion_with_reach`].
pub async fn bucket_erasure_completion(
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    config: &CompactorConfig,
    lease: &dyn LeaseCheck,
    bucket: &Bucket,
    pending: &[PendingErasureRequest],
) -> Result<BucketErasureCompletion> {
    let mut reach = SnapshotReachability::new().with_read_gate(config.read_gate.clone());
    bucket_erasure_completion_with_reach(&mut reach, store, clock, config, lease, bucket, pending)
        .await
}

/// [`bucket_erasure_completion`] with a caller-owned [`SnapshotReachability`],
/// so a pass that judges many buckets of one tenant and signal reads HEAD at
/// most once, and each snapshot part and the rollup manifest HEAD names at most
/// once, instead of once per bucket. Judging the same bucket twice through one
/// cache adds no catalog request.
///
/// The contract: one cache per tenant and signal per pass, never shared across
/// tenants or signals (it holds one HEAD and does not check which tenant and
/// signal it was read for), and its HEAD read after every rewrite record of the
/// buckets it judges was published. A cache first used after the pass's
/// rewrites meets this, as the fresh one [`bucket_erasure_completion`] builds
/// per call does.
///
/// The cache is always present and the check always runs; there is no form of
/// this function that skips it.
pub async fn bucket_erasure_completion_with_reach(
    reach: &mut SnapshotReachability,
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    config: &CompactorConfig,
    lease: &dyn LeaseCheck,
    bucket: &Bucket,
    pending: &[PendingErasureRequest],
) -> Result<BucketErasureCompletion> {
    let (mut out, end) = served_set_answer(store, clock, config, lease, bucket, pending).await?;
    if end == ServedSetEnd::ListsRewrite {
        let gathered = gather_head_chains(store, clock, config, bucket, pending, &mut out).await?;
        gate_head_chains(reach, store, bucket, &gathered.chains, &mut out).await?;
    }
    let scopes = rollup_scopes(bucket, pending, end);
    withhold_by_rollup(reach, store, bucket, &scopes, &mut out).await?;
    Ok(out)
}

/// Which return [`served_set_answer`] took, as far as the HEAD check and the
/// first-sight condition need it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServedSetEnd {
    /// Nothing is pending, or the bucket was listed and lists no rewrite
    /// record: it has no heads, and that is known.
    NoHeads,
    /// The bucket was not judged: not yet judgeable, holding a retention
    /// tombstone, or under a legal hold. Its heads are not known.
    NotJudged,
    /// The bucket was judged and lists a rewrite record, so the HEAD check
    /// applies and the chain gather finds the heads.
    ListsRewrite,
}

/// The served-set half of completion: every step of
/// [`bucket_erasure_completion_with_reach`] before the HEAD check, and which
/// return it took ([`ServedSetEnd`]).
async fn served_set_answer(
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    config: &CompactorConfig,
    lease: &dyn LeaseCheck,
    bucket: &Bucket,
    pending: &[PendingErasureRequest],
) -> Result<(BucketErasureCompletion, ServedSetEnd)> {
    let mut out = BucketErasureCompletion::default();
    if pending.is_empty() {
        return Ok((out, ServedSetEnd::NoHeads));
    }
    // Not yet judgeable: `erasure_rewrite_bucket` defers the REWRITE to a later
    // pass (ADR-0064 decision 3 point 1), so completion must not run ahead of
    // it. Every request whose scope covered this bucket at acknowledgement stays
    // pending until a pass may plan the bucket and rewrites it. Nothing here
    // reads the bucket: an unsealed bucket's listing is incomplete by
    // construction (a flush open at the ack has up to `max_flush_lifetime` to
    // publish its commit record), and under the late-commit fence a sealed one
    // is too until the store's clock is `LATE_COMMIT_SETTLE_NS` past the cutoff
    // (ADR-4561 R3), since an on-time record stamped just before the cutoff may
    // not be listed yet. Either way "it currently serves nothing" is not a proof
    // about the records the rewrite will plan from.
    if !crate::late_commit::may_judge_completion(store, bucket, clock.now_ns(), config) {
        for pending_request in pending {
            if bucket_in_scope_at_ack(bucket, &pending_request.request, config) {
                out.blocked
                    .insert(pending_request.request.request_id.clone());
            }
        }
        return Ok((out, ServedSetEnd::NotJudged));
    }
    let listing = crate::read::list_bucket(store, bucket).await?;
    if listing.tombstone_key.is_some() {
        // A retention tombstone hides the whole bucket from every snapshot, so
        // it serves nothing and blocks no request.
        return Ok((out, ServedSetEnd::NotJudged));
    }
    if bucket_is_held(&listing, lease) {
        // Legal hold wins over erasure (ADR-0064 §6): the request stays pending
        // and the query-time filter keeps hiding the data until the hold clears.
        out.unresolved = true;
        return Ok((out, ServedSetEnd::NotJudged));
    }

    // Decode every compaction and rewrite record present, exactly as
    // `process_bucket` does before resolving supersession.
    let mut compaction_records: Vec<(String, CompactionRecord)> =
        Vec::with_capacity(listing.compaction_record_keys.len());
    for key in &listing.compaction_record_keys {
        compaction_records.push((key.clone(), get_compaction_record(store, key).await?));
    }
    let mut rewrite_records: Vec<(String, RewriteRecord)> =
        Vec::with_capacity(listing.rewrite_record_keys.len());
    for key in &listing.rewrite_record_keys {
        rewrite_records.push((key.clone(), get_rewrite_record(store, key).await?));
    }

    // Build the query path's two exclusion sets. `excluded` names raw L0
    // identities that a compaction or rewrite superseded; `superseded_records`
    // names whole compaction/rewrite records whose output parts are dropped.
    //
    // Overlapping compaction records resolve to one authoritative record per
    // overlap component, through the same function the snapshot resolver and
    // the index fold use: only a WINNER's inputs are excluded, so an input
    // only a loser names stays in `live_l0` because that is where a query
    // reads it from, and a loser's parts are dropped below. Building the
    // exclusion set from every record instead would hide a resolvable raw L0
    // from this gate and let a `.done` be written while the subject is still
    // returnable.
    //
    // A record a present version 2 record supersedes is excluded the same way,
    // and a version 2 record whose predecessor a live rewrite supersedes is
    // dropped before the selection, as the resolver drops it: its parts are a
    // re-encode of the pre-erasure data.
    let prefix = keys::commit_shard_hour_prefix(
        &bucket.tenant_hash,
        bucket.signal,
        bucket.shard,
        bucket.ingest_hour_bucket,
    )?;
    let unresolvable = |e: ravel_catalog::CatalogError| {
        MaintainError::Invariant(format!(
            "erasure completion: catalog supersession resolution failed for {prefix}: {e}"
        ))
    };
    let dominated = ravel_catalog::erasure_dominated_compaction_records(
        &compaction_records,
        &rewrite_records,
        &prefix,
    )
    .map_err(unresolvable)?;
    let candidates: Vec<(&str, &CompactionRecord)> = compaction_records
        .iter()
        .map(|(k, r)| (k.as_str(), r))
        .filter(|(k, _)| !dominated.contains(k))
        .collect();
    let selection = ravel_catalog::select_authoritative_compaction_records(&candidates)
        .map_err(unresolvable)?;
    let mut excluded: HashSet<(String, u64, u64)> = HashSet::new();
    for (key, record) in &candidates {
        if selection.is_excluded(key) {
            continue;
        }
        for input in &record.inputs {
            excluded.insert((
                input.writer_id.clone(),
                input.writer_epoch,
                input.writer_seq,
            ));
        }
    }
    let losing_records: HashSet<String> = selection
        .excluded()
        .chain(dominated.iter().copied())
        .map(str::to_owned)
        .collect();
    let mut superseded_records: HashSet<String> = HashSet::new();
    if !rewrite_records.is_empty() {
        let compaction_by_key: HashMap<&str, &CompactionRecord> = compaction_records
            .iter()
            .map(|(k, r)| (k.as_str(), r))
            .collect();
        let rewrite_by_key: HashMap<&str, &RewriteRecord> = rewrite_records
            .iter()
            .map(|(k, r)| (k.as_str(), r))
            .collect();
        for (rkey, record) in &rewrite_records {
            ravel_catalog::resolve_rewrite_supersession(
                rkey,
                record,
                &prefix,
                &compaction_by_key,
                &rewrite_by_key,
                &mut excluded,
                &mut superseded_records,
            )
            .map_err(|e| {
                MaintainError::Invariant(format!(
                    "erasure completion: catalog supersession resolution failed for {rkey}: {e}"
                ))
            })?;
        }
    }

    // The live view a snapshot would serve: raw L0 records whose identity no
    // record excluded, compaction records no rewrite superseded, and rewrite
    // records no newer rewrite superseded.
    let l0_inputs = crate::read::load_inputs(
        store,
        bucket,
        &listing.commit_keys,
        config.input_read_concurrency,
    )
    .await?;
    let live_l0: Vec<&crate::read::InputRecord> = l0_inputs
        .iter()
        .filter(|ir| {
            !excluded.contains(&(
                ir.record.writer_id.to_string(),
                ir.record.writer_epoch,
                ir.record.writer_seq,
            ))
        })
        .collect();
    let live_compactions: Vec<&CompactionRecord> = compaction_records
        .iter()
        .filter(|(key, _)| !superseded_records.contains(key) && !losing_records.contains(key))
        .map(|(_, record)| record)
        .collect();
    let live_rewrites: Vec<&RewriteRecord> = rewrite_records
        .iter()
        .filter(|(key, _)| !superseded_records.contains(key))
        .map(|(_, record)| record)
        .collect();

    for pending_request in pending {
        let request = &pending_request.request;
        if bucket_serves_subject(request, &live_l0, &live_compactions, &live_rewrites) {
            out.blocked.insert(request.request_id.clone());
        }
    }
    let end = if listing.rewrite_record_keys.is_empty() {
        ServedSetEnd::NoHeads
    } else {
        ServedSetEnd::ListsRewrite
    };
    Ok((out, end))
}

/// One chain the HEAD check gates: its hour, the objects it superseded, and
/// the open request ids it holds while HEAD names one of them.
#[derive(Debug, Clone)]
struct HeadChain {
    ingest_hour_bucket: u32,
    objects: Vec<SnapshotObject>,
    targets: Vec<String>,
}

/// The chain gather of the HEAD check: the chains to gate, the heads (the
/// rewrite records the gather read that no other of them supersedes), and
/// whether the gather walked the bucket's chains, so `heads` are all of them.
#[derive(Debug, Clone, Default)]
struct HeadChains {
    chains: Vec<HeadChain>,
    heads: Vec<String>,
    determined: bool,
}

/// Add each of `ids` to [`BucketErasureCompletion::blocked`], and to
/// [`BucketErasureCompletion::blocked_by_head`] when it was not blocked yet.
fn block_by_head<'a>(out: &mut BucketErasureCompletion, ids: impl IntoIterator<Item = &'a str>) {
    for id in ids {
        if out.blocked.insert(id.to_string()) {
            out.blocked_by_head.insert(id.to_string());
        }
    }
}

/// The requests the rollup condition is judged for in `bucket`: every pending
/// request, whatever rewrite records name, because a record that named one can
/// be superseded and swept while a rollup part built before it is still named.
/// None for a signal other than metrics, whose HEAD names no rollup manifest,
/// and none in a bucket [`served_set_answer`] did not judge: a retention
/// tombstone exempts it (ADR-4747, residual 18), and the other two answers
/// already hold each request the bucket is in scope of.
fn rollup_scopes(
    bucket: &Bucket,
    pending: &[PendingErasureRequest],
    end: ServedSetEnd,
) -> Vec<RollupScope> {
    if bucket.signal != Signal::Metrics || end == ServedSetEnd::NotJudged {
        return Vec::new();
    }
    pending
        .iter()
        .map(|p| RollupScope::from_request(&p.request))
        .collect()
}

/// The rollup condition (ADR-4747, rollup scope correction): block each request
/// of `scopes` still open while [`SnapshotReachability::rollup_hold`] holds it
/// in this bucket. With none open it reads nothing.
///
/// The first-sight rule is not applied to a request with no gated chain: the
/// digests are compared with the entries of the HEAD that names the manifest,
/// so an older HEAD read proves nothing more.
async fn withhold_by_rollup(
    reach: &mut SnapshotReachability,
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    scopes: &[RollupScope],
    out: &mut BucketErasureCompletion,
) -> Result<()> {
    let hour = bucket.ingest_hour_bucket;
    for scope in scopes {
        let id = &scope.request_id;
        if out.blocked.contains(id) {
            continue;
        }
        let Some(report) = reach
            .rollup_hold(store, &bucket.tenant_hash, bucket.signal, hour, scope)
            .await?
        else {
            continue;
        };
        block_by_head(out, [id.as_str()]);
        out.held_by_rollup.insert(id.clone(), report.hold);
        if reach.logged_rollup_holds.insert((id.clone(), report.hold)) {
            log_rollup_hold(bucket, id, &report);
        }
    }
    Ok(())
}

fn log_rollup_hold(bucket: &Bucket, request_id: &str, report: &RollupHoldReport) {
    let tenant = bucket.tenant_hash.to_hex();
    if report.hold == RollupHold::HeadUnreadable {
        tracing::warn!(
            tenant = %tenant,
            signal = ?bucket.signal,
            shard = bucket.shard,
            ingest_hour = bucket.ingest_hour_bucket,
            request_id = %request_id,
            cause = report.hold.cause(),
            detail = %report.detail,
            "erasure completion withheld by a catalog HEAD that cannot be read, so the rollup \
             condition cannot be judged; no .done is written and the request stays pending"
        );
        return;
    }
    tracing::warn!(
        tenant = %tenant,
        signal = ?bucket.signal,
        shard = bucket.shard,
        ingest_hour = bucket.ingest_hour_bucket,
        request_id = %request_id,
        cause = report.hold.cause(),
        manifest = %report.manifest_key,
        detail = %report.detail,
        "erasure completion withheld by the rollup manifest the catalog HEAD names; no .done is \
         written and the request stays pending"
    );
}

/// The part of the HEAD check (ADR-4747 decision (a), rule 1) before it reads
/// HEAD: the chain gather, and the block a refused walk gives without a HEAD
/// read. [`HeadChains::determined`] is set only at the normal end: no open
/// request gathers nothing, and a refused walk drops its chains.
///
/// The chains are gathered as the superseded-input sweep's observing pass
/// gathers them, every chain whatever its age. Only a rewrite's chain carries a
/// request id or can be cut, so the caller runs this only for a bucket that
/// lists a rewrite record.
async fn gather_head_chains(
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    config: &CompactorConfig,
    bucket: &Bucket,
    pending: &[PendingErasureRequest],
    out: &mut BucketErasureCompletion,
) -> Result<HeadChains> {
    let open: Vec<(&str, String)> = pending
        .iter()
        .map(|p| p.request.request_id.as_str())
        .filter(|id| !out.blocked.contains(*id))
        .map(|id| (id, canonical_request_id(id)))
        .collect();
    if open.is_empty() {
        return Ok(HeadChains::default());
    }
    let gathered = gather_superseded_groups(
        store,
        clock.now_ns(),
        config,
        &bucket.tenant_hash,
        bucket.signal,
        bucket.shard,
        Some(&[bucket.ingest_hour_bucket]),
        SweepMode::GateOnly,
    )
    .await?;
    let every_open: Vec<&str> = open.iter().map(|(id, _)| *id).collect();
    // A refused walk gathered nothing of its chain, so no group can say which
    // requests the generations below the refusing record applied.
    if !gathered.refused_buckets.is_empty() {
        block_by_head(out, every_open);
        return Ok(HeadChains::default());
    }
    let heads = gathered.rewrite_heads();
    let mut chains = Vec::new();
    for group in gathered.groups {
        let applied: HashSet<String> = group
            .request_ids
            .iter()
            .map(|id| canonical_request_id(id))
            .collect();
        let targets: Vec<String> = if group.truncated {
            every_open.iter().map(|id| (*id).to_string()).collect()
        } else {
            open.iter()
                .filter(|(_, canonical)| applied.contains(canonical))
                .map(|(id, _)| (*id).to_string())
                .collect()
        };
        if targets.is_empty() {
            continue;
        }
        // ADR-4747 rule 1 gains no clause for count indexes (ADR-5255
        // decision 8): the entry check covers a superseded record's index,
        // because the fold writes a part's index references from the same
        // live records as its entries.
        let objects = group
            .objects
            .into_iter()
            .filter(|o| !matches!(o, SnapshotObject::CountIndex { .. }))
            .collect();
        chains.push(HeadChain {
            ingest_hour_bucket: group.ingest_hour_bucket,
            objects,
            targets,
        });
    }
    Ok(HeadChains {
        chains,
        heads,
        determined: true,
    })
}

/// The entry check of rule 1: gate each chain with
/// [`SnapshotReachability::object_gate`] and block its targets on any answer but
/// clear. A chain with no object to gate reads no HEAD. The marker step is not
/// asked: it lists `maint/unn/` and may write, and completion deletes nothing.
async fn gate_head_chains(
    reach: &mut SnapshotReachability,
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    chains: &[HeadChain],
    out: &mut BucketErasureCompletion,
) -> Result<()> {
    for chain in chains {
        let gate = reach
            .object_gate(
                store,
                &bucket.tenant_hash,
                bucket.signal,
                chain.ingest_hour_bucket,
                &chain.objects,
            )
            .await?;
        let targets = chain.targets.iter().map(String::as_str);
        match gate {
            SnapshotGate::Clear => {}
            SnapshotGate::Blocked(SnapshotBlock::Named) => {
                block_by_head(out, targets);
                out.refold_hours.insert(chain.ingest_hour_bucket);
            }
            SnapshotGate::Blocked(SnapshotBlock::Unreadable | SnapshotBlock::PinnedWindow) => {
                block_by_head(out, targets);
            }
        }
    }
    Ok(())
}

/// The first sight of one rewrite record (ADR-4747): the HEAD of its tenant
/// and signal as read by a GET issued after this process listed the record.
/// Versions are compared for equality only, as opaque store versions. The
/// rule assumes a HEAD version that was replaced is never written again. On a
/// store that derives the version from the bytes, each of the three writers of
/// HEAD has to give it new bytes: a fold by its folder id and creation time, the
/// key-index rebuild by leaf references that are only added or made readable,
/// and the rollup builder by a fresh folder id for each CAS attempt (ADR-4747,
/// the HEAD writer correction).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FirstSight {
    /// HEAD answered NotFound.
    Absent,
    /// HEAD was present and readable at this store version.
    Version(Version),
}

/// The first-sight condition's state for one tenant and signal (ADR-4747):
/// for each live rewrite record heading a chain the HEAD check gates, the
/// [`FirstSight`] taken for it and its stamp, plus the stamp counter.
///
/// The rule it carries, on top of the served set and the HEAD check of
/// [`bucket_erasure_completion_with_reach`]:
///
/// - R1. A record's first sight is the store version of HEAD, or "absent",
///   read by a GET issued after this process listed the record. It is taken
///   once per record and never replaced by a later read.
/// - R2. A request completes only on a present and readable HEAD whose
///   version differs from the first sight of every such record, read after
///   those first sights were taken. A record with no first sight gets one on
///   this pass and cannot complete on it.
/// - R3. An absent HEAD is a first sight and never a completing read. An
///   unreadable HEAD blocks as the HEAD check does and gives no first sight.
/// - R4. Nothing is written for first sights, on the store or on local disk.
///   They live in this value only; a restart loses them, and the next owner
///   takes its own.
/// - R5. A request with no gated chain is untouched and completes as the
///   older entry points complete it, the rollup condition included.
///
/// An entry is dropped only once its record is known to head no chain: by
/// [`judge_erasure_completion`] for a bucket whose gather determined its
/// heads ([`GatheredErasureCompletion::heads_determined`]), by
/// [`Self::retain_gathered`], which a caller runs only after a complete pass
/// (every bucket gathered, nothing deferred, every gathered bucket's heads
/// determined), or by [`Self::clear`]. A pass that defers, or gathers a bucket
/// whose heads it could not determine, drops nothing at pass level, because
/// the amendment's decision point 1 says a first sight "is taken once per
/// record and never replaced by a later read", and a record dropped while it
/// still heads a chain would get a later one.
///
/// The order of reads is kept by stamps from this value's counter: each
/// [`gather_erasure_completion`] draws one after its last LIST returns, and
/// [`judge_erasure_completion`] draws one just before the cache's HEAD GET
/// and just before a fresh HEAD GET. Each value takes its own id at
/// construction, and every stamp is tied to the id of the value that drew it;
/// a stamp counts only for that value. A cache read serves as a record's
/// first sight only when the cache's stamp and the bucket's gather stamp are
/// both this value's and the cache's is above the gather's, and permits a
/// request only when its stamp is this value's, above every head's
/// first-sight stamp, and its version is present, readable and different
/// from each.
///
/// The caller owns it, one per tenant and signal, kept across passes; gathers
/// and judges each bucket with it, and judges a pass's buckets through one
/// fresh cache that only this value judges with. A judge through a cache
/// another value loaded, or of a bucket another value gathered, takes one
/// fresh HEAD GET for such a bucket with a head that has no first sight yet,
/// and holds what the HEAD check left open on that judge; a cache another
/// value loaded completes nothing for this one. Misuse costs requests and
/// passes, never safety. The id counter is the only process-wide value, and
/// it holds no first sight. It is not `Clone`: a copy would share the id and
/// diverge.
#[derive(Debug)]
pub struct ErasureFirstSights {
    id: u64,
    entries: HashMap<String, (FirstSight, u64)>,
    stamps: u64,
}

/// The next [`ErasureFirstSights`] id. Ids start at 1 and are never reused
/// in a process.
static NEXT_FIRST_SIGHTS_ID: AtomicU64 = AtomicU64::new(1);

impl Default for ErasureFirstSights {
    fn default() -> Self {
        ErasureFirstSights {
            id: NEXT_FIRST_SIGHTS_ID.fetch_add(1, Ordering::Relaxed),
            entries: HashMap::new(),
            stamps: 0,
        }
    }
}

impl ErasureFirstSights {
    /// The first sight taken for the rewrite record at `record_key`, if any.
    pub fn get(&self, record_key: &str) -> Option<&FirstSight> {
        self.entries.get(record_key).map(|(sight, _)| sight)
    }

    /// The number of records with a first sight.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether no record has a first sight.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Drop every first sight. The id and the stamp counter are kept, so a
    /// later stamp is still above every earlier one.
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// Keep only the first sights of the records in `gathered`, the union of
    /// [`GatheredErasureCompletion::heads`] over every bucket a pass gathered.
    /// The id and the stamp counter are kept.
    ///
    /// Call it only after a complete pass: every bucket the pass judges was
    /// gathered, nothing deferred, and every gathered bucket's
    /// [`GatheredErasureCompletion::heads_determined`] is true. After any
    /// other pass a record outside `gathered` may still head a chain, and a
    /// first sight "is taken once per record and never replaced by a later
    /// read" (ADR-4747, the fold race amendment, decision point 1). A record
    /// dropped here and gathered again later gets a new first sight, taken
    /// after the old one, which can only delay a completion, never permit one
    /// early.
    pub fn retain_gathered(&mut self, gathered: &HashSet<String>) {
        self.entries.retain(|key, _| gathered.contains(key));
    }

    fn next_stamp(&mut self) -> u64 {
        self.stamps = self.stamps.saturating_add(1);
        self.stamps
    }
}

/// One bucket gathered by [`gather_erasure_completion`] for
/// [`judge_erasure_completion`]: the served-set answer, the chains to gate
/// with their target request ids, the requests the rollup condition is judged
/// for, the heads (the rewrite records the chain gather read that no other of
/// them names as superseded), whether the gather determined those heads, and the
/// stamp drawn after the gather's last LIST returned.
#[derive(Debug, Clone)]
pub struct GatheredErasureCompletion {
    bucket: Bucket,
    served: BucketErasureCompletion,
    commit_prefix: String,
    chains: Vec<HeadChain>,
    /// See [`rollup_scopes`].
    rollup_scopes: Vec<RollupScope>,
    heads: Vec<String>,
    heads_determined: bool,
    owner: u64,
    stamp: u64,
}

impl GatheredErasureCompletion {
    /// The bucket gathered.
    pub fn bucket(&self) -> &Bucket {
        &self.bucket
    }

    /// The keys of the rewrite records heading the bucket's chains, sorted.
    /// Every gated chain of the bucket counts as headed by all of them.
    pub fn heads(&self) -> &[String] {
        &self.heads
    }

    /// Whether [`Self::heads`] are every rewrite record heading a chain of
    /// the bucket. True when nothing was pending, when the bucket was listed
    /// and lists no rewrite record, and when its chains were walked. False
    /// when the bucket was not yet judgeable, held a retention tombstone, was
    /// under a legal hold, a chain walk was refused, or the served set already
    /// blocked every pending request; [`Self::heads`] is then empty and says
    /// nothing about the bucket's records.
    pub fn heads_determined(&self) -> bool {
        self.heads_determined
    }
}

/// The first step of completion with the first-sight condition (ADR-4747;
/// the rule is on [`ErasureFirstSights`]): every step of
/// [`bucket_erasure_completion_with_reach`] before its HEAD check, with the
/// same requests. It reads the served set and, when the bucket lists a
/// rewrite record and a request is still open, gathers the chains. It reads
/// no HEAD, and draws its stamp from `sights` after its last LIST returns;
/// the result records `sights`' id with the stamp. It issues no store request
/// beyond the served set and the chain gather.
///
/// The result says whether it determined the bucket's heads
/// ([`GatheredErasureCompletion::heads_determined`]). Only a determined
/// bucket lets the judge drop its entries, and a caller prunes `sights` at
/// pass level ([`ErasureFirstSights::retain_gathered`]) only after a complete
/// pass, so a first sight "is taken once per record and never replaced by a
/// later read" (ADR-4747, the fold race amendment, decision point 1). A gather
/// that returns an error determines nothing either.
///
/// The contract, per pass and per tenant and signal: rewrite every bucket,
/// gather every bucket, then judge every bucket through one fresh
/// [`SnapshotReachability`] judged with no other state, with one
/// [`ErasureFirstSights`] kept across passes that gathers and judges every
/// bucket. A caller that judges a bucket through a cache whose HEAD read
/// predates that bucket's gather, or judges it with a state other than the
/// one that gathered it, pays one fresh HEAD GET for it when a head has no
/// first sight yet, and the cache's read is never taken as a first sight
/// for that bucket's new records: misordering costs a request, not safety.
pub async fn gather_erasure_completion(
    sights: &mut ErasureFirstSights,
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    config: &CompactorConfig,
    lease: &dyn LeaseCheck,
    bucket: &Bucket,
    pending: &[PendingErasureRequest],
) -> Result<GatheredErasureCompletion> {
    let (mut served, end) = served_set_answer(store, clock, config, lease, bucket, pending).await?;
    let gathered = match end {
        ServedSetEnd::ListsRewrite => {
            gather_head_chains(store, clock, config, bucket, pending, &mut served).await?
        }
        ServedSetEnd::NoHeads => HeadChains {
            determined: true,
            ..HeadChains::default()
        },
        ServedSetEnd::NotJudged => HeadChains::default(),
    };
    let HeadChains {
        chains,
        heads,
        determined,
    } = gathered;
    let commit_prefix = keys::commit_shard_hour_prefix(
        &bucket.tenant_hash,
        bucket.signal,
        bucket.shard,
        bucket.ingest_hour_bucket,
    )?;
    Ok(GatheredErasureCompletion {
        bucket: *bucket,
        served,
        commit_prefix,
        chains,
        rollup_scopes: rollup_scopes(bucket, pending, end),
        heads,
        heads_determined: determined,
        owner: sights.id,
        stamp: sights.next_stamp(),
    })
}

/// The second step of completion with the first-sight condition (ADR-4747;
/// R1 to R5 and the stamp rule are on [`ErasureFirstSights`]).
///
/// 1. When the gather determined the bucket's heads
///    ([`GatheredErasureCompletion::heads_determined`]), the entries of
///    `sights` for rewrite records of this bucket that are not among them are
///    dropped, before anything else; a bucket that lists no rewrite record,
///    or was gathered with nothing pending, drops all its entries. A bucket
///    not yet judgeable, holding a retention tombstone, under a legal hold,
///    with a refused chain walk, or with every pending request blocked by its
///    served set drops nothing: its records may still head chains, and a
///    first sight "is taken once per record and never replaced by a later
///    read" (ADR-4747, the fold race amendment, decision point 1).
/// 2. Each chain is gated as [`bucket_erasure_completion_with_reach`] gates
///    it, through `reach`, so every answer that check blocks stays blocked,
///    and for metrics the rollup condition is judged for each request still
///    open, in a bucket the gather judged. When no chain is gated with a
///    non-empty object list, the answer is exactly that check's and nothing
///    below runs; the drop in step 1 runs all the same.
/// 3. Each head without an entry gets one: from the cache's HEAD read when
///    `sights` drew both the cache's stamp and the gather's and the cache's
///    is above the gather's, otherwise from one fresh HEAD GET, stamped just
///    before it is issued, which leaves the cache's read as it was. An absent
///    HEAD records [`FirstSight::Absent`], a readable one
///    [`FirstSight::Version`], and an unreadable one nothing.
/// 4. Each request id the HEAD check left open is held, in
///    [`BucketErasureCompletion::blocked`] and
///    [`BucketErasureCompletion::held_for_newer_head`], with its chain's hour
///    in [`BucketErasureCompletion::held_for_newer_head_hours`], unless the
///    cache's HEAD read carries a stamp `sights` drew, is present and
///    readable at a version V, every head has an entry stamped strictly
///    lower, and no entry is V. A gated chain with no head holds its targets.
///
/// Judge a bucket with the state that gathered it, through a cache only that
/// state judges with. A judge through a cache another state loaded (which is
/// never reloaded), or of a bucket another state gathered, takes one fresh
/// HEAD GET when a head has no entry, and that judge holds what the HEAD
/// check left open; a cache another state loaded completes nothing for this
/// one. Misuse costs requests and passes, never safety.
///
/// Its only store requests are the cache's HEAD GET when the cache has
/// none, the part GETs of the gates and of the rollup condition through the
/// cache, the one GET of the rollup manifest that HEAD names when the cache has
/// not read it, and at most one fresh HEAD GET, which reads no manifest. It
/// issues no LIST, PUT or DELETE. With no chain gated it issues none at all for
/// a signal other than metrics, when every pending request is already blocked,
/// and in a bucket the gather did not judge. A pass that gathers every
/// bucket and then judges every bucket through one fresh cache with one
/// state issues at most one HEAD GET in total, however many first sights it
/// takes.
pub async fn judge_erasure_completion(
    reach: &mut SnapshotReachability,
    sights: &mut ErasureFirstSights,
    store: &dyn ObjectStoreBackend,
    gathered: &GatheredErasureCompletion,
) -> Result<BucketErasureCompletion> {
    let bucket = &gathered.bucket;
    let mut out = gathered.served.clone();
    let gated: Vec<&HeadChain> = gathered
        .chains
        .iter()
        .filter(|chain| !chain.objects.is_empty())
        .collect();
    if gathered.heads_determined {
        sights.entries.retain(|key, _| {
            !key.starts_with(&gathered.commit_prefix) || gathered.heads.contains(key)
        });
    }
    let rollup_open = gathered
        .rollup_scopes
        .iter()
        .any(|scope| !out.blocked.contains(&scope.request_id));
    if gated.is_empty() && !rollup_open {
        return Ok(out);
    }
    if reach.head_read().is_none() {
        let stamp = sights.next_stamp();
        reach
            .load_head_stamped(store, &bucket.tenant_hash, bucket.signal, sights.id, stamp)
            .await?;
    }
    gate_head_chains(reach, store, bucket, &gathered.chains, &mut out).await?;
    withhold_by_rollup(reach, store, bucket, &gathered.rollup_scopes, &mut out).await?;
    if gated.is_empty() {
        return Ok(out);
    }

    // The cache's stamp, when this state drew it; any other cache read is
    // unstamped for this state.
    let cache_stamp = match reach.head_stamp {
        Some((owner, stamp)) if owner == sights.id => Some(stamp),
        _ => None,
    };
    let unseen: Vec<&String> = gathered
        .heads
        .iter()
        .filter(|key| !sights.entries.contains_key(key.as_str()))
        .collect();
    if !unseen.is_empty() {
        let cached = match (cache_stamp, reach.head_read()) {
            (Some(stamp), Some(read)) if gathered.owner == sights.id && stamp > gathered.stamp => {
                Some((read, stamp))
            }
            _ => None,
        };
        let (read, stamp) = match cached {
            Some(cached) => cached,
            None => {
                let stamp = sights.next_stamp();
                let read = reach
                    .fresh_head_read(store, &bucket.tenant_hash, bucket.signal)
                    .await?;
                (read, stamp)
            }
        };
        let sight = match read {
            HeadRead::Absent => Some(FirstSight::Absent),
            HeadRead::Version(version) => Some(FirstSight::Version(version)),
            HeadRead::Unreadable => None,
        };
        if let Some(sight) = sight {
            for key in unseen {
                sights.entries.insert(key.clone(), (sight.clone(), stamp));
            }
        }
    }

    let permitted = match (cache_stamp, reach.head_read()) {
        (Some(read_stamp), Some(HeadRead::Version(version))) => {
            let newer = FirstSight::Version(version);
            !gathered.heads.is_empty()
                && gathered.heads.iter().all(|key| {
                    matches!(
                        sights.entries.get(key),
                        Some((sight, stamp)) if *stamp < read_stamp && *sight != newer
                    )
                })
        }
        _ => false,
    };
    if permitted {
        return Ok(out);
    }
    let left_open: HashSet<String> = gated
        .iter()
        .flat_map(|chain| chain.targets.iter())
        .filter(|id| !out.blocked.contains(id.as_str()))
        .cloned()
        .collect();
    for chain in gated {
        for id in chain.targets.iter().filter(|id| left_open.contains(*id)) {
            out.blocked.insert(id.clone());
            out.held_for_newer_head.insert(id.clone());
            out.held_for_newer_head_hours
                .insert(chain.ingest_hour_bucket);
        }
    }
    Ok(out)
}

/// Whether the catalog-resolved live view still serves any record that could
/// carry `request`'s subject, restricted to its event-time window. Used only by
/// [`bucket_erasure_completion`]; a `true` here means the subject is not yet
/// provably gone from this bucket for this request, so its `.done` is withheld.
fn bucket_serves_subject(
    request: &ErasureRequest,
    live_l0: &[&crate::read::InputRecord],
    live_compactions: &[&CompactionRecord],
    live_rewrites: &[&RewriteRecord],
) -> bool {
    // A live raw L0 record overlapping the window: un-rewritten input a
    // snapshot still resolves (the F1 blindness -- `resolve_live_record` never
    // sees this, because it only inspects compaction/rewrite records).
    if live_l0.iter().any(|ir| {
        bucket_may_overlap(
            ir.record.min_event_ts_ns,
            ir.record.max_event_ts_ns,
            request,
        )
    }) {
        return true;
    }
    // A live compaction part overlapping the window: un-rewritten L1 data.
    if live_compactions.iter().any(|record| {
        record
            .parts
            .iter()
            .any(|part| bucket_may_overlap(part.min_event_ts_ns, part.max_event_ts_ns, request))
    }) {
        return true;
    }
    // A live rewrite that does NOT name this request, with an output part
    // overlapping the window: the sibling case (ADR-0064 §4). Overlap
    // harmlessness does not hold across a rewrite, so this output may still
    // hold the subject this request erases. A live rewrite that DOES name the
    // request dropped the subject and is safe.
    live_rewrites.iter().any(|record| {
        let names_request = record
            .drops
            .iter()
            .any(|drop| drop.request_id == request.request_id);
        !names_request
            && record
                .parts
                .iter()
                .any(|part| bucket_may_overlap(part.min_event_ts_ns, part.max_event_ts_ns, request))
    })
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    //! Eight required tests: drop-exact-preserve-others,
    //! conservation-abort, legal-hold-skip, idempotence (no double-count on
    //! resolve), corrupt/truncated input, cross-input same-series merge
    //! (review blocker 1), backfilled/clock-skewed windowed selection
    //! (review blocker 2), and partial-survival re-encode bit-identity
    //! (review hardening item 4). Each test's doc comment names the exact
    //! line whose flip breaks it, per the task's "prove-the-test"
    //! discipline.
    //!
    //! Neither `build_rewrite`/`publish_rewrite_record`/`erasure_rewrite_bucket`
    //! nor `PendingErasureRequest`/`ApplicableRequest` ever re-fetch a `.dreq`
    //! object by `request_key`; every request they need is passed in already
    //! decoded. So no test here writes a `.dreq` object to the store -- only a
    //! bucket's real L0/compaction/rewrite objects are ever real store
    //! objects. The L0-seeding pattern mirrors `compact.rs`'s own test module
    //! exactly, since this module reads L0 buckets through the identical
    //! `read.rs` pipeline.

    use std::sync::Arc;

    use ravel_catalog::{Catalog, CatalogConfig};
    use ravel_commit::record::{self, NewCommitRecord};
    use ravel_logseg::{
        LogStreamId, Predicate as LogPredicate, RlogConfig, RlogReader, RlogWriter,
    };
    use ravel_object_store::fault::{FaultPlan, FaultStore, Occurrence, Op};
    use ravel_object_store::memory::MemoryStore;
    use ravel_segment::{SeriesInputV3, VERSION_V7};
    use ravel_types::{Label, METRIC_NAME_LABEL, SeriesId, TenantId, TimeRange};
    use uuid::Uuid;

    use super::*;
    use crate::build::OUTPUT_FORMAT_VERSION;
    use crate::clock::FixedClock;
    use crate::config::MergeMemoryTracker;
    use crate::read::SeriesPlan;
    use crate::sweep::NoLeases;

    const TENANT: &str = "acme";
    const SHARD: u32 = 7;
    const HOUR: u32 = 495_000;
    const NS_PER_HOUR: i64 = 3_600_000_000_000;
    const EPOCH: u64 = 10;

    fn tenant_hash() -> TenantHash {
        TenantId::new(TENANT).hash()
    }

    fn bucket() -> Bucket {
        Bucket::new(tenant_hash(), Signal::Metrics, SHARD, HOUR)
    }

    fn sealed_now_ns() -> i64 {
        (i64::from(HOUR) + 1) * NS_PER_HOUR + 2 * NS_PER_HOUR
    }

    fn labels(metric: &str) -> LabelSet {
        LabelSet::new(vec![Label {
            name: METRIC_NAME_LABEL.to_string(),
            value: metric.to_string(),
        }])
        .expect("valid labels")
    }

    fn series_id(metric: &str) -> SeriesId {
        SeriesId::compute(&TenantId::new(TENANT), metric, &labels(metric)).expect("series id")
    }

    fn series(metric: &str, samples: &[(i64, f64)]) -> SeriesInputV3 {
        SeriesInputV3 {
            series_id: series_id(metric),
            labels: labels(metric),
            value_kind: ravel_segment::ValueKind::Scalar,
            values: SeriesValues::Scalar(
                samples
                    .iter()
                    .map(|(ts_ns, value)| Sample {
                        ts_ns: *ts_ns,
                        value: *value,
                    })
                    .collect(),
            ),
        }
    }

    async fn seed(store: &dyn ObjectStoreBackend, seq: u64, series: Vec<SeriesInputV3>) {
        seed_with_exemplars(store, seq, series, Vec::new()).await;
    }

    /// One exemplar naming `metric`'s series, at `ts_ns` with `value` and one
    /// attribute pair. The trace/span ids are non-zero AND vary with `ts_ns`,
    /// so two exemplars differing only in timestamp stay distinguishable on
    /// read-back -- which [`read_output_exemplars`] and [`exemplar_key`] assert,
    /// rather than collapsing every record to `(series_id, ts_ns)`.
    fn exemplar(metric: &str, ts_ns: i64, value: f64) -> ExemplarInput {
        exemplar_with_id(metric, ts_ns, value, ts_ns)
    }

    /// [`exemplar`], but the `trace_id`/`span_id` bytes are derived from
    /// `id_seed` instead of `ts_ns`, so two records on the same series and
    /// timestamp can still get distinct ids.
    fn exemplar_with_id(metric: &str, ts_ns: i64, value: f64, id_seed: i64) -> ExemplarInput {
        let mut trace_id = [0x11u8; 16];
        trace_id[..8].copy_from_slice(&id_seed.to_be_bytes());
        ExemplarInput {
            series_id: series_id(metric),
            ts_ns,
            value,
            trace_id,
            span_id: id_seed.to_be_bytes(),
            attrs: vec![("k".to_string(), metric.to_string())],
        }
    }

    /// [`seed`] that additionally writes an EXEMPLARS section. Every
    /// `ExemplarInput::series_id` must name a series in `series`, or the L0
    /// write fails (`WriteError::ExemplarUnknownSeries`).
    async fn seed_with_exemplars(
        store: &dyn ObjectStoreBackend,
        seq: u64,
        series: Vec<SeriesInputV3>,
        exemplars: Vec<ExemplarInput>,
    ) {
        let th = tenant_hash();
        let writer_id = Uuid::from_u128(u128::from(seq));
        let created = i64::from(HOUR) * NS_PER_HOUR + (seq as i64) * 1_000_000;
        let identity = SegmentIdentity {
            tenant_hash: th.0,
            shard: SHARD,
            writer_id: writer_id.to_string(),
            writer_epoch: EPOCH,
            writer_seq: seq,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: created,
            max_ingest_ts_ns: created,
        };
        let written =
            SegmentWriter::write_histograms_with_exemplars(series, identity, bounds, exemplars)
                .expect("write L0");
        let content_hash = written.summary.blake3;
        let data_key = keys::data_key(
            &th,
            Signal::Metrics,
            SHARD,
            writer_id,
            EPOCH,
            seq,
            &content_hash,
        )
        .expect("data key");
        store
            .put(&data_key, written.bytes.clone(), PutOptions::default())
            .await
            .expect("put data object");

        let rec = record::build(NewCommitRecord {
            tenant_hash: th,
            signal: Signal::Metrics,
            shard: SHARD,
            writer_id,
            writer_epoch: EPOCH,
            writer_seq: seq,
            object_size: written.bytes.len() as u64,
            content_hash,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            min_ingest_ts_ns: created,
            max_ingest_ts_ns: created,
            segment_format_version: u32::from(VERSION_V7),
            created_unix_ns: created,
            ingest_hour_bucket: HOUR,
        })
        .expect("build commit record");
        let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
        store
            .put(&commit_key, record::encode(&rec), PutOptions::default())
            .await
            .expect("put commit record");
    }

    fn erasure_request(id_seed: u128, metric: &str) -> ErasureRequest {
        ErasureRequest {
            format_version: 1,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
            request_id: Uuid::from_u128(id_seed).to_string(),
            created_unix_ns: 0,
            predicate: vec![ErasurePredicateMatcher {
                key: METRIC_NAME_LABEL.to_string(),
                value: metric.to_string(),
            }],
            window_start_ns: 0,
            window_end_ns: 0,
            reason: String::new(),
        }
    }

    async fn read_rewrite_record(store: &dyn ObjectStoreBackend) -> RewriteRecord {
        let listing = crate::read::list_bucket(store, &bucket())
            .await
            .expect("list bucket");
        assert_eq!(
            listing.rewrite_record_keys.len(),
            1,
            "expected exactly one rewrite record"
        );
        let got = store
            .get(&listing.rewrite_record_keys[0], GetRange::Full)
            .await
            .expect("get record");
        RewriteRecord::decode(got.data.as_ref()).expect("decode record")
    }

    async fn decode_series_samples(
        store: &dyn ObjectStoreBackend,
        config: &CompactorConfig,
        object_key: &str,
        target: SeriesId,
    ) -> Vec<(i64, u64)> {
        let catalog =
            crate::read::load_catalog_from_object(store, config, object_key.to_string(), 0, 0, 0)
                .await
                .expect("load catalog");
        let whole = store
            .get(object_key, GetRange::Full)
            .await
            .expect("get whole")
            .data;
        let mut out = Vec::new();
        for series in &catalog.series {
            if series.series_id.0 != target.0 {
                continue;
            }
            for run in &series.runs {
                let entry = RunEntry {
                    created_unix_ns: run.created_unix_ns,
                    writer_epoch: run.writer_epoch,
                    writer_seq: run.writer_seq,
                    sample_count: run.sample_count,
                    min_ts_ns: run.min_ts_ns,
                    max_ts_ns: run.max_ts_ns,
                    ts_page: (0, 0),
                    val_page: (0, 0),
                    hist_page: (0, 0),
                };
                let ts_page = slice_whole(&whole, run.ts_abs).expect("ts slice");
                let val_page = slice_whole(&whole, run.page_abs).expect("val slice");
                let mut scratch = Vec::new();
                let mut timestamps = Vec::new();
                let mut values = Vec::new();
                decode_run_pages_soa(
                    &target,
                    &entry,
                    ts_page.as_ref(),
                    val_page.as_ref(),
                    ReaderLimits::default(),
                    &mut scratch,
                    &mut timestamps,
                    &mut values,
                )
                .expect("decode run");
                for (ts, v) in timestamps.into_iter().zip(values) {
                    out.push((ts, v.to_bits()));
                }
            }
        }
        out.sort_unstable();
        out
    }

    /// Drops exactly the series matched by the erasure predicate and leaves
    /// every other series' samples bit-identical (float comparison by
    /// `to_bits`, including a `-0.0`/`NaN` payload, per this repo's float
    /// discipline). Flip-line proof: `ErasureMatcher::matches_labels`
    /// returning `false` unconditionally makes `alpha` survive, failing the
    /// `alpha_after.is_empty()` assertion below.
    #[tokio::test]
    async fn rewrite_drops_matching_series_preserves_others_bit_identically() {
        let store = MemoryStore::new();
        seed(
            &store,
            1,
            vec![
                series("alpha", &[(10, 1.0), (20, 2.0)]),
                series("beta", &[(15, 9.5), (25, -0.0), (35, f64::NAN)]),
            ],
        )
        .await;

        let request = erasure_request(1, "alpha");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite");

        let (parts, publish) = match outcome {
            ErasureRewriteOutcome::Rewritten { parts, publish, .. } => (parts, publish),
            other => panic!("expected Rewritten, got {other:?}"),
        };
        assert_eq!(parts, 1);
        assert_eq!(publish, PublishOutcome::Published);

        let record = read_rewrite_record(&store).await;
        assert_eq!(record.drops.len(), 1);
        assert_eq!(record.drops[0].request_id, Uuid::from_u128(1).to_string());
        assert_eq!(
            record.drops[0].dropped_count, 2,
            "both alpha samples dropped"
        );
        assert_eq!(record.parts.len(), 1);

        let part_key =
            keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("part key");

        let alpha_after =
            decode_series_samples(&store, &config, &part_key, series_id("alpha")).await;
        assert!(alpha_after.is_empty(), "alpha must not survive the rewrite");

        let beta_after = decode_series_samples(&store, &config, &part_key, series_id("beta")).await;
        let mut beta_expected = vec![
            (15, 9.5f64.to_bits()),
            (25, (-0.0f64).to_bits()),
            (35, f64::NAN.to_bits()),
        ];
        beta_expected.sort_unstable();
        assert_eq!(
            beta_after, beta_expected,
            "beta must survive bit-identically, including -0.0 and the NaN payload"
        );
    }

    /// A hand-built [`RewriteBuild`] whose `output_sample_count +
    /// dropped_count` (5 + 3 = 8) does not equal `input_sample_count` (10)
    /// must abort before any write (ADR-0064 decision 3 point 4). Flip-line
    /// proof: `if reconstructed != build.input_sample_count` in
    /// `publish_rewrite_record` flipped to `==` (or deleted) lets this publish
    /// `Ok`, failing the `expect_err`.
    #[tokio::test]
    async fn conservation_mismatch_aborts_rewrite_publish() {
        let store = MemoryStore::new();
        let clock = FixedClock::new(0);
        let config = CompactorConfig::default();
        let build = RewriteBuild {
            parts: Vec::new(),
            input_sample_count: 10,
            output_sample_count: 5,
            drops: vec![RewriteDrop {
                request_id: Uuid::from_u128(9).to_string(),
                dropped_count: 3,
            }],
            exemplars_kept: 0,
            exemplars_dropped: 0,
            count_index: None,
        };

        let err = publish_rewrite_record(
            &store,
            &config,
            &clock,
            &bucket(),
            RewriteSupersession::RawL0(Vec::new()),
            build,
            0,
        )
        .await
        .expect_err("mismatched conservation must abort");

        match err {
            MaintainError::ErasureConservationViolation {
                input_sample_count,
                output_sample_count,
                dropped_sample_count,
                ..
            } => {
                assert_eq!(input_sample_count, 10);
                assert_eq!(output_sample_count, 5);
                assert_eq!(dropped_sample_count, 3);
            }
            other => panic!("expected ErasureConservationViolation, got {other:?}"),
        }
        assert!(
            list_all(&store, "").await.expect("list").is_empty(),
            "an aborted rewrite must publish nothing, not even the record"
        );
    }

    /// A conserving build whose supersession names nothing -- an empty
    /// `RawL0` input set with no superseded record key -- must return a typed
    /// invariant error, not panic inside
    /// `erasure::compute_rewrite_input_set_hash`. The in-crate driver cannot
    /// reach this shape (`is_empty_raw_l0` skips the bucket first), so this
    /// pins the public function's own contract for an external caller.
    /// Flip-line proof: disabling the `if inputs.is_empty() &&
    /// superseded_record_key.is_empty()` guard in `publish_rewrite_record`
    /// makes this panic with `compute_rewrite_input_set_hash: exactly one of
    /// `inputs` (non-empty) or `superseded_record_key` (non-empty) must be set
    /// (inputs_present=false, superseded_present=false)`.
    #[tokio::test]
    async fn empty_supersession_returns_invariant_error_not_panic() {
        let store = MemoryStore::new();
        let clock = FixedClock::new(0);
        let config = CompactorConfig::default();
        // Conserving on purpose: 0 + 0 == 0, so the conservation and encode
        // reconciliation gates both pass and the supersession guard is the
        // only thing that can reject this build.
        let build = RewriteBuild {
            parts: Vec::new(),
            input_sample_count: 0,
            output_sample_count: 0,
            drops: Vec::new(),
            // No exemplars anywhere in this fixture; the test has no opinion
            // on exemplar disposition, only on the supersession guard.
            exemplars_kept: 0,
            exemplars_dropped: 0,
            count_index: None,
        };

        let err = publish_rewrite_record(
            &store,
            &config,
            &clock,
            &bucket(),
            RewriteSupersession::RawL0(Vec::new()),
            build,
            0,
        )
        .await
        .expect_err("a supersession that names nothing must abort");

        match err {
            MaintainError::Invariant(message) => {
                assert!(
                    message.contains("erasure rewrite supersession names nothing"),
                    "unexpected invariant message: {message}"
                );
            }
            other => panic!("expected MaintainError::Invariant, got {other:?}"),
        }
        assert!(
            list_all(&store, "").await.expect("list").is_empty(),
            "the rejected publish must write nothing"
        );
    }

    /// A `LeaseCheck` that protects any key under one prefix -- `NoLeases`
    /// alone can never produce a `Held` outcome, so this local double
    /// simulates a legal hold on the fixture bucket.
    struct HoldPrefix(String);
    impl LeaseCheck for HoldPrefix {
        fn is_protected(&self, key: &str) -> bool {
            key.starts_with(self.0.as_str())
        }
    }

    /// A bucket under legal hold is skipped outright: no record, no part,
    /// `.dreq` stays pending. Flip-line proof: removing the `if
    /// bucket_is_held(&listing, lease) { return Ok(ErasureRewriteOutcome::Held); }`
    /// gate in `erasure_rewrite_bucket` makes this proceed to `Rewritten`,
    /// failing `assert_eq!(outcome, ErasureRewriteOutcome::Held)`.
    #[tokio::test]
    async fn legal_hold_skips_bucket_leaves_dreq_pending() {
        let store = MemoryStore::new();
        seed(&store, 1, vec![series("alpha", &[(10, 1.0)])]).await;

        let request = erasure_request(1, "alpha");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let b = bucket();
        let prefix =
            keys::commit_shard_hour_prefix(&b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket)
                .expect("prefix");
        let lease = HoldPrefix(prefix);

        let before = list_all(&store, "").await.expect("list before");

        let clock = FixedClock::new(sealed_now_ns());
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &CompactorConfig::default(),
            &lease,
            &b,
            &pending,
            &mut memo,
        )
        .await
        .expect("call succeeds even when held");
        assert_eq!(outcome, ErasureRewriteOutcome::Held);

        let after = list_all(&store, "").await.expect("list after");
        assert_eq!(
            before.len(),
            after.len(),
            "held bucket must be left untouched"
        );
    }

    /// Running the same rewrite twice from the same pre-publish snapshot (a
    /// crash-retry before either write lands, or two racing compactors)
    /// converges on one `RewriteRecord`, never a double count of dropped
    /// samples. Flip-line proof: in `publish_rewrite_record`, routing
    /// `Err(StoreError::AlreadyExists)` to a hard `Err` instead of
    /// `resolve_already_exists_rewrite` makes the second `publish_rewrite_record`
    /// call return `Err`, failing `.expect("publish 2")`.
    #[tokio::test]
    async fn republishing_the_same_rewrite_converges_without_double_counting() {
        let store = MemoryStore::new();
        seed(
            &store,
            1,
            vec![
                series("alpha", &[(10, 1.0), (20, 2.0)]),
                series("beta", &[(15, 9.5)]),
            ],
        )
        .await;

        let request = erasure_request(2, "alpha");
        let applicable = vec![ApplicableRequest {
            request_id: request.request_id.clone(),
            matcher: ErasureMatcher::from_request(&request),
        }];

        let b = bucket();
        let config = CompactorConfig::default();
        let listing = crate::read::list_bucket(&store, &b)
            .await
            .expect("list bucket");
        let live = resolve_live_inputs(&store, &b, &listing, 1)
            .await
            .expect("resolve live inputs");
        let (catalogs, supersession) = load_live_catalogs_and_target(&store, &config, live)
            .await
            .expect("load live catalogs");

        let mut ids: Vec<String> = applicable.iter().map(|r| r.request_id.clone()).collect();
        ids.sort();
        let input_set_hash = match &supersession {
            RewriteSupersession::RawL0(idents) => {
                erasure::compute_rewrite_input_set_hash(idents, None, &ids)
            }
            RewriteSupersession::Existing(key) => {
                erasure::compute_rewrite_input_set_hash(&[], Some(key.as_str()), &ids)
            }
        };

        let clock = FixedClock::new(0);

        let build1 = build_rewrite(
            &store,
            &b,
            &config,
            &catalogs,
            &applicable,
            &input_set_hash,
            supersession.run_provenance(),
        )
        .await
        .expect("build 1");
        let outcome1 =
            publish_rewrite_record(&store, &config, &clock, &b, supersession.clone(), build1, 0)
                .await
                .expect("publish 1");
        assert_eq!(outcome1, PublishOutcome::Published);

        let build2 = build_rewrite(
            &store,
            &b,
            &config,
            &catalogs,
            &applicable,
            &input_set_hash,
            supersession.run_provenance(),
        )
        .await
        .expect("build 2");
        let outcome2 = publish_rewrite_record(&store, &config, &clock, &b, supersession, build2, 0)
            .await
            .expect("publish 2");
        assert_eq!(
            outcome2,
            PublishOutcome::Converged { parts_repaired: 0 },
            "second identical rewrite converges, does not republish"
        );

        let record = read_rewrite_record(&store).await;
        assert_eq!(record.drops.len(), 1);
        assert_eq!(
            record.drops[0].dropped_count, 2,
            "dropped_count must not double-count across the two runs"
        );

        let listing_after = crate::read::list_bucket(&store, &b)
            .await
            .expect("list after");
        assert_eq!(
            listing_after.rewrite_record_keys.len(),
            1,
            "exactly one RewriteRecord after two identical publishes"
        );
    }

    /// A converging run that built the winner's part but holds no bytes for it
    /// reports an invariant breach when that part is absent, not
    /// `RewriteConvergedWinnerPartMissing`, whose text says the run did not
    /// build it. With the bytes held, the same call re-PUTs the part.
    ///
    /// Shown failing against: the two arms merged as `Some(_) | None`.
    #[tokio::test]
    async fn converging_without_the_bytes_of_a_part_it_built_is_an_invariant_breach() {
        let store = MemoryStore::new();
        seed(
            &store,
            1,
            vec![series("alpha", &[(10, 1.0)]), series("beta", &[(15, 9.5)])],
        )
        .await;
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request: erasure_request(7, "alpha"),
        }];
        let config = CompactorConfig::default();
        erasure_rewrite_bucket(
            &store,
            &FixedClock::new(sealed_now_ns()),
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut MaintainMemo::with_default_interval(),
        )
        .await
        .expect("rewrite");

        let record = read_rewrite_record(&store).await;
        let record_key = keys::rewrite_record_key_for(&record).expect("record key");
        let part_key =
            keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("part key");
        let bytes = store
            .get(&part_key, GetRange::Full)
            .await
            .expect("get part")
            .data;
        store.delete(&part_key).await.expect("delete part");
        let our_hash: [u8; 32] = record.input_set_hash.as_slice().try_into().expect("hash");
        let mut ours = vec![BuiltPart {
            key: part_key.clone(),
            bytes: None,
            part: record.parts[0].clone(),
            put_already_existed: false,
        }];

        let err = resolve_already_exists_rewrite(
            &store,
            &record_key,
            &our_hash,
            &ours,
            &config,
            &bucket(),
            None,
        )
        .await
        .expect_err("an absent part this run cannot re-PUT is not a convergence");
        let MaintainError::Invariant(text) = &err else {
            panic!("expected Invariant, got {err:?}");
        };
        assert!(
            text.contains(&bucket_prefix_for_error(&bucket()))
                && text.contains(&record_key)
                && text.contains(&part_key)
                && text.contains("this run built that part"),
            "{text}"
        );

        ours[0].bytes = Some(bytes);
        let outcome = resolve_already_exists_rewrite(
            &store,
            &record_key,
            &our_hash,
            &ours,
            &config,
            &bucket(),
            None,
        )
        .await
        .expect("re-PUT from held bytes");
        assert_eq!(outcome, PublishOutcome::Converged { parts_repaired: 1 });
        store.head(&part_key).await.expect("the part is back");
    }

    /// Idempotence/termination regression: a completed
    /// generation must not churn. After one full `erasure_rewrite_bucket` pass
    /// publishes a `RewriteRecord` naming the request, a SECOND pass with the
    /// same still-pending request must return [`ErasureRewriteOutcome::AlreadyApplied`]
    /// and publish nothing -- the bucket's live rewrite record already names
    /// the request, so there is nothing new to erase.
    ///
    /// The existing `republishing_the_same_rewrite_converges_without_double_counting`
    /// test does NOT cover this: it drives `build_rewrite`/`publish_rewrite_record`
    /// twice from the *same* pre-publish snapshot (same L0 inputs, same
    /// input_set_hash), which converges via `AlreadyExists`. This test instead
    /// runs the whole driver twice, so the second pass observes the FIRST
    /// pass's published rewrite record as the live set and would (without the
    /// guard) recompute a different input_set_hash over that record as the
    /// superseded target, publishing a genuinely new second-generation no-op
    /// record rather than colliding with the first.
    ///
    /// Flip-line proof: deleting the skip in `erasure_rewrite_bucket` that
    /// returns `AlreadyApplied` when the live rewrite record names every
    /// overlapping request makes the second pass publish a second
    /// `RewriteRecord`, growing `rewrite_record_keys` to 2 and failing the
    /// `len() == 1` assertion below (and returning `Rewritten`, failing the
    /// `AlreadyApplied` assertion).
    #[tokio::test]
    async fn completed_request_does_not_republish_on_second_pass() {
        let store = MemoryStore::new();
        seed(
            &store,
            1,
            vec![
                series("alpha", &[(10, 1.0), (20, 2.0)]),
                series("beta", &[(15, 9.5)]),
            ],
        )
        .await;

        let request = erasure_request(7, "alpha");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();

        let outcome1 = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("pass 1 succeeds");
        assert!(
            matches!(outcome1, ErasureRewriteOutcome::Rewritten { .. }),
            "first pass rewrites the bucket, got {outcome1:?}"
        );
        let after1 = crate::read::list_bucket(&store, &bucket())
            .await
            .expect("list after pass 1");
        assert_eq!(
            after1.rewrite_record_keys.len(),
            1,
            "exactly one RewriteRecord after the first pass"
        );

        let outcome2 = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("pass 2 succeeds");
        assert_eq!(
            outcome2,
            ErasureRewriteOutcome::AlreadyApplied,
            "second pass over an already-rewritten bucket must skip, not republish"
        );
        let after2 = crate::read::list_bucket(&store, &bucket())
            .await
            .expect("list after pass 2");
        assert_eq!(
            after2.rewrite_record_keys.len(),
            1,
            "no new RewriteRecord generation on the second pass (finding-2: no churn)"
        );
    }

    /// A page range that overruns its backing object (truncated/corrupt
    /// input) must surface as a typed error, never a panic. Flip-line proof:
    /// removing the `if end_usize > whole.len() { return Err(...) }` bounds
    /// check in `slice_whole` turns this into a `Bytes::slice` panic on an
    /// out-of-range index instead of a typed `MaintainError::Segment`.
    #[tokio::test]
    async fn truncated_input_page_yields_typed_error_not_panic() {
        let store = MemoryStore::new();
        let object_key = "t/deadbeef/m/corrupt-object";
        store
            .put(
                object_key,
                Bytes::from_static(b"01234567890123456789"),
                PutOptions::default(),
            )
            .await
            .expect("put short object");

        let catalog = InputCatalog {
            object_key: object_key.to_string(),
            series: vec![SeriesPlan {
                series_id: series_id("alpha"),
                labels: labels("alpha").into(),
                kind: ValueKind::Scalar,
                runs: vec![RunPlan {
                    created_unix_ns: 0,
                    writer_epoch: 0,
                    writer_seq: 0,
                    min_ts_ns: 10,
                    max_ts_ns: 10,
                    sample_count: 1,
                    ts_abs: (0, 8),
                    page_abs: (0, 10_000),
                    kind: ValueKind::Scalar,
                }],
            }],
            exemplars: Vec::new(),
        };

        let err = build_rewrite(
            &store,
            &bucket(),
            &CompactorConfig::default(),
            &[catalog],
            &[],
            &[0u8; 32],
            RunProvenance::CommitRecord,
        )
        .await
        .expect_err("a page range beyond the object's length must not decode");
        assert!(
            matches!(
                err,
                MaintainError::Segment(ravel_segment::SegmentError::Truncated)
            ),
            "expected a typed Truncated error, got {err:?}"
        );

        let after = list_all(&store, "").await.expect("list after");
        assert_eq!(
            after.len(),
            1,
            "a failed rewrite must not publish anything, not even a partial part"
        );
    }

    /// Review blocker 1: a sealed bucket's live RawL0 input set is normally
    /// >=2 commits that each repeat the same series (every metrics flush is
    /// its own L0 commit), so `build_rewrite` must merge same-`series_id`
    /// runs across every input catalog into one `SeriesInputV4`, not one per
    /// (catalog, series) pair. Flip-line proof: reverting `build_rewrite`'s
    /// `by_series` cross-input grouping to the old per-catalog loop (push a
    /// fresh `SeriesInputV4` for every catalog's own `series_id`, `runs:
    /// runs_out` scoped to that one catalog) reintroduces a duplicate
    /// `series_id` in the output part for the `alpha` series seeded twice below,
    /// so `assemble_v4_body` (crates/ravel-segment/src/writer.rs) returns
    /// `Err(WriteError::DuplicateSeriesId)` and this call's `.expect(...)`
    /// panics instead of returning `Rewritten`.
    #[tokio::test]
    async fn rewrite_merges_same_series_runs_across_multiple_l0_inputs() {
        let store = MemoryStore::new();
        seed(&store, 1, vec![series("alpha", &[(10, 1.0), (20, 2.0)])]).await;
        seed(&store, 2, vec![series("alpha", &[(30, 3.0), (40, 4.0)])]).await;

        // A request that matches no series in this bucket at all: the bug
        // reproduces even when nothing is dropped, because the old code
        // pushed a duplicate `SeriesInputV4` for every catalog regardless of
        // whether any request applied to it.
        let request = erasure_request(1, "unrelated-metric");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite must succeed even when >=2 live L0 commits share a series_id");

        let (parts, publish) = match outcome {
            ErasureRewriteOutcome::Rewritten { parts, publish, .. } => (parts, publish),
            other => panic!("expected Rewritten, got {other:?}"),
        };
        assert_eq!(parts, 1);
        assert_eq!(publish, PublishOutcome::Published);

        let record = read_rewrite_record(&store).await;
        assert_eq!(record.parts.len(), 1);
        let part_key =
            keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("part key");

        let alpha_after =
            decode_series_samples(&store, &config, &part_key, series_id("alpha")).await;
        let mut expected = vec![
            (10, 1.0f64.to_bits()),
            (20, 2.0f64.to_bits()),
            (30, 3.0f64.to_bits()),
            (40, 4.0f64.to_bits()),
        ];
        expected.sort_unstable();
        assert_eq!(
            alpha_after, expected,
            "alpha's samples from both L0 inputs must survive bit-identically, \
             merged under one series entry"
        );
    }

    /// Review blocker 2 (GDPR physical under-erasure): a windowed erasure
    /// request's event-time window is checked against `bucket_may_overlap`,
    /// which must overlap against the live records' real
    /// `[min_event_ts_ns, max_event_ts_ns]`, not the bucket's ingest-hour
    /// range -- the two are decoupled for a backfilled or clock-skewed
    /// write. This fixture's samples (event ts 10 and 20) are, like every
    /// other fixture in this module, nowhere near the bucket's own
    /// astronomically large ingest-hour bounds (`HOUR = 495_000`), which is
    /// exactly the backfill/clock-skew shape this bug needs. Flip-line
    /// proof: reverting `bucket_may_overlap` to compare
    /// `request.window_start_ns`/`window_end_ns` against
    /// `bucket.start_ns()`/`bucket.end_ns()` instead of
    /// `min_event_ts_ns`/`max_event_ts_ns` makes the prefilter in
    /// `erasure_rewrite_bucket` reject this request (window `[0, 25)` is
    /// nowhere near the bucket's ingest-hour bounds), yielding
    /// `NoApplicableRequests` and failing the `Rewritten` match below.
    #[tokio::test]
    async fn windowed_request_matches_backfilled_samples_outside_ingest_hour() {
        let store = MemoryStore::new();
        seed(&store, 1, vec![series("alpha", &[(10, 1.0), (20, 2.0)])]).await;

        let mut request = erasure_request(1, "alpha");
        request.window_start_ns = 0;
        request.window_end_ns = 25;
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite");

        let (parts, publish) = match outcome {
            ErasureRewriteOutcome::Rewritten { parts, publish, .. } => (parts, publish),
            other => panic!(
                "expected Rewritten -- a windowed request matching physically-stored \
                 event timestamps must select the bucket even when those timestamps \
                 fall outside its ingest hour, got {other:?}"
            ),
        };
        assert_eq!(
            parts, 0,
            "alpha is the bucket's only series and both its samples fall in the \
             erasure window, so nothing survives to write"
        );
        assert_eq!(publish, PublishOutcome::Published);

        let record = read_rewrite_record(&store).await;
        assert_eq!(record.drops.len(), 1);
        assert_eq!(
            record.drops[0].dropped_count, 2,
            "both alpha samples fall inside the erasure window and are physically erased"
        );
        assert!(
            record.parts.is_empty(),
            "alpha fully erased leaves zero output parts"
        );
    }

    /// Review hardening item 4: the existing drop tests each exercise either
    /// `copy_run_verbatim` (a series matching no request survives whole) or
    /// full-series erasure (every sample of a matched series is dropped).
    /// Neither exercises a matched series that PARTIALLY survives, which is
    /// the one path that actually goes through
    /// `decode_run_pages_soa`/`encode_run_v4` with a mixed keep/drop
    /// outcome. Flip-line proof: in `build_rewrite`'s `ValueKind::Scalar`
    /// arm, swapping `first_dropping_request(...).is_some()`'s branches
    /// (treat a match as "keep" and a non-match as "drop") flips which
    /// samples survive, failing the bit-identity assertion below (and would
    /// also flip which two samples the `dropped_count` covers).
    #[tokio::test]
    async fn rewrite_reencodes_partially_surviving_series_bit_identically() {
        let store = MemoryStore::new();
        seed(
            &store,
            1,
            vec![series(
                "alpha",
                &[(10, 1.0), (20, 2.0), (30, -0.0), (40, f64::NAN)],
            )],
        )
        .await;

        let mut request = erasure_request(1, "alpha");
        request.window_start_ns = 15;
        request.window_end_ns = 35;
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite");

        let (parts, publish) = match outcome {
            ErasureRewriteOutcome::Rewritten { parts, publish, .. } => (parts, publish),
            other => panic!("expected Rewritten, got {other:?}"),
        };
        assert_eq!(parts, 1);
        assert_eq!(publish, PublishOutcome::Published);

        let record = read_rewrite_record(&store).await;
        assert_eq!(
            record.drops[0].dropped_count, 2,
            "only the two in-window samples (20, 30) are dropped"
        );

        let part_key =
            keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("part key");
        let alpha_after =
            decode_series_samples(&store, &config, &part_key, series_id("alpha")).await;
        let mut expected = vec![(10, 1.0f64.to_bits()), (40, f64::NAN.to_bits())];
        expected.sort_unstable();
        assert_eq!(
            alpha_after, expected,
            "surviving samples must re-encode bit-identically, including the NaN payload"
        );
    }

    /// The exact set of object keys in the store, for the before/after
    /// unchanged-store assertions the empty-bucket tests make (an exact set,
    /// not a count, so a delete-plus-insert that keeps the count could not
    /// pass).
    async fn key_set(store: &dyn ObjectStoreBackend) -> std::collections::BTreeSet<String> {
        list_all(store, "")
            .await
            .expect("list")
            .into_iter()
            .map(|m| m.key)
            .collect()
    }

    /// A metrics bucket on a tenant distinct from [`bucket`]'s `acme`, for the
    /// tests that need a bucket holding no objects at all.
    ///
    /// The distinct tenant is not about cross-test isolation: every test here
    /// builds its own `MemoryStore`, so two tests could share a tenant safely.
    /// It is about the seeding helpers in this module, which all write into
    /// [`bucket`]'s tenant. A bucket on any other tenant cannot be reached by
    /// them, so an empty-bucket test cannot be seeded by accident, and the
    /// tenant name says which test the bucket belongs to.
    fn empty_bucket(tenant: &str) -> Bucket {
        Bucket::new(TenantId::new(tenant).hash(), Signal::Metrics, SHARD, HOUR)
    }

    /// Issue #1410: a windowless request (both window bounds zero) against an
    /// empty RawL0 bucket -- zero L0 commits, never compacted -- must return
    /// `NoApplicableRequests` and write nothing, not panic. `bucket_may_overlap`
    /// returns `true` unconditionally for a windowless request before its
    /// `min > max` empty sentinel, so such a request reaches the build with an
    /// empty input set, and `compute_rewrite_input_set_hash` panics on an empty
    /// `inputs` with no superseded key.
    ///
    /// Flip-line proof: removing the `if is_empty_raw_l0(&live) { return ... }`
    /// guard in `erasure_rewrite_bucket` makes this test panic with
    /// `compute_rewrite_input_set_hash: exactly one of `inputs` (non-empty) or
    /// `superseded_record_key` (non-empty) must be set (inputs_present=false,
    /// superseded_present=false)`.
    #[tokio::test]
    async fn windowless_request_empty_bucket_returns_no_applicable_requests() {
        let store = MemoryStore::new();
        let b = empty_bucket("erasure-empty-windowless");

        // Windowless (both bounds zero): erasure_request already builds this.
        let request = erasure_request(1, "alpha");
        assert_eq!(request.window_start_ns, 0, "request must be windowless");
        assert_eq!(request.window_end_ns, 0, "request must be windowless");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let before = key_set(&store).await;
        assert!(before.is_empty(), "an empty bucket has no objects");

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome =
            erasure_rewrite_bucket(&store, &clock, &config, &NoLeases, &b, &pending, &mut memo)
                .await
                .expect("rewrite must not error");

        assert_eq!(outcome, ErasureRewriteOutcome::NoApplicableRequests);

        let after = key_set(&store).await;
        assert_eq!(
            before, after,
            "an empty-bucket rewrite must write nothing: exact key set unchanged"
        );
    }

    /// Issue #1410 characterization guard: a WINDOWED request against the same
    /// empty bucket returns exactly what it returns today
    /// (`NoApplicableRequests`, via `bucket_may_overlap`'s `min > max` empty
    /// sentinel), so the empty-RawL0 guard does not perturb the windowed path.
    ///
    /// This outcome is now guarded by two independent checks (the windowed
    /// overlap sentinel AND the empty-RawL0 guard), so no single production line
    /// flip changes it; see the report for the pre-fix panic when both are
    /// bypassed.
    #[tokio::test]
    async fn windowed_request_empty_bucket_unchanged_outcome() {
        let store = MemoryStore::new();
        let b = empty_bucket("erasure-empty-windowed");

        let mut request = erasure_request(2, "alpha");
        request.window_start_ns = 10;
        request.window_end_ns = 20;
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let before = key_set(&store).await;
        assert!(before.is_empty(), "an empty bucket has no objects");

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome =
            erasure_rewrite_bucket(&store, &clock, &config, &NoLeases, &b, &pending, &mut memo)
                .await
                .expect("rewrite must not error");

        assert_eq!(outcome, ErasureRewriteOutcome::NoApplicableRequests);

        let after = key_set(&store).await;
        assert_eq!(
            before, after,
            "a windowed empty-bucket rewrite writes nothing"
        );
    }

    /// Issue #1410 regression guard: the empty-RawL0 guard must not suppress a
    /// windowless request against a NON-empty bucket. Alpha's two samples both
    /// match the windowless (whole-series) predicate, so the bucket is rewritten
    /// to zero output parts with `dropped_count: 2` and a real rewrite record is
    /// published.
    ///
    /// Flip-line proof: broadening `is_empty_raw_l0` from
    /// `LiveInputs::RawL0(inputs) if inputs.is_empty()` to
    /// `LiveInputs::RawL0(_)` makes this bucket short-circuit to
    /// `NoApplicableRequests`, failing the `Rewritten` match below.
    #[tokio::test]
    async fn windowless_request_nonempty_bucket_still_rewrites() {
        let store = MemoryStore::new();
        seed(&store, 1, vec![series("alpha", &[(10, 1.0), (20, 2.0)])]).await;

        let request = erasure_request(1, "alpha");
        assert_eq!(request.window_start_ns, 0, "request must be windowless");
        assert_eq!(request.window_end_ns, 0, "request must be windowless");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite");

        let (parts, publish) = match outcome {
            ErasureRewriteOutcome::Rewritten { parts, publish, .. } => (parts, publish),
            other => panic!("expected Rewritten, got {other:?}"),
        };
        assert_eq!(
            parts, 0,
            "alpha is the only series and both samples match the windowless \
             predicate, so nothing survives to write"
        );
        assert_eq!(publish, PublishOutcome::Published);

        let record = read_rewrite_record(&store).await;
        assert_eq!(record.drops.len(), 1);
        assert_eq!(
            record.drops[0].dropped_count, 2,
            "both alpha samples dropped by the windowless request"
        );
    }

    // -----------------------------------------------------------------
    // LOGS (RLOG)
    // -----------------------------------------------------------------

    use ravel_logseg::LogRecord;
    use ravel_logseg::writer::ObjectIdentity as LogObjectIdentity;
    use ravel_rspan::writer::ObjectIdentity as SpanObjectIdentity;
    use ravel_rspan::{RspanConfig, RspanReader, RspanWriter, SpanQuery, SpanRecord, StatusCode};

    fn logs_bucket() -> Bucket {
        Bucket::new(tenant_hash(), Signal::Logs, SHARD, HOUR)
    }

    fn spans_bucket() -> Bucket {
        Bucket::new(tenant_hash(), Signal::Spans, SHARD, HOUR)
    }

    /// A synthetic log stream's id and canonical resource+scope blob,
    /// identical in shape to `rlog.rs`'s own `stream_ident` test fixture.
    fn log_stream_ident(n: u32) -> (LogStreamId, Vec<u8>) {
        let res = vec![(
            "service.name".to_string(),
            LogAttrValue::Str(format!("svc{n}")),
        )];
        let id = ravel_types::logstream::log_stream_id(&res, "scope", "1", &[]);
        let blob = ravel_logseg::stream_attrs_bytes(&res, "scope", "1", &[]);
        (id, blob)
    }

    fn log_record(
        stream_n: u32,
        ts: i64,
        body: &str,
        attrs: Vec<(String, LogAttrValue)>,
    ) -> LogRecord {
        let (stream_id, stream_attrs) = log_stream_ident(stream_n);
        LogRecord {
            stream_id,
            stream_attrs,
            ts_ns: ts,
            observed_ts_ns: ts,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: body.into(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs,
        }
    }

    fn logs_erasure_request(id_seed: u128, key: &str, value: &str) -> ErasureRequest {
        ErasureRequest {
            format_version: 1,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Logs) as i32,
            request_id: Uuid::from_u128(id_seed).to_string(),
            created_unix_ns: 0,
            predicate: vec![ErasurePredicateMatcher {
                key: key.to_string(),
                value: value.to_string(),
            }],
            window_start_ns: 0,
            window_end_ns: 0,
            reason: String::new(),
        }
    }

    /// Seed one L0 `.rlog` input (data object + commit record), matching the
    /// shape `rlog.rs`'s own test module writes for a real ingest shard.
    async fn seed_logs(store: &dyn ObjectStoreBackend, seq: u64, records: &[LogRecord]) {
        seed_logs_indexed(store, seq, records, &[]).await;
    }

    /// [`seed_logs`] with an explicit POSTINGS indexed-field list, so a fixture
    /// can seed an input that really carries a POSTINGS section
    /// (ADR-0049 decision 3: opt-in per field, never automatic).
    async fn seed_logs_indexed(
        store: &dyn ObjectStoreBackend,
        seq: u64,
        records: &[LogRecord],
        indexed_fields: &[&str],
    ) {
        seed_logs_with(
            store,
            seq,
            records,
            indexed_fields,
            &[],
            RlogConfig::default(),
        )
        .await;
    }

    /// [`seed_logs_indexed`] with the KEY_IDX field set and the writer config
    /// too, so a fixture can pick the input's block size. A memory test needs
    /// inputs of many small blocks:
    /// at the 8192-record default an input's whole stream is one block, and the
    /// merge's decode-side term would scale with the corpus for reasons that
    /// have nothing to do with what is under test.
    async fn seed_logs_with(
        store: &dyn ObjectStoreBackend,
        seq: u64,
        records: &[LogRecord],
        indexed_fields: &[&str],
        key_fields: &[(&str, ravel_logseg::key_index::KeyType)],
        cfg: RlogConfig,
    ) {
        let th = tenant_hash();
        let writer_id = Uuid::from_u128(u128::from(seq));
        let identity = LogObjectIdentity {
            tenant_hash: th.0,
            shard: SHARD,
            writer_id: writer_id.into_bytes(),
            writer_epoch: EPOCH,
            writer_seq: seq,
        };
        let mut w = RlogWriter::new(cfg, identity)
            .with_indexed_fields(indexed_fields.iter().map(|f| (*f).to_string()).collect())
            .with_key_index_fields(
                key_fields
                    .iter()
                    .map(|(name, ty)| ((*name).to_string(), *ty))
                    .collect(),
            );
        for r in records {
            w.push(r.clone()).expect("push log record");
        }
        let bytes = Bytes::from(w.finish().expect("finish L0"));
        let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();
        let data_key = keys::data_key(
            &th,
            Signal::Logs,
            SHARD,
            writer_id,
            EPOCH,
            seq,
            &content_hash,
        )
        .expect("data key");
        store
            .put(&data_key, bytes.clone(), PutOptions::default())
            .await
            .expect("put data object");

        let mut ids: HashSet<LogStreamId> = HashSet::new();
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        for r in records {
            ids.insert(r.stream_id);
            min_ts = min_ts.min(r.ts_ns);
            max_ts = max_ts.max(r.ts_ns);
        }
        let created = i64::from(HOUR) * NS_PER_HOUR + (seq as i64) * 1_000_000;
        let rec = record::build(NewCommitRecord {
            tenant_hash: th,
            signal: Signal::Logs,
            shard: SHARD,
            writer_id,
            writer_epoch: EPOCH,
            writer_seq: seq,
            object_size: bytes.len() as u64,
            content_hash,
            sample_count: records.len() as u64,
            series_count: ids.len() as u64,
            min_event_ts_ns: min_ts,
            max_event_ts_ns: max_ts,
            min_ingest_ts_ns: created,
            max_ingest_ts_ns: created,
            segment_format_version: OUTPUT_FORMAT_VERSION,
            created_unix_ns: created,
            ingest_hour_bucket: HOUR,
        })
        .expect("build commit record");
        let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
        store
            .put(&commit_key, record::encode(&rec), PutOptions::default())
            .await
            .expect("put commit record");
    }

    /// [`read_rewrite_record`]'s generalization to any bucket, needed once
    /// this module's tests span three buckets (metrics/logs/spans) instead
    /// of the one hardcoded metrics `bucket()` the original helper reads.
    async fn read_rewrite_record_for(store: &dyn ObjectStoreBackend, b: &Bucket) -> RewriteRecord {
        let listing = crate::read::list_bucket(store, b)
            .await
            .expect("list bucket");
        assert_eq!(
            listing.rewrite_record_keys.len(),
            1,
            "expected exactly one rewrite record"
        );
        let got = store
            .get(&listing.rewrite_record_keys[0], GetRange::Full)
            .await
            .expect("get record");
        RewriteRecord::decode(got.data.as_ref()).expect("decode record")
    }

    async fn decode_logs_part(store: &dyn ObjectStoreBackend, object_key: &str) -> Vec<LogRecord> {
        let got = store
            .get(object_key, GetRange::Full)
            .await
            .expect("get part");
        let reader = RlogReader::new(got.data.as_ref(), &RlogConfig::default()).expect("open");
        let (records, _stats) = reader.scan(&LogPredicate::And(Vec::new())).expect("scan");
        records
    }

    /// Drops exactly the log record matched by the erasure predicate and
    /// leaves every other record in the bucket byte-for-byte (via
    /// `LogRecord`'s own `PartialEq`) intact. Flip-line proof:
    /// `LogErasureMatcher::drops_log_record` returning `false`
    /// unconditionally makes the "checkout" record survive, growing the
    /// survivor set to two records and failing the `assert_eq!(survivors,
    /// vec![kept])` below.
    #[tokio::test]
    async fn logs_rewrite_drops_matching_preserves_others_bit_identically() {
        let store = MemoryStore::new();
        let dropped = log_record(
            1,
            10,
            "checkout failed",
            vec![(
                "service".to_string(),
                LogAttrValue::Str("checkout".to_string()),
            )],
        );
        let kept = log_record(
            2,
            20,
            "shipping ok",
            vec![(
                "service".to_string(),
                LogAttrValue::Str("shipping".to_string()),
            )],
        );
        seed_logs(&store, 1, &[dropped.clone(), kept.clone()]).await;

        let request = logs_erasure_request(1, "service", "checkout");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &logs_bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite");

        let (parts, publish) = match outcome {
            ErasureRewriteOutcome::Rewritten { parts, publish, .. } => (parts, publish),
            other => panic!("expected Rewritten, got {other:?}"),
        };
        assert_eq!(parts, 1);
        assert_eq!(publish, PublishOutcome::Published);

        let record = read_rewrite_record_for(&store, &logs_bucket()).await;
        assert_eq!(record.drops.len(), 1);
        assert_eq!(
            record.drops[0].dropped_count, 1,
            "only the checkout record is dropped"
        );

        let part_key =
            keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("part key");
        let survivors = decode_logs_part(&store, &part_key).await;
        assert_eq!(
            survivors,
            vec![kept],
            "the shipping record must survive bit-identically and alone"
        );
    }

    /// A hand-built `RewriteBuild` for a LOGS bucket whose
    /// `output_sample_count + dropped_count` (1 + 1 = 2) does not equal
    /// `input_sample_count` (5) must abort before any write -- the same
    /// gate the metrics test above exercises, proving it is not
    /// accidentally scoped to metrics-shaped buckets. Flip-line proof: `if
    /// reconstructed != build.input_sample_count` in
    /// `publish_rewrite_record` flipped to `==` (or deleted) lets this
    /// publish `Ok`, failing the `expect_err`.
    #[tokio::test]
    async fn logs_conservation_mismatch_aborts_rewrite_publish() {
        let store = MemoryStore::new();
        let clock = FixedClock::new(0);
        let config = CompactorConfig::default();
        let build = RewriteBuild {
            parts: Vec::new(),
            input_sample_count: 5,
            output_sample_count: 1,
            drops: vec![RewriteDrop {
                request_id: Uuid::from_u128(9).to_string(),
                dropped_count: 1,
            }],
            exemplars_kept: 0,
            exemplars_dropped: 0,
            count_index: None,
        };

        let err = publish_rewrite_record(
            &store,
            &config,
            &clock,
            &logs_bucket(),
            RewriteSupersession::RawL0(Vec::new()),
            build,
            0,
        )
        .await
        .expect_err("mismatched conservation must abort");

        assert!(
            matches!(err, MaintainError::ErasureConservationViolation { .. }),
            "expected ErasureConservationViolation, got {err:?}"
        );
        assert!(
            list_all(&store, "").await.expect("list").is_empty(),
            "an aborted rewrite must publish nothing, not even the record"
        );
    }

    /// A LOGS bucket under legal hold is skipped outright, same as the
    /// metrics case above -- `bucket_is_held` gates every signal's rewrite
    /// before any signal-specific dispatch runs. Flip-line proof: removing
    /// the `if bucket_is_held(&listing, lease) { return
    /// Ok(ErasureRewriteOutcome::Held); }` gate makes this proceed to
    /// `Rewritten`, failing `assert_eq!(outcome, ErasureRewriteOutcome::Held)`.
    #[tokio::test]
    async fn logs_legal_hold_skips_bucket_leaves_dreq_pending() {
        let store = MemoryStore::new();
        seed_logs(
            &store,
            1,
            &[log_record(
                1,
                10,
                "checkout failed",
                vec![(
                    "service".to_string(),
                    LogAttrValue::Str("checkout".to_string()),
                )],
            )],
        )
        .await;

        let request = logs_erasure_request(1, "service", "checkout");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let b = logs_bucket();
        let prefix =
            keys::commit_shard_hour_prefix(&b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket)
                .expect("prefix");
        let lease = HoldPrefix(prefix);

        let before = list_all(&store, "").await.expect("list before");

        let clock = FixedClock::new(sealed_now_ns());
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &CompactorConfig::default(),
            &lease,
            &b,
            &pending,
            &mut memo,
        )
        .await
        .expect("call succeeds even when held");
        assert_eq!(outcome, ErasureRewriteOutcome::Held);

        let after = list_all(&store, "").await.expect("list after");
        assert_eq!(
            before.len(),
            after.len(),
            "held bucket must be left untouched"
        );
    }

    /// A sealed LOGS bucket's live input set is normally >=2 L0 commits (one
    /// per ingest flush); `build_rewrite_logs` must merge every input's
    /// surviving records into ONE output part, not one part per input.
    /// Flip-line proof: moving `RlogWriter::new(read_cfg, identity)` inside
    /// the `for object_key in object_keys` loop (instead of once before it)
    /// would finish and push a part per input, making `parts` come out `2`
    /// instead of `1`, failing `assert_eq!(parts, 1, ...)`.
    #[tokio::test]
    async fn logs_rewrite_merges_records_across_multiple_l0_inputs_into_one_part() {
        let store = MemoryStore::new();
        seed_logs(&store, 1, &[log_record(1, 10, "a", vec![])]).await;
        seed_logs(&store, 2, &[log_record(2, 20, "b", vec![])]).await;

        // Matches nothing: the merge bug reproduces even with zero drops.
        let request = logs_erasure_request(1, "service", "unrelated");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &logs_bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite must merge >=2 live L0 inputs into one part");

        let (parts, publish) = match outcome {
            ErasureRewriteOutcome::Rewritten { parts, publish, .. } => (parts, publish),
            other => panic!("expected Rewritten, got {other:?}"),
        };
        assert_eq!(
            parts, 1,
            "both L0 inputs must merge into a single output part"
        );
        assert_eq!(publish, PublishOutcome::Published);

        let record = read_rewrite_record_for(&store, &logs_bucket()).await;
        let part_key =
            keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("part key");
        let survivors = decode_logs_part(&store, &part_key).await;
        assert_eq!(
            survivors.len(),
            2,
            "records from both inputs must survive in the one merged part"
        );
    }

    /// ADR-0064 conservation through a mid-stream part split (issue #711).
    ///
    /// The bucket holds one log stream whose records exceed the compactor's
    /// part cap several times over, so a real `compact_bucket` publishes a
    /// compaction record naming SEVERAL L1 parts that all carry the same
    /// `stream_id` -- the shape that did not exist before #711, when a stream
    /// never straddled a part boundary. An erasure then runs over that
    /// compacted bucket: it resolves the compaction record as its live input,
    /// reads every one of its parts, and must conserve the count across all of
    /// them (`input == output + dropped`, ADR-0064 decision 3 point 4).
    ///
    /// Non-vacuity is asserted, not assumed: the compaction must have produced
    /// more than one part, and the erasure must have dropped a non-zero count
    /// spread across more than one of those parts.
    ///
    /// Flip-line proof: in `publish_rewrite_record`, flipping `if
    /// reconstructed != build.input_sample_count` to `==` makes a conservation
    /// break publishable, and the `assert_eq!` on the surviving record set
    /// below is what then fails. Removing the loop over `object_keys` in
    /// `build_rewrite_logs` (reading only the first part) leaves the gate
    /// itself to reject the run, failing `expect("erasure rewrite")`.
    #[tokio::test]
    async fn logs_erasure_conserves_count_through_a_mid_stream_part_split() {
        const RECORDS: i64 = 400;
        const CAP: u64 = 32 * 1024;
        // Every fourth record belongs to the erased subject.
        const ERASED_EVERY: i64 = 4;

        let store = MemoryStore::new();
        // One stream, wide rows, half in each of two L0 inputs.
        let subject_of = |i: i64| {
            if i % ERASED_EVERY == 0 {
                "erased-subject"
            } else {
                "kept-subject"
            }
        };
        let make = |i: i64| {
            let mut attrs: Vec<(String, LogAttrValue)> = (0..8u32)
                .map(|k| {
                    (
                        format!("attr_{k:02}"),
                        LogAttrValue::Str(format!("value-{i:08}-{k:02}")),
                    )
                })
                .collect();
            attrs.push((
                "user_id".to_string(),
                LogAttrValue::Str(subject_of(i).to_string()),
            ));
            log_record(
                0,
                i64::from(HOUR) * NS_PER_HOUR + i,
                &format!("row-{i:08}"),
                attrs,
            )
        };
        let all: Vec<LogRecord> = (0..RECORDS).map(make).collect();
        for (j, chunk) in all.chunks(RECORDS as usize / 2).enumerate() {
            seed_logs(&store, j as u64 + 1, chunk).await;
        }

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig {
            l1_part_memory_target_bytes: CAP,
            ..CompactorConfig::default()
        };

        // A real compaction first: this is what produces the straddling parts.
        crate::compact::compact_bucket(&store, &clock, &config, &logs_bucket())
            .await
            .expect("compact");
        let listing = crate::read::list_bucket(&store, &logs_bucket())
            .await
            .expect("list bucket");
        assert_eq!(listing.compaction_record_keys.len(), 1);
        let got = store
            .get(&listing.compaction_record_keys[0], GetRange::Full)
            .await
            .expect("get compaction record");
        let crec = CompactionRecord::decode(got.data.as_ref()).expect("decode");
        assert!(
            crec.parts.len() > 1,
            "the fixture must split into several parts, got {}",
            crec.parts.len()
        );
        let (stream0, _) = log_stream_ident(0);
        for part in &crec.parts {
            assert_eq!(
                part.first_series_id,
                stream0.0.to_vec(),
                "every part must carry the one straddling stream"
            );
        }
        // The erased subject really spans more than one part.
        let mut parts_touching_subject = 0;
        for part in &crec.parts {
            let key = keys::reconstruct_l1_part_key(&crec, part).expect("part key");
            let rows = decode_logs_part(&store, &key).await;
            if rows.iter().any(|r| {
                r.attrs.iter().any(|(k, v)| {
                    k == "user_id" && v == &LogAttrValue::Str("erased-subject".to_string())
                })
            }) {
                parts_touching_subject += 1;
            }
        }
        assert!(
            parts_touching_subject > 1,
            "the erased subject must span several parts, touched {parts_touching_subject}"
        );

        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request: logs_erasure_request(7, "user_id", "erased-subject"),
        }];
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &logs_bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("erasure rewrite");
        let publish = match outcome {
            ErasureRewriteOutcome::Rewritten { publish, .. } => publish,
            other => panic!("expected Rewritten, got {other:?}"),
        };
        assert_eq!(publish, PublishOutcome::Published);

        // Conservation: input == output + dropped, over every part of the
        // split compaction.
        let expected_dropped = (0..RECORDS)
            .filter(|i| subject_of(*i) == "erased-subject")
            .count();
        let record = read_rewrite_record_for(&store, &logs_bucket()).await;
        assert_eq!(record.drops.len(), 1);
        assert_eq!(
            record.drops[0].dropped_count as usize, expected_dropped,
            "every erased row across every part must be counted once"
        );
        let output_total: u64 = record.parts.iter().map(|p| p.sample_count).sum();
        assert_eq!(
            output_total + record.drops[0].dropped_count,
            RECORDS as u64,
            "output + dropped must equal the split bucket's whole record set"
        );

        // And the surviving rows are exactly the non-subject rows.
        let mut survivors = Vec::new();
        for part in &record.parts {
            let key = keys::reconstruct_rewrite_part_key(&record, part).expect("part key");
            survivors.extend(decode_logs_part(&store, &key).await);
        }
        let expected: Vec<LogRecord> = (0..RECORDS)
            .filter(|i| subject_of(*i) == "kept-subject")
            .map(make)
            .collect();
        assert_eq!(
            survivors.len(),
            expected.len(),
            "exactly the non-subject rows survive"
        );
        let survivor_ts: std::collections::BTreeSet<i64> =
            survivors.iter().map(|r| r.ts_ns).collect();
        let expected_ts: std::collections::BTreeSet<i64> =
            expected.iter().map(|r| r.ts_ns).collect();
        assert_eq!(survivor_ts, expected_ts);
    }

    // --- bounded-memory logs erasure rewrite (issue #725) --------------------

    /// Event-time base for the #725 fixtures: the start of the fixture
    /// bucket's own ingest hour, so every record's event time sits inside the
    /// hour its bucket is keyed by.
    const SPLIT_BASE_NS: i64 = HOUR as i64 * NS_PER_HOUR;
    /// The erased and kept `user_id` values. Deliberately the same length:
    /// every surviving record must have the same [`rlog::estimate_record`]
    /// value for [`expected_part_count`] to be arithmetic, not an observation.
    const SPLIT_ERASED: &str = "erased-0";
    const SPLIT_KEPT: &str = "kept-000";
    /// Every fourth record belongs to the erased subject.
    const SPLIT_ERASE_EVERY: i64 = 4;

    fn split_subject_of(i: i64) -> &'static str {
        if i % SPLIT_ERASE_EVERY == 0 {
            SPLIT_ERASED
        } else {
            SPLIT_KEPT
        }
    }

    /// One wide record of stream 0 at ordinal `i`: `rlog.rs`'s own #711 split
    /// fixture shape (fixed attribute count, fixed key and value widths, a
    /// zero-padded body and ordinal that do not change width over the range
    /// these tests use) plus the `user_id` the erasure predicate matches.
    fn wide_log_record(i: i64) -> LogRecord {
        let mut attrs: Vec<(String, LogAttrValue)> = (0..8u32)
            .map(|k| {
                (
                    format!("attr_{k:02}"),
                    LogAttrValue::Str(format!("value-{:08}-{k:02}", i % 100_000_000)),
                )
            })
            .collect();
        attrs.push((
            "user_id".to_string(),
            LogAttrValue::Str(split_subject_of(i).to_string()),
        ));
        log_record(0, SPLIT_BASE_NS + i, &format!("row-{i:08}"), attrs)
    }

    /// The number of parts `survivors` equally-sized surviving records must
    /// produce under `cap`: a part takes records until its running estimate
    /// reaches the cap, so it holds `ceil(cap / estimate)` of them. Erased
    /// records never enter a part, so they do not count here.
    fn expected_part_count(record_estimate: u64, cap: u64, survivors: u64) -> u64 {
        survivors.div_ceil(cap.div_ceil(record_estimate))
    }

    /// Seed `inputs` L0 objects covering ordinals `0..total` of
    /// [`wide_log_record`], round-robin, so the canonical merge order
    /// interleaves the inputs and every record's `ts_ns` is globally unique
    /// (no tie-break to reason about).
    async fn seed_split_inputs(
        store: &dyn ObjectStoreBackend,
        total: i64,
        inputs: i64,
        cfg: RlogConfig,
    ) {
        for j in 0..inputs {
            let recs: Vec<LogRecord> = (0..total / inputs)
                .map(|i| wide_log_record(i * inputs + j))
                .collect();
            seed_logs_with(store, j as u64 + 1, &recs, &[], &[], cfg).await;
        }
    }

    /// The one pending request these fixtures erase by.
    fn split_pending() -> Vec<PendingErasureRequest> {
        vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request: logs_erasure_request(725, "user_id", SPLIT_ERASED),
        }]
    }

    /// Issue #725: an erasure over a bucket whose SURVIVORS exceed
    /// `l1_part_memory_target_bytes` several times over emits exactly the number of
    /// parts the cap implies, not one part sized by the bucket. Every erased
    /// row is absent, every other row is present exactly once and in canonical
    /// order across the part sequence, and the count conserves the ADR-0064
    /// way: `sum(part.sample_count) + dropped == input`.
    ///
    /// The whole corpus is one stream, so this is the shape that had no split
    /// point at all before the size rule: a single OTLP resource/scope, the
    /// common shape for one busy service.
    ///
    /// Demonstrated red by restoring the single unbounded writer: in
    /// `rlog::PartSink::push`, replace `over_memory = part.estimate >=
    /// self.config.l1_part_memory_target_bytes` with `over_memory = false`. Every
    /// survivor then lands in one part and this fails at the part-count
    /// assertion with `1 != 8`.
    #[tokio::test]
    async fn logs_erasure_splits_survivors_into_bounded_parts() {
        const TOTAL: i64 = 800;
        const INPUTS: i64 = 2;
        const CAP: u64 = 64 * 1024;

        let store = MemoryStore::new();
        seed_split_inputs(&store, TOTAL, INPUTS, RlogConfig::default()).await;

        let expected: Vec<LogRecord> = (0..TOTAL)
            .filter(|i| split_subject_of(*i) == SPLIT_KEPT)
            .map(wide_log_record)
            .collect();
        let survivors_expected = expected.len() as u64;
        let dropped_expected = TOTAL as u64 - survivors_expected;
        assert!(dropped_expected > 0, "the fixture must erase something");

        // Every survivor has the same estimate, so the part count is
        // arithmetic. Taken from ordinal 1, which is a kept row.
        let record_estimate = rlog::estimate_record(&wide_log_record(1));
        let expected_parts = expected_part_count(record_estimate, CAP, survivors_expected);
        assert!(
            expected_parts >= 4,
            "fixture must exceed the cap several times over, got {expected_parts} parts"
        );

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig {
            l1_part_memory_target_bytes: CAP,
            ..CompactorConfig::default()
        };
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &logs_bucket(),
            &split_pending(),
            &mut memo,
        )
        .await
        .expect("erasure rewrite");
        let (parts, publish) = match outcome {
            ErasureRewriteOutcome::Rewritten { parts, publish, .. } => (parts, publish),
            other => panic!("expected Rewritten, got {other:?}"),
        };
        assert_eq!(publish, PublishOutcome::Published);
        assert_eq!(
            parts as u64, expected_parts,
            "cap {CAP} over {survivors_expected} survivors estimated at {record_estimate} bytes \
             each"
        );

        let record = read_rewrite_record_for(&store, &logs_bucket()).await;
        assert_eq!(record.parts.len() as u64, expected_parts);

        // ADR-0064 accounting through N parts.
        assert_eq!(record.drops.len(), 1);
        assert_eq!(record.drops[0].dropped_count, dropped_expected);
        let output_total: u64 = record.parts.iter().map(|p| p.sample_count).sum();
        assert_eq!(
            output_total + record.drops[0].dropped_count,
            TOTAL as u64,
            "sum(part.sample_count) + dropped must equal the whole input record set"
        );

        // Every erased row absent, every other row present exactly once, in
        // canonical order across the part sequence.
        let mut survivors = Vec::new();
        for part in &record.parts {
            let key = keys::reconstruct_rewrite_part_key(&record, part).expect("part key");
            survivors.extend(decode_logs_part(&store, &key).await);
        }
        assert!(
            !survivors.iter().any(|r| r
                .attrs
                .iter()
                .any(|(k, v)| k == "user_id" && v == &LogAttrValue::Str(SPLIT_ERASED.to_string()))),
            "no erased row may survive in any part"
        );
        assert_eq!(
            survivors, expected,
            "concatenating the parts in part order must reproduce exactly the kept rows, once \
             each, in canonical order"
        );

        // The parts really are a split of one straddling stream: each carries
        // the same single stream id, with adjacent non-overlapping event-time
        // ranges.
        let (stream0, _) = log_stream_ident(0);
        let mut prev_max: Option<i64> = None;
        for p in &record.parts {
            assert_eq!(p.first_series_id, stream0.0.to_vec());
            assert_eq!(p.last_series_id, stream0.0.to_vec());
            assert!(p.min_event_ts_ns <= p.max_event_ts_ns);
            if let Some(prev) = prev_max {
                assert!(
                    prev < p.min_event_ts_ns,
                    "part event-time ranges must be adjacent and non-overlapping"
                );
            }
            prev_max = Some(p.max_event_ts_ns);
        }
    }

    /// Issue #725: the erasure rewrite's peak resident memory tracks the part
    /// cap, not how many records it read or kept. The same single-stream shape
    /// is erased at 2x and 8x the records; the tracker's total high-water must
    /// barely move.
    ///
    /// Demonstrated red by the same flip as
    /// [`logs_erasure_splits_survivors_into_bounded_parts`] (`over_cap =
    /// false` in `rlog::PartSink::push`, restoring the single unbounded
    /// writer): the writer term then holds every survivor, so the peak follows
    /// the record count and the ratio goes to about 4, failing `ratio < 1.3`
    /// while `parts > 1` fails too. Restoring the pre-#725
    /// whole-object-GET-and-scan body of `build_rewrite_logs` instead makes
    /// the tracker record nothing at all (that path has no cursor to account),
    /// failing `peak > 0`.
    #[tokio::test]
    async fn logs_erasure_peak_scales_with_the_cap_not_the_survivor_count() {
        const BASE: i64 = 400;
        const INPUTS: i64 = 2;
        const CAP: u64 = 64 * 1024;
        // The inputs are re-blocked at 100 records so the decode-side term is
        // the same at both scales (every input carries far more than one
        // block); at the 8192-record default an input's whole stream would be
        // one block and the transient term would scale with the corpus, which
        // is not what this test is about.
        const L0_BLOCK: usize = 100;
        // At most one decoded block plus two raw blocks per input. Loose on
        // purpose: the claim under test is the ratio.
        const TRANSIENT_ALLOWANCE: u64 = 4 * 1024 * 1024;

        let mut peaks = Vec::new();
        for scale in [2i64, 8i64] {
            let store = MemoryStore::new();
            let total = BASE * scale;
            seed_split_inputs(
                &store,
                total,
                INPUTS,
                RlogConfig {
                    block_target_records: L0_BLOCK,
                    ..RlogConfig::default()
                },
            )
            .await;

            let tracker = MergeMemoryTracker::new();
            let config = CompactorConfig {
                l1_part_memory_target_bytes: CAP,
                merge_memory_tracker: Some(tracker.clone()),
                ..CompactorConfig::default()
            };
            let clock = FixedClock::new(sealed_now_ns());
            let mut memo = MaintainMemo::with_default_interval();
            let outcome = erasure_rewrite_bucket(
                &store,
                &clock,
                &config,
                &NoLeases,
                &logs_bucket(),
                &split_pending(),
                &mut memo,
            )
            .await
            .expect("erasure rewrite");
            let parts = match outcome {
                ErasureRewriteOutcome::Rewritten { parts, .. } => parts,
                other => panic!("expected Rewritten, got {other:?}"),
            };

            let peak = tracker.peak_total_bytes();
            println!(
                "[mem:erasure #725] scale={scale} records={total} parts={parts} \
                 peak_total={peak}B cap={CAP}B"
            );
            assert!(peak > 0, "the tracker must record real residency");
            peaks.push((peak, parts));
        }

        // 4x the records, and the peak must not follow. Asserted before the
        // shape checks below so the failure a regression produces is the ratio
        // itself, with both numbers in the message.
        let (two_x, eight_x) = (peaks[0].0 as f64, peaks[1].0 as f64);
        let ratio = eight_x / two_x;
        assert!(
            ratio < 1.3,
            "peak scaled with the survivor count: 2x={two_x} 8x={eight_x} ratio={ratio}"
        );
        for (scale, (peak, parts)) in [2, 8].into_iter().zip(peaks) {
            assert!(
                peak < 2 * CAP + TRANSIENT_ALLOWANCE,
                "scale {scale}: peak {peak} exceeded 2x the cap plus the per-input transient"
            );
            assert!(parts > 1, "scale {scale}: the fixture must actually split");
        }
    }

    /// Issue #725: `input_read_concurrency` changes only how many of the
    /// rewrite's input reads are in flight, never a byte of its output. The
    /// same bucket is erased at concurrency 1 and 8 and every part must be
    /// byte-identical (BLAKE3 over the part objects themselves).
    ///
    /// The concurrency is proved to be real, not nominal: a FaultStore gate
    /// holds every L0 data-object GET (`/l0/` names L0 data objects and
    /// nothing else here), and at concurrency 8 exactly 8 are held
    /// simultaneously while at concurrency 1 only ever 1 is.
    ///
    /// Demonstrated red by restoring the pre-#725 body of
    /// `build_rewrite_logs`, whose `for object_key in object_keys { store.get(
    /// object_key, GetRange::Full) }` loop reads one input at a time: the
    /// `wait_until_held(8)` below then never reaches 8, and the
    /// `expect("input reads must reach the configured concurrency in flight")`
    /// on its timeout fires.
    #[tokio::test]
    async fn logs_erasure_input_read_concurrency_changes_timing_not_bytes() {
        const INPUTS: i64 = 16;
        const TOTAL: i64 = 320;

        async fn erase_at(concurrency: usize) -> (Vec<[u8; 32]>, usize) {
            let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
            seed_split_inputs(store.as_ref(), TOTAL, INPUTS, RlogConfig::default()).await;

            // Hold every L0 data-object GET so the in-flight count is
            // observable. Commit records live under `/c/` and rewrite parts
            // under `/l1/`, so neither is caught here.
            let gate = store.hold(Op::Get, Some("/l0/".to_string()), Occurrence::Always);
            let config = CompactorConfig {
                l1_part_memory_target_bytes: 64 * 1024,
                input_read_concurrency: concurrency,
                ..CompactorConfig::default()
            };
            let task = tokio::spawn({
                let store = Arc::clone(&store);
                async move {
                    let clock = FixedClock::new(sealed_now_ns());
                    let mut memo = MaintainMemo::with_default_interval();
                    erasure_rewrite_bucket(
                        store.as_ref(),
                        &clock,
                        &config,
                        &NoLeases,
                        &logs_bucket(),
                        &split_pending(),
                        &mut memo,
                    )
                    .await
                    .expect("erasure rewrite");
                }
            });

            // The first window fills to exactly `concurrency` and no further:
            // `buffered` polls no more than that many futures at once. Bounded
            // so a serialized read path fails here instead of hanging.
            tokio::time::timeout(
                std::time::Duration::from_secs(30),
                gate.wait_until_held(concurrency),
            )
            .await
            .expect("input reads must reach the configured concurrency in flight");
            for _ in 0..64 {
                tokio::task::yield_now().await;
            }
            let peak_in_flight = gate.held_count();

            // From here on release everything the gate catches, so the rest of
            // the run is never blocked. Parks on the gate's `Notify` rather
            // than spinning.
            let releaser = tokio::spawn({
                let gate = gate.clone();
                async move {
                    loop {
                        gate.wait_until_held(1).await;
                        for id in gate.held() {
                            gate.release(id);
                        }
                    }
                }
            });
            task.await.expect("erasure task");

            let record = read_rewrite_record_for(store.as_ref(), &logs_bucket()).await;
            let mut hashes = Vec::with_capacity(record.parts.len());
            for part in &record.parts {
                let key = keys::reconstruct_rewrite_part_key(&record, part).expect("part key");
                let got = store.get(&key, GetRange::Full).await.expect("get part");
                hashes.push(*blake3::hash(got.data.as_ref()).as_bytes());
            }
            releaser.abort();
            (hashes, peak_in_flight)
        }

        let (serial_hashes, serial_in_flight) = erase_at(1).await;
        let (concurrent_hashes, concurrent_in_flight) = erase_at(8).await;

        assert_eq!(
            serial_in_flight, 1,
            "concurrency 1 must never have two input GETs in flight"
        );
        assert_eq!(
            concurrent_in_flight, 8,
            "concurrency 8 must have exactly 8 input GETs in flight"
        );
        assert!(
            serial_hashes.len() > 1,
            "the fixture must split into several parts, got {}",
            serial_hashes.len()
        );
        assert_eq!(
            serial_hashes, concurrent_hashes,
            "input_read_concurrency changed the rewritten parts' bytes"
        );
    }

    /// An erasure-rewritten part keeps the union of its inputs' KEY_IDX field
    /// sets, and its entries are rebuilt from the surviving records only: a key
    /// held only by dropped records probes as absent.
    #[tokio::test]
    async fn logs_rewrite_key_index_carries_every_inputs_fields_over_the_survivors() {
        use crate::rlog::key_idx_oracle as oracle;
        use ravel_logseg::key_index::{KeyType, key8_i64, key8_id16, key8_str};

        let store = MemoryStore::new();
        let svc = |v: &str| ("service".to_string(), LogAttrValue::Str(v.to_string()));
        let user = |v: i64| ("user_id".to_string(), LogAttrValue::I64(v));
        let req = |v: &str| ("request_id".to_string(), LogAttrValue::Str(v.to_string()));
        let traced = |mut r: LogRecord, t: u8| {
            r.trace_id = Some([t; 16]);
            r
        };
        let one = vec![
            log_record(1, 10, "a", vec![svc("checkout"), user(7)]),
            log_record(1, 20, "b", vec![svc("shipping"), user(8)]),
            log_record(2, 30, "c", vec![svc("shipping"), user(7)]),
            log_record(1, 40, "d", vec![svc("checkout"), user(9)]),
        ];
        let two = vec![
            traced(
                log_record(2, 15, "e", vec![svc("shipping"), req("req-a")]),
                0x11,
            ),
            traced(
                log_record(3, 25, "f", vec![svc("checkout"), req("req-b")]),
                0x22,
            ),
            log_record(3, 35, "g", vec![svc("shipping"), user(8), req("req-a")]),
        ];
        seed_logs_with(
            &store,
            1,
            &one,
            &[],
            &[("user_id", KeyType::I64)],
            RlogConfig::default(),
        )
        .await;
        seed_logs_with(
            &store,
            2,
            &two,
            &[],
            &[("request_id", KeyType::Str), ("trace_id", KeyType::Id16)],
            RlogConfig::default(),
        )
        .await;

        let request = logs_erasure_request(2, "service", "checkout");
        let applicable = vec![ApplicableLogRequest {
            request_id: request.request_id.clone(),
            matcher: LogErasureMatcher::from_request(&request),
        }];
        let b = logs_bucket();
        let config = CompactorConfig::default();
        let listing = crate::read::list_bucket(&store, &b)
            .await
            .expect("list bucket");
        let live = resolve_live_inputs(&store, &b, &listing, 1)
            .await
            .expect("resolve live inputs");
        let (object_keys, _) = live_input_object_keys_and_target(live).expect("object keys");
        let build = build_rewrite_logs(&store, &b, &config, &object_keys, &applicable, &[7u8; 32])
            .await
            .expect("build");
        assert_eq!(build.output_sample_count, 4);
        assert_eq!(build.parts.len(), 1);
        let part = build.parts[0].bytes.as_ref().expect("retained part bytes");

        assert_eq!(
            oracle::version(part),
            Some(ravel_logseg::key_index::RLOG_KEY_IDX_VERSION),
            "the rewrite's KEY_IDX carries the reader-rule version"
        );
        assert_eq!(
            oracle::fields(part),
            vec![
                ("request_id".to_string(), KeyType::Str),
                ("trace_id".to_string(), KeyType::Id16),
                ("user_id".to_string(), KeyType::I64),
            ]
        );
        for v in [7i64, 8, 9] {
            let want = oracle::true_blocks(part, |r| {
                r.attrs
                    .iter()
                    .any(|(k, x)| k == "user_id" && *x == LogAttrValue::I64(v))
            });
            assert_eq!(
                oracle::probe(part, "user_id", KeyType::I64, &key8_i64(v)),
                Some(want),
                "user_id = {v}"
            );
        }
        for v in ["req-a", "req-b"] {
            let want = oracle::true_blocks(part, |r| {
                r.attrs
                    .iter()
                    .any(|(k, x)| k == "request_id" && *x == LogAttrValue::Str(v.to_string()))
            });
            assert_eq!(
                oracle::probe(part, "request_id", KeyType::Str, &key8_str(v)),
                Some(want),
                "request_id = {v}"
            );
        }
        // Held only by dropped records, so absent from the rewritten part.
        assert_eq!(
            oracle::probe(part, "user_id", KeyType::I64, &key8_i64(9)),
            Some(Vec::new())
        );
        assert_eq!(
            oracle::probe(part, "request_id", KeyType::Str, &key8_str("req-b")),
            Some(Vec::new())
        );
        assert_eq!(
            oracle::probe(part, "trace_id", KeyType::Id16, &key8_id16(&[0x22; 16])),
            Some(Vec::new())
        );
        assert_eq!(
            oracle::probe(part, "trace_id", KeyType::Id16, &key8_id16(&[0x11; 16])),
            Some(oracle::true_blocks(part, |r| r.trace_id == Some([0x11; 16])))
        );
        assert_eq!(
            oracle::probe(part, "user_id", KeyType::I64, &key8_i64(7)),
            Some(vec![0]),
            "the surviving user_id 7 row is found"
        );
    }

    /// Runs one erasure pass dropping `service = checkout` from the logs
    /// bucket, asserts it published one part, and returns the record's dropped
    /// count, the survivors and the part's bytes.
    async fn erase_checkout(store: &MemoryStore) -> (u64, Vec<LogRecord>, Bytes) {
        let request = logs_erasure_request(3, "service", "checkout");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];
        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            store,
            &clock,
            &config,
            &NoLeases,
            &logs_bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("the erasure rewrite completes");
        let (parts, publish) = match outcome {
            ErasureRewriteOutcome::Rewritten { parts, publish, .. } => (parts, publish),
            other => panic!("expected Rewritten, got {other:?}"),
        };
        assert_eq!(parts, 1);
        assert_eq!(publish, PublishOutcome::Published);
        let record = read_rewrite_record_for(store, &logs_bucket()).await;
        assert_eq!(record.drops.len(), 1);
        let part_key =
            keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("part key");
        let survivors = decode_logs_part(store, &part_key).await;
        let bytes = store
            .get(&part_key, GetRange::Full)
            .await
            .expect("get part")
            .data;
        (record.drops[0].dropped_count, survivors, bytes)
    }

    /// The erasure rewrite completes over inputs naming one field under
    /// different key types: the erased record is gone, the rewritten part
    /// names the field under neither type, and the other field still probes.
    #[tokio::test]
    async fn logs_rewrite_completes_over_a_key_type_conflict() {
        use crate::rlog::key_idx_oracle as oracle;
        use ravel_logseg::key_index::{KeyType, key8_i64, key8_str};

        let store = MemoryStore::new();
        let svc = |v: &str| ("service".to_string(), LogAttrValue::Str(v.to_string()));
        let u = |v: i64| ("u".to_string(), LogAttrValue::I64(v));
        let one = vec![
            log_record(
                1,
                10,
                "a",
                vec![svc("checkout"), ("k".into(), LogAttrValue::I64(1)), u(7)],
            ),
            log_record(1, 20, "b", vec![svc("shipping"), u(8)]),
        ];
        let two = vec![log_record(
            2,
            15,
            "c",
            vec![
                svc("shipping"),
                ("k".into(), LogAttrValue::Str("1".into())),
                u(9),
            ],
        )];
        let both = |k: KeyType| [("k", k), ("u", KeyType::I64)];
        seed_logs_with(
            &store,
            1,
            &one,
            &[],
            &both(KeyType::I64),
            RlogConfig::default(),
        )
        .await;
        seed_logs_with(
            &store,
            2,
            &two,
            &[],
            &both(KeyType::Str),
            RlogConfig::default(),
        )
        .await;

        let (dropped, survivors, part) = erase_checkout(&store).await;
        assert_eq!(dropped, 1);
        assert_eq!(survivors.len(), 2);
        assert_eq!(oracle::fields(&part), vec![("u".to_string(), KeyType::I64)]);
        assert_eq!(oracle::probe(&part, "k", KeyType::I64, &key8_i64(1)), None);
        assert_eq!(
            oracle::probe(&part, "k", KeyType::Str, &key8_str("1")),
            None
        );
        for (v, want) in [(7i64, Vec::new()), (8, vec![0]), (9, vec![0])] {
            assert_eq!(
                oracle::probe(&part, "u", KeyType::I64, &key8_i64(v)),
                Some(want),
                "u = {v}"
            );
        }
    }

    /// The erasure rewrite completes over inputs whose KEY_IDX union names 65
    /// fields, and keeps the same 64 the compactor keeps: `trace_id`, then
    /// ascending names.
    #[tokio::test]
    async fn logs_rewrite_completes_over_a_key_index_union_past_the_cap() {
        use crate::rlog::key_idx_oracle as oracle;
        use ravel_logseg::key_index::{KeyType, key8_i64};

        let store = MemoryStore::new();
        let svc = |v: &str| ("service".to_string(), LogAttrValue::Str(v.to_string()));
        let f = |i: i64| (format!("f{i:02}"), LogAttrValue::I64(i));
        let one = vec![
            log_record(1, 10, "a", vec![svc("checkout"), f(5)]),
            log_record(1, 20, "b", vec![svc("shipping"), f(63)]),
        ];
        let two = vec![log_record(2, 15, "c", vec![svc("shipping"), f(0)])];
        let mut one_fields = oracle::numbered_i64_fields(1, 63);
        one_fields.push(("trace_id".to_string(), KeyType::Id16));
        let one_fields: Vec<(&str, KeyType)> =
            one_fields.iter().map(|(n, t)| (n.as_str(), *t)).collect();
        seed_logs_with(&store, 1, &one, &[], &one_fields, RlogConfig::default()).await;
        seed_logs_with(
            &store,
            2,
            &two,
            &[],
            &[("f00", KeyType::I64)],
            RlogConfig::default(),
        )
        .await;

        let (dropped, survivors, part) = erase_checkout(&store).await;
        assert_eq!(dropped, 1);
        assert_eq!(survivors.len(), 2);
        let mut want = oracle::numbered_i64_fields(0, 63);
        want.push(("trace_id".to_string(), KeyType::Id16));
        assert_eq!(oracle::fields(&part), want);
        assert_eq!(
            oracle::probe(&part, "f63", KeyType::I64, &key8_i64(63)),
            None
        );
        assert_eq!(
            oracle::probe(&part, "f00", KeyType::I64, &key8_i64(0)),
            Some(vec![0])
        );
        assert_eq!(
            oracle::probe(&part, "f05", KeyType::I64, &key8_i64(5)),
            Some(Vec::new()),
            "held only by the erased record"
        );
    }

    /// Running the same LOGS rewrite twice from the same pre-publish state
    /// converges on one `RewriteRecord`, never a double count of dropped
    /// records -- the LOGS sibling of the metrics
    /// `republishing_the_same_rewrite_converges_without_double_counting`
    /// test above. Flip-line proof: in `publish_rewrite_record`, routing
    /// `Err(StoreError::AlreadyExists)` to a hard `Err` instead of
    /// `resolve_already_exists_rewrite` makes the second
    /// `publish_rewrite_record` call return `Err`, failing
    /// `.expect("publish 2")`.
    #[tokio::test]
    async fn logs_republishing_same_rewrite_converges_without_double_counting() {
        let store = MemoryStore::new();
        let dropped = log_record(
            1,
            10,
            "checkout failed",
            vec![(
                "service".to_string(),
                LogAttrValue::Str("checkout".to_string()),
            )],
        );
        let kept = log_record(
            2,
            20,
            "shipping ok",
            vec![(
                "service".to_string(),
                LogAttrValue::Str("shipping".to_string()),
            )],
        );
        seed_logs(&store, 1, &[dropped, kept]).await;

        let request = logs_erasure_request(2, "service", "checkout");
        let applicable = vec![ApplicableLogRequest {
            request_id: request.request_id.clone(),
            matcher: LogErasureMatcher::from_request(&request),
        }];

        let b = logs_bucket();
        let config = CompactorConfig::default();
        let listing = crate::read::list_bucket(&store, &b)
            .await
            .expect("list bucket");
        let live = resolve_live_inputs(&store, &b, &listing, 1)
            .await
            .expect("resolve live inputs");
        let (object_keys, supersession) =
            live_input_object_keys_and_target(live).expect("object keys");

        let mut ids: Vec<String> = applicable.iter().map(|r| r.request_id.clone()).collect();
        ids.sort();
        let input_set_hash = match &supersession {
            RewriteSupersession::RawL0(idents) => {
                erasure::compute_rewrite_input_set_hash(idents, None, &ids)
            }
            RewriteSupersession::Existing(key) => {
                erasure::compute_rewrite_input_set_hash(&[], Some(key.as_str()), &ids)
            }
        };

        let clock = FixedClock::new(0);

        let build1 = build_rewrite_logs(
            &store,
            &b,
            &config,
            &object_keys,
            &applicable,
            &input_set_hash,
        )
        .await
        .expect("build 1");
        let outcome1 =
            publish_rewrite_record(&store, &config, &clock, &b, supersession.clone(), build1, 0)
                .await
                .expect("publish 1");
        assert_eq!(outcome1, PublishOutcome::Published);

        let build2 = build_rewrite_logs(
            &store,
            &b,
            &config,
            &object_keys,
            &applicable,
            &input_set_hash,
        )
        .await
        .expect("build 2");
        let outcome2 = publish_rewrite_record(&store, &config, &clock, &b, supersession, build2, 0)
            .await
            .expect("publish 2");
        assert_eq!(
            outcome2,
            PublishOutcome::Converged { parts_repaired: 0 },
            "second identical rewrite converges, does not republish"
        );

        let record = read_rewrite_record_for(&store, &b).await;
        assert_eq!(record.drops.len(), 1);
        assert_eq!(
            record.drops[0].dropped_count, 1,
            "dropped_count must not double-count across the two runs"
        );
    }

    // -----------------------------------------------------------------
    // SPANS (RSPAN)
    // -----------------------------------------------------------------

    fn span_record(t: u8, s: u8, start: i64, end: i64, attrs: Vec<(String, String)>) -> SpanRecord {
        SpanRecord {
            trace_id: [t; 16],
            span_id: [s; 8],
            parent_span_id: None,
            name: format!("op-{s}"),
            start_ts_ns: start,
            end_ts_ns: end,
            status_code: StatusCode::Ok,
            status_message: None,
            attrs,
        }
    }

    fn spans_erasure_request(id_seed: u128, key: &str, value: &str) -> ErasureRequest {
        ErasureRequest {
            format_version: 1,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Spans) as i32,
            request_id: Uuid::from_u128(id_seed).to_string(),
            created_unix_ns: 0,
            predicate: vec![ErasurePredicateMatcher {
                key: key.to_string(),
                value: value.to_string(),
            }],
            window_start_ns: 0,
            window_end_ns: 0,
            reason: String::new(),
        }
    }

    /// Seed one L0 `.rspan` input (data object + commit record), matching
    /// the shape `rspan_codec.rs`'s own test module writes for a real span
    /// ingest shard.
    async fn seed_spans(store: &dyn ObjectStoreBackend, seq: u64, records: &[SpanRecord]) {
        seed_spans_with(store, seq, records, RspanConfig::default()).await;
    }

    /// [`seed_spans`] with the L0 writer's block target under test control, so a
    /// bounded-memory fixture can force an input to be blocked at a smaller size
    /// than the compactor's 8192-record output (the RSPAN analogue of the logs
    /// `seed_logs_with`).
    async fn seed_spans_with(
        store: &dyn ObjectStoreBackend,
        seq: u64,
        records: &[SpanRecord],
        cfg: RspanConfig,
    ) {
        let th = tenant_hash();
        let writer_id = Uuid::from_u128(u128::from(seq));
        let identity = SpanObjectIdentity {
            tenant_hash: th.0,
            shard: SHARD,
            writer_id: writer_id.into_bytes(),
            writer_epoch: EPOCH,
            writer_seq: seq,
        };
        let mut w = RspanWriter::new(cfg, identity);
        for r in records {
            w.push(r.clone());
        }
        let bytes = Bytes::from(w.finish().expect("finish L0"));
        let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();
        let data_key = keys::data_key(
            &th,
            Signal::Spans,
            SHARD,
            writer_id,
            EPOCH,
            seq,
            &content_hash,
        )
        .expect("data key");
        store
            .put(&data_key, bytes.clone(), PutOptions::default())
            .await
            .expect("put data object");

        let mut traces: HashSet<[u8; 16]> = HashSet::new();
        let mut min_start = i64::MAX;
        let mut max_end = i64::MIN;
        for r in records {
            traces.insert(r.trace_id);
            min_start = min_start.min(r.start_ts_ns);
            max_end = max_end.max(r.end_ts_ns);
        }
        let created = i64::from(HOUR) * NS_PER_HOUR + (seq as i64) * 1_000_000;
        let rec = record::build(NewCommitRecord {
            tenant_hash: th,
            signal: Signal::Spans,
            shard: SHARD,
            writer_id,
            writer_epoch: EPOCH,
            writer_seq: seq,
            object_size: bytes.len() as u64,
            content_hash,
            sample_count: records.len() as u64,
            series_count: traces.len() as u64,
            min_event_ts_ns: min_start,
            max_event_ts_ns: max_end,
            min_ingest_ts_ns: created,
            max_ingest_ts_ns: created,
            segment_format_version: OUTPUT_FORMAT_VERSION,
            created_unix_ns: created,
            ingest_hour_bucket: HOUR,
        })
        .expect("build commit record");
        let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
        store
            .put(&commit_key, record::encode(&rec), PutOptions::default())
            .await
            .expect("put commit record");
    }

    async fn decode_spans_part(
        store: &dyn ObjectStoreBackend,
        object_key: &str,
    ) -> Vec<SpanRecord> {
        let got = store
            .get(object_key, GetRange::Full)
            .await
            .expect("get part");
        let reader = RspanReader::new(got.data.as_ref(), &RspanConfig::default()).expect("open");
        let (records, _stats) = reader
            .scan(&SpanQuery::ts_range(i64::MIN, i64::MAX))
            .expect("scan");
        records
    }

    /// Drops exactly the span matched by the erasure predicate and leaves
    /// every other span in the bucket byte-for-byte (via `SpanRecord`'s own
    /// `PartialEq`) intact -- the SPANS sibling of the LOGS drop test
    /// above. Flip-line proof: `SpanErasureMatcher::matches_attrs`
    /// returning `false` unconditionally makes the matched span survive,
    /// failing the `assert_eq!(survivors, vec![kept])` below.
    #[tokio::test]
    async fn spans_rewrite_drops_matching_preserves_others_bit_identically() {
        let store = MemoryStore::new();
        let dropped = span_record(
            1,
            1,
            10,
            15,
            vec![("service".to_string(), "checkout".to_string())],
        );
        let kept = span_record(
            2,
            1,
            20,
            25,
            vec![("service".to_string(), "shipping".to_string())],
        );
        seed_spans(&store, 1, &[dropped.clone(), kept.clone()]).await;

        let request = spans_erasure_request(1, "service", "checkout");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &spans_bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite");

        let (parts, publish) = match outcome {
            ErasureRewriteOutcome::Rewritten { parts, publish, .. } => (parts, publish),
            other => panic!("expected Rewritten, got {other:?}"),
        };
        assert_eq!(parts, 1);
        assert_eq!(publish, PublishOutcome::Published);

        let record = read_rewrite_record_for(&store, &spans_bucket()).await;
        assert_eq!(record.drops.len(), 1);
        assert_eq!(
            record.drops[0].dropped_count, 1,
            "only the checkout span is dropped"
        );

        let part_key =
            keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("part key");
        let survivors = decode_spans_part(&store, &part_key).await;
        assert_eq!(
            survivors,
            vec![kept],
            "the shipping span must survive bit-identically and alone"
        );
    }

    /// A hand-built `RewriteBuild` for a SPANS bucket whose
    /// `output_sample_count + dropped_count` (1 + 1 = 2) does not equal
    /// `input_sample_count` (5) must abort before any write -- the SPANS
    /// sibling of the LOGS/metrics conservation-abort tests above,
    /// confirming the shared gate is not scoped to any one signal.
    /// Flip-line proof: `if reconstructed != build.input_sample_count` in
    /// `publish_rewrite_record` flipped to `==` (or deleted) lets this
    /// publish `Ok`, failing the `expect_err`.
    #[tokio::test]
    async fn spans_conservation_mismatch_aborts_rewrite_publish() {
        let store = MemoryStore::new();
        let clock = FixedClock::new(0);
        let config = CompactorConfig::default();
        let build = RewriteBuild {
            parts: Vec::new(),
            input_sample_count: 5,
            output_sample_count: 1,
            drops: vec![RewriteDrop {
                request_id: Uuid::from_u128(9).to_string(),
                dropped_count: 1,
            }],
            exemplars_kept: 0,
            exemplars_dropped: 0,
            count_index: None,
        };

        let err = publish_rewrite_record(
            &store,
            &config,
            &clock,
            &spans_bucket(),
            RewriteSupersession::RawL0(Vec::new()),
            build,
            0,
        )
        .await
        .expect_err("mismatched conservation must abort");

        assert!(
            matches!(err, MaintainError::ErasureConservationViolation { .. }),
            "expected ErasureConservationViolation, got {err:?}"
        );
        assert!(
            list_all(&store, "").await.expect("list").is_empty(),
            "an aborted rewrite must publish nothing, not even the record"
        );
    }

    /// A SPANS bucket under legal hold is skipped outright, same as the
    /// LOGS/metrics cases above. Flip-line proof: removing the `if
    /// bucket_is_held(&listing, lease) { return
    /// Ok(ErasureRewriteOutcome::Held); }` gate makes this proceed to
    /// `Rewritten`, failing `assert_eq!(outcome, ErasureRewriteOutcome::Held)`.
    #[tokio::test]
    async fn spans_legal_hold_skips_bucket_leaves_dreq_pending() {
        let store = MemoryStore::new();
        seed_spans(
            &store,
            1,
            &[span_record(
                1,
                1,
                10,
                15,
                vec![("service".to_string(), "checkout".to_string())],
            )],
        )
        .await;

        let request = spans_erasure_request(1, "service", "checkout");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let b = spans_bucket();
        let prefix =
            keys::commit_shard_hour_prefix(&b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket)
                .expect("prefix");
        let lease = HoldPrefix(prefix);

        let before = list_all(&store, "").await.expect("list before");

        let clock = FixedClock::new(sealed_now_ns());
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &CompactorConfig::default(),
            &lease,
            &b,
            &pending,
            &mut memo,
        )
        .await
        .expect("call succeeds even when held");
        assert_eq!(outcome, ErasureRewriteOutcome::Held);

        let after = list_all(&store, "").await.expect("list after");
        assert_eq!(
            before.len(),
            after.len(),
            "held bucket must be left untouched"
        );
    }

    /// A sealed SPANS bucket's live input set is normally >=2 L0 commits;
    /// `build_rewrite_spans` must merge every input's surviving spans into
    /// ONE output part, not one part per input -- the SPANS sibling of the
    /// LOGS merge test above. Flip-line proof: moving `RspanWriter::new(read_cfg,
    /// identity)` inside the `for object_key in object_keys` loop (instead
    /// of once before it) would finish and push a part per input, making
    /// `parts` come out `2` instead of `1`, failing `assert_eq!(parts, 1, ...)`.
    #[tokio::test]
    async fn spans_rewrite_merges_records_across_multiple_l0_inputs_into_one_part() {
        let store = MemoryStore::new();
        seed_spans(&store, 1, &[span_record(1, 1, 10, 15, vec![])]).await;
        seed_spans(&store, 2, &[span_record(2, 1, 20, 25, vec![])]).await;

        // Matches nothing: the merge bug reproduces even with zero drops.
        let request = spans_erasure_request(1, "service", "unrelated");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &spans_bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite must merge >=2 live L0 inputs into one part");

        let (parts, publish) = match outcome {
            ErasureRewriteOutcome::Rewritten { parts, publish, .. } => (parts, publish),
            other => panic!("expected Rewritten, got {other:?}"),
        };
        assert_eq!(
            parts, 1,
            "both L0 inputs must merge into a single output part"
        );
        assert_eq!(publish, PublishOutcome::Published);

        let record = read_rewrite_record_for(&store, &spans_bucket()).await;
        let part_key =
            keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("part key");
        let survivors = decode_spans_part(&store, &part_key).await;
        assert_eq!(
            survivors.len(),
            2,
            "spans from both inputs must survive in the one merged part"
        );
    }

    /// Running the same SPANS rewrite twice from the same pre-publish state
    /// converges on one `RewriteRecord`, never a double count of dropped
    /// spans -- the SPANS sibling of the LOGS/metrics idempotence tests
    /// above. Flip-line proof: in `publish_rewrite_record`, routing
    /// `Err(StoreError::AlreadyExists)` to a hard `Err` instead of
    /// `resolve_already_exists_rewrite` makes the second
    /// `publish_rewrite_record` call return `Err`, failing
    /// `.expect("publish 2")`.
    #[tokio::test]
    async fn spans_republishing_same_rewrite_converges_without_double_counting() {
        let store = MemoryStore::new();
        let dropped = span_record(
            1,
            1,
            10,
            15,
            vec![("service".to_string(), "checkout".to_string())],
        );
        let kept = span_record(
            2,
            1,
            20,
            25,
            vec![("service".to_string(), "shipping".to_string())],
        );
        seed_spans(&store, 1, &[dropped, kept]).await;

        let request = spans_erasure_request(2, "service", "checkout");
        let applicable = vec![ApplicableSpanRequest {
            request_id: request.request_id.clone(),
            matcher: SpanErasureMatcher::from_request(&request),
        }];

        let b = spans_bucket();
        let config = CompactorConfig::default();
        let listing = crate::read::list_bucket(&store, &b)
            .await
            .expect("list bucket");
        let live = resolve_live_inputs(&store, &b, &listing, 1)
            .await
            .expect("resolve live inputs");
        let (object_keys, supersession) =
            live_input_object_keys_and_target(live).expect("object keys");

        let mut ids: Vec<String> = applicable.iter().map(|r| r.request_id.clone()).collect();
        ids.sort();
        let input_set_hash = match &supersession {
            RewriteSupersession::RawL0(idents) => {
                erasure::compute_rewrite_input_set_hash(idents, None, &ids)
            }
            RewriteSupersession::Existing(key) => {
                erasure::compute_rewrite_input_set_hash(&[], Some(key.as_str()), &ids)
            }
        };

        let clock = FixedClock::new(0);

        let build1 = build_rewrite_spans(
            &store,
            &b,
            &config,
            &object_keys,
            &applicable,
            &input_set_hash,
        )
        .await
        .expect("build 1");
        let outcome1 =
            publish_rewrite_record(&store, &config, &clock, &b, supersession.clone(), build1, 0)
                .await
                .expect("publish 1");
        assert_eq!(outcome1, PublishOutcome::Published);

        let build2 = build_rewrite_spans(
            &store,
            &b,
            &config,
            &object_keys,
            &applicable,
            &input_set_hash,
        )
        .await
        .expect("build 2");
        let outcome2 = publish_rewrite_record(&store, &config, &clock, &b, supersession, build2, 0)
            .await
            .expect("publish 2");
        assert_eq!(
            outcome2,
            PublishOutcome::Converged { parts_repaired: 0 },
            "second identical rewrite converges, does not republish"
        );

        let record = read_rewrite_record_for(&store, &b).await;
        assert_eq!(record.drops.len(), 1);
        assert_eq!(
            record.drops[0].dropped_count, 1,
            "dropped_count must not double-count across the two runs"
        );
    }

    /// Span links/events have no dedicated columns in this format (per
    /// `SpanRecord`'s own doc comment, they live only as an opaque blob
    /// entry inside `attrs`, never as separate fields), so
    /// `build_rewrite_spans` cannot partially strip a span: it decodes,
    /// tests, and either pushes the WHOLE record or drops the WHOLE
    /// record, never a record with some attrs removed. This seeds a
    /// surviving span whose `attrs` carries such a blob entry, and asserts
    /// it comes through byte-for-byte alongside the rest of the record.
    /// Flip-line proof: `build_rewrite_spans`'s survivor arm (`None =>
    /// {...; writer.push(record)}`) pushing anything other than the
    /// original, unmodified `record` -- e.g. a copy with `attrs` filtered
    /// down to just the matched key -- would still satisfy every other
    /// assertion here but drop the blob entry, failing the
    /// `assert_eq!(survivors, vec![kept])` below.
    #[tokio::test]
    async fn spans_links_events_survive_or_drop_atomically_with_whole_record() {
        let store = MemoryStore::new();
        let dropped = span_record(
            1,
            1,
            10,
            15,
            vec![
                ("service".to_string(), "checkout".to_string()),
                ("otel.span.links.blob".to_string(), "linkblobA".to_string()),
            ],
        );
        let kept = span_record(
            2,
            1,
            20,
            25,
            vec![
                ("service".to_string(), "shipping".to_string()),
                (
                    "otel.span.events.blob".to_string(),
                    "eventblobB".to_string(),
                ),
            ],
        );
        seed_spans(&store, 1, &[dropped.clone(), kept.clone()]).await;

        let request = spans_erasure_request(1, "service", "checkout");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &spans_bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite");

        let (parts, publish) = match outcome {
            ErasureRewriteOutcome::Rewritten { parts, publish, .. } => (parts, publish),
            other => panic!("expected Rewritten, got {other:?}"),
        };
        assert_eq!(parts, 1);
        assert_eq!(publish, PublishOutcome::Published);

        let record = read_rewrite_record_for(&store, &spans_bucket()).await;
        let part_key =
            keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("part key");
        let mut survivors = decode_spans_part(&store, &part_key).await;
        // The codec canonicalizes attr order on encode (a column-oriented
        // detail orthogonal to what this test proves), so compare with attrs
        // sorted on both sides rather than requiring the original push order.
        for s in &mut survivors {
            s.attrs.sort();
        }
        let mut expected = kept;
        expected.attrs.sort();
        assert_eq!(
            survivors,
            vec![expected],
            "the surviving span's events/links blob attr must come through whole, unstripped"
        );

        let leaked_links = survivors
            .iter()
            .any(|s| s.attrs.iter().any(|(k, _)| k == "otel.span.links.blob"));
        assert!(
            !leaked_links,
            "the dropped span's links blob must not survive in any partial form"
        );
    }

    // --- bounded-memory spans erasure rewrite (issue #742) -------------------

    /// The erased and kept `svc` values, deliberately the same length so every
    /// surviving span has the same [`rspan_codec::estimate_record`] value and
    /// [`expected_part_count`] is arithmetic, not an observation.
    const SPAN_ERASED: &str = "erased-0";
    const SPAN_KEPT: &str = "kept-000";
    /// A fixed-width padding value that dominates a span's estimate, so a
    /// modest corpus exceeds the part cap several times over.
    const SPAN_PAD_LEN: usize = 4000;
    /// Every fourth span belongs to the erased subject.
    const SPAN_ERASE_EVERY: i64 = 4;

    fn span_split_subject_of(i: i64) -> &'static str {
        if i % SPAN_ERASE_EVERY == 0 {
            SPAN_ERASED
        } else {
            SPAN_KEPT
        }
    }

    /// One span at ordinal `i`, in its own distinct trace (so a trace boundary,
    /// the only place an RSPAN part may split, falls between every span), with
    /// fixed name and pad widths so every span's estimate is identical, plus
    /// the `svc` attr the erasure predicate matches. `trace_id` is the ordinal
    /// big-endian, so the merged `(trace_id, start_ts)` order is ordinal order.
    fn split_span(i: i64) -> SpanRecord {
        SpanRecord {
            trace_id: (i as u128).to_be_bytes(),
            span_id: [0u8; 8],
            parent_span_id: None,
            name: "op".to_string(),
            start_ts_ns: SPLIT_BASE_NS + i,
            end_ts_ns: SPLIT_BASE_NS + i + 1,
            status_code: StatusCode::Ok,
            status_message: None,
            attrs: vec![
                ("svc".to_string(), span_split_subject_of(i).to_string()),
                ("pad".to_string(), "p".repeat(SPAN_PAD_LEN)),
            ],
        }
    }

    /// Seed `inputs` L0 `.rspan` objects covering ordinals `0..total` of
    /// [`split_span`], round-robin, so the k-way merge interleaves the inputs
    /// (input `j` holds traces `j, j+inputs, ...`, and the merge reassembles the
    /// global ascending order). The SPANS analogue of the logs `seed_split_inputs`.
    async fn seed_split_spans(
        store: &dyn ObjectStoreBackend,
        total: i64,
        inputs: i64,
        cfg: RspanConfig,
    ) {
        for j in 0..inputs {
            let recs: Vec<SpanRecord> = (0..total / inputs)
                .map(|i| split_span(i * inputs + j))
                .collect();
            seed_spans_with(store, j as u64 + 1, &recs, cfg).await;
        }
    }

    /// The one pending request the spans split fixtures erase by.
    fn split_pending_spans() -> Vec<PendingErasureRequest> {
        vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request: spans_erasure_request(742, "svc", SPAN_ERASED),
        }]
    }

    /// Sort each record's attrs in place, so a canonical-attr-order comparison
    /// is orthogonal to the column-oriented order the codec canonicalizes on
    /// encode (the same accommodation
    /// `spans_links_events_survive_or_drop_atomically_with_whole_record` makes).
    fn sort_span_attrs(records: &mut [SpanRecord]) {
        for r in records.iter_mut() {
            r.attrs.sort();
        }
    }

    /// Issue #742: an erasure over a SPANS bucket whose SURVIVORS exceed
    /// `l1_part_memory_target_bytes` several times over emits exactly the number of
    /// parts the cap implies, not one part sized by the bucket. Every erased span is
    /// absent, every other span is present exactly once and in canonical
    /// `(trace_id, start_ts)` order across the part sequence, and the count
    /// conserves the ADR-0064 way: `sum(part.sample_count) + dropped == input`.
    ///
    /// Every span is its own trace, so a split point exists between every span
    /// and the part count is the same arithmetic the logs split test pins.
    ///
    /// Demonstrated red by restoring the single unbounded writer: in
    /// `rspan_codec::merge`, replace the trace-boundary flush trigger
    /// `let over_cap = part.estimate >= config.l1_part_memory_target_bytes && !part.is_empty();`
    /// with `let over_cap = false;`. Every survivor then lands in one part and
    /// this fails at the part-count assertion with `1 != <expected_parts>`.
    #[tokio::test]
    async fn spans_erasure_splits_survivors_into_bounded_parts() {
        const TOTAL: i64 = 100;
        const INPUTS: i64 = 2;
        const CAP: u64 = 64 * 1024;

        let store = MemoryStore::new();
        seed_split_spans(&store, TOTAL, INPUTS, RspanConfig::default()).await;

        let expected: Vec<SpanRecord> = (0..TOTAL)
            .filter(|i| span_split_subject_of(*i) == SPAN_KEPT)
            .map(split_span)
            .collect();
        let survivors_expected = expected.len() as u64;
        let dropped_expected = TOTAL as u64 - survivors_expected;
        assert!(dropped_expected > 0, "the fixture must erase something");

        // Every survivor has the same estimate, so the part count is
        // arithmetic. Taken from ordinal 1, a kept span.
        let record_estimate = rspan_codec::estimate_record(&split_span(1));
        let expected_parts = expected_part_count(record_estimate, CAP, survivors_expected);
        assert!(
            expected_parts >= 4,
            "fixture must exceed the cap several times over, got {expected_parts} parts"
        );

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig {
            l1_part_memory_target_bytes: CAP,
            ..CompactorConfig::default()
        };
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &spans_bucket(),
            &split_pending_spans(),
            &mut memo,
        )
        .await
        .expect("erasure rewrite");
        let (parts, publish) = match outcome {
            ErasureRewriteOutcome::Rewritten { parts, publish, .. } => (parts, publish),
            other => panic!("expected Rewritten, got {other:?}"),
        };
        assert_eq!(publish, PublishOutcome::Published);
        assert_eq!(
            parts as u64, expected_parts,
            "cap {CAP} over {survivors_expected} survivors estimated at {record_estimate} bytes \
             each"
        );

        let record = read_rewrite_record_for(&store, &spans_bucket()).await;
        assert_eq!(record.parts.len() as u64, expected_parts);

        // ADR-0064 accounting through N parts.
        assert_eq!(record.drops.len(), 1);
        assert_eq!(record.drops[0].dropped_count, dropped_expected);
        let output_total: u64 = record.parts.iter().map(|p| p.sample_count).sum();
        assert_eq!(
            output_total + record.drops[0].dropped_count,
            TOTAL as u64,
            "sum(part.sample_count) + dropped must equal the whole input record set"
        );

        // Every erased span absent, every other present exactly once, in
        // canonical order across the part sequence.
        let mut survivors = Vec::new();
        for part in &record.parts {
            let key = keys::reconstruct_rewrite_part_key(&record, part).expect("part key");
            survivors.extend(decode_spans_part(&store, &key).await);
        }
        assert!(
            !survivors
                .iter()
                .any(|r| r.attrs.iter().any(|(k, v)| k == "svc" && v == SPAN_ERASED)),
            "no erased span may survive in any part"
        );
        let mut survivors_sorted = survivors.clone();
        let mut expected_sorted = expected.clone();
        sort_span_attrs(&mut survivors_sorted);
        sort_span_attrs(&mut expected_sorted);
        assert_eq!(
            survivors_sorted, expected_sorted,
            "concatenating the parts in part order must reproduce exactly the kept spans, once \
             each, in canonical (trace_id, start_ts) order"
        );

        // The parts really are a split of one ascending trace sequence: each
        // part's trace-id range is disjoint from and above the previous part's.
        let mut prev_last: Option<[u8; 16]> = None;
        for p in &record.parts {
            let first: [u8; 16] = p.first_series_id.as_slice().try_into().unwrap();
            let last: [u8; 16] = p.last_series_id.as_slice().try_into().unwrap();
            assert!(first <= last);
            if let Some(pl) = prev_last {
                assert!(pl < first, "part trace ranges must be disjoint and ordered");
            }
            prev_last = Some(last);
        }
    }

    /// Issue #742: the spans erasure rewrite's peak resident memory tracks the
    /// part cap, not how many spans it read or kept. The same distinct-trace
    /// shape is erased at 2x and 8x the records; the tracker's total high-water
    /// must barely move.
    ///
    /// Demonstrated red by the same flip as
    /// [`spans_erasure_splits_survivors_into_bounded_parts`] (`over_cap = false`
    /// in `rspan_codec::merge`, restoring the single unbounded writer): the
    /// writer term then holds every survivor, so the peak follows the record
    /// count and the ratio goes to about 4, failing `ratio < 1.3` while
    /// `parts > 1` fails too. Restoring the pre-#742 whole-object-GET-and-scan
    /// body of `build_rewrite_spans` instead makes the tracker record nothing
    /// (that path has no cursor to account), failing `peak > 0`.
    #[tokio::test]
    async fn spans_erasure_peak_scales_with_the_cap_not_the_survivor_count() {
        const BASE: i64 = 40;
        const INPUTS: i64 = 2;
        const CAP: u64 = 64 * 1024;
        // The inputs are re-blocked small so the decode-side term is the same at
        // both scales (every input carries far more than one block); at the
        // 8192-record default an input's whole stream would be one block and the
        // transient term would scale with the corpus, which is not the claim.
        const L0_BLOCK: usize = 16;
        // Loose on purpose: the claim under test is the ratio, not this bound.
        const TRANSIENT_ALLOWANCE: u64 = 8 * 1024 * 1024;

        let mut peaks = Vec::new();
        for scale in [2i64, 8i64] {
            let store = MemoryStore::new();
            let total = BASE * scale;
            seed_split_spans(
                &store,
                total,
                INPUTS,
                RspanConfig {
                    block_target_records: L0_BLOCK,
                    ..RspanConfig::default()
                },
            )
            .await;

            let tracker = MergeMemoryTracker::new();
            let config = CompactorConfig {
                l1_part_memory_target_bytes: CAP,
                merge_memory_tracker: Some(tracker.clone()),
                ..CompactorConfig::default()
            };
            let clock = FixedClock::new(sealed_now_ns());
            let mut memo = MaintainMemo::with_default_interval();
            let outcome = erasure_rewrite_bucket(
                &store,
                &clock,
                &config,
                &NoLeases,
                &spans_bucket(),
                &split_pending_spans(),
                &mut memo,
            )
            .await
            .expect("erasure rewrite");
            let parts = match outcome {
                ErasureRewriteOutcome::Rewritten { parts, .. } => parts,
                other => panic!("expected Rewritten, got {other:?}"),
            };

            let peak = tracker.peak_total_bytes();
            println!(
                "[mem:erasure #742] scale={scale} records={total} parts={parts} \
                 peak_total={peak}B cap={CAP}B"
            );
            assert!(peak > 0, "the tracker must record real residency");
            peaks.push((peak, parts));
        }

        // 4x the records, and the peak must not follow. Asserted before the
        // shape checks so the failure a regression produces is the ratio itself,
        // with both numbers in the message.
        let (two_x, eight_x) = (peaks[0].0 as f64, peaks[1].0 as f64);
        let ratio = eight_x / two_x;
        assert!(
            ratio < 1.3,
            "peak scaled with the survivor count: 2x={two_x} 8x={eight_x} ratio={ratio}"
        );
        for (scale, (peak, parts)) in [2, 8].into_iter().zip(peaks) {
            assert!(
                peak < 2 * CAP + TRANSIENT_ALLOWANCE,
                "scale {scale}: peak {peak} exceeded 2x the cap plus the per-input transient"
            );
            assert!(parts > 1, "scale {scale}: the fixture must actually split");
        }
    }

    /// Issue #742: `input_read_concurrency` changes only how many of the spans
    /// rewrite's input reads are in flight, never a byte of its output. The same
    /// bucket is erased at concurrency 1 and 8 and every part must be
    /// byte-identical (BLAKE3 over the part objects themselves).
    ///
    /// The concurrency is proved real, not nominal: a FaultStore gate holds
    /// every L0 data-object GET (`/l0/` names L0 data objects and nothing else
    /// here), and at concurrency 8 exactly 8 are held simultaneously (the
    /// catalog loads that `load_catalogs_by_key` fans out) while at concurrency
    /// 1 only ever 1 is.
    ///
    /// Demonstrated red by restoring the pre-#742 body of `build_rewrite_spans`,
    /// whose `for object_key in object_keys { store.get(object_key,
    /// GetRange::Full) }` loop reads one input at a time: the
    /// `wait_until_held(8)` below then never reaches 8, and the
    /// `expect("input reads must reach the configured concurrency in flight")`
    /// on its timeout fires.
    #[tokio::test]
    async fn spans_erasure_input_read_concurrency_changes_timing_not_bytes() {
        const INPUTS: i64 = 16;
        const TOTAL: i64 = 160;

        async fn erase_at(concurrency: usize) -> (Vec<[u8; 32]>, usize) {
            let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
            seed_split_spans(store.as_ref(), TOTAL, INPUTS, RspanConfig::default()).await;

            // Hold every L0 data-object GET so the in-flight count is
            // observable. Commit records live under `/c/` and rewrite parts
            // under `/l1/`, so neither is caught here.
            let gate = store.hold(Op::Get, Some("/l0/".to_string()), Occurrence::Always);
            let config = CompactorConfig {
                l1_part_memory_target_bytes: 64 * 1024,
                input_read_concurrency: concurrency,
                ..CompactorConfig::default()
            };
            let task = tokio::spawn({
                let store = Arc::clone(&store);
                async move {
                    let clock = FixedClock::new(sealed_now_ns());
                    let mut memo = MaintainMemo::with_default_interval();
                    erasure_rewrite_bucket(
                        store.as_ref(),
                        &clock,
                        &config,
                        &NoLeases,
                        &spans_bucket(),
                        &split_pending_spans(),
                        &mut memo,
                    )
                    .await
                    .expect("erasure rewrite");
                }
            });

            // The first window fills to exactly `concurrency` and no further:
            // `buffered` polls no more than that many futures at once. Bounded
            // so a serialized read path fails here instead of hanging.
            tokio::time::timeout(
                std::time::Duration::from_secs(30),
                gate.wait_until_held(concurrency),
            )
            .await
            .expect("input reads must reach the configured concurrency in flight");
            for _ in 0..64 {
                tokio::task::yield_now().await;
            }
            let peak_in_flight = gate.held_count();

            // Release everything the gate catches from here on, so the rest of
            // the run is never blocked. Parks on the gate's `Notify`.
            let releaser = tokio::spawn({
                let gate = gate.clone();
                async move {
                    loop {
                        gate.wait_until_held(1).await;
                        for id in gate.held() {
                            gate.release(id);
                        }
                    }
                }
            });
            task.await.expect("erasure task");

            let record = read_rewrite_record_for(store.as_ref(), &spans_bucket()).await;
            let mut hashes = Vec::with_capacity(record.parts.len());
            for part in &record.parts {
                let key = keys::reconstruct_rewrite_part_key(&record, part).expect("part key");
                let got = store.get(&key, GetRange::Full).await.expect("get part");
                hashes.push(*blake3::hash(got.data.as_ref()).as_bytes());
            }
            releaser.abort();
            (hashes, peak_in_flight)
        }

        let (serial_hashes, serial_in_flight) = erase_at(1).await;
        let (concurrent_hashes, concurrent_in_flight) = erase_at(8).await;

        assert_eq!(
            serial_in_flight, 1,
            "concurrency 1 must never have two input GETs in flight"
        );
        assert_eq!(
            concurrent_in_flight, 8,
            "concurrency 8 must have exactly 8 input GETs in flight"
        );
        assert!(
            serial_hashes.len() > 1,
            "the fixture must split into several parts, got {}",
            serial_hashes.len()
        );
        assert_eq!(
            serial_hashes, concurrent_hashes,
            "input_read_concurrency changed the rewritten parts' bytes"
        );
    }

    // -----------------------------------------------------------------
    // Input-side record-count cross-check
    // -----------------------------------------------------------------

    /// Re-encode an RLOG object's footer with `record_count` bumped by
    /// `delta`, recomputing the trailer crc so the object still opens cleanly.
    /// This stands in for a decode that silently loses `delta` input records:
    /// the footer (the honest authority, written at flush time) over-declares
    /// relative to what a scan can decode. Body bytes before the footer are
    /// left untouched, so the block data a scan reads is unchanged.
    fn bump_rlog_footer_record_count(bytes: &[u8], delta: u64) -> Bytes {
        use ravel_logseg::footer::{TRAILER_LEN, open, write_footer_and_trailer};
        let total = bytes.len();
        let footer_len = u32::from_le_bytes(
            bytes[total - TRAILER_LEN..total - TRAILER_LEN + 4]
                .try_into()
                .expect("footer_len bytes"),
        ) as usize;
        let footer_start = total - TRAILER_LEN - footer_len;
        let mut footer = open(bytes).expect("open rlog footer");
        footer.record_count += delta;
        let mut out = bytes[..footer_start].to_vec();
        write_footer_and_trailer(&mut out, &footer);
        Bytes::from(out)
    }

    /// The RSPAN sibling of [`bump_rlog_footer_record_count`].
    fn bump_rspan_footer_record_count(bytes: &[u8], delta: u64) -> Bytes {
        use ravel_rspan::footer::{TRAILER_LEN, open, write_footer_and_trailer};
        let total = bytes.len();
        let footer_len = u32::from_le_bytes(
            bytes[total - TRAILER_LEN..total - TRAILER_LEN + 4]
                .try_into()
                .expect("footer_len bytes"),
        ) as usize;
        let footer_start = total - TRAILER_LEN - footer_len;
        let mut footer = open(bytes).expect("open rspan footer");
        footer.record_count += delta;
        let mut out = bytes[..footer_start].to_vec();
        write_footer_and_trailer(&mut out, &footer);
        Bytes::from(out)
    }

    /// Seed one L0 `.rlog` input exactly like [`seed_logs`], except the stored
    /// data object's footer over-declares its `record_count` by one. The
    /// commit record and the data key still describe the honest object (same
    /// content hash, honest `sample_count`), so the bucket resolves and scans
    /// normally; only [`build_rewrite_logs`]'s footer-vs-scan cross-check sees
    /// the discrepancy.
    async fn seed_logs_footer_overcount(
        store: &dyn ObjectStoreBackend,
        seq: u64,
        records: &[LogRecord],
    ) {
        let th = tenant_hash();
        let writer_id = Uuid::from_u128(u128::from(seq));
        let identity = LogObjectIdentity {
            tenant_hash: th.0,
            shard: SHARD,
            writer_id: writer_id.into_bytes(),
            writer_epoch: EPOCH,
            writer_seq: seq,
        };
        let mut w = RlogWriter::new(RlogConfig::default(), identity);
        for r in records {
            w.push(r.clone()).expect("push log record");
        }
        let bytes = Bytes::from(w.finish().expect("finish L0"));
        let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();
        let data_key = keys::data_key(
            &th,
            Signal::Logs,
            SHARD,
            writer_id,
            EPOCH,
            seq,
            &content_hash,
        )
        .expect("data key");
        let bumped = bump_rlog_footer_record_count(&bytes, 1);
        store
            .put(&data_key, bumped, PutOptions::default())
            .await
            .expect("put data object");

        let mut ids: HashSet<LogStreamId> = HashSet::new();
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        for r in records {
            ids.insert(r.stream_id);
            min_ts = min_ts.min(r.ts_ns);
            max_ts = max_ts.max(r.ts_ns);
        }
        let created = i64::from(HOUR) * NS_PER_HOUR + (seq as i64) * 1_000_000;
        let rec = record::build(NewCommitRecord {
            tenant_hash: th,
            signal: Signal::Logs,
            shard: SHARD,
            writer_id,
            writer_epoch: EPOCH,
            writer_seq: seq,
            object_size: bytes.len() as u64,
            content_hash,
            sample_count: records.len() as u64,
            series_count: ids.len() as u64,
            min_event_ts_ns: min_ts,
            max_event_ts_ns: max_ts,
            min_ingest_ts_ns: created,
            max_ingest_ts_ns: created,
            segment_format_version: OUTPUT_FORMAT_VERSION,
            created_unix_ns: created,
            ingest_hour_bucket: HOUR,
        })
        .expect("build commit record");
        let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
        store
            .put(&commit_key, record::encode(&rec), PutOptions::default())
            .await
            .expect("put commit record");
    }

    /// The RSPAN sibling of [`seed_logs_footer_overcount`].
    async fn seed_spans_footer_overcount(
        store: &dyn ObjectStoreBackend,
        seq: u64,
        records: &[SpanRecord],
    ) {
        let th = tenant_hash();
        let writer_id = Uuid::from_u128(u128::from(seq));
        let identity = SpanObjectIdentity {
            tenant_hash: th.0,
            shard: SHARD,
            writer_id: writer_id.into_bytes(),
            writer_epoch: EPOCH,
            writer_seq: seq,
        };
        let mut w = RspanWriter::new(RspanConfig::default(), identity);
        for r in records {
            w.push(r.clone());
        }
        let bytes = Bytes::from(w.finish().expect("finish L0"));
        let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();
        let data_key = keys::data_key(
            &th,
            Signal::Spans,
            SHARD,
            writer_id,
            EPOCH,
            seq,
            &content_hash,
        )
        .expect("data key");
        let bumped = bump_rspan_footer_record_count(&bytes, 1);
        store
            .put(&data_key, bumped, PutOptions::default())
            .await
            .expect("put data object");

        let mut traces: HashSet<[u8; 16]> = HashSet::new();
        let mut min_start = i64::MAX;
        let mut max_end = i64::MIN;
        for r in records {
            traces.insert(r.trace_id);
            min_start = min_start.min(r.start_ts_ns);
            max_end = max_end.max(r.end_ts_ns);
        }
        let created = i64::from(HOUR) * NS_PER_HOUR + (seq as i64) * 1_000_000;
        let rec = record::build(NewCommitRecord {
            tenant_hash: th,
            signal: Signal::Spans,
            shard: SHARD,
            writer_id,
            writer_epoch: EPOCH,
            writer_seq: seq,
            object_size: bytes.len() as u64,
            content_hash,
            sample_count: records.len() as u64,
            series_count: traces.len() as u64,
            min_event_ts_ns: min_start,
            max_event_ts_ns: max_end,
            min_ingest_ts_ns: created,
            max_ingest_ts_ns: created,
            segment_format_version: OUTPUT_FORMAT_VERSION,
            created_unix_ns: created,
            ingest_hour_bucket: HOUR,
        })
        .expect("build commit record");
        let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
        store
            .put(&commit_key, record::encode(&rec), PutOptions::default())
            .await
            .expect("put commit record");
    }

    /// #981: a LOGS input whose footer over-declares its `record_count` (a
    /// stand-in for a decode that silently loses an input record) must abort
    /// the rewrite before any publish. The output-side conservation gate
    /// cannot catch this: it checks survivors + drops against the same
    /// deflated scan tally, so a lossy decode balances against itself. Because
    /// the rewrite supersedes the originals, an unguarded loss would be
    /// permanent and invisible.
    ///
    /// Flip-line proof: deleting the `input_footer_cross_check(bucket,
    /// input_sample_count, footer_record_count)?` call in `build_rewrite_logs`
    /// (or flipping `scanned_record_count != footer_record_count` to `==` in
    /// `input_footer_cross_check`) lets this reach `Ok(Rewritten { .. })`,
    /// failing the `expect_err`.
    #[tokio::test]
    async fn logs_input_footer_overcount_aborts_rewrite_publish() {
        let store = MemoryStore::new();
        seed_logs_footer_overcount(
            &store,
            1,
            &[
                log_record(
                    1,
                    10,
                    "checkout failed",
                    vec![(
                        "service".to_string(),
                        LogAttrValue::Str("checkout".to_string()),
                    )],
                ),
                log_record(
                    2,
                    20,
                    "shipping ok",
                    vec![(
                        "service".to_string(),
                        LogAttrValue::Str("shipping".to_string()),
                    )],
                ),
            ],
        )
        .await;

        let request = logs_erasure_request(1, "service", "checkout");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let before = list_all(&store, "").await.expect("list before");

        let clock = FixedClock::new(sealed_now_ns());
        let mut memo = MaintainMemo::with_default_interval();
        let err = erasure_rewrite_bucket(
            &store,
            &clock,
            &CompactorConfig::default(),
            &NoLeases,
            &logs_bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect_err("footer/scan record-count mismatch must abort the rewrite");

        assert!(
            matches!(err, MaintainError::ErasureInputConservationViolation { .. }),
            "expected ErasureInputConservationViolation, got {err:?}"
        );

        let after = list_all(&store, "").await.expect("list after");
        assert_eq!(
            before.len(),
            after.len(),
            "an aborted rewrite must write nothing new: originals stay, no part, no record"
        );
        let listing = crate::read::list_bucket(&store, &logs_bucket())
            .await
            .expect("list bucket");
        assert!(
            listing.rewrite_record_keys.is_empty(),
            "no rewrite record may be published on an input-side conservation abort"
        );
        assert_eq!(
            listing.commit_keys.len(),
            1,
            "the original L0 commit (and its data object) must be preserved"
        );
    }

    /// The SPANS sibling of [`logs_input_footer_overcount_aborts_rewrite_publish`],
    /// with one difference the shared merge introduced (issue #742): the RSPAN
    /// merge's own per-input `BlockCursor` cross-check
    /// (`rspan_codec::BlockCursor::refill`) compares each cursor's decoded count
    /// to that input's declared footer `record_count` as it drains, so an
    /// over-declared footer aborts loud with
    /// [`MaintainError::SpanInputRecordCountMismatch`] before
    /// `build_rewrite_spans`'s aggregate `input_footer_cross_check` (kept, but a
    /// weaker sum-vs-sum gate) is ever reached. This is strictly stronger than
    /// the logs path, which has no per-input cursor check and so aborts with the
    /// aggregate `ErasureInputConservationViolation`. Either way no byte is
    /// written and the originals stay live.
    ///
    /// Flip-line proof: deleting the `decoded_count != declared_record_count`
    /// check in `rspan_codec::BlockCursor::refill` lets the over-declared footer
    /// through the merge; the aggregate `input_footer_cross_check(...)?` in
    /// `build_rewrite_spans` then still aborts, but as
    /// `ErasureInputConservationViolation`, so the `matches!(err,
    /// SpanInputRecordCountMismatch { .. })` below fails.
    #[tokio::test]
    async fn spans_input_footer_overcount_aborts_rewrite_publish() {
        let store = MemoryStore::new();
        seed_spans_footer_overcount(
            &store,
            1,
            &[
                span_record(
                    1,
                    1,
                    10,
                    15,
                    vec![("service".to_string(), "checkout".to_string())],
                ),
                span_record(
                    2,
                    2,
                    20,
                    25,
                    vec![("service".to_string(), "shipping".to_string())],
                ),
            ],
        )
        .await;

        let request = spans_erasure_request(1, "service", "checkout");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let before = list_all(&store, "").await.expect("list before");

        let clock = FixedClock::new(sealed_now_ns());
        let mut memo = MaintainMemo::with_default_interval();
        let err = erasure_rewrite_bucket(
            &store,
            &clock,
            &CompactorConfig::default(),
            &NoLeases,
            &spans_bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect_err("footer/scan record-count mismatch must abort the rewrite");

        assert!(
            matches!(
                err,
                MaintainError::SpanInputRecordCountMismatch {
                    decoded_record_count: 2,
                    footer_record_count: 3,
                    ..
                }
            ),
            "expected SpanInputRecordCountMismatch (decoded 2, footer 3), got {err:?}"
        );

        let after = list_all(&store, "").await.expect("list after");
        assert_eq!(
            before.len(),
            after.len(),
            "an aborted rewrite must write nothing new: originals stay, no part, no record"
        );
        let listing = crate::read::list_bucket(&store, &spans_bucket())
            .await
            .expect("list bucket");
        assert!(
            listing.rewrite_record_keys.is_empty(),
            "no rewrite record may be published on an input-side conservation abort"
        );
        assert_eq!(
            listing.commit_keys.len(),
            1,
            "the original L0 commit (and its data object) must be preserved"
        );
    }

    // -----------------------------------------------------------------
    // `.done` completion soundness regressions
    // -----------------------------------------------------------------

    /// Event-time base for the fidelity fixture below: the start of the
    /// fixture bucket's own ingest hour, so every seeded sample's event time
    /// sits inside the hour its bucket is keyed by (the ordinary,
    /// non-backfilled shape) and the catalog's listing window covers it.
    const FIDELITY_BASE_NS: i64 = HOUR as i64 * NS_PER_HOUR;
    /// Width of one fidelity probe slot. Every object in the fixture carries
    /// its samples inside exactly one slot, and no two live objects share a
    /// slot, so "does this bucket serve anything in slot k" identifies one
    /// object rather than a set.
    const FIDELITY_SLOT_NS: i64 = 1_000_000_000;

    /// The half-open event-time window of probe slot `k`.
    fn fidelity_slot(k: i64) -> (i64, i64) {
        let start = FIDELITY_BASE_NS + k * FIDELITY_SLOT_NS;
        (start, start + FIDELITY_SLOT_NS)
    }

    /// A sample timestamp in the middle of slot `k` -- never on a boundary, so
    /// the catalog's inclusive-end [`TimeRange::overlaps`] and the erasure
    /// window's half-open [`bucket_may_overlap`] select the same objects.
    fn fidelity_slot_mid(k: i64) -> i64 {
        let (start, _) = fidelity_slot(k);
        start + FIDELITY_SLOT_NS / 2
    }

    /// A windowed erasure request used purely as a probe: its window is one
    /// fidelity slot, and its `request_id` is deliberately one no rewrite
    /// record in the fixture names in its `drops`. That second property is
    /// what makes [`bucket_erasure_completion`]'s answer a pure "does the
    /// catalog-resolved live view still serve an object overlapping this
    /// window" question -- the sibling-rewrite exemption
    /// (`!names_request && ...`) can never fire for an unknown request id.
    fn fidelity_probe_request(id_seed: u128, window: (i64, i64)) -> ErasureRequest {
        ErasureRequest {
            format_version: 1,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
            request_id: Uuid::from_u128(id_seed).to_string(),
            created_unix_ns: 0,
            predicate: vec![ErasurePredicateMatcher {
                key: METRIC_NAME_LABEL.to_string(),
                value: "no-such-metric".to_string(),
            }],
            window_start_ns: window.0,
            window_end_ns: window.1,
            reason: String::new(),
        }
    }

    /// The data object keys the QUERY path serves for `range`, resolved through
    /// the real [`ravel_catalog::Catalog`] -- `Catalog::resolve` funnels every
    /// bucket through `Catalog::process_bucket`, the served-set logic
    /// [`bucket_erasure_completion`] reconstructs.
    async fn query_served_keys(
        store: &Arc<MemoryStore>,
        range: TimeRange,
    ) -> std::collections::BTreeSet<String> {
        let catalog = Catalog::new(
            Arc::clone(store) as Arc<dyn ObjectStoreBackend>,
            CatalogConfig {
                // The fixture bucket lives on shard SHARD; the resolve must
                // list at least that many shards to see it at all.
                shard_count: SHARD + 1,
                ..CatalogConfig::default()
            },
        )
        .expect("catalog");
        catalog
            .resolve(&tenant_hash(), Signal::Metrics, range, &[], sealed_now_ns())
            .await
            .expect("resolve")
            .segments
            .into_iter()
            .map(|s| s.data_object_key)
            .collect()
    }

    /// Build the shared fidelity fixture in one bucket, through the real
    /// production passes only:
    ///
    /// - four L0 inputs, each carrying one series in its own event-time slot;
    /// - a real [`crate::compact::compact_bucket`] over the first two, so the
    ///   bucket holds a genuine `CompactionRecord` naming them as inputs;
    /// - two more L0 inputs seeded AFTER that compaction (the interlock shape
    ///   the catalog resolves by including them: they are named by no record's
    ///   input list, so a snapshot still serves them);
    /// - a real [`erasure_rewrite_bucket`] pass, which resolves its own inputs
    ///   ONE-HOP, sees only the compaction record, and publishes a
    ///   `RewriteRecord` superseding it -- blind to the two later L0s.
    ///
    /// The result exercises all three exclusion mechanisms at once:
    /// compaction-input exclusion, whole-record supersession through
    /// `resolve_rewrite_supersession`, and live raw-L0 inclusion.
    ///
    /// Returns the erased request's id and the rewrite record's part key.
    async fn build_fidelity_fixture(store: &Arc<MemoryStore>) -> (String, String) {
        // Slot 0: the erasure subject. Slot 1: an unrelated series. Both are
        // compacted, then rewritten, so the rewrite output must cover slot 1
        // only.
        seed(
            store.as_ref(),
            1,
            vec![series("alpha", &[(fidelity_slot_mid(0), 1.0)])],
        )
        .await;
        seed(
            store.as_ref(),
            2,
            vec![series("beta", &[(fidelity_slot_mid(1), 2.0)])],
        )
        .await;

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let outcome = crate::compact::compact_bucket(store.as_ref(), &clock, &config, &bucket())
            .await
            .expect("compact");
        assert!(
            matches!(outcome, crate::compact::CompactionOutcome::Compacted { .. }),
            "fixture needs a real compaction record, got {outcome:?}"
        );

        // Slots 2 and 3: raw L0s no record names. The one-hop resolver the
        // rewrite pass uses never sees these; the catalog resolver serves them.
        seed(
            store.as_ref(),
            3,
            vec![series("gamma", &[(fidelity_slot_mid(2), 3.0)])],
        )
        .await;
        seed(
            store.as_ref(),
            4,
            vec![series("delta", &[(fidelity_slot_mid(3), 4.0)])],
        )
        .await;

        let request = erasure_request(0xA11, "alpha");
        let request_id = request.request_id.clone();
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            store.as_ref(),
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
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
            "fixture needs a published rewrite, got {outcome:?}"
        );

        let record = read_rewrite_record(store.as_ref()).await;
        assert!(
            !record.superseded_record_key.is_empty(),
            "the rewrite must supersede the compaction record as a whole, which is what makes \
             the supersession chase (not a one-hop lookup) load-bearing here"
        );
        assert_eq!(record.parts.len(), 1);
        let part_key =
            keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("part key");
        (request_id, part_key)
    }

    /// ADR-0064 §4 (2026-08-08 F1 correction, #1000): `bucket_erasure_completion`
    /// reconstructs `Catalog::process_bucket`'s served set -- compaction-input
    /// exclusion, `resolve_rewrite_supersession`, and the live
    /// L0/compaction-part/rewrite-part filtering -- on a fresh per-bucket
    /// listing. That reconstruction is a SECOND COPY of the query path's logic,
    /// and `.done` soundness rests entirely on the two copies agreeing: a
    /// refactor of `process_bucket` that widens what a query serves, without a
    /// matching change here, makes `.done` over-complete and permanently
    /// resurrects an erased subject (§4's "writing `.done` from a fresh-LIST
    /// check alone is not acceptable" failure, one level up).
    ///
    /// One shared fixture bucket (see [`build_fidelity_fixture`]) is run
    /// through BOTH paths and they must agree on exactly which objects the
    /// bucket serves:
    ///
    /// - the full-range query served set is pinned object-key by object-key
    ///   (the rewrite output plus the two live raw L0s -- never the compacted
    ///   L0s, never the superseded compaction part);
    /// - per event-time slot, "the query serves something here" must equal
    ///   "the reconstruction still considers the subject servable here", with
    ///   the expected served/not-served pattern pinned so agreement-on-empty
    ///   cannot pass the test.
    ///
    /// Flip-line proof (each flipped alone in `bucket_erasure_completion`,
    /// re-run, assert fires):
    ///
    /// - the live-L0 filter `!excluded.contains(&(...))` with its `!` removed:
    ///   the compacted-away L0 in slot 0 becomes live, the reconstruction
    ///   blocks slot 0, the query serves nothing there, and the slot-0
    ///   `assert_eq!` fails.
    /// - the live-compaction filter `!superseded_records.contains(key)` with
    ///   its `!` removed: the rewrite-superseded compaction part (slots 0-1)
    ///   comes back, and slot 0 fails the same way.
    #[tokio::test]
    async fn maintain_reconstruction_agrees_with_the_query_served_set() {
        let store = Arc::new(MemoryStore::new());
        let (_request_id, rewrite_part_key) = build_fidelity_fixture(&store).await;

        // Every object ever written to the bucket, so the served set can be
        // asserted by identity rather than by count.
        let listing = crate::read::list_bucket(store.as_ref(), &bucket())
            .await
            .expect("list bucket");
        let inputs = crate::read::load_inputs(store.as_ref(), &bucket(), &listing.commit_keys, 1)
            .await
            .expect("load inputs");
        let l0_key_by_seq: HashMap<u64, String> = inputs
            .iter()
            .map(|i| {
                (
                    i.record.writer_seq,
                    keys::reconstruct_data_key(&i.record).expect("data key"),
                )
            })
            .collect();

        // 1. The query path's served set over the whole fixture range, by key.
        let (full_start, _) = fidelity_slot(0);
        let (_, full_end) = fidelity_slot(5);
        let served = query_served_keys(
            &store,
            TimeRange {
                start_ns: full_start,
                end_ns: full_end,
            },
        )
        .await;
        let expected: std::collections::BTreeSet<String> = [
            rewrite_part_key.clone(),
            l0_key_by_seq[&3].clone(),
            l0_key_by_seq[&4].clone(),
        ]
        .into_iter()
        .collect();
        assert_eq!(
            served, expected,
            "the query serves exactly the rewrite output and the two raw L0s no record names; \
             the compacted L0s are excluded and the compaction part is superseded"
        );

        // 2. Slot by slot, the two paths must agree. The expected pattern is
        // pinned so a fixture that degenerated to "nothing anywhere" (which
        // both paths would agree on) cannot pass.
        let expected_served = [false, true, true, true, false];
        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        for (k, expect) in expected_served.iter().enumerate() {
            let k = k as i64;
            let (start, end) = fidelity_slot(k);
            let query_serves = !query_served_keys(
                &store,
                TimeRange {
                    start_ns: start,
                    // Inclusive end (`TimeRange::overlaps`), so stop one ns
                    // short of the next slot's first ns.
                    end_ns: end - 1,
                },
            )
            .await
            .is_empty();
            assert_eq!(
                query_serves, *expect,
                "fixture shape changed: slot {k} query-served expectation"
            );

            let probe = PendingErasureRequest {
                request_key: "unused-in-memory-only".to_string(),
                request: fidelity_probe_request(0x9000 + k as u128, (start, end)),
            };
            let completion = bucket_erasure_completion(
                store.as_ref(),
                &clock,
                &config,
                &NoLeases,
                &bucket(),
                std::slice::from_ref(&probe),
            )
            .await
            .expect("completion");
            let reconstruction_serves = completion.blocked.contains(&probe.request.request_id);

            assert_eq!(
                query_serves, reconstruction_serves,
                "slot {k}: the maintain-side reconstruction and Catalog::process_bucket disagree \
                 about what this bucket serves. A `.done` written on a reconstruction that serves \
                 LESS than the query path resurrects the erased subject permanently (ADR-0064 §4)."
            );
        }
    }

    /// The subject value carried by the log records the erasure request names.
    const ERASED_SUBJECT: &str = "u123";
    /// A second subject value in the same indexed field that must survive.
    const SURVIVING_SUBJECT: &str = "u999";
    /// Column ids probed when asking whether an object's POSTINGS/BLOOM still
    /// resolve a value. Both sections are keyed by column id, and a rewritten
    /// object may assign different ids than its input did (the surviving
    /// records' distinct column set differs), so every plausible id is probed
    /// rather than the one the input happened to use: "no column resolves the
    /// subject" is the claim, not "one particular column does not".
    const PROBE_COLUMN_IDS: std::ops::Range<u32> = 0..48;

    /// Whether an RLOG object's POSTINGS (footer kind 6) and BLOOM (footer
    /// kind 5) sections still resolve `value`, as `(postings_hit, bloom_hit)`.
    ///
    /// A missing POSTINGS section resolves nothing (ADR-0049 decision 5:
    /// absence is always legal, and it is exactly a "this object cannot prove
    /// the term present" answer). A missing BLOOM section is not tolerated:
    /// every RLOG object carries one, so its absence would silently turn the
    /// bloom half of this check into a vacuous pass.
    fn rlog_index_resolves(bytes: &[u8], value: &str) -> (bool, bool) {
        use ravel_logseg::field_dir::FieldDir;
        use ravel_logseg::footer::kind;
        use ravel_logseg::postings::PostingsSection;
        use ravel_logseg::rlog_bloom::RlogBloomSection;

        let cfg = RlogConfig::default();
        let footer = ravel_logseg::footer::open(bytes).expect("open RLOG footer");

        let postings_hit = match footer.section(kind::POSTINGS) {
            None => false,
            Some(desc) => {
                let raw =
                    ravel_logseg::read_section(bytes, desc, &cfg).expect("read POSTINGS section");
                let section = PostingsSection::parse(&raw).expect("parse POSTINGS section");
                PROBE_COLUMN_IDS.into_iter().any(|cid| {
                    matches!(
                        section.probe(cid, value.as_bytes()),
                        Ok(Some(blocks)) if !blocks.is_empty()
                    )
                })
            }
        };

        let bloom_desc = footer
            .section(kind::BLOOM)
            .expect("every RLOG object carries a BLOOM section");
        let field_dir_desc = footer
            .section(kind::FIELD_DIR)
            .expect("every RLOG object carries a FIELD_DIR section");
        let field_dir_raw = ravel_logseg::read_section(bytes, field_dir_desc, &cfg)
            .expect("read FIELD_DIR section");
        let field_dir = FieldDir::decode(&field_dir_raw, u64::MAX, footer.version)
            .expect("decode FIELD_DIR section");
        let raw = ravel_logseg::read_section(bytes, bloom_desc, &cfg).expect("read BLOOM section");
        let section = RlogBloomSection::parse(&raw, &field_dir).expect("parse BLOOM section");
        let bloom_hit = (0..section.len()).any(|i| {
            let view = section.entry(i).expect("bloom entry");
            PROBE_COLUMN_IDS
                .into_iter()
                .any(|cid| view.may_contain(cid, value.as_bytes()))
        });

        (postings_hit, bloom_hit)
    }

    /// ADR-0064 §4 as narrowed by the 2026-08-13 amendment (#1000 finding F3):
    /// the `.done` record asserts every live segment and index entry is free of
    /// the erased subject, while the pass itself only walks commit records. For
    /// a rewritten LOG segment that claim rests on the rewrite REGENERATING the
    /// segment's own index sections from the surviving records -- POSTINGS
    /// (footer kind 6) and BLOOM (kind 5) are inside the data object, so they
    /// are not "index objects that cannot hold a subject value"; a rewrite that
    /// carried its inputs' index sections through would leave the erased
    /// subject's field-term values resolvable inside a live object after
    /// `.done`.
    ///
    /// Drive the real `erasure_rewrite_bucket` over an L0 whose POSTINGS and
    /// BLOOM demonstrably do resolve the subject, and assert the rewritten
    /// part's do not, while still resolving the surviving subject.
    ///
    /// Non-vacuity is built in two ways. The same probe run against the
    /// pre-rewrite INPUT object -- which is exactly "an object whose postings
    /// and bloom carry the erased terms unfiltered" -- must return `true` on
    /// both channels; and the surviving value must still be resolvable in the
    /// OUTPUT, so a bloom that is merely empty or unparseable cannot pass.
    ///
    /// Flip-line proof, both verified:
    ///
    /// - make `first_dropping_log_request`'s body `None` unconditionally
    ///   (equivalently, flip `LogErasureMatcher::drops_log_record` to `false`).
    ///   The erased record is re-encoded into the output, its `user_id` value
    ///   goes into the output block's bloom, and `!out_bloom` fires.
    /// - additionally build `build_rewrite_logs`'s writer as
    ///   `RlogWriter::new(read_cfg, identity).with_indexed_fields(vec!["user_id"
    ///   .to_string()])`, and `!out_postings` fires first: the output then also
    ///   carries a POSTINGS section naming the erased term.
    ///
    /// The index assertions deliberately precede the record-level check below,
    /// so an unsound rewrite fails on the index claim this test exists for.
    #[tokio::test]
    async fn rewritten_log_segment_index_no_longer_resolves_the_erased_subject() {
        let store = MemoryStore::new();
        let erased = log_record(
            1,
            10,
            "checkout failed",
            vec![(
                "user_id".to_string(),
                LogAttrValue::Str(ERASED_SUBJECT.to_string()),
            )],
        );
        let kept = log_record(
            2,
            20,
            "shipping ok",
            vec![(
                "user_id".to_string(),
                LogAttrValue::Str(SURVIVING_SUBJECT.to_string()),
            )],
        );
        // `user_id` indexed, so the input carries a real POSTINGS section
        // holding the erased subject's term (ADR-0049 decision 3: opt-in).
        seed_logs_indexed(&store, 1, &[erased, kept.clone()], &["user_id"]).await;

        let listing = crate::read::list_bucket(&store, &logs_bucket())
            .await
            .expect("list bucket");
        let inputs = crate::read::load_inputs(&store, &logs_bucket(), &listing.commit_keys, 1)
            .await
            .expect("load inputs");
        assert_eq!(inputs.len(), 1);
        let input_key = keys::reconstruct_data_key(&inputs[0].record).expect("input data key");
        let input_bytes = store
            .get(&input_key, GetRange::Full)
            .await
            .expect("get input")
            .data;

        let (in_postings, in_bloom) = rlog_index_resolves(input_bytes.as_ref(), ERASED_SUBJECT);
        assert!(
            in_postings,
            "fixture is meaningless unless the INPUT's POSTINGS resolves the subject: this is the \
             unfiltered-index state the rewrite has to eliminate"
        );
        assert!(
            in_bloom,
            "fixture is meaningless unless the INPUT's BLOOM resolves the subject"
        );

        let request = logs_erasure_request(1, "user_id", ERASED_SUBJECT);
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];
        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &logs_bucket(),
            &pending,
            &mut memo,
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
            "expected a published rewrite, got {outcome:?}"
        );

        let record = read_rewrite_record_for(&store, &logs_bucket()).await;
        assert_eq!(record.parts.len(), 1);
        let part_key =
            keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("part key");
        let part_bytes = store
            .get(&part_key, GetRange::Full)
            .await
            .expect("get part")
            .data;

        // The subject's terms are gone from both index sections of the
        // rewritten object. Asserted before the record-level check below so
        // that an unsound rewrite fails on the claim this test exists for.
        let (out_postings, out_bloom) = rlog_index_resolves(part_bytes.as_ref(), ERASED_SUBJECT);
        assert!(
            !out_postings,
            "the rewritten part's POSTINGS still resolves the erased subject's term: `.done` \
             would claim an object free of the subject while a live index inside it names it"
        );
        assert!(
            !out_bloom,
            "the rewritten part's BLOOM still resolves the erased subject's value: the rewrite \
             carried its input's index through instead of regenerating it from survivors"
        );

        // The negative above is only meaningful if the rewritten object's index
        // is populated at all.
        let (_, survivor_bloom) = rlog_index_resolves(part_bytes.as_ref(), SURVIVING_SUBJECT);
        assert!(
            survivor_bloom,
            "the rewritten BLOOM must still resolve the SURVIVING subject: an empty or \
             unpopulated bloom would make the erased-subject assertion above vacuous"
        );

        // The record itself is gone too.
        assert_eq!(
            decode_logs_part(&store, &part_key).await,
            vec![kept],
            "only the surviving record may remain in the rewritten part"
        );
    }

    /// The read-back identity of one exemplar: `series_id`, `ts_ns`,
    /// `trace_id`, and `span_id`. Asserting the full tuple (not just
    /// `(series_id, ts_ns)`) only distinguishes two same-series
    /// same-timestamp exemplars when their ids were seeded independently of
    /// `ts_ns`, via [`exemplar_with_id`]. The plain [`exemplar`] helper
    /// derives both ids from `ts_ns` alone, so two of its records sharing a
    /// series and timestamp still collapse to the same key; there, the
    /// trace/span fields guard a different mutation class instead (an
    /// implementation that rebuilds `ExemplarInput` instead of cloning it
    /// would zero the ids).
    fn exemplar_key(e: &ExemplarInput) -> (SeriesId, i64, [u8; 16], [u8; 8]) {
        (e.series_id, e.ts_ns, e.trace_id, e.span_id)
    }

    /// Every exemplar on the rewrite output part, resolved to its full
    /// [`exemplar_key`] identity, sorted by `(series_id, ts_ns)` for a
    /// deterministic exact-count/exact-content assertion.
    async fn read_output_exemplars(
        store: &dyn ObjectStoreBackend,
        config: &CompactorConfig,
        part_key: &str,
    ) -> Vec<(SeriesId, i64, [u8; 16], [u8; 8])> {
        let catalog =
            crate::read::load_catalog_from_object(store, config, part_key.to_string(), 0, 0, 0)
                .await
                .expect("load output catalog");
        let mut out: Vec<(SeriesId, i64, [u8; 16], [u8; 8])> =
            catalog.exemplars.iter().map(exemplar_key).collect();
        out.sort_by_key(|a| (a.0, a.1));
        out
    }

    /// Rewrite output part key from the single published `RewriteRecord`.
    async fn output_part_key(store: &dyn ObjectStoreBackend) -> String {
        let record = read_rewrite_record(store).await;
        assert_eq!(record.parts.len(), 1, "expected one output part");
        keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("part key")
    }

    /// An exemplar present on an input object is present on the rewrite output,
    /// including one belonging to a series the rewrite never touches. Generates
    /// four input exemplars (one on the fully-erased `alpha`, two on the
    /// surviving `beta`, one on the never-matched `gamma`) and asserts EXACTLY
    /// the three whose series survive appear on the output, with their series
    /// and timestamps intact.
    ///
    /// Flip-line proof: this fails against the pre-fix code. Reverting
    /// `build_rewrite_part`'s `write_v7_with_provenance(..., exemplars)` back to
    /// `write_v7_with_provenance(..., Vec::new())` drops every exemplar, so
    /// `read_output_exemplars` returns an empty vec and the `expected` (3
    /// records) assertion fails. That is the exact line the pre-fix bug lived
    /// on.
    ///
    /// Under-carry proof: narrowing the carry-forward filter so a survivor is
    /// dropped -- e.g. the `surviving_builds` lookup changed to
    /// exclude `gamma` -- makes this return 2 records, failing the exact-count
    /// `assert_eq!` against the 3 expected.
    #[tokio::test]
    async fn rewrite_carries_surviving_input_exemplars_including_untouched_series() {
        let store = MemoryStore::new();
        seed_with_exemplars(
            &store,
            1,
            vec![
                series("alpha", &[(10, 1.0), (20, 2.0)]),
                series("beta", &[(15, 9.5)]),
                series("gamma", &[(30, 3.0)]),
            ],
            vec![
                exemplar("alpha", 10, 1.0),
                exemplar("beta", 15, 9.5),
                exemplar("beta", 16, 9.6),
                exemplar("gamma", 30, 3.0),
            ],
        )
        .await;

        // Erases `alpha` outright (windowless predicate on the metric name).
        let request = erasure_request(1, "alpha");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite");
        assert!(
            matches!(outcome, ErasureRewriteOutcome::Rewritten { parts: 1, .. }),
            "expected a one-part rewrite, got {outcome:?}"
        );

        let part_key = output_part_key(&store).await;
        let got = read_output_exemplars(&store, &config, &part_key).await;

        let mut expected = vec![
            exemplar_key(&exemplar("beta", 15, 9.5)),
            exemplar_key(&exemplar("beta", 16, 9.6)),
            exemplar_key(&exemplar("gamma", 30, 3.0)),
        ];
        expected.sort_by_key(|a| (a.0, a.1));
        assert_eq!(
            got, expected,
            "exactly the three exemplars whose series survive must carry forward: \
             both beta records and gamma's, and no alpha record"
        );
    }

    /// Two exemplars on the SAME series and the SAME `ts_ns`, seeded with
    /// independent ids via [`exemplar_with_id`], both survive an
    /// untouched-series rewrite with their own ids intact -- `exemplar_key`'s
    /// full tuple actually discriminates them.
    ///
    /// Flip-line proof: this fails against the old ids-derived-from-`ts_ns`
    /// helper. Changing the second `exemplar_with_id` call's `id_seed`
    /// argument below from `200` to `15` (the shared `ts_ns`, i.e. what
    /// `exemplar` alone would produce) collapses both records' trace/span
    /// ids to the same bytes, and the `assert_ne!` on the trace ids fails.
    #[tokio::test]
    async fn rewrite_keeps_same_series_same_timestamp_exemplars_distinct_by_id() {
        let store = MemoryStore::new();
        seed_with_exemplars(
            &store,
            1,
            vec![series("alpha", &[(10, 1.0)]), series("beta", &[(15, 9.5)])],
            vec![
                exemplar_with_id("beta", 15, 9.5, 100),
                exemplar_with_id("beta", 15, 9.5, 200),
            ],
        )
        .await;

        // Erases `alpha` outright; `beta` and both its same-timestamp
        // exemplars pass straight through.
        let request = erasure_request(1, "alpha");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite");
        assert!(
            matches!(outcome, ErasureRewriteOutcome::Rewritten { parts: 1, .. }),
            "expected a one-part rewrite, got {outcome:?}"
        );

        let part_key = output_part_key(&store).await;
        let mut got = read_output_exemplars(&store, &config, &part_key).await;
        got.sort();

        let mut expected = vec![
            exemplar_key(&exemplar_with_id("beta", 15, 9.5, 100)),
            exemplar_key(&exemplar_with_id("beta", 15, 9.5, 200)),
        ];
        expected.sort();
        assert_eq!(
            got, expected,
            "both same-series same-timestamp exemplars must survive with their own ids intact"
        );
        assert_ne!(
            got[0].2, got[1].2,
            "the two records' trace ids must differ: they were seeded with independent ids, \
             not ids derived from the shared ts_ns"
        );
    }

    /// The direction a carry-everything implementation gets wrong: an exemplar
    /// whose series has ZERO surviving samples in the output IS dropped, and
    /// only it. `alpha` is erased to nothing; `beta` survives. The output must
    /// carry exactly `beta`'s one exemplar.
    ///
    /// Flip-line proof: an implementation that carries everything (deleting the
    /// whole exemplar filter in `build_rewrite`, both the `surviving_builds`
    /// guard and the per-record predicate) hands `alpha`'s exemplar -- naming a
    /// series absent from the output -- to `write_v7_with_provenance`, which
    /// fails with `WriteError::ExemplarUnknownSeries`; the rewrite then errors
    /// and the `.expect("rewrite")` below panics.
    ///
    /// What this test does NOT pin: the `surviving_builds` guard on its own.
    /// `alpha`'s erasing request is windowless, so the per-record predicate
    /// ([`first_dropping_request`]) already matches `alpha`'s exemplar by its
    /// own `ts_ns` and drops it even with the guard removed. The guard is only
    /// load-bearing for an exemplar the predicate would KEEP on a series that
    /// nonetheless does not survive; that case is pinned by
    /// [`rewrite_drops_out_of_window_exemplar_of_fully_erased_series`].
    #[tokio::test]
    async fn rewrite_drops_exemplar_of_fully_erased_series() {
        let store = MemoryStore::new();
        seed_with_exemplars(
            &store,
            1,
            vec![
                series("alpha", &[(10, 1.0), (20, 2.0)]),
                series("beta", &[(15, 9.5)]),
            ],
            vec![exemplar("alpha", 10, 1.0), exemplar("beta", 15, 9.5)],
        )
        .await;

        let request = erasure_request(1, "alpha");
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite");
        assert!(
            matches!(outcome, ErasureRewriteOutcome::Rewritten { parts: 1, .. }),
            "expected a one-part rewrite, got {outcome:?}"
        );

        let part_key = output_part_key(&store).await;
        let got = read_output_exemplars(&store, &config, &part_key).await;
        assert_eq!(
            got,
            vec![exemplar_key(&exemplar("beta", 15, 9.5))],
            "only beta's exemplar survives; alpha's must be dropped with its samples"
        );
    }

    /// The decisive case for this fix: a series that SURVIVES the rewrite but
    /// has an erased time window. `alpha`'s samples 20 and 30 fall inside the
    /// window `[15,35)` and are dropped; 10 and 40 survive, so `alpha` stays in
    /// the output. Two exemplars name `alpha`: one at `ts_ns` 20 (INSIDE the
    /// erased window) and one at 40 (OUTSIDE it). The in-window exemplar must be
    /// dropped -- it carries `value`, `trace_id`, `span_id` and `attrs` for an
    /// erased instant -- and the out-of-window one kept.
    ///
    /// Flip-line proof: reducing the exemplar filter in `build_rewrite` to
    /// the series-level `surviving_builds` lookup (`Some(batch) if !erased`
    /// changed to `Some(batch)`) carries the in-window exemplar forward, because
    /// `alpha` survives; the exact `assert_eq!` below then sees
    /// `[(alpha, 20), (alpha, 40)]` against the expected `[(alpha, 40)]` and
    /// fails. Observed failure output:
    /// `assertion `left == right` failed` with `left: [(.., 20), (.., 40)]`,
    /// `right: [(.., 40)]`.
    #[tokio::test]
    async fn rewrite_drops_in_window_exemplar_of_partially_surviving_series() {
        let store = MemoryStore::new();
        seed_with_exemplars(
            &store,
            1,
            vec![series(
                "alpha",
                &[(10, 1.0), (20, 2.0), (30, -0.0), (40, f64::NAN)],
            )],
            vec![exemplar("alpha", 20, 2.0), exemplar("alpha", 40, 4.0)],
        )
        .await;

        let mut request = erasure_request(1, "alpha");
        request.window_start_ns = 15;
        request.window_end_ns = 35;
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite");
        assert!(
            matches!(outcome, ErasureRewriteOutcome::Rewritten { parts: 1, .. }),
            "expected a one-part rewrite, got {outcome:?}"
        );

        let part_key = output_part_key(&store).await;
        let got = read_output_exemplars(&store, &config, &part_key).await;
        assert_eq!(
            got,
            vec![exemplar_key(&exemplar("alpha", 40, 4.0))],
            "the in-window exemplar (ts 20, inside [15,35)) must be erased with \
             its samples; only the out-of-window exemplar (ts 40) survives"
        );
    }

    /// The window is half-open `[start, end)`, so the boundary is a leak of the
    /// same class as an in-window carry-forward if the comparison is off by one.
    /// `alpha` survives (samples 10 and 40 are outside the window `[15,35)`).
    /// An exemplar at exactly `window_start_ns` (15) is INSIDE and must drop; one
    /// at exactly `window_end_ns` (35) is OUTSIDE and must survive.
    ///
    /// Flip-line proof: same revert as
    /// [`rewrite_drops_in_window_exemplar_of_partially_surviving_series`] carries
    /// the `ts 15` exemplar forward and fails the exact `assert_eq!`. A
    /// half-open/closed-window mistake (`ts_ns <= window_end_ns` in
    /// `ErasureMatcher::ts_in_window`) instead drops the `ts 35` exemplar,
    /// leaving an empty output vec against the expected `[(alpha, 35)]`.
    #[tokio::test]
    async fn rewrite_exemplar_window_boundary_is_half_open() {
        let store = MemoryStore::new();
        seed_with_exemplars(
            &store,
            1,
            vec![series(
                "alpha",
                &[(10, 1.0), (20, 2.0), (30, -0.0), (40, f64::NAN)],
            )],
            vec![exemplar("alpha", 15, 1.5), exemplar("alpha", 35, 3.5)],
        )
        .await;

        let mut request = erasure_request(1, "alpha");
        request.window_start_ns = 15;
        request.window_end_ns = 35;
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite");
        assert!(
            matches!(outcome, ErasureRewriteOutcome::Rewritten { parts: 1, .. }),
            "expected a one-part rewrite, got {outcome:?}"
        );

        let part_key = output_part_key(&store).await;
        let got = read_output_exemplars(&store, &config, &part_key).await;
        assert_eq!(
            got,
            vec![exemplar_key(&exemplar("alpha", 35, 3.5))],
            "half-open [15,35): the exemplar at exactly window_start_ns (15) drops, \
             the one at exactly window_end_ns (35) survives"
        );
    }

    /// The `surviving_builds` guard's own coverage: an exemplar the per-record
    /// predicate would KEEP, on a series that does NOT survive. `alpha`'s only
    /// samples (20, 30) both fall inside the erasure window `[15,35)`, so every
    /// `alpha` sample is dropped and `alpha` leaves the output entirely. Its
    /// lone exemplar sits at `ts_ns` 40, OUTSIDE the window, so
    /// [`first_dropping_request`] returns `None` for it -- the per-record
    /// predicate alone would carry it forward. `beta` is untouched and
    /// survives, so the output part is non-empty and the writer actually runs.
    ///
    /// With the guard, `alpha`'s exemplar is dropped (its series is absent from
    /// `surviving_builds`) and only `beta`'s survives. Without the guard, the
    /// predicate keeps `alpha`'s exemplar, `write_v7_with_provenance` is handed a
    /// record naming a series absent from the output part, and it fails with
    /// `WriteError::ExemplarUnknownSeries` -- the rewrite errors and the
    /// `.expect("rewrite")` below panics. Deleting the guard leaves the four
    /// prior exemplar tests green (each erases its dead series with a windowless
    /// or in-window request, so the predicate drops the exemplar too), so this
    /// is the only test that pins it.
    #[tokio::test]
    async fn rewrite_drops_out_of_window_exemplar_of_fully_erased_series() {
        let store = MemoryStore::new();
        seed_with_exemplars(
            &store,
            1,
            vec![
                series("alpha", &[(20, 2.0), (30, 3.0)]),
                series("beta", &[(100, 9.5)]),
            ],
            vec![exemplar("alpha", 40, 4.0), exemplar("beta", 100, 9.5)],
        )
        .await;

        let mut request = erasure_request(1, "alpha");
        request.window_start_ns = 15;
        request.window_end_ns = 35;
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite");
        assert!(
            matches!(outcome, ErasureRewriteOutcome::Rewritten { parts: 1, .. }),
            "expected a one-part rewrite, got {outcome:?}"
        );

        let part_key = output_part_key(&store).await;
        let got = read_output_exemplars(&store, &config, &part_key).await;
        assert_eq!(
            got,
            vec![exemplar_key(&exemplar("beta", 100, 9.5))],
            "alpha is fully erased, so its out-of-window exemplar (ts 40) must be \
             dropped by the surviving_builds guard even though the per-record \
             predicate would keep it; only beta's exemplar survives"
        );
    }

    /// Exemplar disposition is reported as an exact count, separate from the
    /// sample conservation gate. `alpha` survives with an erased window
    /// `[15,35)`: the exemplar at `ts_ns` 20 is inside it and dropped, the ones
    /// at 10 and 40 are outside and kept. `build_rewrite` must report
    /// `exemplars_dropped == 1` and `exemplars_kept == 2`.
    ///
    /// Undercount proof: removing the `exemplars_dropped += 1` increment in
    /// `build_rewrite` makes the reported drop count 0 and fails the exact
    /// `assert_eq!` below -- the additive counter is what makes a silent
    /// exemplar regression visible, where the sample conservation gate cannot
    /// see it (exemplars are not samples).
    #[tokio::test]
    async fn build_rewrite_reports_exemplar_disposition() {
        let store = MemoryStore::new();
        seed_with_exemplars(
            &store,
            1,
            vec![series(
                "alpha",
                &[(10, 1.0), (20, 2.0), (30, 3.0), (40, 4.0)],
            )],
            vec![
                exemplar("alpha", 10, 1.0),
                exemplar("alpha", 20, 2.0),
                exemplar("alpha", 40, 4.0),
            ],
        )
        .await;

        let mut request = erasure_request(2, "alpha");
        request.window_start_ns = 15;
        request.window_end_ns = 35;
        let applicable = vec![ApplicableRequest {
            request_id: request.request_id.clone(),
            matcher: ErasureMatcher::from_request(&request),
        }];

        let b = bucket();
        let config = CompactorConfig::default();
        let listing = crate::read::list_bucket(&store, &b)
            .await
            .expect("list bucket");
        let live = resolve_live_inputs(&store, &b, &listing, 1)
            .await
            .expect("resolve live inputs");
        let (catalogs, supersession) = load_live_catalogs_and_target(&store, &config, live)
            .await
            .expect("load live catalogs");

        let mut ids: Vec<String> = applicable.iter().map(|r| r.request_id.clone()).collect();
        ids.sort();
        let input_set_hash = match &supersession {
            RewriteSupersession::RawL0(idents) => {
                erasure::compute_rewrite_input_set_hash(idents, None, &ids)
            }
            RewriteSupersession::Existing(key) => {
                erasure::compute_rewrite_input_set_hash(&[], Some(key.as_str()), &ids)
            }
        };

        let build = build_rewrite(
            &store,
            &b,
            &config,
            &catalogs,
            &applicable,
            &input_set_hash,
            supersession.run_provenance(),
        )
        .await
        .expect("build");
        assert_eq!(
            build.exemplars_dropped, 1,
            "exactly the in-window exemplar (ts 20) is dropped"
        );
        assert_eq!(
            build.exemplars_kept, 2,
            "the two out-of-window exemplars (ts 10, 40) are kept"
        );
        assert_eq!(
            build.exemplars_dropped + build.exemplars_kept,
            3,
            "dropped + kept must equal the fixture's 3 exemplars exactly, so a \
             miscount cannot hide in an unaccounted remainder"
        );
    }

    /// An exemplar of a series its own input's catalog does not list is a
    /// corrupt input: the rewrite fails with the error compaction returns
    /// ([`InputCatalog::exemplar_merge_key`]) and does not count a drop. The
    /// reader refuses such an object at decode, so the catalog is altered
    /// after the load.
    #[tokio::test]
    async fn erasure_with_an_exemplar_for_an_unknown_series_is_a_typed_error() {
        let store = MemoryStore::new();
        for (seq, name) in [(1, "alpha"), (2, "beta")] {
            seed_with_exemplars(&store, seq, vec![series(name, &[(10, 1.0)])], Vec::new()).await;
        }
        let b = bucket();
        let config = CompactorConfig::default();
        let listing = crate::read::list_bucket(&store, &b).await.expect("list");
        let live = resolve_live_inputs(&store, &b, &listing, 1)
            .await
            .expect("resolve live inputs");
        let (mut catalogs, supersession) = load_live_catalogs_and_target(&store, &config, live)
            .await
            .expect("load live catalogs");
        // `beta` is a series of the bucket, but not of the input that holds
        // `alpha`; `gamma` is in no input.
        let alpha = exemplar("alpha", 10, 1.0).series_id;
        let index = catalogs
            .iter()
            .position(|c| c.series.iter().any(|s| s.series_id == alpha))
            .expect("the input that holds alpha");
        for unknown in ["beta", "gamma"] {
            let stray = exemplar(unknown, 10, 1.0);
            let id = stray.series_id.to_hex();
            catalogs[index].exemplars = vec![stray];
            let err = build_rewrite(
                &store,
                &b,
                &config,
                &catalogs,
                &[],
                &[0; 32],
                supersession.run_provenance(),
            )
            .await
            .expect_err("an unlisted series is refused");
            assert!(
                matches!(
                    &err,
                    MaintainError::Invariant(m) if m.contains(&id)
                        && m.contains(&catalogs[index].object_key)
                        && m.contains("which its catalog does not list")
                ),
                "{unknown}: {err:?}"
            );
        }
    }

    /// Every exemplar test above seeds exactly one L0 commit, so the
    /// cross-catalog `flat_map` in `build_rewrite`'s exemplar filter is only
    /// ever exercised with a single catalog. A sealed bucket's live
    /// RawL0 input set is normally >=2 commits sharing a `series_id` (see the
    /// comment on `by_series` above), so pin the shape with two: `alpha`'s
    /// first commit carries an in-window exemplar (ts 20, dropped), its
    /// second commit -- a separate L0, same series, non-overlapping
    /// timestamps -- carries an out-of-window one (ts 100, kept).
    #[tokio::test]
    async fn rewrite_exemplar_filter_spans_two_catalogs_for_the_same_series() {
        let store = MemoryStore::new();
        seed_with_exemplars(
            &store,
            1,
            vec![series("alpha", &[(10, 1.0), (20, 2.0)])],
            vec![exemplar("alpha", 20, 2.0)],
        )
        .await;
        seed_with_exemplars(
            &store,
            2,
            vec![series("alpha", &[(100, 5.0), (110, 6.0)])],
            vec![exemplar("alpha", 100, 5.0)],
        )
        .await;

        let mut request = erasure_request(1, "alpha");
        request.window_start_ns = 15;
        request.window_end_ns = 35;
        let pending = vec![PendingErasureRequest {
            request_key: "unused-in-memory-only".to_string(),
            request,
        }];

        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite");
        assert!(
            matches!(outcome, ErasureRewriteOutcome::Rewritten { parts: 1, .. }),
            "expected a one-part rewrite, got {outcome:?}"
        );

        let part_key = output_part_key(&store).await;
        let got = read_output_exemplars(&store, &config, &part_key).await;
        assert_eq!(
            got,
            vec![exemplar_key(&exemplar("alpha", 100, 5.0))],
            "the first catalog's in-window exemplar (ts 20) must be dropped and \
             the second catalog's out-of-window exemplar (ts 100) must survive, \
             even though both name the same series_id across two catalogs"
        );
    }

    // --- resolve_live_record over version 2 compaction records -------------

    fn live_input(seq: u64) -> CompactionInputIdentity {
        CompactionInputIdentity {
            writer_id: Uuid::from_u128(0x5eed).to_string(),
            writer_epoch: EPOCH,
            writer_seq: seq,
        }
    }

    fn live_part(seed: u8) -> CompactionPart {
        CompactionPart {
            part_index: 0,
            first_series_id: vec![0u8; 16],
            last_series_id: vec![0xff; 16],
            content_hash: vec![seed; 32],
            object_size: 1,
            sample_count: 1,
            series_count: 1,
            run_count: 1,
            min_event_ts_ns: 0,
            max_event_ts_ns: 1,
            segment_format_version: OUTPUT_FORMAT_VERSION,
            declared_column_stats: Vec::new(),
        }
    }

    fn version_1_record(inputs: Vec<CompactionInputIdentity>) -> CompactionRecord {
        let b = bucket();
        CompactionRecord {
            format_version: 1,
            tenant_hash: b.tenant_hash.0.to_vec(),
            signal: ravel_commit::signal::to_proto(b.signal) as i32,
            shard: b.shard,
            ingest_hour_bucket: b.ingest_hour_bucket,
            level: 1,
            // A version 1 hash is not re-derived on decode; the first input's
            // seq keeps two fixtures' keys apart.
            input_set_hash: vec![inputs.first().map_or(0, |i| i.writer_seq as u8); 32],
            inputs,
            parts: vec![live_part(0xc1)],
            created_unix_ns: 1,
            superseded_record_key: String::new(),
            count_index: None,
        }
    }

    fn version_2_record(predecessor: &CompactionRecord, predecessor_key: &str) -> CompactionRecord {
        CompactionRecord {
            format_version: 2,
            input_set_hash: erasure::compute_superseding_compaction_input_set_hash(
                &predecessor.inputs,
                predecessor_key,
            )
            .to_vec(),
            parts: vec![live_part(0xc2)],
            created_unix_ns: predecessor.created_unix_ns + 1,
            superseded_record_key: predecessor_key.to_string(),
            ..predecessor.clone()
        }
    }

    fn rewrite_over(superseded_key: &str) -> RewriteRecord {
        let b = bucket();
        let request_id = Uuid::from_u128(0xe1).to_string();
        RewriteRecord {
            format_version: 1,
            tenant_hash: b.tenant_hash.0.to_vec(),
            signal: ravel_commit::signal::to_proto(b.signal) as i32,
            shard: b.shard,
            ingest_hour_bucket: b.ingest_hour_bucket,
            inputs: Vec::new(),
            input_set_hash: erasure::compute_rewrite_input_set_hash(
                &[],
                Some(superseded_key),
                std::slice::from_ref(&request_id),
            )
            .to_vec(),
            parts: vec![live_part(0x0e)],
            drops: vec![RewriteDrop {
                request_id,
                dropped_count: 1,
            }],
            created_unix_ns: 10,
            superseded_record_key: superseded_key.to_string(),
            count_index: None,
        }
    }

    async fn put_live_compaction(
        store: &dyn ObjectStoreBackend,
        record: &CompactionRecord,
    ) -> String {
        let key = keys::compaction_record_key_for(record).expect("key");
        store
            .put(
                &key,
                ravel_commit::record::encode_compaction(record),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put compaction record");
        key
    }

    async fn put_live_rewrite(store: &dyn ObjectStoreBackend, record: &RewriteRecord) -> String {
        let key = keys::rewrite_record_key_for(record).expect("key");
        store
            .put(
                &key,
                erasure::encode_rewrite(record),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put rewrite record");
        key
    }

    async fn live_key(store: &dyn ObjectStoreBackend) -> Result<String> {
        let b = bucket();
        let listing = crate::read::list_bucket(store, &b).await?;
        match resolve_live_record(store, &b, &listing).await? {
            LiveRecord::Existing { key, .. } => Ok(key),
            LiveRecord::RawL0 => panic!("the bucket holds records"),
        }
    }

    /// C1 and a version 2 C2 naming C1: the live record is C2, the record a
    /// snapshot resolve serves. Flipped line: `superseded.extend(selection
    /// .superseded()...)` in `select_live_record`. Without it both records are
    /// live and the pass fails with `MultipleLiveRecords`, which is what the
    /// one-hop rule this replaced returned.
    #[tokio::test]
    async fn live_record_is_the_version_2_successor() {
        let store = MemoryStore::new();
        let c1 = version_1_record(vec![live_input(1), live_input(2)]);
        let c1_key = put_live_compaction(&store, &c1).await;
        let c2 = version_2_record(&c1, &c1_key);
        let c2_key = put_live_compaction(&store, &c2).await;
        assert_eq!(live_key(&store).await.expect("one live record"), c2_key);
    }

    /// A rewrite R and a version 2 C2 both naming C1: R wins, since C2's parts
    /// re-encode the pre-erasure C1. Flipped line: `superseded.extend(dominated
    /// ...)` in `select_live_record`. Without it C2 is live beside R and the
    /// pass fails with `MultipleLiveRecords`.
    #[tokio::test]
    async fn live_record_is_the_rewrite_over_a_dominated_version_2_record() {
        let store = MemoryStore::new();
        let c1 = version_1_record(vec![live_input(1)]);
        let c1_key = put_live_compaction(&store, &c1).await;
        put_live_compaction(&store, &version_2_record(&c1, &c1_key)).await;
        let r_key = put_live_rewrite(&store, &rewrite_over(&c1_key)).await;
        assert_eq!(live_key(&store).await.expect("one live record"), r_key);
    }

    /// A rewrite R naming a version 2 C2 that names C1: R is live. The rewrite
    /// chain runs through C2 to C1. Flipped line: the
    /// `resolve_rewrite_supersession` loop in `select_live_record`, replaced by
    /// R's one-hop `superseded_record_key` (the rule before this change). C1 is
    /// then live beside R and the pass fails with `MultipleLiveRecords`.
    #[tokio::test]
    async fn live_record_is_a_rewrite_over_a_version_2_link() {
        let store = MemoryStore::new();
        let c1 = version_1_record(vec![live_input(1)]);
        let c1_key = put_live_compaction(&store, &c1).await;
        let c2_key = put_live_compaction(&store, &version_2_record(&c1, &c1_key)).await;
        let r_key = put_live_rewrite(&store, &rewrite_over(&c2_key)).await;
        assert_eq!(live_key(&store).await.expect("one live record"), r_key);
    }

    /// Two version 2 records naming each other are the catalog's typed cycle
    /// error, never a pick. A cycle cannot be written through the store (each
    /// key is a hash over the other's), so the decoded set is built directly.
    /// Flipped line: `select_authoritative_compaction_records(&candidates)
    /// .map_err(unresolvable)?` in `select_live_record`. Without the selector
    /// neither record is superseded and the answer is `MultipleLiveRecords`.
    #[test]
    fn a_version_2_cycle_is_a_typed_error() {
        let c1 = version_1_record(vec![live_input(1)]);
        let a = CompactionRecord {
            superseded_record_key: "b".to_string(),
            ..version_2_record(&c1, "b")
        };
        let b = CompactionRecord {
            superseded_record_key: "a".to_string(),
            ..version_2_record(&c1, "a")
        };
        let decoded = vec![
            ("a".to_string(), LiveRecordBody::Compaction(Box::new(a))),
            ("b".to_string(), LiveRecordBody::Compaction(Box::new(b))),
        ];
        match select_live_record(decoded, "prefix/") {
            Err(MaintainError::Invariant(message)) => {
                assert!(message.contains("cycle"), "{message}");
            }
            other => panic!("expected the typed cycle error, got {other:?}"),
        }
    }

    /// Two rewrite records naming each other are the same typed error. Before
    /// this change each was named by the other's `superseded_record_key` and
    /// the answer was `NoLiveRecord`. Flipped line: as for
    /// [`live_record_is_a_rewrite_over_a_version_2_link`].
    #[test]
    fn a_rewrite_cycle_is_a_typed_error() {
        let decoded = vec![
            (
                "a".to_string(),
                LiveRecordBody::Rewrite(Box::new(rewrite_over("b"))),
            ),
            (
                "b".to_string(),
                LiveRecordBody::Rewrite(Box::new(rewrite_over("a"))),
            ),
        ];
        match select_live_record(decoded, "prefix/") {
            Err(MaintainError::Invariant(message)) => {
                assert!(message.contains("cycle"), "{message}");
            }
            other => panic!("expected the typed cycle error, got {other:?}"),
        }
    }

    /// Two overlapping version 1 records are still `MultipleLiveRecords`: the
    /// resolver's overlap tie-break is not the rewrite pass's to apply.
    #[test]
    fn overlapping_version_1_records_are_still_multiple_live_records() {
        let c1 = version_1_record(vec![live_input(1), live_input(2)]);
        let c3 = version_1_record(vec![live_input(2), live_input(3)]);
        let decoded = vec![
            ("c1".to_string(), LiveRecordBody::Compaction(Box::new(c1))),
            ("c3".to_string(), LiveRecordBody::Compaction(Box::new(c3))),
        ];
        match select_live_record(decoded, "prefix/") {
            Err(MaintainError::MultipleLiveRecords { live_keys, .. }) => {
                assert_eq!(live_keys.len(), 2, "{live_keys:?}");
            }
            other => panic!("expected MultipleLiveRecords, got {other:?}"),
        }
    }

    /// A raw L0 rewrite over inputs `seqs`, naming no record.
    fn raw_rewrite_over(seqs: &[u64]) -> RewriteRecord {
        RewriteRecord {
            inputs: seqs.iter().copied().map(live_input).collect(),
            superseded_record_key: String::new(),
            ..rewrite_over("unused")
        }
    }

    /// A version 1 record that published beside a raw L0 rewrite over the same
    /// inputs (#4449) is dominated, so the rewrite is the one live record and
    /// a later erasure pass proceeds from it. Flipped line:
    /// `superseded.extend(dominated ...)` in `select_live_record`; without it
    /// the version 1 record is live beside the rewrite and the answer is
    /// `MultipleLiveRecords`.
    #[test]
    fn a_version_1_record_a_rewrite_covers_is_not_live() {
        let decoded = vec![
            (
                "c1".to_string(),
                LiveRecordBody::Compaction(Box::new(version_1_record(vec![
                    live_input(1),
                    live_input(2),
                ]))),
            ),
            (
                "rw".to_string(),
                LiveRecordBody::Rewrite(Box::new(raw_rewrite_over(&[1, 2]))),
            ),
        ];
        match select_live_record(decoded, "prefix/") {
            Ok(LiveRecord::Existing { key, .. }) => assert_eq!(key, "rw"),
            other => panic!("expected the rewrite as the live record, got {other:?}"),
        }
    }

    /// Two version 1 records beside a rewrite that covers neither stay
    /// `MultipleLiveRecords`, with the rewrite among the live keys: one record
    /// shares an input with the rewrite and the other shares none.
    #[test]
    fn uncovered_version_1_records_are_still_multiple_live_records() {
        let decoded = vec![
            (
                "c1".to_string(),
                LiveRecordBody::Compaction(Box::new(version_1_record(vec![
                    live_input(1),
                    live_input(2),
                ]))),
            ),
            (
                "c3".to_string(),
                LiveRecordBody::Compaction(Box::new(version_1_record(vec![live_input(3)]))),
            ),
            (
                "rw".to_string(),
                LiveRecordBody::Rewrite(Box::new(raw_rewrite_over(&[1]))),
            ),
        ];
        match select_live_record(decoded, "prefix/") {
            Err(MaintainError::MultipleLiveRecords { mut live_keys, .. }) => {
                live_keys.sort();
                assert_eq!(live_keys, vec!["c1", "c3", "rw"]);
            }
            other => panic!("expected MultipleLiveRecords, got {other:?}"),
        }
    }

    const OUTPUTS_MINUS_ERASED: &str =
        "erasure: a rewrite's output is its inputs minus the erased records";

    /// The `rewrite-keeps-erased-records` mutant carries the erased subject into
    /// the output, which the counts-only conservation gate (output == input,
    /// nothing dropped) accepts. The output-content invariant, re-reading the
    /// published part, catches it: an erased sample is still served, so
    /// `RewriteOutputsAreInputsMinusErased` evaluates false. Isolated from other
    /// metrics rewrites by this run's content-addressed part key.
    #[tokio::test]
    async fn mutant_rewrite_keeps_erased_breaks_outputs_minus_erased() {
        let Some(_mutant) =
            crate::publish::tests::scoped_mutant("lifecycle/rewrite-keeps-erased-records")
        else {
            return;
        };
        let store = MemoryStore::new();
        seed(
            &store,
            1,
            vec![
                series("alpha", &[(11, 1.0), (21, 2.0)]),
                series("gamma", &[(31, 3.0)]),
            ],
        )
        .await;
        let pending = vec![PendingErasureRequest {
            request_key: "unused".to_string(),
            request: erasure_request(1, "alpha"),
        }];
        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite");
        assert!(
            matches!(outcome, ErasureRewriteOutcome::Rewritten { .. }),
            "{outcome:?}"
        );

        let record = read_rewrite_record(&store).await;
        let part_key =
            keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("part key");
        let found = crate::publish::tests::evaluations(OUTPUTS_MINUS_ERASED, &part_key);
        assert!(
            found.iter().any(|(held, _)| !held),
            "the output-content invariant must evaluate false under the mutant: {found:?}"
        );
    }

    /// Without the mutant, the erased subject is dropped, so the re-read output
    /// serves none of it and the property holds.
    #[tokio::test]
    async fn outputs_minus_erased_holds_when_the_subject_is_dropped() {
        if !crate::publish::tests::capturing() {
            return;
        }
        let store = MemoryStore::new();
        seed(
            &store,
            1,
            vec![
                series("delta", &[(12, 1.0), (22, 2.0)]),
                series("omega", &[(32, 9.0)]),
            ],
        )
        .await;
        let pending = vec![PendingErasureRequest {
            request_key: "unused".to_string(),
            request: erasure_request(2, "delta"),
        }];
        let clock = FixedClock::new(sealed_now_ns());
        let config = CompactorConfig::default();
        let mut memo = MaintainMemo::with_default_interval();
        let outcome = erasure_rewrite_bucket(
            &store,
            &clock,
            &config,
            &NoLeases,
            &bucket(),
            &pending,
            &mut memo,
        )
        .await
        .expect("rewrite");
        assert!(
            matches!(outcome, ErasureRewriteOutcome::Rewritten { .. }),
            "{outcome:?}"
        );

        let record = read_rewrite_record(&store).await;
        let part_key =
            keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("part key");
        let found = crate::publish::tests::evaluations(OUTPUTS_MINUS_ERASED, &part_key);
        assert!(!found.is_empty(), "the property is evaluated at publish");
        assert!(
            found.iter().all(|(held, _)| *held),
            "never false when the subject is dropped: {found:?}"
        );
    }
}
