//! PromQL over logs (ADR-1103): answers a log selector -- a vector selector
//! whose `__name__` matcher equals one of the two reserved metric names --
//! from the logs signal, with one sample per matching log record.
//!
//! [`fetch_log_series`] and [`log_metric_of`] are called from
//! `engine.rs`'s `resolve_series_inner` (via `resolve_log_series_inner`) and
//! `QueryEngine::prefetch`'s log lane. This module itself stays
//! self-contained and has no dependency on `engine.rs`.
//!
//! # Bloom pruning of `__body__` matchers
//!
//! [`fetch_log_series`] extracts a literal from each `__body__` matcher
//! ([`body_prune_literal`]) that is a provable superset of the matcher --
//! true whenever the matcher itself is true of a body -- and pushes it as a
//! `Predicate::HasWord` content arm so the RLOG block bloom prunes blocks
//! before decode. The per-record `__body__` check ([`body_matches`]) still
//! runs on every decoded record exactly as before: the pushed word only
//! prunes, it never decides, so a body that survives the bloom but not the
//! matcher (`phrase_match` is true, `matches_str` is false) is dropped same
//! as always. An equality matcher's value extracts whole; an anchored regex
//! extracts the token-bounded mandatory literal run with the most
//! alphanumeric characters, or nothing when no such run exists (`.*word.*`,
//! any `+`-quantified pattern) -- token
//! matching is not a superset of substring matching, so those matchers are
//! left unpruned rather than risk dropping a matching row.
//!
//! # Plan-phase stream discovery
//!
//! ADR-1103 decision 2's cost model -- stream-label-set discovery "costs one
//! STREAM_DIR decode per candidate object, the same cost
//! [`LogSegmentFetcher::plan_segment`] already pays" -- is implemented
//! exactly, not approximated: [`LogSegmentFetcher::fetch_stream_dir`] decodes
//! the footer and the STREAM_DIR section only. Above
//! [`LogSegmentFetcher::plan_whole_object_bound`] it fetches the object's tail
//! and that section. At or below the bound it reads the object whole, BLOCKS
//! included, and the scan decodes those bytes without reading it again. This
//! module decodes each entry's stream-attrs blob once (cached by
//! [`LogStreamId`] across segments, so a stream another segment already
//! decoded from the same blob costs no further decode) and evaluates the
//! selector's stream-level matchers against the resulting label set, building an exact
//! `Predicate::StreamIn` naming every matching stream. A segment with at
//! least one matching stream is then scanned with the projected column set the
//! selector needs; a segment with none is pruned before any Scan-phase GET, and
//! what its plan read is dropped. At a fan-out above 1 a segment is read a
//! second time when the memory budget refused it, when it was stopped because
//! the matches of all segments together passed `max_samples`, or, at or below
//! the bound, when it had to wait for earlier ones to merge before its streams
//! could be matched ([`fetch_log_series`]).

use std::borrow::Cow;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::future::{Future, poll_fn};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::Poll;
use std::time::Instant;

use futures::stream::{FuturesOrdered, StreamExt};
use ravel_catalog::SegmentRef;
use ravel_logseg::columns::ColumnSelection;
use ravel_logseg::error::LogSegError;
use ravel_logseg::record::{
    FieldSel, Predicate, StreamAttrs, attr_value_to_string, decode_stream_attrs,
};
use ravel_promql::{LabelMatcher, MatchOp, SeriesData};
use ravel_types::logstream::{AttrValue, LogStreamId};
use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, TenantHash, TimeRange};
use tokio::sync::watch;

use crate::erasure::{ErasurePredicate, retain_unerased_log_records};
use crate::log_fetcher::{CarriedWholeObject, StreamDirRead};
use crate::phase_accounting::PhaseAccounting;
use crate::{ByteLimit, LogFetchError, LogQuery, LogSegmentFetcher, RequestLimit};

/// Reserved metric name for the log-lines series (ADR-1103 decision 1): one
/// sample per matching log record, value `1.0`.
pub const LOG_LINES_METRIC: &str = "ravel_log_lines";
/// Reserved metric name for the log-bytes series (ADR-1103 decision 1): one
/// sample per matching log record, value the record body's length in bytes.
pub const LOG_BYTES_METRIC: &str = "ravel_log_bytes";
/// Matcher-only pseudo-label for the record body (ADR-1103 decision 3).
/// Never appears in a returned label set and is never part of series
/// identity.
pub const BODY_MATCHER_LABEL: &str = "__body__";
/// The one per-record field that becomes a label (ADR-1103 decision 2 step 5).
pub const SEVERITY_LABEL: &str = "severity_text";

/// Which reserved log metric a selector named, and what its samples mean.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogMetric {
    /// `ravel_log_lines`: one sample per matching record, value `1.0`.
    Lines,
    /// `ravel_log_bytes`: one sample per matching record, value the record
    /// body's length in bytes.
    Bytes,
}

impl LogMetric {
    /// This metric's reserved name.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            LogMetric::Lines => LOG_LINES_METRIC,
            LogMetric::Bytes => LOG_BYTES_METRIC,
        }
    }

    /// Whether this metric's samples need the record body decoded. `Bytes`
    /// needs the body's length; `Lines` does not, unless a `__body__`
    /// matcher separately requires it (checked by the caller).
    #[must_use]
    pub fn needs_body(self) -> bool {
        matches!(self, LogMetric::Bytes)
    }
}

/// ADR-1103 decision 3: `Some` iff `matchers` holds a `__name__` matcher with
/// [`MatchOp::Eq`] whose value is a reserved log metric name. A regex or `!=`
/// on `__name__`, or no `__name__` matcher at all, is `None`: `{job="api"}`
/// keeps its Prometheus meaning over metrics, and
/// `{__name__=~"ravel_log.*"}` matches metrics only.
#[must_use]
pub fn log_metric_of(matchers: &[LabelMatcher]) -> Option<LogMetric> {
    let name_matcher = matchers.iter().find(|m| m.name == METRIC_NAME_LABEL)?;
    match &name_matcher.op {
        MatchOp::Eq if name_matcher.value == LOG_LINES_METRIC => Some(LogMetric::Lines),
        MatchOp::Eq if name_matcher.value == LOG_BYTES_METRIC => Some(LogMetric::Bytes),
        _ => None,
    }
}

fn is_label_name_start(c: char) -> bool {
    c.is_ascii_alphabetic() || c == '_'
}

fn is_label_name_continue(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// The metrics label-name rule (ADR-1103 decision 2 step 4, mirroring
/// `ravel_otlp::normalize::sanitize_label_name`): the first character must
/// match `[A-Za-z_]` and every later character `[A-Za-z0-9_]`; a disallowed
/// character is rewritten to `_` in place. Borrows `name` unchanged when it
/// is already clean.
#[must_use]
pub fn sanitize_label_name(name: &str) -> Cow<'_, str> {
    let mut chars = name.chars();
    let clean = match chars.next() {
        None => true,
        Some(c) => is_label_name_start(c) && chars.as_str().chars().all(is_label_name_continue),
    };
    if clean {
        return Cow::Borrowed(name);
    }
    let mut out = String::with_capacity(name.len());
    for (i, c) in name.chars().enumerate() {
        let ok = if i == 0 {
            is_label_name_start(c)
        } else {
            is_label_name_continue(c)
        };
        out.push(if ok { c } else { '_' });
    }
    Cow::Owned(out)
}

/// Pushes one first-writer-wins label (ADR-1103 decision 2): a candidate with
/// an empty value is dropped (treated as absent, matching
/// `ravel_otlp::normalize::push_checked`'s convention), and a name already
/// written by an earlier step -- or one that sanitizes to `severity_text` or
/// begins with `__` -- is dropped rather than overwriting.
fn push_first_writer_wins(
    labels: &mut Vec<Label>,
    seen: &mut std::collections::HashSet<String>,
    name: String,
    value: String,
) {
    if value.is_empty() || name.starts_with("__") || name == SEVERITY_LABEL {
        return;
    }
    if seen.insert(name.clone()) {
        labels.push(Label { name, value });
    }
}

/// ADR-1103 decision 2 steps 1-4: the label set built from a stream's
/// identity alone, with no `severity_text` (that is decision 2 step 5,
/// [`series_label_set`], since severity is per record, not per stream).
#[must_use]
pub fn stream_label_set(metric: LogMetric, stream: &StreamAttrs) -> LabelSet {
    let mut seen = std::collections::HashSet::new();
    let mut labels = Vec::new();

    // Step 1: __name__. Pushed directly, not through
    // `push_first_writer_wins`: that helper drops every `__`-prefixed name
    // to stop a resource attribute from spoofing a reserved label, but
    // `__name__` is the one dunder label this function is required to set.
    seen.insert(METRIC_NAME_LABEL.to_string());
    labels.push(Label {
        name: METRIC_NAME_LABEL.to_string(),
        value: metric.name().to_string(),
    });

    // Step 2: job/instance, exactly as the metrics ingest path derives them.
    // The three source attributes never also appear under their own names.
    let mut namespace = None;
    let mut service_name = None;
    let mut instance_id = None;
    for (k, v) in &stream.resource {
        match k.as_str() {
            "service.namespace" => namespace = Some(attr_value_to_string(v)),
            "service.name" => service_name = Some(attr_value_to_string(v)),
            "service.instance.id" => instance_id = Some(attr_value_to_string(v)),
            _ => {}
        }
    }
    if let Some(name) = service_name {
        let job = match namespace.as_deref() {
            Some(ns) if !ns.is_empty() => format!("{ns}/{name}"),
            _ => name,
        };
        push_first_writer_wins(&mut labels, &mut seen, "job".to_string(), job);
    }
    if let Some(id) = instance_id {
        push_first_writer_wins(&mut labels, &mut seen, "instance".to_string(), id);
    }

    // Step 3: OpenTelemetry-to-Prometheus scope compatibility names.
    if !stream.scope_name.is_empty() {
        push_first_writer_wins(
            &mut labels,
            &mut seen,
            "otel_scope_name".to_string(),
            stream.scope_name.clone(),
        );
    }
    if !stream.scope_version.is_empty() {
        push_first_writer_wins(
            &mut labels,
            &mut seen,
            "otel_scope_version".to_string(),
            stream.scope_version.clone(),
        );
    }
    let mut scope_attrs = stream.scope_attrs.clone();
    scope_attrs.sort_by(|a, b| a.0.cmp(&b.0));
    for (k, v) in &scope_attrs {
        if matches!(
            v,
            AttrValue::Bytes(_) | AttrValue::List(_) | AttrValue::Map(_)
        ) {
            continue;
        }
        let name = format!("otel_scope_{}", sanitize_label_name(k));
        push_first_writer_wins(&mut labels, &mut seen, name, attr_value_to_string(v));
    }

    // Step 4: every remaining resource attribute, sanitized, no allowlist.
    let mut resource = stream.resource.clone();
    resource.sort_by(|a, b| a.0.cmp(&b.0));
    for (k, v) in &resource {
        if matches!(
            k.as_str(),
            "service.namespace" | "service.name" | "service.instance.id"
        ) {
            continue;
        }
        if matches!(
            v,
            AttrValue::Bytes(_) | AttrValue::List(_) | AttrValue::Map(_)
        ) {
            continue;
        }
        let name = sanitize_label_name(k).into_owned();
        push_first_writer_wins(&mut labels, &mut seen, name, attr_value_to_string(v));
    }

    // `push_first_writer_wins` already de-duplicates by name, so `new` never
    // sees a repeat; `unwrap_or_default` (never `.expect`/`.unwrap`, per this
    // workspace's no-unwrap-in-production-paths rule) matches the fallback
    // `ravel_promql` itself uses at every other infallible `LabelSet::new`
    // call site (aggregate.rs, eval.rs, binop.rs).
    LabelSet::new(labels).unwrap_or_default()
}

/// ADR-1103 decision 2 step 5: `stream_labels` plus `severity_text` when the
/// record's severity text is non-empty. Empty severity means no label, not
/// an empty-valued one.
#[must_use]
pub fn series_label_set(stream_labels: &LabelSet, severity_text: &str) -> LabelSet {
    if severity_text.is_empty() {
        return stream_labels.clone();
    }
    let mut labels: Vec<Label> = stream_labels.iter().cloned().collect();
    labels.push(Label {
        name: SEVERITY_LABEL.to_string(),
        value: severity_text.to_string(),
    });
    LabelSet::new(labels).unwrap_or_default()
}

/// One log selector's request, resolved down to the inputs
/// [`fetch_log_series`] needs. `matchers` includes the `__name__` matcher;
/// [`fetch_log_series`] ignores it (the caller already used [`log_metric_of`]
/// to pick `metric`).
pub struct LogSeriesRequest<'a> {
    pub metric: LogMetric,
    pub matchers: &'a [LabelMatcher],
    /// Closed `[start_ns, end_ns]` event-time window.
    pub window: TimeRange,
    pub erasure: &'a [ErasurePredicate],
    /// Applied to the merged result. While segments are decoded it also limits
    /// the matches of all of them together, merged or not: the segment that is
    /// next to merge stops at its first match past what the merged ones leave
    /// of the limit, and any other one at its first match past the limit of
    /// the shared count (see [`fetch_log_series`]).
    pub max_samples: usize,
    /// Applied to the distinct label sets of the merged result, and to each
    /// segment's own while it is decoded. There is no count over the segments
    /// that are not merged yet: a series that two of them hold is one series.
    pub max_series: usize,
    /// How many segments are read at once; 0 reads as 1.
    pub fan_out: usize,
    /// Checked after each segment that issued a read is merged, in segment
    /// order, against what `accounting` holds at that moment. That figure
    /// includes the segments still in flight, so a query can overshoot the
    /// limit by up to `fan_out` segments' bytes and one second read, and a
    /// query over the limit can be refused at an earlier segment than a
    /// `fan_out` of 1 refuses it at. A query whose total is within the limit is
    /// not refused by it, and one that no other limit or error ends first is
    /// refused when its total is over it. The total includes second reads (see
    /// [`fetch_log_series`]). A query that passes `max_samples` is refused
    /// with or without them, but what they add can make this limit or
    /// `max_s3_requests` the one it is refused by.
    pub max_bytes_scanned: ByteLimit,
    /// Checked at the same point as `max_bytes_scanned`, with the same
    /// overshoot of up to `fan_out` segments' requests and one second read.
    pub max_s3_requests: RequestLimit,
    /// Checked before a segment starts and after each block it decodes.
    pub deadline: Option<Instant>,
}

/// The result of answering one log selector.
#[derive(Debug)]
pub struct LogSeriesOutput {
    pub series: Vec<SeriesData>,
    pub records_scanned: u64,
    pub segments_fetched: usize,
    pub segments_pruned: usize,
    /// Indexes into the `segments` slice this call was given, one per
    /// segment that reached a Scan-phase fetch (the same segments
    /// `segments_fetched` counts). A caller that runs several selectors over
    /// one slice unions these to get the set of segments any of them fetched.
    pub fetched_segments: Vec<usize>,
    /// Blocks the reader decoded, from its own per-object `ScanStats`, summed
    /// over every segment this call actually opened a scan for. Zero for a
    /// segment pruned before Scan-phase (no bloom/skip-index pruning to
    /// report, because nothing was opened).
    pub blocks_scanned: u64,
    /// Blocks the opened segments hold in total (`ScanStats::blocks_total`,
    /// fixed when each scan is built), summed the same way, so
    /// `blocks_total - blocks_scanned` is the count the bloom pruned.
    pub blocks_total: u64,
}

/// Errors [`fetch_log_series`] can return. Every arm is a typed budget or
/// fetch failure, never a panic on a malformed input.
#[derive(Debug, thiserror::Error)]
pub enum LogSeriesError {
    #[error("query matched {count} samples, exceeding the limit of {max}")]
    SamplesExceeded { count: usize, max: usize },
    #[error("query matched {count} series, exceeding the limit of {max}")]
    SeriesExceeded { count: usize, max: usize },
    #[error("query scanned {scanned} bytes, exceeding the budget of {max}")]
    BytesScannedExceeded { scanned: u64, max: u64 },
    #[error("query issued {requests} S3 requests, exceeding the budget of {max}")]
    RequestsExceeded { requests: u64, max: u64 },
    #[error("query exceeded its deadline")]
    DeadlineExceeded,
    #[error(transparent)]
    Fetch(#[from] LogFetchError),
    #[error("corrupt stream_attrs blob: {0}")]
    Decode(#[from] LogSegError),
    #[error("record's stream {stream_id:?} is not present in its segment's STREAM_DIR")]
    UnknownStream { stream_id: LogStreamId },
}

/// Every stream-level matcher (every matcher other than `__name__`,
/// `severity_text`, and `__body__`) evaluated against one stream's label
/// set with [`LabelMatcher::is_match`], PromQL's fully anchored regex
/// semantics.
fn stream_matchers(matchers: &[LabelMatcher]) -> Vec<&LabelMatcher> {
    matchers
        .iter()
        .filter(|m| {
            m.name != METRIC_NAME_LABEL && m.name != SEVERITY_LABEL && m.name != BODY_MATCHER_LABEL
        })
        .collect()
}

/// [`LabelMatcher::is_match`] evaluates a matcher against a [`LabelSet`];
/// `__body__` and the severity post-filters instead evaluate one matcher's
/// operator directly against a raw per-record string (the body, or
/// `severity_text`), so this mirrors its match arms without a `LabelSet`.
fn matches_str(m: &LabelMatcher, subject: &str) -> bool {
    match &m.op {
        MatchOp::Eq => m.value == subject,
        MatchOp::Ne => m.value != subject,
        MatchOp::Re(re) => re.is_match(subject),
        MatchOp::Nre(re) => !re.is_match(subject),
    }
}

/// Every `__body__` matcher (ADR-1103 decision 3): a matcher-only pseudo-label
/// evaluated per decoded record with no block-level pushdown. `matchers` must
/// come from [`body_matchers`], called on the full request matcher list --
/// `__body__` is filtered out of [`stream_matchers`]'s stream-level list, so
/// deriving this from that list instead silently drops every `__body__`
/// matcher and this function then evaluates over an empty slice.
fn body_matchers(matchers: &[LabelMatcher]) -> Vec<&LabelMatcher> {
    matchers
        .iter()
        .filter(|m| m.name == BODY_MATCHER_LABEL)
        .collect()
}

fn body_matches(matchers: &[&LabelMatcher], body: &str) -> bool {
    matchers.iter().all(|m| matches_str(m, body))
}

/// A literal that is a provable superset of `m` (ADR-1103 decision 3's
/// follow-up): for every body `b` where `matches_str(m, b)` is true,
/// `ravel_logseg::reader::phrase_match(b.as_bytes(), &literal)` is also true.
/// That property is the whole contract here -- a literal that fails it
/// silently drops matching rows once pushed as a bloom-pruning `HasWord`.
/// `None` means no such literal was proven; the caller must then skip bloom
/// pruning for `m` rather than push an unsound approximation.
fn body_prune_literal(m: &LabelMatcher) -> Option<String> {
    let literal = match &m.op {
        // A negated matcher's literal would invert the query.
        MatchOp::Ne | MatchOp::Nre(_) => return None,
        // Sound because the matching body IS `m.value`, whose token stream
        // trivially contains `m.value`'s own token stream as a contiguous
        // run.
        MatchOp::Eq => m.value.clone(),
        MatchOp::Re(_) => regex_prune_literal(&m.value)?,
    };
    // A literal with no alphanumeric character tokenizes to nothing: it is a
    // no-op arm (`bloom_arms` skips it, `phrase_match` returns true for it),
    // so declining it outright is simpler than pushing dead weight.
    if literal.chars().any(char::is_alphanumeric) {
        Some(literal)
    } else {
        None
    }
}

/// Strips at most one leading `^` and one trailing `$`. `None` if `^` or `$`
/// occurs anywhere else in `pattern` (an allowlist scanner: an unrecognized
/// anchor position yields no literal, not a guess).
fn strip_anchors(pattern: &str) -> Option<&str> {
    let mut s = pattern;
    if let Some(rest) = s.strip_prefix('^') {
        s = rest;
    }
    if let Some(rest) = s.strip_suffix('$') {
        s = rest;
    }
    if s.contains('^') || s.contains('$') {
        None
    } else {
        Some(s)
    }
}

/// Rejected outright: any of these makes the mandatory-literal-run analysis
/// below unsound or inapplicable. `+` is rejected on purpose, not merely
/// unhandled: a rule that kept a `+`-quantified character as part of a
/// mandatory run would be unsound against the tokenizer (`^a+$` extracts
/// `a`, but body `aa` satisfies the regex and tokenizes to the single token
/// `aa`, so `phrase_match(b"aa", "a")` is false and the pushed `HasWord`,
/// evaluated as an exact per-row filter, would drop a matching row).
const REJECTED_METACHARS: [char; 9] = ['|', '(', ')', '[', ']', '{', '}', '\\', '+'];

/// Splits `stripped` into maximal runs of mandatory literal characters: `.`
/// (wildcard) and any character immediately followed by `*` or `?`
/// (optional) end a run and contribute nothing. `None` if the pattern uses a
/// quantifier this scanner does not understand (two quantifier characters in
/// a row, or one with no preceding literal/wildcard).
fn literal_runs(chars: &[(usize, char)]) -> Option<Vec<(usize, usize)>> {
    let len = chars.len();
    let mut runs = Vec::new();
    let mut run_start: Option<usize> = None;
    let mut i = 0;
    while i < len {
        let c = chars[i].1;
        if c == '*' || c == '?' {
            return None;
        }
        let is_wildcard = c == '.';
        let quantified = i + 1 < len && matches!(chars[i + 1].1, '*' | '?');
        if quantified && i + 2 < len && matches!(chars[i + 2].1, '*' | '?') {
            return None;
        }
        if is_wildcard || quantified {
            if let Some(start) = run_start.take() {
                runs.push((start, i));
            }
        } else if run_start.is_none() {
            run_start = Some(i);
        }
        i += if quantified { 2 } else { 1 };
    }
    if let Some(start) = run_start.take() {
        runs.push((start, len));
    }
    Some(runs)
}

/// Trims `[start, end)` to the token-bounded core the tokenizer guarantees,
/// independently at each edge. An edge is already a boundary if the run sits
/// at the pattern's own edge (index 0, or the pattern's last character -- the
/// anchored match begins and ends there) or if the run's own first/last
/// character there is not alphanumeric (a literal separator is a boundary
/// regardless of what precedes or follows it in the pattern). Otherwise the
/// edge is unsafe -- what's adjacent in the pattern could be a wildcard that
/// matches an alphanumeric character -- and the partial token is dropped by
/// cutting back to the nearest non-alphanumeric character inside the run;
/// with none inside, the whole run carries no guaranteed boundary and is
/// dropped. `None` if trimming empties the run.
fn trim_run(
    chars: &[(usize, char)],
    start: usize,
    end: usize,
    len: usize,
) -> Option<(usize, usize)> {
    let left_safe = start == 0 || !chars[start].1.is_alphanumeric();
    let new_start = if left_safe {
        start
    } else {
        (start..end).find(|&j| !chars[j].1.is_alphanumeric())? + 1
    };

    let right_safe = end == len || !chars[end - 1].1.is_alphanumeric();
    let new_end = if right_safe {
        end
    } else {
        (start..end)
            .rev()
            .find(|&k| !chars[k].1.is_alphanumeric())?
    };

    if new_start < new_end {
        Some((new_start, new_end))
    } else {
        None
    }
}

/// The regex-literal-extraction allowlist scanner (ADR-1103 decision 3's
/// follow-up): anything it does not explicitly recognize yields `None`.
/// Among the trimmed candidate runs, picks the one with the most
/// alphanumeric characters (first wins a tie), and returns it only if it
/// holds at least one. Operates on `char_indices` throughout so a run is
/// always sliced out of `pattern` on a character boundary, never mid-byte.
fn regex_prune_literal(pattern: &str) -> Option<String> {
    let stripped = strip_anchors(pattern)?;
    if stripped.contains(|c: char| REJECTED_METACHARS.contains(&c)) {
        return None;
    }

    let chars: Vec<(usize, char)> = stripped.char_indices().collect();
    let len = chars.len();
    let runs = literal_runs(&chars)?;

    let mut best: Option<(usize, usize, usize)> = None;
    for (start, end) in runs {
        let Some((trimmed_start, trimmed_end)) = trim_run(&chars, start, end, len) else {
            continue;
        };
        let alnum_count = chars[trimmed_start..trimmed_end]
            .iter()
            .filter(|(_, c)| c.is_alphanumeric())
            .count();
        if alnum_count == 0 {
            continue;
        }
        let is_better = match best {
            Some((_, _, best_count)) => alnum_count > best_count,
            None => true,
        };
        if is_better {
            best = Some((trimmed_start, trimmed_end, alnum_count));
        }
    }

    let (start, end, _) = best?;
    let start_byte = chars[start].0;
    let end_byte = chars.get(end).map_or(stripped.len(), |(b, _)| *b);
    Some(stripped[start_byte..end_byte].to_string())
}

/// The first `severity_text` equality matcher, kept by index so
/// [`severity_postfilters`] can skip exactly that one matcher and evaluate
/// every other `severity_text` matcher -- including a second, third, ...
/// equality -- as a post-filter. PromQL selector matchers conjoin: a
/// selector naming `severity_text` twice must satisfy both, not just the
/// first.
fn severity_content_predicate(matchers: &[LabelMatcher]) -> Option<(usize, &LabelMatcher)> {
    matchers
        .iter()
        .enumerate()
        .find(|(_, m)| m.name == SEVERITY_LABEL && matches!(m.op, MatchOp::Eq))
}

/// Every `severity_text` matcher other than the one
/// [`severity_content_predicate`] pushed down (identified by index, not by
/// value or pointer, so a second matcher identical to the pushed-down one is
/// still evaluated rather than silently treated as already satisfied).
fn severity_postfilters(
    matchers: &[LabelMatcher],
    pushed_index: Option<usize>,
) -> Vec<&LabelMatcher> {
    matchers
        .iter()
        .enumerate()
        .filter(|(i, m)| m.name == SEVERITY_LABEL && Some(*i) != pushed_index)
        .map(|(_, m)| m)
        .collect()
}

fn bytes_scanned_exceeded(scanned: u64, max: ByteLimit) -> Option<LogSeriesError> {
    match max {
        ByteLimit::Bounded(max) if scanned > max => {
            Some(LogSeriesError::BytesScannedExceeded { scanned, max })
        }
        _ => None,
    }
}

fn requests_exceeded(requests: u64, max: RequestLimit) -> Option<LogSeriesError> {
    match max {
        RequestLimit::Bounded(max) if requests > max => {
            Some(LogSeriesError::RequestsExceeded { requests, max })
        }
        _ => None,
    }
}

fn deadline_exceeded(deadline: Option<Instant>) -> Option<LogSeriesError> {
    match deadline {
        Some(d) if Instant::now() >= d => Some(LogSeriesError::DeadlineExceeded),
        _ => None,
    }
}

/// One stream's label set and the blob it was decoded from.
struct CachedStream {
    blob: Vec<u8>,
    labels: LabelSet,
    /// The first segment, in segment order, known to hold `blob`.
    segment: usize,
}

/// Stream label sets by stream id, shared by every segment of one call, so a
/// stream that repeats across segments is decoded once.
#[derive(Default)]
struct StreamLabelCache(HashMap<LogStreamId, CachedStream>);

impl StreamLabelCache {
    /// The label set of `blob`, which segment `segment` holds for `stream_id`.
    /// A cached label set serves only an equal blob: segments plan in any
    /// order, so one served by id alone would let timing decide whether an
    /// undecodable blob is an error.
    fn labels(
        &mut self,
        metric: LogMetric,
        segment: usize,
        stream_id: LogStreamId,
        blob: Vec<u8>,
    ) -> Result<LabelSet, LogSegError> {
        if let Some(cached) = self.0.get_mut(&stream_id)
            && cached.blob == blob
        {
            cached.segment = cached.segment.min(segment);
            return Ok(cached.labels.clone());
        }
        let labels = stream_label_set(metric, &decode_stream_attrs(&blob)?);
        if self
            .0
            .get(&stream_id)
            .is_none_or(|cached| segment < cached.segment)
        {
            self.0.insert(
                stream_id,
                CachedStream {
                    blob,
                    labels: labels.clone(),
                    segment,
                },
            );
        }
        Ok(labels)
    }

    /// The label set a segment before `segment` holds for `stream_id`.
    fn labels_before(&self, segment: usize, stream_id: &LogStreamId) -> Option<&LabelSet> {
        self.0
            .get(stream_id)
            .filter(|cached| cached.segment < segment)
            .map(|cached| &cached.labels)
    }
}

/// One series of one segment's matches.
struct SegmentSeries {
    key: Vec<u8>,
    labels: LabelSet,
    samples: Vec<Sample>,
    /// How many of the segment's records matched before the one that opened
    /// this series.
    matches_before: usize,
}

/// How many samples one call holds: merged, finished and in flight together.
#[derive(Default)]
struct HeldSamples {
    now: AtomicUsize,
    #[cfg(test)]
    peak: AtomicUsize,
}

impl HeldSamples {
    fn get(&self) -> usize {
        self.now.load(Ordering::Relaxed)
    }

    fn add_one(&self) {
        let _before = self.now.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        self.peak.fetch_max(_before + 1, Ordering::Relaxed);
    }

    /// Drops `matches` and takes its samples out of the count.
    fn discard(&self, matches: SegmentMatches) {
        self.now.fetch_sub(matches.records, Ordering::Relaxed);
    }
}

/// How far the merge has got.
#[derive(Clone, Copy, Default)]
struct MergeProgress {
    /// How many segments are merged, which is the index of the next one.
    segments: usize,
    /// How many samples they had.
    samples: usize,
}

/// One segment's matching samples by series, in first-match order.
#[derive(Default)]
struct SegmentMatches {
    series: Vec<SegmentSeries>,
    index: HashMap<Vec<u8>, usize>,
    records: usize,
}

impl SegmentMatches {
    /// Adds one matching record and counts it in `held`. Fails at the first
    /// record that takes this segment past `max_series` by itself, or past
    /// `samples_left`, what the merged segments leave of `max_samples`. What was
    /// added before it, and the series it opened, stay for
    /// [`MergedMatches::merge`] to judge.
    fn push(
        &mut self,
        labels: LabelSet,
        sample: Sample,
        req: &LogSeriesRequest<'_>,
        samples_left: usize,
        held: &HeldSamples,
    ) -> Result<(), LogSeriesError> {
        let key = labels.iter().fold(Vec::new(), |mut acc, l| {
            acc.extend_from_slice(l.name.as_bytes());
            acc.push(0);
            acc.extend_from_slice(l.value.as_bytes());
            acc.push(0);
            acc
        });
        let at = match self.index.get(&key) {
            Some(&at) => at,
            None => {
                let at = self.series.len();
                self.index.insert(key.clone(), at);
                self.series.push(SegmentSeries {
                    key,
                    labels,
                    samples: Vec::new(),
                    matches_before: self.records,
                });
                if self.series.len() > req.max_series {
                    return Err(LogSeriesError::SeriesExceeded {
                        count: self.series.len(),
                        max: req.max_series,
                    });
                }
                at
            }
        };
        self.series[at].samples.push(sample);
        self.records += 1;
        held.add_one();
        if self.records > samples_left {
            return Err(LogSeriesError::SamplesExceeded {
                count: req.max_samples.saturating_add(1),
                max: req.max_samples,
            });
        }
        Ok(())
    }
}

/// The matches of every segment merged so far.
#[derive(Default)]
struct MergedMatches {
    series: HashMap<Vec<u8>, (LabelSet, Vec<Sample>)>,
    records: usize,
}

impl MergedMatches {
    /// Folds in the next segment in order. When both limits trip inside it,
    /// the error is the one its earlier record trips, as if the segments' records
    /// had been counted one by one.
    fn merge(
        &mut self,
        segment: SegmentMatches,
        req: &LogSeriesRequest<'_>,
    ) -> Result<(), LogSeriesError> {
        let samples_left = req.max_samples.saturating_sub(self.records);
        for s in segment.series {
            if s.matches_before > samples_left {
                break;
            }
            let count = self.series.len();
            match self.series.entry(s.key) {
                Entry::Occupied(mut slot) => slot.get_mut().1.extend(s.samples),
                Entry::Vacant(_) if count >= req.max_series => {
                    return Err(LogSeriesError::SeriesExceeded {
                        count: count + 1,
                        max: req.max_series,
                    });
                }
                Entry::Vacant(slot) => {
                    slot.insert((s.labels, s.samples));
                }
            }
        }
        if segment.records > samples_left {
            return Err(LogSeriesError::SamplesExceeded {
                count: req.max_samples.saturating_add(1),
                max: req.max_samples,
            });
        }
        self.records += segment.records;
        Ok(())
    }
}

/// What one segment's future hands to the merge. A failed segment keeps the
/// matches it had before `failure`: a limit that an earlier record trips wins
/// over it.
#[derive(Default)]
struct SegmentOutcome {
    matches: SegmentMatches,
    /// The segment got past the window check, so it may have issued a read.
    read: bool,
    /// The segment reached a Scan-phase fetch.
    scanned: bool,
    blocks_scanned: u64,
    blocks_total: u64,
    failure: Option<LogSeriesError>,
    /// The segment gave up its matches because all segments together passed
    /// `max_samples` before its turn to merge. It has to be read again.
    stopped: bool,
}

impl SegmentOutcome {
    fn refused_memory(&self) -> bool {
        matches!(
            self.failure,
            Some(LogSeriesError::Fetch(
                LogFetchError::FetchMemoryExhausted { .. }
            ))
        )
    }
}

/// One log selector, resolved to what every segment's future reads.
struct SegmentReader<'a> {
    fetcher: &'a LogSegmentFetcher,
    tenant_hash: TenantHash,
    req: &'a LogSeriesRequest<'a>,
    accounting: &'a PhaseAccounting,
    stream_ms: Vec<&'a LabelMatcher>,
    body_ms: Vec<&'a LabelMatcher>,
    /// A provable superset literal per extractable `__body__` matcher
    /// (ADR-1103 decision 3's follow-up): pushed as a bloom-pruning `HasWord`
    /// content arm, never in place of `body_matches`'s per-record check.
    body_words: Vec<String>,
    severity_eq: Option<&'a LabelMatcher>,
    severity_post: Vec<&'a LabelMatcher>,
    columns: ColumnSelection,
    stream_labels: Mutex<StreamLabelCache>,
    /// Changes only while no segment's future is being polled.
    merged: watch::Sender<MergeProgress>,
    held: HeldSamples,
    /// How many started segments are neither finished nor waiting for
    /// `merged`. Only these can hold object bytes or issue a GET.
    running: AtomicUsize,
}

impl<'a> SegmentReader<'a> {
    fn new(
        fetcher: &'a LogSegmentFetcher,
        tenant_hash: TenantHash,
        req: &'a LogSeriesRequest<'a>,
        accounting: &'a PhaseAccounting,
    ) -> Self {
        let body_ms = body_matchers(req.matchers);
        let body_words = body_ms
            .iter()
            .filter_map(|m| body_prune_literal(m))
            .collect();
        let severity_eq = severity_content_predicate(req.matchers);

        // Column selection: ts and stream_ref are implicit; severity_text always
        // (it is either a content predicate or a label/postfilter source); body
        // iff the metric or a __body__ matcher needs it; the record-attribute
        // columns any pending erasure predicate names (crates/ravel-sql/src/
        // logs_scan.rs:395-480's pattern -- resource/scope attrs cost nothing
        // extra, they live in STREAM_DIR, so only record-level erasure keys widen
        // the selection).
        let mut columns = ColumnSelection::fixed_only().with_severity_text();
        if req.metric.needs_body() || !body_ms.is_empty() {
            columns = columns.with_body();
        }
        for p in req.erasure {
            for (key, _) in p.matchers() {
                columns = columns.with_attr(key.clone());
            }
        }

        SegmentReader {
            fetcher,
            tenant_hash,
            req,
            accounting,
            stream_ms: stream_matchers(req.matchers),
            body_ms,
            body_words,
            severity_eq: severity_eq.map(|(_, m)| m),
            severity_post: severity_postfilters(req.matchers, severity_eq.map(|(i, _)| i)),
            columns,
            stream_labels: Mutex::new(StreamLabelCache::default()),
            merged: watch::Sender::new(MergeProgress::default()),
            held: HeldSamples::default(),
            running: AtomicUsize::new(0),
        }
    }

    /// [`Self::read`], counted in `running` from this call on, not from the
    /// first poll.
    fn start<'s>(
        &'s self,
        seg_idx: usize,
        seg_ref: &'s SegmentRef,
    ) -> impl Future<Output = SegmentOutcome> + use<'s, 'a> {
        self.running.fetch_add(1, Ordering::Relaxed);
        async move {
            let out = self.read(seg_idx, seg_ref).await;
            self.running.fetch_sub(1, Ordering::Relaxed);
            out
        }
    }

    async fn read(&self, seg_idx: usize, seg_ref: &SegmentRef) -> SegmentOutcome {
        let mut out = SegmentOutcome::default();
        out.failure = self.read_into(seg_idx, seg_ref, &mut out).await.err();
        if out.stopped {
            self.held.discard(std::mem::take(&mut out.matches));
        }
        out
    }

    fn stream_labels(&self) -> MutexGuard<'_, StreamLabelCache> {
        self.stream_labels
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The streams in `entries` the stream-level matchers select, in the order
    /// of `entries`, and their label sets.
    ///
    /// A blob that does not decode is an error only when no earlier segment
    /// holds a good one for the same stream, so the segment then waits until
    /// every earlier segment is merged. It holds no GET permit and no reserved
    /// bytes while it waits, and [`drain`] does not wait for it: a refused
    /// segment is read alone beside it, so bytes kept here could refuse a query
    /// that fits. `whole` is therefore dropped before the wait, and the scan
    /// reads the object again.
    async fn matching_streams(
        &self,
        seg_idx: usize,
        entries: Vec<(LogStreamId, Vec<u8>)>,
        whole: &mut Option<CarriedWholeObject>,
    ) -> Result<(Vec<LogStreamId>, HashMap<LogStreamId, LabelSet>), LogSegError> {
        let mut found = Vec::with_capacity(entries.len());
        {
            let mut cache = self.stream_labels();
            for (stream_id, blob) in entries {
                let labels = cache.labels(self.req.metric, seg_idx, stream_id, blob);
                found.push((stream_id, labels));
            }
        }
        if found.iter().any(|(_, labels)| labels.is_err()) {
            if self.merged.borrow().segments < seg_idx {
                *whole = None;
            }
            self.running.fetch_sub(1, Ordering::Relaxed);
            // Fails only once the sender is gone, and `self` holds it.
            let _ = self
                .merged
                .subscribe()
                .wait_for(|merged| merged.segments >= seg_idx)
                .await;
            self.running.fetch_add(1, Ordering::Relaxed);
            let cache = self.stream_labels();
            for (stream_id, labels) in &mut found {
                if labels.is_err()
                    && let Some(earlier) = cache.labels_before(seg_idx, stream_id)
                {
                    *labels = Ok(earlier.clone());
                }
            }
        }

        let mut matching = Vec::new();
        let mut matching_labels = HashMap::new();
        for (stream_id, labels) in found {
            let labels = labels?;
            if self.stream_ms.iter().all(|m| m.is_match(&labels)) {
                matching.push(stream_id);
                matching_labels.insert(stream_id, labels);
            }
        }
        Ok((matching, matching_labels))
    }

    async fn read_into(
        &self,
        seg_idx: usize,
        seg_ref: &SegmentRef,
        out: &mut SegmentOutcome,
    ) -> Result<(), LogSeriesError> {
        let req = self.req;
        if let Some(err) = deadline_exceeded(req.deadline) {
            return Err(err);
        }

        let seg_window = TimeRange {
            start_ns: seg_ref.min_event_ts_ns,
            end_ns: seg_ref.max_event_ts_ns,
        };
        if !req.window.overlaps(&seg_window) {
            return Ok(());
        }
        out.read = true;

        // (a) Plan phase: STREAM_DIR discovery (ADR-1103 decision 2). Above
        // the whole-object bound it fetches the tail and that section; at or
        // below it `whole` is the object, kept for the scan in (c).
        let StreamDirRead { entries, mut whole } = self
            .fetcher
            .fetch_stream_dir(seg_ref, self.tenant_hash, self.accounting.plan())
            .await?;
        let Some(entries) = entries else {
            return Ok(());
        };
        let (matching_streams, matching_labels) =
            self.matching_streams(seg_idx, entries, &mut whole).await?;

        // (b) If no stream matches, this segment is pruned: skip the scan
        // entirely.
        if matching_streams.is_empty() {
            return Ok(());
        }

        // (c) Scan phase: exact content predicates only (StreamIn, and
        // severity_text when the matcher is an equality); everything else is
        // a per-record filter after decode.
        let mut query = LogQuery::new(req.window.start_ns, req.window.end_ns)
            .with_content(Predicate::StreamIn(matching_streams))
            .with_erasure(req.erasure.to_vec());
        if let Some(m) = self.severity_eq {
            query = query.with_content(Predicate::Equals {
                field: FieldSel::SeverityText,
                value: AttrValue::Str(m.value.clone()),
            });
        }
        // One arm per extractable `__body__` matcher, never collapsed into
        // one: `__body__` matchers AND together (ADR-1103 decision 3), and
        // the conjunction of per-matcher supersets is itself a superset of
        // the conjunction. Bloom-prune only; `body_matches` below still
        // decides.
        for word in &self.body_words {
            query = query.with_content(Predicate::HasWord {
                field: FieldSel::Body,
                word: word.clone(),
            });
        }

        // Uncounted: `fetch_stream_dir` above recorded this object's open
        // under `plan`, where its footer was first decoded.
        let Some(mut scan) = self
            .fetcher
            .scan_carried_accounted_with_tenant_uncounted(
                seg_ref,
                self.tenant_hash,
                &query,
                &self.columns,
                whole,
                self.accounting.scan(),
            )
            .await?
        else {
            return Ok(());
        };
        out.scanned = true;

        while let Some(mut records) = scan.next_block_on_gate().await? {
            if let Some(err) = deadline_exceeded(req.deadline) {
                return Err(err);
            }
            // The query's `with_erasure` pre-filter sees per-record attributes
            // only; this is the authoritative ADR-0064 decision 2 exclusion
            // over the merged resource + scope + record view, run before any
            // record is counted into a series.
            retain_unerased_log_records(&mut records, req.erasure)?;
            // Nothing is awaited until the block is done, so this stays current.
            let merged = *self.merged.borrow();
            let is_next = merged.segments == seg_idx;
            let samples_left = req.max_samples.saturating_sub(merged.samples);
            for record in &records {
                if !self
                    .severity_post
                    .iter()
                    .all(|m| matches_str(m, &record.severity_text))
                {
                    continue;
                }
                if !body_matches(&self.body_ms, &record.body) {
                    continue;
                }
                if !is_next && self.held.get() >= req.max_samples {
                    out.stopped = true;
                    return Ok(());
                }

                // Every record surviving `Predicate::StreamIn` names a
                // stream from `matching_labels`: a record whose stream is
                // absent from the same segment's STREAM_DIR is corrupt input,
                // not a case to paper over with fabricated labels.
                let stream_labels = matching_labels.get(&record.stream_id).ok_or(
                    LogSeriesError::UnknownStream {
                        stream_id: record.stream_id,
                    },
                )?;
                let value = match req.metric {
                    LogMetric::Lines => 1.0,
                    LogMetric::Bytes => record.body.len() as f64,
                };
                out.matches.push(
                    series_label_set(stream_labels, &record.severity_text),
                    Sample {
                        ts_ns: record.ts_ns,
                        value,
                    },
                    req,
                    samples_left,
                    &self.held,
                )?;
            }
        }

        // Read after the drain loop above, not before: both counters grow as
        // blocks are decoded (docs/log-segment-format.md; reader.rs ScanStats).
        let scan_stats = scan.stats();
        out.blocks_scanned = u64::from(scan_stats.blocks_scanned);
        out.blocks_total = u64::from(scan_stats.blocks_total);
        Ok(())
    }
}

/// Polls `in_flight` until no segment in it is running, and returns the
/// outcomes that are next in order. What stays in it is a segment that waits
/// for an earlier one to merge, and the finished ones behind it.
async fn drain<F: Future<Output = SegmentOutcome>>(
    reader: &SegmentReader<'_>,
    in_flight: &mut FuturesOrdered<F>,
) -> VecDeque<SegmentOutcome> {
    let mut finished = VecDeque::new();
    poll_fn(|cx| {
        while let Poll::Ready(Some(segment)) = in_flight.poll_next_unpin(cx) {
            finished.push_back(segment);
        }
        // `running` falls only while `in_flight` is polled, so this check
        // cannot miss the change that ends the wait.
        if reader.running.load(Ordering::Relaxed) == 0 {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    finished
}

/// Answers one log selector by planning and scanning `segments`, up to
/// [`LogSeriesRequest::fan_out`] of them at once (ADR-1103 decision 4). See
/// the module doc for the Plan-phase stream discovery mechanism.
///
/// Segments finish in any order and are merged in the order of `segments`, so
/// the result, and which segment's error is returned, do not depend on the
/// fan-out or on timing. The exceptions are the deadline, the two accounting
/// limits (see [`LogSeriesRequest::max_bytes_scanned`]) and what other holders
/// of the memory budget leave free (below). The futures are polled by this
/// one, never spawned: returning an error or dropping this future drops the
/// segments in flight.
///
/// # Memory
///
/// Alive at once: the merged samples, the label sets and attribute blobs of
/// the distinct streams seen, and up to `fan_out` segments. A segment being
/// read holds its fetched object bytes, one decoded block and its matches so
/// far; one that waits for its turn to merge holds its matches only.
///
/// A segment at or below [`LogSegmentFetcher::plan_whole_object_bound`] holds
/// its whole object from its plan read to the end of its scan, under one
/// reservation made before the GET. It drops it at once when no stream matches,
/// and before it waits for earlier segments to merge because a stream attribute
/// blob does not decode. So at a `fan_out` of 8 at most eight such objects are
/// alive, each at most that bound long. A segment above the bound holds the
/// tail it planned from, and then the ranges its scan placed or, where the scan
/// crosses over to a whole read, the object.
///
/// At most `2 * max_samples + 1` samples are held at once, merged, finished and
/// in flight together, at any `fan_out`. A segment adds a match before its turn
/// to merge only while fewer than `max_samples` are held in total, so at most
/// `max_samples` of the unmerged ones were added that way. The merged samples
/// and those the next segment adds in its turn are at most `max_samples + 1`:
/// it stops at the first one that takes it past what the merged ones leave of
/// the limit. At a `fan_out` of 1 nothing is read before its turn and the bound
/// is `max_samples + 1`. It counts samples, not the spare capacity of their
/// vectors.
///
/// Series have no such shared bound: each segment in flight holds up to
/// `max_series + 1` label sets of its own beside the merged ones.
///
/// The object bytes are reserved against the fetcher's memory budget, which
/// refuses a reservation that does not fit and does not wait.
///
/// # Phases
///
/// For a segment at or below the bound, `plan` counts the whole read and the
/// object's wire bytes (or the cache hit that served it), and `scan` counts no
/// request, no wire byte and no cache lookup, only the object's length as
/// reused bytes. Above it `plan` counts the probe and, when the probe does not
/// hold it, the STREAM_DIR range, and `scan` counts what it reads. A segment
/// that dropped its object to wait is the exception: its scan reads the object
/// again, under `scan`.
///
/// # Second reads
///
/// At a `fan_out` above 1 a segment can be refused by the memory budget, or
/// stopped by the shared sample count before its turn to merge. At the turn of
/// the first such segment this starts no further one, waits until the ones in
/// flight hold no object bytes, and reads it again alone. From there on
/// segments are read one at a time, and only the refused and the stopped ones a
/// second time. So [`LogFetchError::FetchMemoryExhausted`] is returned when one
/// segment read alone does not fit beside what others hold of the budget, and
/// [`LogSeriesError::SamplesExceeded`] for the record that trips it at a
/// `fan_out` of 1. A second read starts over: the GETs it repeats, their bytes
/// and a repeated open are counted in `accounting` again, so both accounting
/// limits include them. They also include the read a segment repeats after it
/// dropped its object to wait.
pub async fn fetch_log_series(
    fetcher: &LogSegmentFetcher,
    tenant_hash: TenantHash,
    segments: &[SegmentRef],
    req: &LogSeriesRequest<'_>,
    accounting: &PhaseAccounting,
) -> Result<LogSeriesOutput, LogSeriesError> {
    let reader = SegmentReader::new(fetcher, tenant_hash, req, accounting);
    fetch_segments(&reader, segments).await
}

/// [`fetch_log_series`] with a reader that no segment was read with yet.
async fn fetch_segments(
    reader: &SegmentReader<'_>,
    segments: &[SegmentRef],
) -> Result<LogSeriesOutput, LogSeriesError> {
    let req = reader.req;
    let mut fan_out = req.fan_out.max(1);

    let mut merged = MergedMatches::default();
    let mut segments_pruned = 0usize;
    let mut fetched_segments: Vec<usize> = Vec::new();
    let mut blocks_scanned: u64 = 0u64;
    let mut blocks_total: u64 = 0u64;

    let mut waiting = segments.iter().enumerate();
    let mut in_flight = FuturesOrdered::new();
    // Outcomes that come before everything in `in_flight`.
    let mut finished: VecDeque<SegmentOutcome> = VecDeque::new();
    // The segments before this index were started at a fan-out above 1.
    let mut started_wide = 0usize;
    let mut seg_idx = 0usize;
    loop {
        // A finished segment counts until it is merged, so an early segment
        // that is slow cannot let finished ones pile up behind it.
        while finished.len() + in_flight.len() < fan_out
            && let Some((next_idx, seg_ref)) = waiting.next()
        {
            in_flight.push_back(reader.start(next_idx, seg_ref));
            if fan_out > 1 {
                started_wide = next_idx + 1;
            }
        }
        let next = match finished.pop_front() {
            Some(segment) => Some(segment),
            None => in_flight.next().await,
        };
        let Some(mut segment) = next else {
            break;
        };
        // A segment read alone is next to merge, so it is not stopped.
        if segment.stopped || (segment.refused_memory() && seg_idx < started_wide) {
            reader.held.discard(std::mem::take(&mut segment.matches));
            if fan_out > 1 {
                fan_out = 1;
                finished = drain(reader, &mut in_flight).await;
            }
            // `in_flight` is not polled during this read, and nothing in it is
            // running, so the read has this query's share of the budget alone.
            segment = reader.start(seg_idx, &segments[seg_idx]).await;
        }

        merged.merge(segment.matches, req)?;
        if let Some(err) = segment.failure {
            return Err(err);
        }
        if segment.scanned {
            fetched_segments.push(seg_idx);
        } else {
            segments_pruned += 1;
        }
        blocks_scanned += segment.blocks_scanned;
        blocks_total += segment.blocks_total;
        seg_idx += 1;
        reader.merged.send_replace(MergeProgress {
            segments: seg_idx,
            samples: merged.records,
        });

        // A pruned segment that read its stream directory is checked too:
        // otherwise whether the spend of the last ones counts would depend on
        // how far they had got when an earlier segment was merged.
        if segment.read {
            let spent = reader.accounting.snapshot().pooled();
            if let Some(err) = bytes_scanned_exceeded(spent.total_s3_bytes(), req.max_bytes_scanned)
            {
                return Err(err);
            }
            if let Some(err) = requests_exceeded(spent.total_s3_requests(), req.max_s3_requests) {
                return Err(err);
            }
        }
    }

    let mut out: Vec<(Vec<u8>, LabelSet, Vec<Sample>)> = merged
        .series
        .into_iter()
        .map(|(key, (labels, mut samples))| {
            // ADR-1103 decision 1: samples sharing a timestamp within a
            // series order by value bits ascending, not input order.
            samples.sort_by_key(|s| (s.ts_ns, s.value.to_bits()));
            (key, labels, samples)
        })
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));

    Ok(LogSeriesOutput {
        series: out
            .into_iter()
            .map(|(_, labels, samples)| SeriesData::cumulative(labels, samples))
            .collect(),
        records_scanned: merged.records as u64,
        segments_fetched: fetched_segments.len(),
        segments_pruned,
        fetched_segments,
        blocks_scanned,
        blocks_total,
    })
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    fn attrs(
        resource: &[(&str, AttrValue)],
        scope_name: &str,
        scope_version: &str,
        scope_attrs: &[(&str, AttrValue)],
    ) -> StreamAttrs {
        StreamAttrs {
            resource: resource
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
            scope_name: scope_name.to_string(),
            scope_version: scope_version.to_string(),
            scope_attrs: scope_attrs
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
        }
    }

    fn s(v: &str) -> AttrValue {
        AttrValue::Str(v.to_string())
    }

    // --- log_metric_of: routing table ---

    #[test]
    fn log_metric_of_routes_reserved_names() {
        let lines = [LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC)];
        assert_eq!(log_metric_of(&lines), Some(LogMetric::Lines));

        let bytes = [LabelMatcher::equal(METRIC_NAME_LABEL, LOG_BYTES_METRIC)];
        assert_eq!(log_metric_of(&bytes), Some(LogMetric::Bytes));
    }

    #[test]
    fn log_metric_of_none_without_name_matcher() {
        let ms = [LabelMatcher::equal("job", "api")];
        assert_eq!(log_metric_of(&ms), None);
    }

    #[test]
    fn log_metric_of_none_for_other_metric_name() {
        let ms = [LabelMatcher::equal(
            METRIC_NAME_LABEL,
            "http_requests_total",
        )];
        assert_eq!(log_metric_of(&ms), None);
    }

    #[test]
    fn log_metric_of_none_for_regex_name_matcher() {
        // The regex's own value is the exact literal `ravel_log_lines`, so a
        // `MatchOp::Eq`-only guard removed from `log_metric_of` would make
        // this pass under `=~` too; pinning it to the literal (rather than a
        // pattern like `ravel_log.*` the `MatchOp::Eq` guard trivially never
        // equals) is what makes the guard's removal fail this test.
        let ms = [LabelMatcher::regex(METRIC_NAME_LABEL, "ravel_log_lines").unwrap()];
        assert_eq!(log_metric_of(&ms), None);
    }

    #[test]
    fn log_metric_of_none_for_negated_name_matcher() {
        let ms = [LabelMatcher::not_equal(METRIC_NAME_LABEL, LOG_LINES_METRIC)];
        assert_eq!(log_metric_of(&ms), None);
    }

    // --- sanitize_label_name ---

    #[test]
    fn sanitize_label_name_borrows_when_already_clean() {
        assert_eq!(
            sanitize_label_name("service_name"),
            Cow::Borrowed("service_name")
        );
        assert_eq!(sanitize_label_name("_leading"), Cow::Borrowed("_leading"));
    }

    #[test]
    fn sanitize_label_name_rewrites_disallowed_chars() {
        assert_eq!(
            sanitize_label_name("service.name"),
            Cow::<str>::Owned("service_name".to_string())
        );
        assert_eq!(
            sanitize_label_name("k8s.pod-name"),
            Cow::<str>::Owned("k8s_pod_name".to_string())
        );
    }

    #[test]
    fn sanitize_label_name_rewrites_leading_digit() {
        assert_eq!(
            sanitize_label_name("2fast"),
            Cow::<str>::Owned("_fast".to_string())
        );
    }

    #[test]
    fn sanitize_label_name_empty_is_clean() {
        assert_eq!(sanitize_label_name(""), Cow::Borrowed(""));
    }

    // --- stream_label_set: label mapping ---

    #[test]
    fn stream_label_set_derives_job_from_namespace_and_name() {
        let a = attrs(
            &[
                ("service.namespace", s("payments")),
                ("service.name", s("api")),
                ("service.instance.id", s("i-1")),
            ],
            "",
            "",
            &[],
        );
        let labels = stream_label_set(LogMetric::Lines, &a);
        assert_eq!(labels.get(METRIC_NAME_LABEL), Some(LOG_LINES_METRIC));
        assert_eq!(labels.get("job"), Some("payments/api"));
        assert_eq!(labels.get("instance"), Some("i-1"));
        // Source attrs never also appear under their own sanitized names.
        assert_eq!(labels.get("service_namespace"), None);
        assert_eq!(labels.get("service_name"), None);
        assert_eq!(labels.get("service_instance_id"), None);
    }

    #[test]
    fn stream_label_set_job_without_namespace_is_bare_service_name() {
        let a = attrs(&[("service.name", s("api"))], "", "", &[]);
        let labels = stream_label_set(LogMetric::Lines, &a);
        assert_eq!(labels.get("job"), Some("api"));
    }

    #[test]
    fn stream_label_set_no_job_without_service_name() {
        let a = attrs(&[("service.namespace", s("payments"))], "", "", &[]);
        let labels = stream_label_set(LogMetric::Lines, &a);
        assert_eq!(labels.get("job"), None);
    }

    #[test]
    fn stream_label_set_otel_scope_names() {
        let a = attrs(&[], "libfoo", "1.2.3", &[("lib.tag", s("x"))]);
        let labels = stream_label_set(LogMetric::Lines, &a);
        assert_eq!(labels.get("otel_scope_name"), Some("libfoo"));
        assert_eq!(labels.get("otel_scope_version"), Some("1.2.3"));
        assert_eq!(labels.get("otel_scope_lib_tag"), Some("x"));
    }

    #[test]
    fn stream_label_set_empty_scope_name_and_version_produce_no_label() {
        let a = attrs(&[], "", "", &[]);
        let labels = stream_label_set(LogMetric::Lines, &a);
        assert_eq!(labels.get("otel_scope_name"), None);
        assert_eq!(labels.get("otel_scope_version"), None);
    }

    #[test]
    fn stream_label_set_remaining_resource_attrs_no_allowlist() {
        let a = attrs(
            &[("host.name", s("h1")), ("region", s("us-east"))],
            "",
            "",
            &[],
        );
        let labels = stream_label_set(LogMetric::Lines, &a);
        assert_eq!(labels.get("host_name"), Some("h1"));
        assert_eq!(labels.get("region"), Some("us-east"));
    }

    #[test]
    fn stream_label_set_dedups_by_sanitized_name_first_writer_wins() {
        // "host.name" and "host_name" both sanitize to "host_name"; whichever
        // sorts first in canonical byte order wins.
        let a = attrs(
            &[("host.name", s("dotted")), ("host_name", s("under"))],
            "",
            "",
            &[],
        );
        let labels = stream_label_set(LogMetric::Lines, &a);
        assert_eq!(labels.get("host_name"), Some("dotted"));
    }

    #[test]
    fn stream_label_set_drops_reserved_and_dunder_names() {
        let a = attrs(
            &[("__reserved__", s("x")), ("severity_text", s("y"))],
            "",
            "",
            &[],
        );
        let labels = stream_label_set(LogMetric::Lines, &a);
        assert_eq!(labels.get("__reserved__"), None);
        assert_eq!(labels.get("severity_text"), None);
    }

    #[test]
    fn stream_label_set_drops_empty_values() {
        let a = attrs(&[("empty", s(""))], "", "", &[]);
        let labels = stream_label_set(LogMetric::Lines, &a);
        assert_eq!(labels.get("empty"), None);
    }

    #[test]
    fn stream_label_set_excludes_bytes_list_map_values() {
        let a = attrs(
            &[
                ("blob", AttrValue::Bytes(vec![1, 2, 3])),
                ("tags", AttrValue::List(vec![s("a")])),
                ("nested", AttrValue::Map(vec![("k".into(), s("v"))])),
            ],
            "",
            "",
            &[],
        );
        let labels = stream_label_set(LogMetric::Lines, &a);
        assert_eq!(labels.get("blob"), None);
        assert_eq!(labels.get("tags"), None);
        assert_eq!(labels.get("nested"), None);
    }

    #[test]
    fn stream_label_set_stringifies_non_string_values() {
        let a = attrs(
            &[
                ("port", AttrValue::I64(8080)),
                ("ok", AttrValue::Bool(true)),
            ],
            "",
            "",
            &[],
        );
        let labels = stream_label_set(LogMetric::Lines, &a);
        assert_eq!(labels.get("port"), Some("8080"));
        assert_eq!(labels.get("ok"), Some("true"));
    }

    #[test]
    fn stream_label_set_bytes_metric_name() {
        let a = attrs(&[], "", "", &[]);
        let labels = stream_label_set(LogMetric::Bytes, &a);
        assert_eq!(labels.get(METRIC_NAME_LABEL), Some(LOG_BYTES_METRIC));
    }

    // --- series_label_set ---

    #[test]
    fn series_label_set_adds_severity_when_present() {
        let stream = stream_label_set(LogMetric::Lines, &attrs(&[], "", "", &[]));
        let series = series_label_set(&stream, "ERROR");
        assert_eq!(series.get(SEVERITY_LABEL), Some("ERROR"));
    }

    #[test]
    fn series_label_set_empty_severity_means_no_label() {
        let stream = stream_label_set(LogMetric::Lines, &attrs(&[], "", "", &[]));
        let series = series_label_set(&stream, "");
        assert_eq!(series.get(SEVERITY_LABEL), None);
        assert_eq!(series, stream);
    }

    // --- StreamLabelCache ---

    /// The cached label set is swapped for a marker, so a second decode of the
    /// same blob would show.
    #[test]
    fn stream_label_cache_decodes_an_equal_blob_once() {
        let blob = |name: &str| {
            ravel_logseg::stream_attrs_bytes(&[("k".to_string(), s(name))], "", "", &[])
        };
        let id = ravel_types::logstream::log_stream_id(&[("k".to_string(), s("v"))], "", "", &[]);
        let mut cache = StreamLabelCache::default();
        let decoded = cache.labels(LogMetric::Lines, 3, id, blob("v")).unwrap();
        assert_eq!(decoded.get("k"), Some("v"));

        let marker = stream_label_set(LogMetric::Lines, &attrs(&[("m", s("m"))], "", "", &[]));
        cache.0.get_mut(&id).unwrap().labels = marker.clone();
        assert_eq!(
            cache.labels(LogMetric::Lines, 1, id, blob("v")).unwrap(),
            marker
        );
        assert_eq!(cache.labels_before(1, &id), None);
        assert_eq!(cache.labels_before(2, &id), Some(&marker));

        let other = cache.labels(LogMetric::Lines, 2, id, blob("w")).unwrap();
        assert_eq!(other.get("k"), Some("w"), "another blob is not served");
        assert!(
            cache
                .labels(LogMetric::Lines, 2, id, vec![1, 0x80])
                .is_err()
        );
    }

    // --- SegmentReader ---

    /// Writes segment `i` of one stream, one record per entry of `severities`.
    async fn write_segment(
        store: &ravel_object_store::memory::MemoryStore,
        i: usize,
        severities: Vec<String>,
    ) -> SegmentRef {
        use ravel_object_store::{ObjectStoreBackend, PutOptions};

        let resource = [("service.name".to_string(), s("api"))];
        let mut writer = ravel_logseg::RlogWriter::new(
            ravel_logseg::RlogConfig {
                block_target_records: 3,
                ..Default::default()
            },
            ravel_logseg::writer::ObjectIdentity {
                tenant_hash: [7; 16],
                shard: 0,
                writer_id: [2; 16],
                writer_epoch: 1,
                writer_seq: 1,
            },
        );
        let start = i as i64 * 100;
        let records = severities.len();
        for (ts, severity_text) in (start..).zip(severities) {
            writer
                .push(ravel_logseg::LogRecord {
                    stream_id: ravel_types::logstream::log_stream_id(&resource, "", "", &[]),
                    stream_attrs: ravel_logseg::stream_attrs_bytes(&resource, "", "", &[]),
                    ts_ns: ts,
                    observed_ts_ns: ts,
                    severity_num: 9,
                    severity_text,
                    body: "ok".into(),
                    trace_id: None,
                    span_id: None,
                    flags: 0,
                    attrs: Vec::new(),
                })
                .unwrap();
        }
        let object = bytes::Bytes::from(writer.finish().unwrap());
        let seg_ref = SegmentRef {
            data_object_key: format!("logs/s{i:02}.rlog"),
            object_size: object.len() as u64,
            min_event_ts_ns: start,
            max_event_ts_ns: start + records as i64 - 1,
            ingest_hour_bucket: 0,
            sample_count: records as u64,
            series_count: 1,
            shard: 0,
            content_hash: [0; 32],
            writer_id: uuid::Uuid::from_u128(1),
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 0,
            level: ravel_catalog::SegmentLevel::L0,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            declared_column_stats: Default::default(),
        };
        store
            .put(&seg_ref.data_object_key, object, PutOptions::default())
            .await
            .unwrap();
        seg_ref
    }

    fn lines_request(matchers: &[LabelMatcher]) -> LogSeriesRequest<'_> {
        LogSeriesRequest {
            metric: LogMetric::Lines,
            matchers,
            window: TimeRange {
                start_ns: 0,
                end_ns: 1_000_000,
            },
            erasure: &[],
            max_samples: 100,
            max_series: 100,
            fan_out: 1,
            max_bytes_scanned: ByteLimit::Unlimited,
            max_s3_requests: RequestLimit::Unlimited,
            deadline: None,
        }
    }

    /// One segment of 30 records, each its own series, stops by itself one
    /// record past whichever limit it passes.
    #[tokio::test]
    async fn one_segment_stops_at_its_first_record_past_a_limit() {
        let store = std::sync::Arc::new(ravel_object_store::memory::MemoryStore::new());
        let severities = (0..30).map(|n| format!("S{n}")).collect();
        let seg_ref = write_segment(&store, 0, severities).await;
        let fetcher = LogSegmentFetcher::new(store);

        let matchers = [LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC)];
        for (max_samples, max_series, records, series) in
            [(100, 100, 30, 30), (4, 100, 5, 5), (100, 4, 4, 5)]
        {
            let req = LogSeriesRequest {
                max_samples,
                max_series,
                ..lines_request(&matchers)
            };
            let accounting = PhaseAccounting::new();
            let reader = SegmentReader::new(&fetcher, TenantHash([7; 16]), &req, &accounting);
            let out = reader.read(0, &seg_ref).await;
            assert_eq!(out.matches.records, records);
            assert_eq!(out.matches.series.len(), series);
            match out.failure {
                None => assert_eq!(records, 30),
                Some(LogSeriesError::SamplesExceeded { count: 5, max: 4 }) => {
                    assert_eq!(max_samples, 4);
                }
                Some(LogSeriesError::SeriesExceeded { count: 5, max: 4 }) => {
                    assert_eq!(max_series, 4);
                }
                Some(other) => panic!("unexpected failure {other:?}"),
            }
        }
    }

    /// Answers a request over segments of `counts` matches with segment 0 held
    /// back until the others can do no more. Returns the matches or the error,
    /// and the most samples held at once.
    async fn held_back(
        counts: &[usize],
        max_samples: usize,
        fan_out: usize,
    ) -> (Result<u64, LogSeriesError>, usize) {
        use ravel_object_store::fault::{FaultPlan, FaultStore, Occurrence, Op};

        let store = std::sync::Arc::new(ravel_object_store::memory::MemoryStore::new());
        let mut refs = Vec::new();
        for (i, &n) in counts.iter().enumerate() {
            refs.push(write_segment(&store, i, vec!["INFO".to_string(); n]).await);
        }
        let store = std::sync::Arc::new(FaultStore::new(store, FaultPlan::empty()));
        let first = Some(refs[0].data_object_key.clone());
        let gate = store.hold(Op::Get, first, Occurrence::Always);
        let fetcher = LogSegmentFetcher::new(store);
        let matchers = [LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC)];
        let req = LogSeriesRequest {
            max_samples,
            fan_out,
            ..lines_request(&matchers)
        };
        let accounting = PhaseAccounting::new();
        let reader = SegmentReader::new(&fetcher, TenantHash([7; 16]), &req, &accounting);
        let mut fetch = std::pin::pin!(fetch_segments(&reader, &refs));
        let out = loop {
            // Only segment 0 waits for the gate and nothing is spawned, so a
            // few polls take every other segment as far as it can go.
            let mut done = None;
            for _ in 0..8 {
                if let Poll::Ready(out) = futures::poll!(fetch.as_mut()) {
                    done = Some(out);
                    break;
                }
                tokio::task::yield_now().await;
            }
            if let Some(out) = done {
                break out;
            }
            assert_eq!(reader.running.load(Ordering::Relaxed), 1, "only segment 0");
            let held = gate.held();
            assert_eq!(held.len(), 1);
            assert!(gate.release(held[0]));
        };
        if let Ok(out) = &out {
            assert_eq!(reader.held.get() as u64, out.records_scanned);
        }
        let peak = reader.held.peak.load(Ordering::Relaxed);
        (out.map(|out| out.records_scanned), peak)
    }

    /// The samples held at once stay within `2 * max_samples + 1` at every
    /// fan-out, with segments that each fit the limit and pass it together, and
    /// reach it when the others fill the limit and segment 0 then passes it
    /// alone. At a fan-out of 1 a later segment stops at what is left.
    #[tokio::test]
    async fn samples_held_at_once_do_not_grow_with_the_fan_out() {
        for fan_out in [1usize, 2, 8, 16] {
            let (out, peak) = held_back(&[9; 16], 10, fan_out).await;
            assert!(
                matches!(
                    out,
                    Err(LogSeriesError::SamplesExceeded { count: 11, max: 10 })
                ),
                "fan_out {fan_out}: {out:?}"
            );
            let bound = if fan_out == 1 { 11 } else { 21 };
            assert!(peak <= bound, "fan_out {fan_out}: {peak} samples held");
            if fan_out == 1 {
                assert_eq!(peak, 11, "segment 1 stops at its second match");
            }

            let mut counts = [9; 16];
            (counts[0], counts[1]) = (15, 10);
            let (out, peak) = held_back(&counts, 10, fan_out).await;
            assert!(out.is_err(), "fan_out {fan_out}: {out:?}");
            assert_eq!(peak, bound, "fan_out {fan_out}");

            let (out, peak) = held_back(&[9; 16], 144, fan_out).await;
            assert_eq!((out.expect("fits"), peak), (144, 144), "fan_out {fan_out}");
        }
    }

    // --- matches_str ---

    #[test]
    fn matches_str_covers_all_ops() {
        let eq = LabelMatcher::equal(BODY_MATCHER_LABEL, "boom");
        assert!(matches_str(&eq, "boom"));
        assert!(!matches_str(&eq, "other"));

        let ne = LabelMatcher::not_equal(BODY_MATCHER_LABEL, "boom");
        assert!(!matches_str(&ne, "boom"));
        assert!(matches_str(&ne, "other"));

        let re = LabelMatcher::regex(BODY_MATCHER_LABEL, "^boo.*").unwrap();
        assert!(matches_str(&re, "boom"));
        assert!(!matches_str(&re, "other"));

        let nre = LabelMatcher::not_regex(BODY_MATCHER_LABEL, "^boo.*").unwrap();
        assert!(!matches_str(&nre, "boom"));
        assert!(matches_str(&nre, "other"));
    }

    // --- body_prune_literal ---

    #[test]
    fn body_prune_literal_declines_negated_matchers() {
        let ne = LabelMatcher::not_equal(BODY_MATCHER_LABEL, "needle alpha found");
        assert_eq!(body_prune_literal(&ne), None);

        let nre = LabelMatcher::not_regex(BODY_MATCHER_LABEL, "needle alpha found").unwrap();
        assert_eq!(body_prune_literal(&nre), None);
    }

    #[test]
    fn body_prune_literal_is_a_superset_of_its_matcher() {
        let cases: &[(LabelMatcher, &str)] = &[
            (
                LabelMatcher::equal(BODY_MATCHER_LABEL, "needle alpha found"),
                "needle alpha found",
            ),
            (
                LabelMatcher::equal(BODY_MATCHER_LABEL, "solo-exact-body"),
                "solo-exact-body",
            ),
            (
                LabelMatcher::regex(BODY_MATCHER_LABEL, "^needle alpha$").unwrap(),
                "needle alpha",
            ),
            (
                LabelMatcher::regex(BODY_MATCHER_LABEL, ".*needle.*").unwrap(),
                "needles-only",
            ),
            (
                LabelMatcher::regex(BODY_MATCHER_LABEL, "id=needle;.*").unwrap(),
                "id=needle;rest",
            ),
            (
                LabelMatcher::equal(BODY_MATCHER_LABEL, "Needle Alpha"),
                "Needle Alpha",
            ),
        ];
        for (m, body) in cases {
            assert!(
                matches_str(m, body),
                "fixture bug: {body:?} does not match {m:?}"
            );
            if let Some(lit) = body_prune_literal(m) {
                assert!(
                    ravel_logseg::reader::phrase_match(body.as_bytes(), &lit),
                    "literal {lit:?} extracted from {m:?} does not phrase_match body {body:?}"
                );
            }
        }
    }

    #[test]
    fn body_prune_literal_pattern_subset() {
        let cases: &[(&str, Option<&str>)] = &[
            ("needle alpha found", Some("needle alpha found")),
            ("^needle alpha$", Some("needle alpha")),
            (".*needle.*", None),
            ("needle.*", None),
            (".*needle", None),
            ("needle .*", Some("needle ")),
            (".* needle", Some(" needle")),
            ("id=needle;.*", Some("id=needle;")),
            ("nee.le", None),
            ("a|b", None),
            ("[abc]needle", None),
            ("\\dneedle", None),
            ("(ab)needle", None),
            ("a*?needle", None),
            ("needle$x", None),
            ("^a+$", None),
            ("a+needle", None),
            ("^ab+c$", None),
            // A multi-byte character sitting at a run edge: the literal `;`
            // ends the run before the wildcard, so the run keeps `é` intact
            // and the byte-offset slice must land on its boundary, not
            // mid-codepoint.
            ("café;.*", Some("café;")),
        ];
        for (pattern, want) in cases {
            assert_eq!(
                regex_prune_literal(pattern),
                want.map(str::to_string),
                "pattern {pattern:?}"
            );
        }
    }

    #[test]
    fn body_prune_literal_plus_bug_would_drop_a_matching_row() {
        // The `+` rejection exists because keeping a `+`-quantified char in a
        // mandatory run is unsound: `^a+$` would otherwise extract `a`, but
        // body "aa" satisfies the regex and tokenizes to the single token
        // "aa", so `phrase_match(b"aa", "a")` is false. Declining extraction
        // (None) leaves the per-record regex check as the sole filter, which
        // still matches "aa" correctly.
        let m = LabelMatcher::regex(BODY_MATCHER_LABEL, "^a+$").unwrap();
        assert!(matches_str(&m, "aa"));
        assert_eq!(body_prune_literal(&m), None);

        let m = LabelMatcher::regex(BODY_MATCHER_LABEL, "a+needle").unwrap();
        assert!(matches_str(&m, "aaneedle"));
        assert_eq!(body_prune_literal(&m), None);
    }
}
