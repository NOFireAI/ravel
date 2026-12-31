//! Storage abstraction the evaluator queries against (ADR-0006).
//!
//! `SeriesSource` is deliberately synchronous. The query engine
//! resolves a snapshot, prunes segments and series by matchers/time range,
//! and reads the matched pages into memory *before* handing anything to the
//! PromQL evaluator (docs/query-engine.md "Flow"): by the time `query` is
//! called, the window is already materialized as plain Rust structs, so
//! there is nothing left to await. A future streaming or Arrow-backed
//! engine can still implement this trait; only the materialization strategy
//! changes, not the contract.

use ravel_segment::merge::TemporalityRuns;
use ravel_types::{LabelSet, Sample};
use regex::Regex;

use crate::histogram::FloatHistogram;
use crate::hour_stats::{HourFault, HourSource};

/// One matched series: its label set and samples, with the temporality of each
/// sample ([`Self::temporality`]).
///
/// One series can hold cumulative and delta samples in one window (ADR-5698
/// decision 8). It is still one entry with one label set: its samples stay in
/// one vector sorted by timestamp, and at a timestamp holding both, the
/// cumulative sample comes before the delta one.
///
/// `samples` MUST be sorted ascending by [`Sample::ts_ns`]. Implementors are
/// responsible for the sort; the evaluator relies on it (binary search) and
/// does not re-sort.
///
/// Implementors SHOULD deliver at most one sample per `(series, ts)`, already
/// resolved under the normative commit total order (ADR-0010 §5:
/// `created_unix_ns`, `writer_epoch`, `writer_seq`, in-page index; greatest
/// `value.to_bits()` on a full tie). That resolution belongs upstream: in the
/// real pipeline the query engine's lazy k-way merge (docs/query-engine.md)
/// dedups to one sample per ts *before* building any `SeriesData`, because it
/// is the only layer that carries the commit provenance the total order ranks
/// on. A [`Sample`] here carries only `ts_ns` and `value`, so this surface
/// cannot reconstruct that order and does not define a competing one.
///
/// Should an implementor nonetheless pass raw duplicates, the evaluator
/// resolves them by the one component of the normative order the values alone
/// carry, greatest `value.to_bits()` (see `eval::pick_sample`), never by
/// vector position. That is defense-in-depth, not a second tiebreak rule: it
/// is the normative order's own final comparison, so it can never contradict
/// the deduped input the engine hands over.
///
/// That SHOULD is not a MUST: a source MAY deliver several samples with
/// equal `ts_ns` in one series when each is a distinct underlying record
/// rather than competing versions of one sample (ADR-1103 "PromQL over
/// logs": a log-derived series carries one sample per log line, and two
/// lines logged in the same nanosecond are two real samples, neither a
/// duplicate to resolve). For such a source, a range-vector function
/// receives every sample its window selects, with no dedup step anywhere
/// between the source and the function, and then applies its own defined
/// semantics to that slice: `count_over_time` counts records rather than
/// distinct timestamps, `sum_over_time`/`avg_over_time`/`min_over_time`/
/// `max_over_time`/`quantile_over_time` fold every one of them,
/// `last_over_time` selects one, and `absent_over_time` only asks whether
/// the window held any.
/// Instant selection still applies the tie rule above: `pick_sample` picks
/// one sample per series at the selected timestamp regardless of why the
/// samples it is choosing among share that timestamp, except that it does not
/// choose between a cumulative and a delta sample.
///
/// Regardless of which case applies, `samples` MUST be sorted ascending by
/// `ts_ns` by the time it reaches the evaluator (the sort MUST be stable
/// when duplicates are present, keeping equal-timestamp samples adjacent in
/// their original relative order): the evaluator's binary search assumes
/// this and does not re-sort.
#[derive(Debug, Clone, PartialEq)]
pub struct SeriesData {
    pub labels: LabelSet,
    pub samples: Vec<Sample>,
    temporality: TemporalityRuns,
}

impl SeriesData {
    /// A series none of whose samples is delta.
    pub fn cumulative(labels: LabelSet, samples: Vec<Sample>) -> Self {
        Self::with_temporality(labels, samples, TemporalityRuns::cumulative())
    }

    /// A series whose sample at index `i` has temporality `temporality.at(i)`.
    pub fn with_temporality(
        labels: LabelSet,
        samples: Vec<Sample>,
        temporality: TemporalityRuns,
    ) -> Self {
        SeriesData {
            labels,
            samples,
            temporality,
        }
    }

    /// Which samples are delta, by index into `samples`.
    pub fn temporality(&self) -> &TemporalityRuns {
        &self.temporality
    }

    /// This series with only the samples in `range`, each keeping its
    /// temporality. `range` must lie inside `samples`.
    pub fn slice(&self, range: std::ops::Range<usize>) -> Self {
        Self {
            labels: self.labels.clone(),
            temporality: self.temporality.slice(range.clone()),
            samples: self.samples[range].to_vec(),
        }
    }
}

/// One native-histogram sample: an event timestamp paired with a native
/// histogram value, the histogram counterpart of [`Sample`]
/// (`ravel_segment::HistogramSample` converted to the evaluator's float
/// working form). `value` is already the float model the evaluator
/// operates on; the read path converts integer histograms to float before
/// building these, exactly as Prometheus does before evaluation.
#[derive(Debug, Clone, PartialEq)]
pub struct HistogramSample {
    pub ts_ns: i64,
    pub value: FloatHistogram,
}

/// One matched native-histogram series: its label set and histogram samples,
/// the histogram counterpart of [`SeriesData`]. Kept a separate type,
/// and surfaced through a separate [`SeriesSource::query_histograms`] method,
/// rather than widening [`SeriesData`], so a scalar-only source implements
/// nothing for it.
///
/// `samples` MUST be sorted ascending by `ts_ns`, and a cumulative and a delta
/// histogram at one timestamp are ordered cumulative first, the same contract
/// [`SeriesData`] carries.
#[derive(Debug, Clone, PartialEq)]
pub struct HistogramSeriesData {
    pub labels: LabelSet,
    pub samples: Vec<HistogramSample>,
    temporality: TemporalityRuns,
}

impl HistogramSeriesData {
    /// A series none of whose samples is delta.
    pub fn cumulative(labels: LabelSet, samples: Vec<HistogramSample>) -> Self {
        Self::with_temporality(labels, samples, TemporalityRuns::cumulative())
    }

    /// A series whose sample at index `i` has temporality `temporality.at(i)`.
    pub fn with_temporality(
        labels: LabelSet,
        samples: Vec<HistogramSample>,
        temporality: TemporalityRuns,
    ) -> Self {
        HistogramSeriesData {
            labels,
            samples,
            temporality,
        }
    }

    /// Which samples are delta, by index into `samples`.
    pub fn temporality(&self) -> &TemporalityRuns {
        &self.temporality
    }

    /// This series with only the samples in `range`, each keeping its
    /// temporality. `range` must lie inside `samples`.
    pub fn slice(&self, range: std::ops::Range<usize>) -> Self {
        Self {
            labels: self.labels.clone(),
            temporality: self.temporality.slice(range.clone()),
            samples: self.samples[range].to_vec(),
        }
    }
}

/// Prometheus label-matcher operator. `Re`/`Nre` carry the compiled,
/// fully-anchored pattern (`^(?:value)$`, exactly Prometheus' own anchoring
/// rule) so matching never recompiles a regex per series.
#[derive(Debug, Clone)]
pub enum MatchOp {
    Eq,
    Ne,
    Re(Regex),
    Nre(Regex),
}

impl PartialEq for MatchOp {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (MatchOp::Eq, MatchOp::Eq) | (MatchOp::Ne, MatchOp::Ne) => true,
            (MatchOp::Re(a), MatchOp::Re(b)) | (MatchOp::Nre(a), MatchOp::Nre(b)) => {
                a.as_str() == b.as_str()
            }
            _ => false,
        }
    }
}

impl Eq for MatchOp {}

/// One label matcher. `value` is always the literal operand text as written
/// in the query (the raw pattern for `Re`/`Nre`, not modified by anchoring).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LabelMatcher {
    pub name: String,
    pub op: MatchOp,
    pub value: String,
}

/// A regex pattern failed to compile as a fully-anchored Prometheus matcher.
#[derive(Debug, thiserror::Error)]
#[error("invalid regex pattern {pattern:?}: {reason}")]
pub struct MatcherError {
    pub pattern: String,
    pub reason: String,
}

impl LabelMatcher {
    pub fn equal(name: impl Into<String>, value: impl Into<String>) -> Self {
        LabelMatcher {
            name: name.into(),
            op: MatchOp::Eq,
            value: value.into(),
        }
    }

    pub fn not_equal(name: impl Into<String>, value: impl Into<String>) -> Self {
        LabelMatcher {
            name: name.into(),
            op: MatchOp::Ne,
            value: value.into(),
        }
    }

    /// Compile `pattern` anchored exactly as Prometheus does
    /// (`^(?:pattern)$`), delegating to promql-parser's own matcher
    /// construction so directly-built matchers anchor identically to
    /// matchers parsed from query text (including its Go-repeat-escaping
    /// fallback for patterns like `a{3}` written the Go way).
    pub fn regex(
        name: impl Into<String>,
        pattern: impl Into<String>,
    ) -> Result<Self, MatcherError> {
        Self::compiled(
            name,
            pattern,
            promql_parser::parser::token::T_EQL_REGEX,
            MatchOp::Re,
        )
    }

    /// As [`LabelMatcher::regex`] but for `!~`.
    pub fn not_regex(
        name: impl Into<String>,
        pattern: impl Into<String>,
    ) -> Result<Self, MatcherError> {
        Self::compiled(
            name,
            pattern,
            promql_parser::parser::token::T_NEQ_REGEX,
            MatchOp::Nre,
        )
    }

    fn compiled(
        name: impl Into<String>,
        pattern: impl Into<String>,
        token: promql_parser::parser::token::TokenId,
        wrap: impl FnOnce(Regex) -> MatchOp,
    ) -> Result<Self, MatcherError> {
        let name = name.into();
        let pattern = pattern.into();
        let matcher =
            promql_parser::label::Matcher::new_matcher(token, name.clone(), pattern.clone())
                .map_err(|reason| MatcherError {
                    pattern: pattern.clone(),
                    reason,
                })?;
        match matcher.op {
            promql_parser::label::MatchOp::Re(re) | promql_parser::label::MatchOp::NotRe(re) => {
                Ok(LabelMatcher {
                    name,
                    op: wrap(re),
                    value: pattern,
                })
            }
            _ => Err(MatcherError {
                pattern,
                reason: "promql-parser did not return a regex match op".to_string(),
            }),
        }
    }
}

/// Errors from a `SeriesSource` backend. Deliberately coarse for now;
/// real backends (segment reads, catalog resolution) will refine this once
/// those layers land.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SourceError {
    #[error("series source error: {0}")]
    Backend(String),
    /// A raw read of a matcher set whose fetch was answered by an aggregation
    /// pushdown (ADR-0103): the source holds per-series counts for it and no
    /// samples, so an empty answer would be wrong rather than empty. The
    /// message names no label value.
    #[error("series source error: a selector fetched as a pushed aggregation has no raw samples")]
    PushedSelectorHasNoRawSource,
    /// An [`HourSource`] said yes and gave an answer that breaks its contract
    /// (ADR-0118). The evaluator does not read raw samples in its place, since
    /// they may not have been fetched.
    #[error("series source error: hour segments cannot answer the window: {0}")]
    Hours(#[from] HourFault),
}

/// Storage abstraction queried by [`crate::eval::Evaluator`]. See the module
/// doc for the synchronous-by-design rationale.
///
/// `Send + Sync` so implementations can be held behind an `Arc` and shared
/// across the concurrency-bounded segment fetches the query engine performs
/// per query (docs/query-engine.md), matching the same bound on this
/// workspace's other storage trait, `ObjectStoreBackend`.
pub trait SeriesSource: Send + Sync {
    /// Return every series matching all of `matchers`, with samples
    /// restricted to `window` (inclusive on both ends, matching
    /// [`ravel_types::TimeRange`]'s own contract).
    fn query(
        &self,
        matchers: &[LabelMatcher],
        window: ravel_types::TimeRange,
    ) -> Result<Vec<SeriesData>, SourceError>;

    /// Return every native-histogram series matching all of `matchers`, with
    /// samples restricted to `window`. Defaulted to empty so existing
    /// scalar-only sources (e.g. `ravel-query`'s `MergedSource`, which does
    /// not decode RSEG HIST_PAGES yet) need no change; a source that carries
    /// native histograms overrides it. A native-histogram series and a float
    /// series never share a `(series, ts)`: storage keeps a series' value kind
    /// fixed, so the evaluator can union the two result sets without a
    /// tiebreak.
    fn query_histograms(
        &self,
        _matchers: &[LabelMatcher],
        _window: ravel_types::TimeRange,
    ) -> Result<Vec<HistogramSeriesData>, SourceError> {
        Ok(Vec::new())
    }

    /// Return a precomputed per-series count for a `count_over_time` window,
    /// when this source already holds one (e.g. from a distributed
    /// aggregation-pushdown fetch, ADR-0103's amendment), letting the
    /// evaluator skip fetching and reducing raw samples entirely.
    ///
    /// `start_ns`/`end_ns` are the range function's own left-open window,
    /// passed verbatim as `count_over_time` computes it: `start_ns` is
    /// EXCLUSIVE and `end_ns` is INCLUSIVE, i.e. a sample counts iff
    /// `start_ns < ts_ns <= end_ns`. These are the raw PromQL window bounds
    /// ([`RangeWindow`](crate::functions::RangeWindow)'s own
    /// `start_ns`/`end_ns`), NOT a [`ravel_types::TimeRange`] (which is
    /// inclusive on both ends): an implementor computing a reduction start
    /// from `start_ns` must treat it as exclusive.
    ///
    /// An implementor that already holds an exact per-series count for this
    /// exact `(matchers, start_ns, end_ns)` returns `Some` with one
    /// `(labels, count)` entry per series that had a NONZERO count in-window.
    /// A series with a zero count in-window is ABSENT from the vec, never a
    /// `(labels, 0)` entry: this matches the raw evaluation path, which emits
    /// no output point for an empty window, so a caller composing this into a
    /// further aggregate (e.g. `count(count_over_time(...))`) never sees a
    /// phantom zero-valued series.
    ///
    /// A count has no temporality, so an implementor holding a delta sample of
    /// any matched series returns `None`: evaluation then reads the samples,
    /// and gives a window that holds both temporalities no value.
    ///
    /// `Ok(None)` means "no precomputed answer available for this call, fetch
    /// and reduce normally" and is the ONLY way to request the fallback; it
    /// is never used to mean "I tried and failed." `Err` is reserved for an
    /// implementor that attempted to serve a precomputed answer and hit a
    /// real fault. This distinction matters for a future populator: a
    /// pushdown-eligible query that silently falls back with no signal is the
    /// invisible-non-acceleration ADR-0103's amendment exists to avoid, so a
    /// real fault must stay distinguishable from "not applicable here" even
    /// though the caller's own fallback treats both identically for safety.
    ///
    /// The default `Ok(None)` makes every existing and future
    /// [`SeriesSource`] implementor that never overrides this method behave
    /// completely unchanged.
    fn query_precomputed_count(
        &self,
        _matchers: &[LabelMatcher],
        _start_ns: i64,
        _end_ns: i64,
    ) -> Result<Option<Vec<(LabelSet, u64)>>, SourceError> {
        Ok(None)
    }

    /// This source as one that answers range functions from hour segments
    /// (ADR-0118), or `None`, the default, when it only holds raw samples.
    ///
    /// The evaluator calls this at most once each time it evaluates a function
    /// call, and not inside a subquery. It does so before it looks at the call, so it should cost no
    /// more than a field read. With `None` nothing else changes. With `Some`,
    /// [`HourSource::hours`] is asked for the calls the exact acceleration
    /// matrix serves, and may still say no to each.
    fn hour_source(&self) -> Option<&dyn HourSource> {
        None
    }
}
