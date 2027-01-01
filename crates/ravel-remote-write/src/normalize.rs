//! Normalization from the version-blind [`ResolvedRequest`] into Ravel's
//! canonical metric point representation (ADR-0015).
//!
//! Unlike `ravel_otlp::normalize`, this module never sanitizes a label name
//! or metric name: Remote Write payloads are already in the Prometheus data
//! model, and mutating them would silently alias a series relative to what
//! the sender believes it wrote. Every check here is validation, not
//! mutation.
//!
//! Every entry point takes the tenant's resolved
//! [`TenantRules`](ravel_ipcrypt::rules::TenantRules) as a required parameter
//! (ADR-2993 decision 3). [`resolve_series_identity`] encrypts a label's value
//! in place, in [`resolve_series_identity`]'s label-building loop, before the
//! value-length limit is checked and before [`SeriesId::compute`] runs, so
//! series identity, size limits, and encoding all see the stored
//! (possibly-encrypted) bytes. An exemplar's kept labels are encrypted the
//! same way in [`build_exemplar`]. A rule is matched by the label name
//! sanitized with the OTLP label sanitizer
//! (`ravel_otlp::normalize::apply_ipcrypt_as_sent`), the same form every
//! other surface matches under, so a sender writing `client.address` and one
//! writing `client_address` are both covered by a rule on `client.address`.
//! The sanitized name exists only for that lookup, built on the stack for a
//! name of up to 256 characters (a longer one allocates a copy): the
//! stored label keeps the name as received, so this is still validation, not
//! mutation. An empty configured rule set
//! ([`TenantRules::none`](ravel_ipcrypt::rules::TenantRules::none)) produces
//! byte-identical output to the pre-ADR-2993 code path.
//!
//! Per RW convention, a label with an empty value is treated as absent and
//! dropped before duplicate-name and length checks run; this is expected
//! Prometheus behavior (used by classic senders to signal "no value"), not
//! a leniency this crate invented.
//!
//! Values pass through as raw `f64` bit patterns, so the Prometheus stale
//! marker (a specific NaN payload) round-trips unchanged: to the storage
//! layer it is an ordinary sample.
//!
//! Exemplars are admitted since ADR-0047 gave them an RSEG section and a
//! per-series admission cap. Remote Write carries no trace-id or span-id
//! field, so the conventional `trace_id`/`span_id` labels are decoded from hex
//! into the fixed-size ids [`ravel_types::Exemplar`] holds and the remaining
//! labels become that exemplar's filtered attributes. A label whose hex does
//! not decode is not an error: the id stays all-zero ("absent") and the label
//! survives as an ordinary attribute.
//!
//! Native `Histogram` messages are admitted since RSEG v5 gave them durable
//! storage (ADR-0017). Their wire shape is
//! close to the storage model's but not identical: integer bucket sides
//! arrive as deltas and are accumulated to the absolute counts storage
//! holds, and every structural rule the RSEG v5 writer or reader enforces is
//! re-checked here so an accepted point can never fail either (see
//! [`build_histogram_value`]). Shapes the writer would store but Prometheus
//! refuses to build are rejected on top of those: a `zero_threshold` that is
//! NaN, infinite, or negative, and a custom-buckets histogram
//! (`schema == -53`) carrying negative spans, a non-zero `zero_threshold`, or
//! a non-zero `zero_count`.

use std::sync::Arc;

use ravel_ipcrypt::rules::TenantRules;
use ravel_ipcrypt::tally::IpcryptTally;
use ravel_otlp::normalize::{
    NormalizedExemplar, NormalizedHistogramPoint, NormalizedPoint, apply_ipcrypt_as_sent,
    zero_threshold_is_admissible,
};
use ravel_otlp::{IngestLimits, Rejection};
use ravel_segment::{
    HistogramCounts, HistogramSample, HistogramSpan, HistogramValue, ResetHint as SegResetHint,
};
use ravel_types::{
    Exemplar, ExemplarCap, Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, TenantId,
};

use crate::resolved::{
    ResolvedCount, ResolvedExemplar, ResolvedHistogram, ResolvedRequest, ResolvedSample,
    ResolvedSeries, ResolvedSpan,
};

/// Exemplar label name a Remote Write sender uses to carry a trace id
/// (`io/prometheus/write/v2/types.proto` names it as a best practice, and it
/// is the key Grafana's exemplar-to-trace link reads; ADR-0047 decision 4
/// serves it back under the same name).
const TRACE_ID_LABEL: &str = "trace_id";

/// Exemplar label name for a span id, by the same convention as
/// [`TRACE_ID_LABEL`].
const SPAN_ID_LABEL: &str = "span_id";

/// Why a Remote Write series or sample was not admitted.
///
/// `Otlp` wraps the semantics [`ravel_otlp::Rejection`] already defines
/// (label/timestamp/limit validation is identical to OTLP's) rather than
/// redefining them; `count` carries how many resolved data points (samples
/// plus native-histogram entries) this rejection accounts for, since a
/// single RW series can hold many points behind one label-validation
/// failure, unlike `Rejection`'s own per-variant count fields, which are
/// sized for OTLP's per-metric or per-resource grouping.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RwRejection {
    #[error("{reason} (rejecting {count} point(s))")]
    Otlp { reason: Rejection, count: usize },

    #[error("label name is empty (rejecting {count} point(s))")]
    EmptyLabelName { count: usize },

    #[error(
        "native histogram schema {schema} is below the -53 custom-buckets sentinel, which no bucket layout defines"
    )]
    NativeHistogramSchemaUnsupported { schema: i32 },

    #[error(
        "native histogram count and zero_count disagree about integer vs float: a histogram sample is all-integer or all-float, never mixed"
    )]
    NativeHistogramCountKindMixed,

    #[error(
        "native histogram carries {kind} counts but the bucket arrays for the other count kind are populated"
    )]
    NativeHistogramBucketEncodingMixed { kind: &'static str },

    #[error("native histogram bucket span has zero length")]
    NativeHistogramSpanLengthZero,

    #[error(
        "native histogram has {buckets} bucket count(s) on the {side} side but its spans cover {expected}"
    )]
    NativeHistogramBucketCountLenMismatch {
        side: &'static str,
        buckets: usize,
        expected: u64,
    },

    #[error("native histogram bucket delta sequence leaves an absolute count outside u64")]
    NativeHistogramDeltaOutOfRange,

    #[error(
        "native histogram custom_values must be non-empty and strictly ascending when schema == -53, and absent otherwise"
    )]
    NativeHistogramCustomValuesMismatch,

    /// Carries the bit pattern rather than the `f64` so this enum keeps its
    /// `Eq`, and so a NaN rejection compares equal to itself in a test (NaN
    /// is not `==` NaN).
    #[error(
        "native histogram zero_threshold is {}, which is not a finite value at or above zero",
        f64::from_bits(*.zero_threshold_bits)
    )]
    NativeHistogramZeroThresholdInvalid { zero_threshold_bits: u64 },

    #[error(
        "native histogram with the -53 custom-buckets schema carries {count} negative span(s); a custom-bucket histogram has no negative side"
    )]
    NativeHistogramCustomBucketsNegativeSpans { count: usize },

    /// Carries the bit pattern for the same reason
    /// [`RwRejection::NativeHistogramZeroThresholdInvalid`] does.
    #[error(
        "native histogram with the -53 custom-buckets schema has zero_threshold {}, which is not zero; a custom-bucket histogram has no zero bucket to size",
        f64::from_bits(*.zero_threshold_bits)
    )]
    NativeHistogramCustomBucketsZeroThreshold { zero_threshold_bits: u64 },

    /// `zero_count_bits` is the raw `u64` for an integer count and the IEEE
    /// bit pattern for a float one, so the variant keeps its `Eq` and a NaN
    /// `zero_count` compares equal to itself in a test.
    #[error(
        "native histogram with the -53 custom-buckets schema carries a non-zero {kind} zero_count; a custom-bucket histogram has no zero bucket to count into"
    )]
    NativeHistogramCustomBucketsZeroCount {
        kind: &'static str,
        zero_count_bits: u64,
    },

    /// A custom bound that is not finite. Prometheus' `checkHistogramCustomBounds`
    /// refuses these as `ErrHistogramCustomBucketsInfinite`: the final `+Inf`
    /// bucket is implicit and must not be written into `CustomValues`. A lone
    /// NaN reaches here too, because the strictly-ascending check is vacuous
    /// over a one-element list.
    #[error(
        "custom bucket bound with bit pattern {bound_bits:#018x} is not finite, which the -53 custom-buckets schema does not define"
    )]
    NativeHistogramCustomBucketsNonFinite { bound_bits: u64 },

    /// More positive buckets than the boundary list can name. Prometheus'
    /// `checkHistogramCustomBounds` refuses this as
    /// `ErrHistogramCustomBucketsMismatch` ("custom bounds are too few"): `n`
    /// bounds define at most `n + 1` buckets, the last being the implicit
    /// `+Inf` one.
    #[error(
        "{buckets} positive bucket(s) under the -53 custom-buckets schema need at least {} custom bound(s), but only {bounds} were sent",
        buckets.saturating_sub(1)
    )]
    NativeHistogramCustomBucketsTooFew { buckets: u64, bounds: usize },

    #[error(
        "native histogram count is smaller than its zero_count or than the sum of its bucket counts, which the segment format's reader would reject as corrupted"
    )]
    NativeHistogramCountInconsistent,

    #[error("sample timestamp in milliseconds overflows nanosecond conversion")]
    TimestampOverflow,
}

impl RwRejection {
    /// Number of underlying resolved data points this rejection accounts
    /// for; mirrors [`Rejection::rejected_count`] for the RW surface.
    pub fn rejected_count(&self) -> usize {
        match self {
            RwRejection::Otlp { count, .. } => *count,
            RwRejection::EmptyLabelName { count } => *count,
            RwRejection::NativeHistogramSchemaUnsupported { .. }
            | RwRejection::NativeHistogramCountKindMixed
            | RwRejection::NativeHistogramBucketEncodingMixed { .. }
            | RwRejection::NativeHistogramSpanLengthZero
            | RwRejection::NativeHistogramBucketCountLenMismatch { .. }
            | RwRejection::NativeHistogramDeltaOutOfRange
            | RwRejection::NativeHistogramCustomValuesMismatch
            | RwRejection::NativeHistogramZeroThresholdInvalid { .. }
            | RwRejection::NativeHistogramCustomBucketsNegativeSpans { .. }
            | RwRejection::NativeHistogramCustomBucketsZeroThreshold { .. }
            | RwRejection::NativeHistogramCustomBucketsZeroCount { .. }
            | RwRejection::NativeHistogramCustomBucketsNonFinite { .. }
            | RwRejection::NativeHistogramCustomBucketsTooFew { .. }
            | RwRejection::NativeHistogramCountInconsistent
            | RwRejection::TimestampOverflow => 1,
        }
    }
}

/// Result of normalizing one resolved Remote Write request.
#[derive(Debug, Clone, PartialEq)]
pub struct RwNormalizeOutput {
    pub points: Vec<NormalizedPoint>,
    /// Native histogram samples admitted as [`NormalizedHistogramPoint`]s,
    /// carried separately from scalar `points` (matching the OTLP surface's
    /// split). Its length equals `histograms_written`, which the RW2
    /// histograms-written stats header reports.
    pub histogram_points: Vec<NormalizedHistogramPoint>,
    pub rejected: Vec<RwRejection>,
    /// Native histogram samples admitted and written, which is what the RW2
    /// histograms-written stats header reports. Nonzero because RSEG v5 gives
    /// native histograms durable storage.
    pub histograms_written: usize,
    /// Native histogram samples seen and rejected (a subset of `rejected`'s
    /// point count; broken out because the RW stats surface reports it as
    /// its own header, distinct from the generic rejected-sample count).
    pub histograms_dropped: usize,
    /// Exemplars dropped rather than carried, and why they can be dropped at
    /// all: the per-series admission cap (ADR-0047 decision 2) keeps at most
    /// one exemplar per series per window, and this counts the ones it turned
    /// away, plus the ones whose own timestamp failed the same event-time
    /// bounds a sample's must pass, plus every exemplar on a series whose
    /// label set was rejected outright (that series has no `SeriesId` to
    /// attach an exemplar to).
    ///
    /// It no longer means "every exemplar, always". Exemplars the cap admits
    /// leave through [`normalize_with_exemplars`] as
    /// [`ravel_otlp::normalize::NormalizedExemplar`]s and are not counted
    /// here. (Until ADR-0047 this counted every exemplar in the request and
    /// cited ADR-0017's deferral of exemplar storage as the reason; that
    /// deferral is over, and RSEG v6 has an `EXEMPLARS` section.)
    ///
    /// A caller that uses the [`normalize_resolved`] wrapper rather than
    /// [`normalize_with_exemplars`] has nowhere to put admitted exemplars, so
    /// for that caller an admitted exemplar is neither stored nor counted
    /// here; see [`normalize_resolved`].
    pub exemplars_dropped: usize,
    /// Metric metadata entries accepted-and-dropped: Ravel has no
    /// metric-metadata store yet (ADR-0015).
    pub metadata_dropped: usize,
    /// Created/start timestamps accepted-and-dropped. Always 0 for RW1:
    /// `prometheus.Sample` has no such field on the wire; RW2's
    /// `Sample.start_timestamp` and `Histogram.start_timestamp` populate
    /// [`ResolvedRequest::created_timestamps_count`], which this mirrors.
    pub created_timestamps_dropped: usize,
    /// Per-(variant, outcome) counts of the rule-matched values this call
    /// returns for storage (ADR-2993 decision 3): each `TimeSeries`' matched
    /// label values once if any of its samples or histograms is kept, and,
    /// from [`normalize_with_exemplars`] only, an exemplar's if the exemplar
    /// cap admits it. [`normalize_resolved`] discards every exemplar, so its
    /// tally counts none. A rejected series or a dropped exemplar counts
    /// nothing. Empty when the rule set is empty or matched nothing.
    pub ipcrypt_tally: IpcryptTally,
}

/// Result of normalizing one resolved Remote Write request, including the
/// exemplars admitted through the caller's [`ExemplarCap`] (ADR-0047
/// decisions 1 and 2).
///
/// The RW-surface sibling of [`ravel_otlp::normalize::MetricsNormalizeResult`],
/// and kept as a separate type from [`RwNormalizeOutput`] for the same reason
/// that one is: `RwNormalizeOutput` is built by struct literal in tests and
/// read field-by-field by the RW stats surface, and adding a field to it would
/// break both for callers that have nowhere to put an exemplar.
/// [`NormalizedExemplar`] itself is reused from `ravel-otlp` rather than
/// redefined here: an exemplar paired with its series is the same thing on
/// every ingest path.
#[derive(Debug, Clone, PartialEq)]
pub struct RwMetricsNormalizeResult {
    pub output: RwNormalizeOutput,
    pub exemplars: Vec<NormalizedExemplar>,
}

/// Normalize a resolved Remote Write request into Ravel canonical points,
/// discarding any exemplars it carried.
///
/// `ingest_ts_ns` is the receiver's clock reading at admission time, used to
/// bound event-time skew identically to the OTLP surface (ADR-0010 section
/// 8). Nothing here panics for malformed or oversized input: every problem
/// becomes an [`RwRejection`].
///
/// Kept with its original signature and return type for existing callers;
/// internally a thin wrapper around [`normalize_with_exemplars`] with a
/// throwaway, request-scoped [`ExemplarCap`], exactly as
/// `ravel_otlp::normalize_metrics` wraps its own exemplar-carrying twin. This
/// wrapper has nowhere to store the exemplars the cap admits, so every one of
/// them is dropped here; each is added to
/// [`RwNormalizeOutput::exemplars_dropped`] (ADR-0047 decision 2: an exemplar
/// that is not stored is dropped and counted, never silently discarded). The
/// counter therefore reports the cap's rejections plus whatever this wrapper
/// threw away afterwards. For the same reason the returned
/// [`RwNormalizeOutput::ipcrypt_tally`] counts no exemplar's values. Callers
/// with somewhere to put admitted exemplars
/// should call [`normalize_with_exemplars`] with a cap that
/// outlives one request, which is the only way the per-series window means
/// anything.
pub fn normalize_resolved(
    tenant: &TenantId,
    resolved: ResolvedRequest,
    limits: &IngestLimits,
    rules: &TenantRules,
    ingest_ts_ns: i64,
) -> RwNormalizeOutput {
    let mut cap = ExemplarCap::new(limits.exemplar_cap_window_ns);
    let (result, _discarded_exemplar_tally) =
        normalize_split(tenant, resolved, limits, rules, ingest_ts_ns, &mut cap);
    let mut output = result.output;
    // The cap admitted these, but this entry point discards them (nothing
    // stores exemplars on the RW path yet). A discarded admission is still a
    // dropped exemplar and must be counted, or an operator watching the
    // points-dropped counter sees the number fall while the same data is still
    // being dropped.
    output.exemplars_dropped += result.exemplars.len();
    output
}

/// Normalize a resolved Remote Write request into Ravel canonical points,
/// admitting exemplars through `exemplar_cap` (ADR-0047 decisions 1 and 2).
///
/// `exemplar_cap` is `&mut` and caller-owned rather than built here: a
/// per-series-per-window cap only means something across many requests over
/// wall-clock time, so whoever holds the long-lived per-shard state owns one
/// `ExemplarCap` and passes it into every call that shard makes.
///
/// See [`normalize_resolved`] for the panic and error-handling contract, which
/// is identical here.
pub fn normalize_with_exemplars(
    tenant: &TenantId,
    resolved: ResolvedRequest,
    limits: &IngestLimits,
    rules: &TenantRules,
    ingest_ts_ns: i64,
    exemplar_cap: &mut ExemplarCap,
) -> RwMetricsNormalizeResult {
    let (mut result, exemplar_tally) =
        normalize_split(tenant, resolved, limits, rules, ingest_ts_ns, exemplar_cap);
    result.output.ipcrypt_tally.merge(&exemplar_tally);
    result
}

/// [`normalize_with_exemplars`] with the admitted exemplars' IPCrypt tally
/// returned beside the result instead of merged into
/// [`RwNormalizeOutput::ipcrypt_tally`], so a caller that discards the
/// exemplars does not count them.
fn normalize_split(
    tenant: &TenantId,
    resolved: ResolvedRequest,
    limits: &IngestLimits,
    rules: &TenantRules,
    ingest_ts_ns: i64,
    exemplar_cap: &mut ExemplarCap,
) -> (RwMetricsNormalizeResult, IpcryptTally) {
    // Native histograms count toward the per-request data-point limit now
    // that they are admitted rather than rejected: one histogram sample is
    // one stored data point, the same as one scalar sample.
    let total_points: usize = resolved
        .series
        .iter()
        .map(|s| s.samples.len() + s.histograms.len())
        .sum();
    if total_points > limits.max_data_points_per_request {
        // Nothing in the request is looked at past this point, so no exemplar
        // reaches the cap; the whole request's exemplars are dropped with it.
        let exemplars_dropped = resolved.exemplars_dropped
            + resolved
                .series
                .iter()
                .map(|s| s.exemplars.len())
                .sum::<usize>();
        let result = RwMetricsNormalizeResult {
            output: RwNormalizeOutput {
                points: Vec::new(),
                histogram_points: Vec::new(),
                rejected: vec![RwRejection::Otlp {
                    reason: Rejection::TooManyDataPoints {
                        count: total_points,
                        max: limits.max_data_points_per_request,
                    },
                    count: total_points,
                }],
                histograms_written: 0,
                histograms_dropped: 0,
                exemplars_dropped,
                metadata_dropped: resolved.metadata.len(),
                created_timestamps_dropped: resolved.created_timestamps_count,
                ipcrypt_tally: IpcryptTally::new(),
            },
            exemplars: Vec::new(),
        };
        return (result, IpcryptTally::new());
    }

    let mut points = Vec::new();
    let mut histogram_points = Vec::new();
    let mut rejected = Vec::new();
    let mut counts = HistogramTallies::default();
    let mut exemplars = Vec::new();
    // Exemplars dropped at decode time (RW2 budget overflow) are already
    // counted; the per-series admission pass below adds to this.
    let mut exemplars_dropped = resolved.exemplars_dropped;
    let mut tally = IpcryptTally::new();
    let mut exemplar_tally = IpcryptTally::new();

    for series in &resolved.series {
        normalize_series(
            tenant,
            series,
            limits,
            rules,
            ingest_ts_ns,
            exemplar_cap,
            &mut points,
            &mut histogram_points,
            &mut exemplars,
            &mut exemplars_dropped,
            &mut rejected,
            &mut counts,
            &mut tally,
            &mut exemplar_tally,
        );
    }

    let result = RwMetricsNormalizeResult {
        output: RwNormalizeOutput {
            points,
            histogram_points,
            rejected,
            histograms_written: counts.written,
            histograms_dropped: counts.dropped,
            exemplars_dropped,
            metadata_dropped: resolved.metadata.len(),
            created_timestamps_dropped: resolved.created_timestamps_count,
            ipcrypt_tally: tally,
        },
        exemplars,
    };
    (result, exemplar_tally)
}

/// Running native-histogram tallies for one request.
#[derive(Debug, Default)]
struct HistogramTallies {
    written: usize,
    dropped: usize,
}

#[allow(clippy::too_many_arguments)]
fn normalize_series(
    tenant: &TenantId,
    series: &ResolvedSeries,
    limits: &IngestLimits,
    rules: &TenantRules,
    ingest_ts_ns: i64,
    exemplar_cap: &mut ExemplarCap,
    points: &mut Vec<NormalizedPoint>,
    histogram_points: &mut Vec<NormalizedHistogramPoint>,
    exemplars_out: &mut Vec<NormalizedExemplar>,
    exemplars_dropped: &mut usize,
    rejected: &mut Vec<RwRejection>,
    counts: &mut HistogramTallies,
    tally: &mut IpcryptTally,
    exemplar_tally: &mut IpcryptTally,
) {
    let point_count = series.samples.len() + series.histograms.len();

    // The series' label values count once, and only if a sample or histogram
    // of it is stored.
    let mut series_tally = IpcryptTally::new();
    let (metric_name, label_set) =
        match resolve_series_identity(series, limits, rules, &mut series_tally, point_count) {
            Ok(v) => v,
            Err(rejection) => {
                *exemplars_dropped += series.exemplars.len();
                rejected.push(rejection);
                return;
            }
        };

    let series_id = match SeriesId::compute(tenant, &metric_name, &label_set) {
        Ok(id) => id,
        Err(_) => {
            *exemplars_dropped += series.exemplars.len();
            rejected.push(RwRejection::Otlp {
                reason: Rejection::OversizedSeriesComponent,
                count: point_count,
            });
            return;
        }
    };

    // ADR-0098: one label set shared across this series' samples and
    // histograms. All points built below clone the same `Arc`.
    let label_set = Arc::new(label_set);

    admit_exemplars(
        series,
        series_id,
        limits,
        rules,
        exemplar_tally,
        ingest_ts_ns,
        exemplar_cap,
        exemplars_out,
        exemplars_dropped,
    );

    let stored_before = points.len() + histogram_points.len();
    for histogram in &series.histograms {
        match build_histogram_sample(histogram, ingest_ts_ns, limits) {
            Ok(sample) => {
                counts.written += 1;
                histogram_points.push(NormalizedHistogramPoint {
                    series_id,
                    labels: label_set.clone(),
                    sample,
                    temporality: ravel_otlp::Temporality::Cumulative,
                });
            }
            Err(reason) => {
                counts.dropped += 1;
                rejected.push(reason);
            }
        }
    }

    for sample in &series.samples {
        match build_sample(sample, ingest_ts_ns, limits) {
            Ok(sample) => points.push(NormalizedPoint {
                series_id,
                labels: label_set.clone(),
                sample,
                // RW1's metadata is a flat request-level list with no
                // per-series correlation (ADR-0015), so whether this
                // series' underlying metric is a monotonic sum is not
                // knowable here; conservatively false, matching the
                // metadata-is-dropped scope of this phase.
                is_monotonic_sum: false,
                temporality: ravel_otlp::Temporality::Cumulative,
            }),
            Err(reason) => rejected.push(reason),
        }
    }
    if points.len() + histogram_points.len() > stored_before {
        tally.merge(&series_tally);
    }
}

/// Offer `series`' exemplars to `cap` (ADR-0047 decision 2) and push the
/// admitted ones onto `exemplars_out`, tagged with the series they belong to.
/// Everything the cap turns away, and everything whose own timestamp fails the
/// event-time bounds, increments `exemplars_dropped` so the count stays
/// visible now that some exemplars survive.
///
/// Unlike the OTLP surface, a Remote Write exemplar needs no bucket lookup to
/// find its series: RW carries the exploded `{name}_bucket{le=...}` series
/// itself, so an exemplar is already attached to the exact series a sender
/// meant, whichever one that is.
///
/// Candidates are offered newest-first, since [`ExemplarCap::admit`] never
/// retracts an admission it already handed back: that ordering is what makes
/// decision 2's "keep the newest within each window" hold when one series
/// carries several exemplars inside one window.
#[allow(clippy::too_many_arguments)]
fn admit_exemplars(
    series: &ResolvedSeries,
    series_id: SeriesId,
    limits: &IngestLimits,
    rules: &TenantRules,
    exemplar_tally: &mut IpcryptTally,
    ingest_ts_ns: i64,
    cap: &mut ExemplarCap,
    exemplars_out: &mut Vec<NormalizedExemplar>,
    exemplars_dropped: &mut usize,
) {
    if series.exemplars.is_empty() {
        return;
    }

    let mut candidates = Vec::with_capacity(series.exemplars.len());
    for exemplar in &series.exemplars {
        // Each candidate's rule-matched values count only if the cap admits it.
        let mut candidate_tally = IpcryptTally::new();
        match build_exemplar(exemplar, ingest_ts_ns, limits, rules, &mut candidate_tally) {
            Some(candidate) => candidates.push((candidate, candidate_tally)),
            None => *exemplars_dropped += 1,
        }
    }
    // Stable sort: candidates are built in wire order, so among exemplars
    // sharing one `ts_ns` the first in wire order stays first and is offered to
    // the cap first, making the tie-break deterministic rather than
    // implementation-defined. Descending still holds keep-the-newest.
    candidates.sort_by_key(|(c, _)| std::cmp::Reverse(c.ts_ns));

    for (candidate, candidate_tally) in candidates {
        if cap.admit(series_id, candidate.ts_ns) {
            exemplar_tally.merge(&candidate_tally);
            exemplars_out.push(NormalizedExemplar {
                series_id,
                exemplar: candidate,
            });
        } else {
            *exemplars_dropped += 1;
        }
    }
}

/// Convert one wire exemplar into the shared canonical shape (ADR-0047
/// decision 1), or `None` when its millisecond timestamp cannot pass the same
/// event-time admission a sample's must ([`checked_event_ts`]): an exemplar
/// stored outside the event-time window its series' samples live in would sit
/// in a segment no query for those samples ever reads.
///
/// The value is carried as a bit pattern, so a NaN payload or a negative zero
/// round-trips exactly rather than being normalized by an `f64` comparison.
///
/// A kept filtered attribute is encrypted under `rules`, matched by its
/// sanitized label name and stored under the name as sent, exactly like a
/// series label. The `trace_id`/`span_id`
/// labels consumed into the fixed-size ids are not stored as labels and are
/// not matched.
fn build_exemplar(
    exemplar: &ResolvedExemplar,
    ingest_ts_ns: i64,
    limits: &IngestLimits,
    rules: &TenantRules,
    tally: &mut IpcryptTally,
) -> Option<Exemplar> {
    let ts_ns = checked_event_ts(exemplar.ts_ms, ingest_ts_ns, limits).ok()?;

    let mut trace_id = [0u8; 16];
    let mut span_id = [0u8; 8];
    let mut filtered_attributes =
        Vec::with_capacity(exemplar.labels.len().min(limits.max_attributes_per_point));
    for label in &exemplar.labels {
        // A conventional id label whose hex is well-formed is consumed into
        // the fixed-size array; one that is not decodable stays a plain
        // filtered attribute, so a malformed id costs the exemplar its
        // correlation but never the label the sender wrote. A later duplicate
        // of the same name overwrites an earlier one, matching how the RW
        // model treats a repeated exemplar label as the sender's own problem
        // rather than a request-level error.
        if label.name == TRACE_ID_LABEL
            && let Some(id) = decode_hex_id::<16>(&label.value)
        {
            trace_id = id;
            continue;
        }
        if label.name == SPAN_ID_LABEL
            && let Some(id) = decode_hex_id::<8>(&label.value)
        {
            span_id = id;
            continue;
        }
        if filtered_attributes.len() < limits.max_attributes_per_point {
            filtered_attributes.push(Label {
                name: label.name.clone(),
                value: apply_ipcrypt_as_sent(rules, tally, &label.name, label.value.clone()),
            });
        }
    }

    Some(Exemplar {
        ts_ns,
        value_bits: exemplar.value.to_bits(),
        trace_id,
        span_id,
        filtered_attributes,
    })
}

/// Decode a lowercase- or uppercase-hex id of exactly `N` bytes, or `None` for
/// any input that is not one: a wrong length, an odd length, or a non-hex
/// character. `None` leaves the caller's id all-zero, which
/// [`ravel_types::Exemplar`] documents as "absent"; it is never an error,
/// since a sender's malformed correlation hint is no reason to reject a
/// perfectly good measurement.
fn decode_hex_id<const N: usize>(value: &str) -> Option<[u8; N]> {
    let mut out = [0u8; N];
    hex::decode_to_slice(value, &mut out).ok()?;
    Some(out)
}

/// Resolve one series' `__name__` and remaining labels into a metric name
/// and validated [`LabelSet`]:
/// `__name__` must be present and non-empty; an empty label *name* is
/// rejected as malformed regardless of its value (ADR-0031), which is what
/// RW2 already enforces at decode (`Rw2DecodeError::EmptyLabelName`) and RW1
/// did not; enforcing it here makes both decoders agree on the resolved
/// series and keeps an empty-named label out of `SeriesId::compute`.
/// Empty-*value* labels are dropped as absent (ADR-0031, unchanged);
/// duplicate names (including a duplicated `__name__`) reject; existing
/// `IngestLimits` length/count limits apply unchanged, with
/// `max_attributes_per_point` counted over labels excluding `__name__` to
/// match the OTLP surface, where the metric name is a separate proto field.
fn resolve_series_identity(
    series: &ResolvedSeries,
    limits: &IngestLimits,
    rules: &TenantRules,
    tally: &mut IpcryptTally,
    point_count: usize,
) -> Result<(String, LabelSet), RwRejection> {
    let otlp = |reason| RwRejection::Otlp {
        reason,
        count: point_count,
    };

    let mut name_labels = series.labels.iter().filter(|l| l.name == METRIC_NAME_LABEL);
    let name_label = name_labels.next();
    if name_labels.next().is_some() {
        return Err(otlp(Rejection::DuplicateLabelName(
            METRIC_NAME_LABEL.to_string(),
        )));
    }
    let metric_name = match name_label {
        None => return Err(otlp(Rejection::EmptyMetricName { count: point_count })),
        Some(l) if l.value.is_empty() => {
            return Err(otlp(Rejection::EmptyMetricName { count: point_count }));
        }
        Some(l) => l.value.clone(),
    };
    if metric_name.len() > limits.max_metric_name_len {
        return Err(otlp(Rejection::MetricNameTooLong {
            len: metric_name.len(),
            max: limits.max_metric_name_len,
            count: point_count,
        }));
    }

    let mut labels = Vec::with_capacity(series.labels.len());
    for l in &series.labels {
        // Reject an empty label name before the empty-value drop below:
        // ADR-0031 rejects an empty name independent of its value, so a
        // `{name: "", value: ""}` label must not slip through as "absent".
        if l.name.is_empty() {
            return Err(RwRejection::EmptyLabelName { count: point_count });
        }
        if l.name == METRIC_NAME_LABEL || l.value.is_empty() {
            continue;
        }
        if l.name.len() > limits.max_label_name_len {
            return Err(otlp(Rejection::LabelNameTooLong {
                len: l.name.len(),
                max: limits.max_label_name_len,
            }));
        }
        // ADR-2993 decision 3: encrypt before the value-length check, so the
        // limit sees the length of the bytes actually stored. The rule is
        // matched on `l.name` sanitized; the label keeps `l.name` as sent.
        let value = apply_ipcrypt_as_sent(rules, tally, &l.name, l.value.clone());
        if value.len() > limits.max_label_value_len {
            return Err(otlp(Rejection::LabelValueTooLong {
                len: value.len(),
                max: limits.max_label_value_len,
            }));
        }
        labels.push(Label {
            name: l.name.clone(),
            value,
        });
    }
    if labels.len() > limits.max_attributes_per_point {
        return Err(otlp(Rejection::TooManyAttributes {
            attribute_count: labels.len(),
            max: limits.max_attributes_per_point,
        }));
    }
    labels.push(Label {
        name: METRIC_NAME_LABEL.to_string(),
        value: metric_name.clone(),
    });

    let label_set = LabelSet::new(labels).map_err(|err| match err {
        ravel_types::TypeError::DuplicateLabelName(name) => {
            otlp(Rejection::DuplicateLabelName(name))
        }
        // LabelSet::new only ever returns DuplicateLabelName; this arm
        // exists so a future TypeError variant can't silently pass through
        // as an accepted series.
        _ => otlp(Rejection::DuplicateLabelName(String::new())),
    })?;

    Ok((metric_name, label_set))
}

/// Convert one resolved sample's millisecond timestamp to nanoseconds and
/// apply the same skew/lag admission bounds as OTLP (ADR-0010 section 8).
fn build_sample(
    sample: &ResolvedSample,
    ingest_ts_ns: i64,
    limits: &IngestLimits,
) -> Result<Sample, RwRejection> {
    Ok(Sample {
        ts_ns: checked_event_ts(sample.ts_ms, ingest_ts_ns, limits)?,
        value: sample.value,
    })
}

/// Convert one resolved native histogram into a storage-side
/// [`HistogramSample`], under the same timestamp bounds a scalar sample gets.
fn build_histogram_sample(
    histogram: &ResolvedHistogram,
    ingest_ts_ns: i64,
    limits: &IngestLimits,
) -> Result<HistogramSample, RwRejection> {
    Ok(HistogramSample {
        ts_ns: checked_event_ts(histogram.ts_ms, ingest_ts_ns, limits)?,
        value: build_histogram_value(histogram)?,
    })
}

/// Build the storage-side [`HistogramValue`] from one wire native histogram
/// (ADR-0017).
///
/// Every check here mirrors one the RSEG v5 writer or reader performs, and
/// exists so that no accepted point can later fail either. That matters in
/// both directions. A value the *writer* rejects fails the whole flush for
/// the whole tenant buffer it landed in, not just the offending point, so one
/// malformed histogram would deny writes to unrelated series. A value the
/// *reader* rejects would be written durably and then reported corrupt at
/// every query, forever, since data objects are immutable.
///
/// The count-consistency rule is the reader's own (`count` at least
/// `zero_count`, and `count` at least the sum of the bucket counts), rather
/// than the stricter `count >= zero_count + bucket_sum` the OTLP surface
/// applies. Prometheus float histograms carry counts produced by arithmetic
/// on other histograms, so the sum rule rejects payloads no reader would
/// object to, and admission must reject exactly what a reader would: no
/// less, so nothing unreadable is ever stored, and no more, so no legitimate
/// series is silently dropped.
///
/// Custom-bucket histograms (`schema == -53`) are admitted, not rejected:
/// the wire format specifies them, the storage model represents their
/// boundaries losslessly, and this normalizer validates them to exactly the
/// writer's rule (non-empty, strictly ascending, present if and only if the
/// schema is the sentinel). The OTLP surface keeps rejecting `scale == -53`,
/// which is not an inconsistency: OTLP has no field to carry boundaries at
/// all, so there the sentinel can only ever arrive unbacked.
///
/// Some checks here answer to Prometheus rather than to the RSEG writer,
/// because the writer accepts shapes Prometheus itself refuses to build and
/// Ravel's query-side arithmetic would then have to reconcile them. All are
/// value validation, not structure. One applies at every schema: a
/// `zero_threshold` that is not a finite value at or above zero (see
/// [`zero_threshold_is_admissible`], which the OTLP surface calls too).
///
/// The rest apply only under `schema == -53`. A custom-bucket layout has
/// neither a negative side nor a zero bucket, so negative spans, a non-zero
/// `zero_threshold`, and a non-zero `zero_count` are each refused; `-0.0`
/// counts as zero for both float fields (see [`is_zero_f64`]), and any other
/// pattern, including a NaN `zero_count`, does not. The boundary list must
/// also be non-empty and strictly ascending, carry only finite bounds, and
/// name enough bounds for the buckets sent: `n` bounds define at most `n + 1`
/// buckets, the last being the implicit `+Inf` one.
///
/// Those last two are separate rules rather than consequences of
/// ascendingness. `windows(2)` is vacuous over a one-element list, so a lone
/// NaN passes the ascending check, and a trailing `+Inf` is strictly greater
/// than its predecessor. Both would reach the query side, where
/// `bucket_bound` reads past the list as `+Inf`
/// (`crates/ravel-promql/src/histogram.rs`), so two buckets would report the
/// same upper bound and the last would span `[+Inf, +Inf]` for
/// `histogram_quantile` to interpolate over.
///
/// That is the set Prometheus' `Histogram.Validate` and
/// `checkHistogramCustomBounds` apply to the sentinel schema. The OTLP
/// surface enforces them by refusing `scale == -53` outright, which is
/// strictly stronger, so the shape cannot reach its normalizer at all.
fn build_histogram_value(h: &ResolvedHistogram) -> Result<HistogramValue, RwRejection> {
    if h.schema < -53 {
        return Err(RwRejection::NativeHistogramSchemaUnsupported { schema: h.schema });
    }

    if !zero_threshold_is_admissible(h.zero_threshold) {
        return Err(RwRejection::NativeHistogramZeroThresholdInvalid {
            zero_threshold_bits: h.zero_threshold.to_bits(),
        });
    }

    let custom_values = if h.schema == -53 {
        if h.custom_values.is_empty() || !h.custom_values.windows(2).all(|w| w[0] < w[1]) {
            return Err(RwRejection::NativeHistogramCustomValuesMismatch);
        }
        // Finiteness is a separate rule from ascendingness, and the ascending
        // check cannot stand in for it: `windows(2)` is empty over a
        // one-element list, so a lone NaN passes it vacuously, and a trailing
        // `+Inf` is strictly greater than its predecessor. Prometheus refuses
        // both (`ErrHistogramCustomBucketsInfinite`); the final `+Inf` bucket
        // is implicit and must not appear in `CustomValues`.
        if let Some(bound) = h.custom_values.iter().find(|v| !v.is_finite()) {
            return Err(RwRejection::NativeHistogramCustomBucketsNonFinite {
                bound_bits: bound.to_bits(),
            });
        }
        if !h.negative_spans.is_empty() {
            return Err(RwRejection::NativeHistogramCustomBucketsNegativeSpans {
                count: h.negative_spans.len(),
            });
        }
        if !is_zero_f64(h.zero_threshold) {
            return Err(RwRejection::NativeHistogramCustomBucketsZeroThreshold {
                zero_threshold_bits: h.zero_threshold.to_bits(),
            });
        }
        match h.zero_count {
            None => {}
            Some(ResolvedCount::Int(0)) => {}
            Some(ResolvedCount::Int(v)) => {
                return Err(RwRejection::NativeHistogramCustomBucketsZeroCount {
                    kind: "integer",
                    zero_count_bits: v,
                });
            }
            Some(ResolvedCount::Float(v)) if is_zero_f64(v) => {}
            Some(ResolvedCount::Float(v)) => {
                return Err(RwRejection::NativeHistogramCustomBucketsZeroCount {
                    kind: "float",
                    zero_count_bits: v.to_bits(),
                });
            }
        }
        Some(h.custom_values.clone())
    } else {
        if !h.custom_values.is_empty() {
            return Err(RwRejection::NativeHistogramCustomValuesMismatch);
        }
        None
    };

    let positive_spans = build_spans(&h.positive_spans)?;
    let negative_spans = build_spans(&h.negative_spans)?;
    let positive_expected = spans_bucket_count(&positive_spans);
    let negative_expected = spans_bucket_count(&negative_spans);

    // `n` bounds define at most `n + 1` buckets, the last being the implicit
    // `+Inf` one. Prometheus refuses more as `ErrHistogramCustomBucketsMismatch`.
    // Without this the query side reads every bucket past the list through
    // `custom_values.get(i - 1).unwrap_or(f64::INFINITY)`, so two buckets
    // report the same `+Inf` upper bound and the last spans the degenerate
    // interval `[+Inf, +Inf]` that `histogram_quantile` then interpolates over.
    if let Some(bounds) = custom_values.as_ref().map(Vec::len)
        && positive_expected > bounds as u64 + 1
    {
        return Err(RwRejection::NativeHistogramCustomBucketsTooFew {
            buckets: positive_expected,
            bounds,
        });
    }

    // The `count` oneof alone decides whether this sample is integer- or
    // float-valued, matching Prometheus's own `Histogram.IsFloatHistogram`.
    // An unset oneof reads as integer 0, which is what a `GetCountInt()`
    // reader sees; `zero_count` must then agree, since the storage model has
    // no mixed-kind representation and silently coercing one side would
    // change a sender's numbers.
    let counts = match (h.count, h.zero_count) {
        (Some(ResolvedCount::Float(count)), zero) => {
            let zero_count = match zero {
                Some(ResolvedCount::Float(v)) => v,
                None => 0.0,
                Some(ResolvedCount::Int(_)) => {
                    return Err(RwRejection::NativeHistogramCountKindMixed);
                }
            };
            if !h.positive_deltas.is_empty() || !h.negative_deltas.is_empty() {
                return Err(RwRejection::NativeHistogramBucketEncodingMixed { kind: "float" });
            }
            let positive =
                float_side_counts(&h.positive_counts, positive_expected, "positive")?.to_vec();
            let negative =
                float_side_counts(&h.negative_counts, negative_expected, "negative")?.to_vec();
            HistogramCounts::Float {
                zero_count,
                count,
                positive,
                negative,
            }
        }
        (count, zero) => {
            let count = match count {
                Some(ResolvedCount::Int(v)) => v,
                None => 0,
                // Unreachable: the float arm above matched every
                // `Some(Float)`.
                Some(ResolvedCount::Float(_)) => {
                    return Err(RwRejection::NativeHistogramCountKindMixed);
                }
            };
            let zero_count = match zero {
                Some(ResolvedCount::Int(v)) => v,
                None => 0,
                Some(ResolvedCount::Float(_)) => {
                    return Err(RwRejection::NativeHistogramCountKindMixed);
                }
            };
            if !h.positive_counts.is_empty() || !h.negative_counts.is_empty() {
                return Err(RwRejection::NativeHistogramBucketEncodingMixed { kind: "integer" });
            }
            HistogramCounts::Int {
                zero_count,
                count,
                positive: int_side_counts(&h.positive_deltas, positive_expected, "positive")?,
                negative: int_side_counts(&h.negative_deltas, negative_expected, "negative")?,
            }
        }
    };

    validate_counts_against_reader(&counts)?;

    Ok(HistogramValue {
        scale: h.schema,
        zero_threshold: h.zero_threshold,
        // RW's `sum` is a plain `double` with no presence on either wire
        // version, so a native histogram always carries one.
        sum: Some(h.sum),
        custom_values,
        positive_spans,
        negative_spans,
        counts,
        reset_hint: reset_hint_from_wire(h.reset_hint),
    })
}

/// Whether `v` is one of the two IEEE zero patterns.
///
/// Compared by bit pattern rather than with `== 0.0` because this repository
/// treats `-0.0` and a NaN payload as distinguishable in storage paths, so the
/// decision to count `-0.0` as zero is stated here rather than inherited from
/// IEEE equality. Every other pattern, including any NaN, is not zero.
fn is_zero_f64(v: f64) -> bool {
    let bits = v.to_bits();
    bits == 0.0f64.to_bits() || bits == (-0.0f64).to_bits()
}

/// Map wire spans to storage spans. A zero-length span is rejected here
/// because the writer rejects it: spans describe *populated* runs, so an
/// empty run has no meaning.
fn build_spans(spans: &[ResolvedSpan]) -> Result<Vec<HistogramSpan>, RwRejection> {
    spans
        .iter()
        .map(|s| {
            if s.length == 0 {
                return Err(RwRejection::NativeHistogramSpanLengthZero);
            }
            Ok(HistogramSpan {
                offset: s.offset,
                length: s.length,
            })
        })
        .collect()
}

/// Total buckets one side's spans cover. Saturating rather than checked: a
/// `u64` sum of `u32` lengths cannot overflow before the per-side bucket
/// array, which is bounded by the decoded message size, fails to match it.
fn spans_bucket_count(spans: &[HistogramSpan]) -> u64 {
    spans.iter().map(|s| u64::from(s.length)).sum()
}

/// Convert one integer side's wire deltas into the absolute counts storage
/// holds. Prometheus encodes each bucket as a delta against the previous
/// bucket on the same side, starting from zero, so a sequence whose running
/// total leaves `u64` (negative, or past `u64::MAX`) describes no valid
/// bucket population.
fn int_side_counts(
    deltas: &[i64],
    expected: u64,
    side: &'static str,
) -> Result<Vec<u64>, RwRejection> {
    if deltas.len() as u64 != expected {
        return Err(RwRejection::NativeHistogramBucketCountLenMismatch {
            side,
            buckets: deltas.len(),
            expected,
        });
    }
    let mut absolute = Vec::with_capacity(deltas.len());
    let mut running: u64 = 0;
    for delta in deltas {
        running = if delta.is_negative() {
            running
                .checked_sub(delta.unsigned_abs())
                .ok_or(RwRejection::NativeHistogramDeltaOutOfRange)?
        } else {
            running
                .checked_add(delta.unsigned_abs())
                .ok_or(RwRejection::NativeHistogramDeltaOutOfRange)?
        };
        absolute.push(running);
    }
    Ok(absolute)
}

/// Float sides carry absolute counts already, so only the length has to
/// agree with the spans.
fn float_side_counts<'a>(
    counts: &'a [f64],
    expected: u64,
    side: &'static str,
) -> Result<&'a [f64], RwRejection> {
    if counts.len() as u64 != expected {
        return Err(RwRejection::NativeHistogramBucketCountLenMismatch {
            side,
            buckets: counts.len(),
            expected,
        });
    }
    Ok(counts)
}

/// The RSEG v5 reader's own count-consistency rule, applied at admission so
/// nothing that fails it is ever written (see [`build_histogram_value`]).
fn validate_counts_against_reader(counts: &HistogramCounts) -> Result<(), RwRejection> {
    match counts {
        HistogramCounts::Int {
            zero_count,
            count,
            positive,
            negative,
        } => {
            let bucket_sum = positive
                .iter()
                .chain(negative)
                .try_fold(0u64, |acc, v| acc.checked_add(*v))
                .ok_or(RwRejection::NativeHistogramCountInconsistent)?;
            if count < zero_count || *count < bucket_sum {
                return Err(RwRejection::NativeHistogramCountInconsistent);
            }
        }
        HistogramCounts::Float {
            zero_count,
            count,
            positive,
            negative,
        } => {
            let bucket_sum: f64 = positive.iter().chain(negative).sum();
            // NaN compares false against everything, so a NaN count or
            // bucket passes here exactly as it passes in the reader: the
            // float path treats NaN as an ordinary payload, not corruption.
            if count < zero_count || *count < bucket_sum {
                return Err(RwRejection::NativeHistogramCountInconsistent);
            }
        }
    }
    Ok(())
}

/// Map the wire `reset_hint` discriminant. RW1 and RW2 number the four
/// states identically, and any unknown number degrades to `Unknown`, the
/// "test for a counter reset explicitly" state, which is the safe reading of
/// a hint a future sender adds.
fn reset_hint_from_wire(reset_hint: i32) -> SegResetHint {
    match reset_hint {
        1 => SegResetHint::Yes,
        2 => SegResetHint::No,
        3 => SegResetHint::Gauge,
        _ => SegResetHint::Unknown,
    }
}

/// Convert a millisecond wire timestamp to nanoseconds and apply the skew
/// and lag admission bounds (ADR-0010 section 8), shared by scalar samples
/// and native histograms.
fn checked_event_ts(
    ts_ms: i64,
    ingest_ts_ns: i64,
    limits: &IngestLimits,
) -> Result<i64, RwRejection> {
    let ts_ns = ts_ms
        .checked_mul(1_000_000)
        .ok_or(RwRejection::TimestampOverflow)?;
    if ts_ns == 0 {
        return Err(RwRejection::Otlp {
            reason: Rejection::ZeroTimestamp,
            count: 1,
        });
    }

    // Convention (ADR-0010 section 8): the bound itself passes, only
    // strictly exceeding it rejects.
    let skew_ns = ts_ns.saturating_sub(ingest_ts_ns);
    if skew_ns > limits.max_future_skew_ns {
        return Err(RwRejection::Otlp {
            reason: Rejection::FutureSkew {
                skew_ns,
                max_ns: limits.max_future_skew_ns,
            },
            count: 1,
        });
    }
    let lag_ns = ingest_ts_ns.saturating_sub(ts_ns);
    if lag_ns > limits.max_ingest_lag_ns {
        return Err(RwRejection::Otlp {
            reason: Rejection::TooOld {
                lag_ns,
                max_ns: limits.max_ingest_lag_ns,
            },
            count: 1,
        });
    }

    Ok(ts_ns)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn tenant() -> TenantId {
        TenantId::new("acme")
    }

    fn label(name: &str, value: &str) -> Label {
        Label {
            name: name.to_string(),
            value: value.to_string(),
        }
    }

    fn series(labels: Vec<Label>, samples: Vec<ResolvedSample>) -> ResolvedSeries {
        ResolvedSeries {
            labels,
            samples,
            histograms: vec![],
            exemplars: vec![],
        }
    }

    /// A minimal well-formed integer native histogram: one populated
    /// positive span of three buckets whose deltas accumulate to 2, 5, 6,
    /// plus a zero bucket, all covered by `count`.
    fn histogram(ts_ms: i64) -> ResolvedHistogram {
        ResolvedHistogram {
            ts_ms,
            schema: 2,
            zero_threshold: 1e-9,
            sum: 42.5,
            count: Some(ResolvedCount::Int(14)),
            zero_count: Some(ResolvedCount::Int(1)),
            positive_spans: vec![ResolvedSpan {
                offset: 0,
                length: 3,
            }],
            negative_spans: vec![],
            positive_deltas: vec![2, 3, 1],
            negative_deltas: vec![],
            positive_counts: vec![],
            negative_counts: vec![],
            reset_hint: 1,
            custom_values: vec![],
        }
    }

    /// A minimal well-formed custom-buckets histogram: the same positive side
    /// as [`histogram`] under the `-53` sentinel schema, with the boundary
    /// list that schema requires and the empty zero bucket it requires (no
    /// zero side at all, so `zero_threshold` and `zero_count` are both zero).
    fn custom_buckets_histogram(ts_ms: i64) -> ResolvedHistogram {
        let mut h = histogram(ts_ms);
        h.schema = -53;
        h.custom_values = vec![0.5, 1.0, 2.5];
        h.zero_threshold = 0.0;
        h.zero_count = Some(ResolvedCount::Int(0));
        h
    }

    /// The single admitted histogram sample from a one-series request.
    fn expect_histogram(out: &RwNormalizeOutput) -> &HistogramSample {
        assert_eq!(out.histogram_points.len(), 1, "{:?}", out.rejected);
        &out.histogram_points[0].sample
    }

    /// Normalize one series holding exactly `histograms` and no scalar
    /// samples, under default limits.
    fn normalize_histograms(histograms: Vec<ResolvedHistogram>) -> RwNormalizeOutput {
        let mut s = series(vec![label("__name__", "req_latency")], vec![]);
        s.histograms = histograms;
        normalize_resolved(
            &tenant(),
            request(vec![s]),
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        )
    }

    /// Assert `histogram` is rejected with exactly `expected`, and that
    /// nothing was admitted or counted as written.
    fn assert_histogram_rejected(histogram: ResolvedHistogram, expected: RwRejection) {
        let out = normalize_histograms(vec![histogram]);
        assert!(
            out.histogram_points.is_empty(),
            "{:?}",
            out.histogram_points
        );
        assert_eq!(out.histograms_written, 0);
        assert_eq!(out.histograms_dropped, 1);
        assert_eq!(out.rejected, vec![expected]);
    }

    fn sample(ts_ms: i64, value: f64) -> ResolvedSample {
        ResolvedSample { ts_ms, value }
    }

    fn request(series: Vec<ResolvedSeries>) -> ResolvedRequest {
        ResolvedRequest {
            series,
            metadata: vec![],
            created_timestamps_count: 0,
            exemplars_dropped: 0,
        }
    }

    // --- happy path ---

    #[test]
    fn admits_a_well_formed_series() {
        let req = request(vec![series(
            vec![label("__name__", "up"), label("job", "svc")],
            vec![sample(1_700_000_000_000, 1.0)],
        )]);
        let out = normalize_resolved(
            &tenant(),
            req,
            &IngestLimits::default(),
            &TenantRules::none(),
            1_700_000_001_000_000_000,
        );
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.points.len(), 1);
        assert_eq!(out.points[0].labels.get("__name__"), Some("up"));
        assert_eq!(out.points[0].labels.get("job"), Some("svc"));
        assert_eq!(out.points[0].sample.ts_ns, 1_700_000_000_000_000_000);
        assert_eq!(out.points[0].sample.value, 1.0);
        assert!(!out.points[0].is_monotonic_sum);
    }

    /// FINDING 3: one series, one exemplar, through the production entry point
    /// (`normalize_resolved`, the throwaway-cap wrapper). The cap admits the
    /// exemplar, but this wrapper has nowhere to store it and discards it; a
    /// discarded admission must still be counted as dropped. Before the fix
    /// `exemplars_dropped` read 0 here while the exemplar was silently thrown
    /// away, so an operator watching the points-dropped counter saw the number
    /// improve while the same data was still being dropped (ADR-0047 decision
    /// 2).
    #[test]
    fn one_admitted_then_discarded_exemplar_is_counted_as_dropped() {
        let mut s = series(
            vec![label("__name__", "up")],
            vec![sample(1_700_000_000_000, 1.0)],
        );
        s.exemplars = vec![ResolvedExemplar {
            ts_ms: 1_700_000_000_000,
            value: 1.0,
            labels: vec![label("trace_id", "abcdef")],
        }];
        let out = normalize_resolved(
            &tenant(),
            request(vec![s]),
            &IngestLimits::default(),
            &TenantRules::none(),
            1_700_000_001_000_000_000,
        );
        // The sample is admitted whole.
        assert_eq!(out.points.len(), 1, "{:?}", out.rejected);
        // The exemplar, admitted by the cap but discarded here, is counted.
        assert_eq!(out.exemplars_dropped, 1);
    }

    #[test]
    fn no_sanitization_dotted_label_name_passes_through_unchanged() {
        // Unlike OTLP, RW labels are never mutated: a dotted name (invalid
        // as Prometheus label syntax, but this crate validates, not
        // sanitizes) is carried verbatim rather than rewritten to
        // underscores.
        let req = request(vec![series(
            vec![label("__name__", "up"), label("weird.name", "v")],
            vec![sample(1_000, 1.0)],
        )]);
        let out = normalize_resolved(
            &tenant(),
            req,
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.points[0].labels.get("weird.name"), Some("v"));
    }

    // --- empty-value labels dropped as absent ---

    #[test]
    fn empty_value_label_is_dropped_not_rejected() {
        let req = request(vec![series(
            vec![label("__name__", "up"), label("optional", "")],
            vec![sample(1_000, 1.0)],
        )]);
        let out = normalize_resolved(
            &tenant(),
            req,
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.points[0].labels.get("optional"), None);
    }

    // --- __name__ rules ---

    #[test]
    fn missing_name_label_rejects_whole_series() {
        let req = request(vec![series(
            vec![label("job", "svc")],
            vec![sample(1_000, 1.0), sample(2_000, 2.0)],
        )]);
        let out = normalize_resolved(
            &tenant(),
            req,
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert!(out.points.is_empty());
        assert_eq!(
            out.rejected,
            vec![RwRejection::Otlp {
                reason: Rejection::EmptyMetricName { count: 2 },
                count: 2,
            }]
        );
    }

    #[test]
    fn empty_name_value_rejects_whole_series() {
        let req = request(vec![series(
            vec![label("__name__", "")],
            vec![sample(1_000, 1.0)],
        )]);
        let out = normalize_resolved(
            &tenant(),
            req,
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert!(out.points.is_empty());
        assert_eq!(
            out.rejected,
            vec![RwRejection::Otlp {
                reason: Rejection::EmptyMetricName { count: 1 },
                count: 1,
            }]
        );
    }

    #[test]
    fn duplicate_name_label_rejects_series() {
        let req = request(vec![series(
            vec![label("__name__", "up"), label("__name__", "down")],
            vec![sample(1_000, 1.0)],
        )]);
        let out = normalize_resolved(
            &tenant(),
            req,
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert!(out.points.is_empty());
        assert_eq!(
            out.rejected,
            vec![RwRejection::Otlp {
                reason: Rejection::DuplicateLabelName("__name__".to_string()),
                count: 1,
            }]
        );
    }

    #[test]
    fn metric_name_too_long_rejects_series() {
        let limits = IngestLimits {
            max_metric_name_len: 3,
            ..IngestLimits::default()
        };
        let req = request(vec![series(
            vec![label("__name__", "toolong")],
            vec![sample(1_000, 1.0)],
        )]);
        let out = normalize_resolved(&tenant(), req, &limits, &TenantRules::none(), 1_000_000);
        assert!(out.points.is_empty());
        assert_eq!(
            out.rejected,
            vec![RwRejection::Otlp {
                reason: Rejection::MetricNameTooLong {
                    len: 7,
                    max: 3,
                    count: 1,
                },
                count: 1,
            }]
        );
    }

    // --- duplicate and oversized labels ---

    #[test]
    fn duplicate_label_name_rejects_series() {
        let req = request(vec![series(
            vec![
                label("__name__", "up"),
                label("job", "a"),
                label("job", "b"),
            ],
            vec![sample(1_000, 1.0)],
        )]);
        let out = normalize_resolved(
            &tenant(),
            req,
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert!(out.points.is_empty());
        assert_eq!(
            out.rejected,
            vec![RwRejection::Otlp {
                reason: Rejection::DuplicateLabelName("job".to_string()),
                count: 1,
            }]
        );
    }

    #[test]
    fn empty_label_name_rejects_series() {
        // RW2 rejects this at decode (Rw2DecodeError::EmptyLabelName); the
        // normalizer must reject it too so RW1, which copies the empty name
        // verbatim, agrees and the empty-named label never reaches
        // SeriesId::compute (ADR-0031).
        let req = request(vec![series(
            vec![label("__name__", "up"), label("", "surprise")],
            vec![sample(1_000, 1.0)],
        )]);
        let out = normalize_resolved(
            &tenant(),
            req,
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert!(out.points.is_empty());
        assert_eq!(out.rejected, vec![RwRejection::EmptyLabelName { count: 1 }]);
    }

    #[test]
    fn empty_label_name_rejects_even_with_empty_value() {
        // ADR-0031 rejects an empty name independent of its value: the
        // empty-value "treat as absent" drop must not swallow it first.
        let req = request(vec![series(
            vec![label("__name__", "up"), label("", "")],
            vec![sample(1_000, 1.0), sample(2_000, 2.0)],
        )]);
        let out = normalize_resolved(
            &tenant(),
            req,
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert!(out.points.is_empty());
        assert_eq!(out.rejected, vec![RwRejection::EmptyLabelName { count: 2 }]);
    }

    #[test]
    fn too_many_attributes_excludes_name_label() {
        let limits = IngestLimits {
            max_attributes_per_point: 1,
            ..IngestLimits::default()
        };
        let req = request(vec![series(
            vec![label("__name__", "up"), label("a", "1"), label("b", "2")],
            vec![sample(1_000, 1.0)],
        )]);
        let out = normalize_resolved(&tenant(), req, &limits, &TenantRules::none(), 1_000_000);
        assert!(out.points.is_empty());
        assert_eq!(
            out.rejected,
            vec![RwRejection::Otlp {
                reason: Rejection::TooManyAttributes {
                    attribute_count: 2,
                    max: 1,
                },
                count: 1,
            }]
        );
    }

    #[test]
    fn label_name_too_long_rejects_series() {
        let limits = IngestLimits {
            max_label_name_len: 3,
            ..IngestLimits::default()
        };
        let req = request(vec![series(
            vec![label("__name__", "up"), label("toolong", "v")],
            vec![sample(1_000, 1.0)],
        )]);
        let out = normalize_resolved(&tenant(), req, &limits, &TenantRules::none(), 1_000_000);
        assert!(out.points.is_empty());
        assert_eq!(
            out.rejected,
            vec![RwRejection::Otlp {
                reason: Rejection::LabelNameTooLong { len: 7, max: 3 },
                count: 1,
            }]
        );
    }

    #[test]
    fn label_value_too_long_rejects_series() {
        let limits = IngestLimits {
            max_label_value_len: 3,
            ..IngestLimits::default()
        };
        let req = request(vec![series(
            vec![label("__name__", "up"), label("k", "toolong")],
            vec![sample(1_000, 1.0)],
        )]);
        let out = normalize_resolved(&tenant(), req, &limits, &TenantRules::none(), 1_000_000);
        assert!(out.points.is_empty());
        assert_eq!(
            out.rejected,
            vec![RwRejection::Otlp {
                reason: Rejection::LabelValueTooLong { len: 7, max: 3 },
                count: 1,
            }]
        );
    }

    // --- timestamps ---

    #[test]
    fn zero_timestamp_rejected() {
        let req = request(vec![series(
            vec![label("__name__", "up")],
            vec![sample(0, 1.0)],
        )]);
        let out = normalize_resolved(
            &tenant(),
            req,
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert!(out.points.is_empty());
        assert_eq!(
            out.rejected,
            vec![RwRejection::Otlp {
                reason: Rejection::ZeroTimestamp,
                count: 1,
            }]
        );
    }

    #[test]
    fn ms_to_ns_overflow_rejected_typed() {
        let req = request(vec![series(
            vec![label("__name__", "up")],
            vec![sample(i64::MAX, 1.0)],
        )]);
        let out = normalize_resolved(
            &tenant(),
            req,
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert!(out.points.is_empty());
        assert_eq!(out.rejected, vec![RwRejection::TimestampOverflow]);
    }

    #[test]
    fn future_skew_exactly_at_bound_passes() {
        let limits = IngestLimits {
            max_future_skew_ns: 100,
            ..IngestLimits::default()
        };
        let ingest_ts = 1_000_000;
        let event_ts_ns = ingest_ts + 100;
        let req = request(vec![series(
            vec![label("__name__", "up")],
            vec![sample(event_ts_ns / 1_000_000, 1.0)],
        )]);
        let out = normalize_resolved(&tenant(), req, &limits, &TenantRules::none(), ingest_ts);
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
    }

    #[test]
    fn future_skew_one_ns_past_bound_fails() {
        let limits = IngestLimits {
            max_future_skew_ns: 0,
            ..IngestLimits::default()
        };
        let ingest_ts = 1_000_000_000;
        let req = request(vec![series(
            vec![label("__name__", "up")],
            vec![sample(ingest_ts / 1_000_000 + 1, 1.0)],
        )]);
        let out = normalize_resolved(&tenant(), req, &limits, &TenantRules::none(), ingest_ts);
        assert!(out.points.is_empty());
        assert!(matches!(
            out.rejected[0],
            RwRejection::Otlp {
                reason: Rejection::FutureSkew { .. },
                ..
            }
        ));
    }

    #[test]
    fn too_old_one_ns_past_bound_fails() {
        let limits = IngestLimits {
            max_ingest_lag_ns: 0,
            ..IngestLimits::default()
        };
        let ingest_ts = 1_000_000_000;
        let req = request(vec![series(
            vec![label("__name__", "up")],
            vec![sample(ingest_ts / 1_000_000 - 1, 1.0)],
        )]);
        let out = normalize_resolved(&tenant(), req, &limits, &TenantRules::none(), ingest_ts);
        assert!(out.points.is_empty());
        assert!(matches!(
            out.rejected[0],
            RwRejection::Otlp {
                reason: Rejection::TooOld { .. },
                ..
            }
        ));
    }

    // --- stale marker bit-pattern round trip ---

    #[test]
    fn stale_marker_nan_bit_pattern_round_trips() {
        const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;
        let stale = f64::from_bits(STALE_NAN_BITS);
        let req = request(vec![series(
            vec![label("__name__", "up")],
            vec![sample(1_000, stale)],
        )]);
        let out = normalize_resolved(
            &tenant(),
            req,
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.points[0].sample.value.to_bits(), STALE_NAN_BITS);
    }

    #[test]
    fn negative_zero_bit_pattern_round_trips() {
        let req = request(vec![series(
            vec![label("__name__", "up")],
            vec![sample(1_000, -0.0)],
        )]);
        let out = normalize_resolved(
            &tenant(),
            req,
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.points[0].sample.value.to_bits(), (-0.0f64).to_bits());
    }

    // --- native histograms: admitted since RSEG v5 (phase C8) ---

    #[test]
    fn native_histogram_is_admitted_and_counted_as_written() {
        let out = normalize_histograms(vec![histogram(1_000), histogram(2_000)]);
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        // Histograms never land in the scalar `points` vector.
        assert!(out.points.is_empty());
        assert_eq!(out.histogram_points.len(), 2);
        assert_eq!(
            out.histograms_written, 2,
            "the RW2 histograms-written stats header reports this"
        );
        assert_eq!(out.histograms_dropped, 0);
    }

    /// Every field of the wire shape has to reach storage: the integer
    /// bucket deltas accumulated into absolute counts, `sum` present, the
    /// reset hint mapped, and the timestamp converted from milliseconds.
    #[test]
    fn admitted_native_histogram_maps_every_field_to_the_storage_model() {
        let out = normalize_histograms(vec![histogram(1_000)]);
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        let sample = expect_histogram(&out);
        assert_eq!(sample.ts_ns, 1_000_000_000);
        assert_eq!(sample.value.scale, 2);
        assert_eq!(sample.value.zero_threshold.to_bits(), 1e-9f64.to_bits());
        assert_eq!(sample.value.sum.map(f64::to_bits), Some(42.5f64.to_bits()));
        assert_eq!(sample.value.custom_values, None);
        assert_eq!(
            sample.value.positive_spans,
            vec![HistogramSpan {
                offset: 0,
                length: 3
            }]
        );
        assert!(sample.value.negative_spans.is_empty());
        assert_eq!(
            sample.value.counts,
            HistogramCounts::Int {
                zero_count: 1,
                count: 14,
                // Wire deltas 2, 3, 1 accumulate to these absolute counts.
                positive: vec![2, 5, 6],
                negative: vec![],
            }
        );
        assert_eq!(sample.value.reset_hint, SegResetHint::Yes);
    }

    /// Negative deltas are how Prometheus encodes a bucket count that drops
    /// relative to its predecessor; only a running total that leaves `u64`
    /// is malformed.
    #[test]
    fn negative_bucket_deltas_accumulate_rather_than_reject() {
        let mut h = histogram(1_000);
        h.positive_deltas = vec![5, -3, 2];
        h.count = Some(ResolvedCount::Int(20));
        let out = normalize_histograms(vec![h]);
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(
            expect_histogram(&out).value.counts,
            HistogramCounts::Int {
                zero_count: 1,
                count: 20,
                positive: vec![5, 2, 4],
                negative: vec![],
            }
        );
    }

    #[test]
    fn bucket_delta_sequence_going_below_zero_is_rejected() {
        let mut h = histogram(1_000);
        h.positive_deltas = vec![1, -5, 1];
        assert_histogram_rejected(h, RwRejection::NativeHistogramDeltaOutOfRange);
    }

    /// A float histogram is signalled by the `count` oneof and carries
    /// absolute bucket counts, not deltas.
    #[test]
    fn float_native_histogram_is_admitted_with_absolute_counts() {
        let mut h = histogram(1_000);
        h.count = Some(ResolvedCount::Float(14.5));
        h.zero_count = Some(ResolvedCount::Float(1.5));
        h.positive_deltas = vec![];
        h.positive_counts = vec![2.0, 5.0, 6.0];
        let out = normalize_histograms(vec![h]);
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(
            expect_histogram(&out).value.counts,
            HistogramCounts::Float {
                zero_count: 1.5,
                count: 14.5,
                positive: vec![2.0, 5.0, 6.0],
                negative: vec![],
            }
        );
    }

    /// A count/zero_count kind disagreement has no storage representation:
    /// the storage model is all-integer or all-float per sample.
    #[test]
    fn count_and_zero_count_kind_disagreement_is_rejected() {
        let mut h = histogram(1_000);
        h.count = Some(ResolvedCount::Float(14.0));
        h.zero_count = Some(ResolvedCount::Int(1));
        h.positive_deltas = vec![];
        h.positive_counts = vec![2.0, 5.0, 6.0];
        assert_histogram_rejected(h, RwRejection::NativeHistogramCountKindMixed);
    }

    /// A float-kind histogram whose delta arrays are populated mixes the two
    /// bucket encodings, which no reader interprets.
    #[test]
    fn float_histogram_with_populated_delta_arrays_is_rejected() {
        let mut h = histogram(1_000);
        h.count = Some(ResolvedCount::Float(14.0));
        h.zero_count = Some(ResolvedCount::Float(1.0));
        h.positive_counts = vec![2.0, 5.0, 6.0];
        assert_histogram_rejected(
            h,
            RwRejection::NativeHistogramBucketEncodingMixed { kind: "float" },
        );
    }

    /// An unset `count` oneof reads as integer zero, which is what a
    /// Prometheus `GetCountInt()` reader sees. An empty histogram (no spans,
    /// no buckets, zero counts) is well-formed under that reading.
    #[test]
    fn empty_native_histogram_with_unset_count_oneof_is_admitted_as_integer_zero() {
        let mut h = histogram(1_000);
        h.count = None;
        h.zero_count = None;
        h.positive_spans = vec![];
        h.positive_deltas = vec![];
        let out = normalize_histograms(vec![h]);
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(
            expect_histogram(&out).value.counts,
            HistogramCounts::Int {
                zero_count: 0,
                count: 0,
                positive: vec![],
                negative: vec![],
            }
        );
    }

    #[test]
    fn zero_length_bucket_span_is_rejected() {
        let mut h = histogram(1_000);
        h.positive_spans = vec![ResolvedSpan {
            offset: 0,
            length: 0,
        }];
        h.positive_deltas = vec![];
        assert_histogram_rejected(h, RwRejection::NativeHistogramSpanLengthZero);
    }

    #[test]
    fn bucket_counts_not_matching_span_coverage_are_rejected() {
        let mut h = histogram(1_000);
        h.positive_deltas = vec![2, 3];
        assert_histogram_rejected(
            h,
            RwRejection::NativeHistogramBucketCountLenMismatch {
                side: "positive",
                buckets: 2,
                expected: 3,
            },
        );
    }

    #[test]
    fn schema_below_the_custom_buckets_sentinel_is_rejected() {
        let mut h = histogram(1_000);
        h.schema = -54;
        assert_histogram_rejected(
            h,
            RwRejection::NativeHistogramSchemaUnsupported { schema: -54 },
        );
    }

    /// Custom-bucket histograms are admitted on this surface (the phase C8
    /// decision recorded in `build_histogram_value`): the RW wire format
    /// specifies `schema == -53` with a `custom_values` boundary list, and
    /// storage represents it losslessly.
    #[test]
    fn custom_bucket_histogram_is_admitted_with_its_boundaries() {
        let out = normalize_histograms(vec![custom_buckets_histogram(1_000)]);
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        let sample = expect_histogram(&out);
        assert_eq!(sample.value.scale, -53);
        assert_eq!(sample.value.custom_values, Some(vec![0.5, 1.0, 2.5]));
        assert_eq!(out.histograms_written, 1);
    }

    #[test]
    fn custom_values_out_of_order_is_rejected() {
        let mut h = histogram(1_000);
        h.schema = -53;
        h.custom_values = vec![1.0, 0.5];
        assert_histogram_rejected(h, RwRejection::NativeHistogramCustomValuesMismatch);
    }

    #[test]
    fn custom_values_without_the_sentinel_schema_is_rejected() {
        let mut h = histogram(1_000);
        h.custom_values = vec![0.5, 1.0];
        assert_histogram_rejected(h, RwRejection::NativeHistogramCustomValuesMismatch);
    }

    #[test]
    fn sentinel_schema_without_custom_values_is_rejected() {
        let mut h = histogram(1_000);
        h.schema = -53;
        assert_histogram_rejected(h, RwRejection::NativeHistogramCustomValuesMismatch);
    }

    /// A custom-bucket layout has no negative side, so Prometheus'
    /// `Histogram.Validate` refuses negative spans under `schema == -53`
    /// (`ErrHistogramCustomBucketsNegSpans`). Ravel's arithmetic would merge
    /// the shape rather than drop it, so a value Prometheus never emits
    /// would be stored as valid data.
    #[test]
    fn custom_buckets_with_negative_spans_is_rejected() {
        let mut h = custom_buckets_histogram(1_000);
        h.negative_spans = vec![ResolvedSpan {
            offset: 0,
            length: 2,
        }];
        h.negative_deltas = vec![1, 1];
        assert_histogram_rejected(
            h,
            RwRejection::NativeHistogramCustomBucketsNegativeSpans { count: 1 },
        );
    }

    /// The exponential schemas keep their negative side: the rejection above
    /// is specific to the custom-buckets sentinel, not a new blanket rule.
    #[test]
    fn exponential_schema_keeps_admitting_negative_spans() {
        let mut h = histogram(1_000);
        h.negative_spans = vec![ResolvedSpan {
            offset: 0,
            length: 2,
        }];
        h.negative_deltas = vec![1, 1];
        // The negative side adds 1 + 2 to the bucket total the reader's
        // count rule checks `count` against.
        h.count = Some(ResolvedCount::Int(17));
        let out = normalize_histograms(vec![h]);
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.histograms_written, 1);
    }

    // --- the custom-buckets zero side (issue #1858) ---

    /// A custom-bucket layout has no zero bucket, so there is no interval for
    /// `zero_threshold` to be the half-width of. Every non-zero pattern is
    /// refused, including a subnormal, which the exponential schemas admit.
    #[test]
    fn custom_buckets_with_a_non_zero_zero_threshold_is_rejected() {
        for threshold in [1e-9f64, f64::MIN_POSITIVE, 5e-324f64, 1.0] {
            let mut h = custom_buckets_histogram(1_000);
            h.zero_threshold = threshold;
            assert_histogram_rejected(
                h,
                RwRejection::NativeHistogramCustomBucketsZeroThreshold {
                    zero_threshold_bits: threshold.to_bits(),
                },
            );
        }
    }

    /// Both IEEE zero patterns are zero for this rule, and both round-trip by
    /// bit pattern. `-0.0` is admitted because Prometheus writes this rule as
    /// `ZeroThreshold == 0` in Go, where `-0.0 == 0` holds; a check spelled as
    /// bit equality against `+0.0` alone would refuse a payload Prometheus
    /// accepts.
    #[test]
    fn custom_buckets_with_either_zero_threshold_zero_pattern_is_admitted() {
        for threshold in [0.0f64, -0.0f64] {
            let mut h = custom_buckets_histogram(1_000);
            h.zero_threshold = threshold;
            let out = normalize_histograms(vec![h]);
            assert!(out.rejected.is_empty(), "{threshold:?}: {:?}", out.rejected);
            assert_eq!(
                expect_histogram(&out).value.zero_threshold.to_bits(),
                threshold.to_bits(),
                "{threshold:?} round-trips by bit pattern"
            );
        }
    }

    /// The same rule on the count side, for both count kinds: a custom-bucket
    /// histogram has no zero bucket to count into. A NaN `zero_count` is not
    /// zero, so it is refused rather than passed by a comparison that is false
    /// for NaN.
    #[test]
    fn custom_buckets_with_a_non_zero_zero_count_is_rejected() {
        let mut h = custom_buckets_histogram(1_000);
        h.zero_count = Some(ResolvedCount::Int(1));
        assert_histogram_rejected(
            h,
            RwRejection::NativeHistogramCustomBucketsZeroCount {
                kind: "integer",
                zero_count_bits: 1,
            },
        );

        for zero_count in [1.0f64, f64::MIN_POSITIVE, 5e-324f64, f64::NAN] {
            let mut h = custom_buckets_histogram(1_000);
            // Keep the fixture a coherent float histogram: a float
            // `zero_count` beside an integer `count` is a shape the
            // mixed-kind rule refuses on its own grounds.
            h.count = Some(ResolvedCount::Float(14.0));
            h.positive_counts = vec![2.0, 5.0, 6.0];
            h.positive_deltas = vec![];
            h.zero_count = Some(ResolvedCount::Float(zero_count));
            assert_histogram_rejected(
                h,
                RwRejection::NativeHistogramCustomBucketsZeroCount {
                    kind: "float",
                    zero_count_bits: zero_count.to_bits(),
                },
            );
        }
    }

    /// An absent `zero_count` reads as zero (what a `GetZeroCountInt()` reader
    /// sees), and a float `-0.0` is zero by the same decision the threshold
    /// rule makes, so neither is refused.
    #[test]
    fn custom_buckets_with_an_absent_or_negative_zero_zero_count_is_admitted() {
        let mut h = custom_buckets_histogram(1_000);
        h.zero_count = None;
        let out = normalize_histograms(vec![h]);
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.histograms_written, 1);

        let mut h = custom_buckets_histogram(1_000);
        h.count = Some(ResolvedCount::Float(14.0));
        h.positive_counts = vec![2.0, 5.0, 6.0];
        h.positive_deltas = vec![];
        h.zero_count = Some(ResolvedCount::Float(-0.0));
        let out = normalize_histograms(vec![h]);
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.histograms_written, 1);
    }

    /// The zero side stays free under the exponential schemas: the rules
    /// above are specific to the `-53` sentinel, not new blanket rules.
    #[test]
    fn exponential_schema_keeps_admitting_a_populated_zero_bucket() {
        let out = normalize_histograms(vec![histogram(1_000)]);
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        let sample = expect_histogram(&out);
        assert_eq!(sample.value.zero_threshold.to_bits(), 1e-9f64.to_bits());
        assert_eq!(out.histograms_written, 1);
    }

    /// The acceptance test for the second round of issue #1858. It drives all
    /// the rules the `-53` custom-buckets schema carries, on both ingest
    /// surfaces, because the first round's defect was exactly a rule enforced
    /// on one surface only.
    ///
    /// The two surfaces enforce these differently and the test asserts each as
    /// it is, not as a claimed equivalence: Remote Write admits the sentinel
    /// schema and validates it rule by rule, while OTLP has no field to carry
    /// bucket boundaries and so refuses `scale == -53` outright, which is
    /// strictly stronger. A mutation that relaxes either side fails here.
    ///
    /// It also pins the `-0.0` decision on both zero-side fields, in both
    /// directions, so "zero" cannot quietly become bit equality against `+0.0`
    /// (which would refuse `-0.0`) or a magnitude test (which would admit a
    /// subnormal).
    #[test]
    fn every_custom_buckets_rule_is_enforced_on_both_surfaces() {
        use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
        use opentelemetry_proto::tonic::metrics::v1::{
            AggregationTemporality, ExponentialHistogram, ExponentialHistogramDataPoint, Metric,
            ResourceMetrics, ScopeMetrics, exponential_histogram_data_point::Buckets,
            metric::Data as MetricData,
        };

        // Surface 1: Remote Write (RW1 and RW2 share this normalizer). One
        // case per rule, each expressed as the single field that makes an
        // otherwise well-formed custom-buckets histogram invalid.
        let mut rule_1 = custom_buckets_histogram(1_000);
        rule_1.custom_values = vec![];

        let mut rule_2 = custom_buckets_histogram(1_000);
        rule_2.negative_spans = vec![ResolvedSpan {
            offset: 0,
            length: 2,
        }];
        rule_2.negative_deltas = vec![1, 1];

        let mut rule_3 = custom_buckets_histogram(1_000);
        rule_3.zero_threshold = 1e-9;

        let mut rule_4 = custom_buckets_histogram(1_000);
        rule_4.zero_count = Some(ResolvedCount::Int(1));

        // A trailing +Inf is strictly greater than its predecessor, so the
        // ascending check admits it; the implicit +Inf bucket must not be
        // written into the boundary list.
        let mut rule_5 = custom_buckets_histogram(1_000);
        rule_5.custom_values = vec![0.5, 1.0, f64::INFINITY];

        // A lone NaN has no `windows(2)` pair, so the ascending check is
        // vacuously true over it.
        let mut rule_6 = custom_buckets_histogram(1_000);
        rule_6.custom_values = vec![f64::NAN];

        // Three positive buckets against one bound. Two bounds are the most
        // one can name, so the third bucket would read `+Inf` on the query
        // side and the second would too.
        let mut rule_7 = custom_buckets_histogram(1_000);
        rule_7.custom_values = vec![0.5];

        let cases = [
            (rule_1, RwRejection::NativeHistogramCustomValuesMismatch),
            (
                rule_2,
                RwRejection::NativeHistogramCustomBucketsNegativeSpans { count: 1 },
            ),
            (
                rule_3,
                RwRejection::NativeHistogramCustomBucketsZeroThreshold {
                    zero_threshold_bits: 1e-9f64.to_bits(),
                },
            ),
            (
                rule_4,
                RwRejection::NativeHistogramCustomBucketsZeroCount {
                    kind: "integer",
                    zero_count_bits: 1,
                },
            ),
            (
                rule_5,
                RwRejection::NativeHistogramCustomBucketsNonFinite {
                    bound_bits: f64::INFINITY.to_bits(),
                },
            ),
            (
                rule_6,
                RwRejection::NativeHistogramCustomBucketsNonFinite {
                    bound_bits: f64::NAN.to_bits(),
                },
            ),
            (
                rule_7,
                RwRejection::NativeHistogramCustomBucketsTooFew {
                    buckets: 3,
                    bounds: 1,
                },
            ),
        ];
        for (h, expected) in cases {
            let out = normalize_histograms(vec![h]);
            assert!(out.histogram_points.is_empty(), "{expected:?}");
            assert_eq!(out.histograms_written, 0, "{expected:?}");
            assert_eq!(out.histograms_dropped, 1, "{expected:?}");
            assert_eq!(out.rejected, vec![expected.clone()]);
            // The sender-facing count this refusal is reported through; the
            // server's dropped-points total sums exactly this.
            assert_eq!(
                out.rejected
                    .iter()
                    .map(RwRejection::rejected_count)
                    .sum::<usize>(),
                1,
                "{expected:?}"
            );
            // The text an operator reads. The Remote Write surface answers
            // 204 and reports the reason only through this rendering, so a
            // message that did not name the field would leave a sender with
            // nothing to fix.
            let rendered = expected.to_string();
            assert!(rendered.contains("-53"), "{rendered}");
        }
        // The rule-specific field name each message has to carry.
        for (rendered, field) in [
            (
                RwRejection::NativeHistogramCustomValuesMismatch.to_string(),
                "custom_values",
            ),
            (
                RwRejection::NativeHistogramCustomBucketsNegativeSpans { count: 1 }.to_string(),
                "negative span",
            ),
            (
                RwRejection::NativeHistogramCustomBucketsZeroThreshold {
                    zero_threshold_bits: 1e-9f64.to_bits(),
                }
                .to_string(),
                "zero_threshold",
            ),
            (
                RwRejection::NativeHistogramCustomBucketsZeroCount {
                    kind: "integer",
                    zero_count_bits: 1,
                }
                .to_string(),
                "zero_count",
            ),
            (
                RwRejection::NativeHistogramCustomBucketsNonFinite {
                    bound_bits: f64::INFINITY.to_bits(),
                }
                .to_string(),
                "not finite",
            ),
            (
                RwRejection::NativeHistogramCustomBucketsTooFew {
                    buckets: 3,
                    bounds: 1,
                }
                .to_string(),
                "custom bound",
            ),
        ] {
            assert!(rendered.contains(field), "{rendered}");
        }

        // The boundary values the rules 3 and 4 decisions rest on. `-0.0` is
        // zero on both fields and stays admitted; the smallest subnormal is
        // not zero on either and is refused, on a surface that admits that
        // same subnormal under an exponential schema.
        let mut minus_zero = custom_buckets_histogram(1_000);
        minus_zero.zero_threshold = -0.0;
        minus_zero.count = Some(ResolvedCount::Float(14.0));
        minus_zero.positive_counts = vec![2.0, 5.0, 6.0];
        minus_zero.positive_deltas = vec![];
        minus_zero.zero_count = Some(ResolvedCount::Float(-0.0));
        let out = normalize_histograms(vec![minus_zero]);
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(
            expect_histogram(&out).value.zero_threshold.to_bits(),
            (-0.0f64).to_bits()
        );

        let mut subnormal = custom_buckets_histogram(1_000);
        subnormal.zero_threshold = 5e-324;
        assert_histogram_rejected(
            subnormal,
            RwRejection::NativeHistogramCustomBucketsZeroThreshold {
                zero_threshold_bits: 5e-324f64.to_bits(),
            },
        );

        // A NaN `zero_count` goes with them: nothing screens `zero_count`
        // before this rule (unlike `zero_threshold`, which
        // `zero_threshold_is_admissible` has already narrowed to the finite
        // non-negatives), so a magnitude test spelled `> 0.0` would admit it
        // here, every comparison with NaN being false.
        for zero_count in [5e-324f64, f64::NAN] {
            let mut h = custom_buckets_histogram(1_000);
            h.count = Some(ResolvedCount::Float(14.0));
            h.positive_counts = vec![2.0, 5.0, 6.0];
            h.positive_deltas = vec![];
            h.zero_count = Some(ResolvedCount::Float(zero_count));
            assert_histogram_rejected(
                h,
                RwRejection::NativeHistogramCustomBucketsZeroCount {
                    kind: "float",
                    zero_count_bits: zero_count.to_bits(),
                },
            );
        }

        // The predicate both zero-side rules rest on, asserted directly so
        // the evidence does not depend on which checks ran before it. Under
        // the call order in `build_histogram_value` an earlier gate has
        // already refused a NaN or infinite `zero_threshold`, so a magnitude
        // test would agree with this on that field by accident.
        for v in [0.0f64, -0.0f64] {
            assert!(is_zero_f64(v), "{v:?}");
        }
        for v in [
            5e-324f64,
            f64::MIN_POSITIVE,
            1e-9,
            -1e-9,
            f64::NAN,
            -f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ] {
            assert!(!is_zero_f64(v), "{v:?}");
        }

        // Surface 2: OTLP, driven with the same four shapes. Its enforcement
        // is the blanket refusal of the sentinel schema, so every case lands
        // on the same typed rejection; what this pins is that not one of them
        // is admitted.
        let otlp_cases = [
            // Rule 1: OTLP has no custom_values field at all, so the sentinel
            // schema can only ever arrive unbacked.
            ExponentialHistogramDataPoint {
                time_unix_nano: 1_000,
                scale: -53,
                ..Default::default()
            },
            // Rule 2: negative buckets under the sentinel schema.
            ExponentialHistogramDataPoint {
                time_unix_nano: 1_000,
                scale: -53,
                count: 2,
                negative: Some(Buckets {
                    offset: 0,
                    bucket_counts: vec![1, 1],
                }),
                ..Default::default()
            },
            // Rule 3: a non-zero zero_threshold under the sentinel schema.
            ExponentialHistogramDataPoint {
                time_unix_nano: 1_000,
                scale: -53,
                zero_threshold: 1e-9,
                ..Default::default()
            },
            // Rule 4: a non-zero zero_count under the sentinel schema.
            ExponentialHistogramDataPoint {
                time_unix_nano: 1_000,
                scale: -53,
                count: 1,
                zero_count: 1,
                ..Default::default()
            },
        ];
        for dp in otlp_cases {
            let otlp = ravel_otlp::normalize::normalize_metrics(
                &tenant(),
                ExportMetricsServiceRequest {
                    resource_metrics: vec![ResourceMetrics {
                        scope_metrics: vec![ScopeMetrics {
                            metrics: vec![Metric {
                                name: "req_latency".to_string(),
                                data: Some(MetricData::ExponentialHistogram(
                                    ExponentialHistogram {
                                        data_points: vec![dp.clone()],
                                        aggregation_temporality: AggregationTemporality::Cumulative
                                            as i32,
                                    },
                                )),
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                },
                &IngestLimits::default(),
                &TenantRules::none(),
                1_000,
            );
            assert!(otlp.histogram_points.is_empty(), "{dp:?}");
            assert!(otlp.points.is_empty(), "{dp:?}");
            assert_eq!(
                otlp.rejected,
                vec![Rejection::NativeHistogramScaleUnsupported { scale: -53 }],
                "{dp:?}"
            );
            // The OTLP-side observability an operator reads the refusal
            // under: the server's normalize-reject counter is fed by exactly
            // this list, and the partial-success `error_message` by the
            // rejection's own `Display`.
            assert_eq!(
                otlp.rejected[0].admission_class(),
                Some(ravel_otlp::AdmissionClass::Structural),
                "{dp:?}"
            );
            assert_eq!(
                ravel_otlp::NormalizeRejectCounts::from_metric_rejections(&otlp.rejected),
                ravel_otlp::NormalizeRejectCounts {
                    skew: 0,
                    structural: 1,
                    resolved_label_bytes: 0,
                },
                "{dp:?}"
            );
            assert_eq!(
                otlp.rejected
                    .iter()
                    .map(Rejection::rejected_count)
                    .sum::<usize>(),
                1,
                "{dp:?}"
            );
            assert!(otlp.rejected[0].to_string().contains("-53"), "{dp:?}");
        }
    }

    // --- zero_threshold admission (issue #1858) ---

    #[test]
    fn negative_zero_threshold_is_refused() {
        let mut h = histogram(1_000);
        h.zero_threshold = -1.0;
        assert_histogram_rejected(
            h,
            RwRejection::NativeHistogramZeroThresholdInvalid {
                zero_threshold_bits: (-1.0f64).to_bits(),
            },
        );
    }

    #[test]
    fn infinite_zero_threshold_is_refused() {
        for threshold in [f64::INFINITY, f64::NEG_INFINITY] {
            let mut h = histogram(1_000);
            h.zero_threshold = threshold;
            assert_histogram_rejected(
                h,
                RwRejection::NativeHistogramZeroThresholdInvalid {
                    zero_threshold_bits: threshold.to_bits(),
                },
            );
        }
    }

    /// The boundary cases this change deliberately leaves admitted, matched
    /// against Prometheus' `Histogram.Validate`, which inspects
    /// `ZeroThreshold` only under the custom-buckets schema and requires it
    /// to equal zero there: it never screens an exponential-schema value for
    /// magnitude, so a subnormal is as valid to Prometheus as `1e-9` is, and
    /// `-0.0` compares equal to zero. Refusing either would refuse a payload
    /// Prometheus itself accepts.
    #[test]
    fn zero_and_subnormal_zero_thresholds_stay_admitted() {
        for threshold in [0.0f64, -0.0f64, f64::MIN_POSITIVE, 5e-324f64] {
            let mut h = histogram(1_000);
            h.zero_threshold = threshold;
            let out = normalize_histograms(vec![h]);
            assert!(out.rejected.is_empty(), "{threshold:?}: {:?}", out.rejected);
            let sample = expect_histogram(&out);
            assert_eq!(
                sample.value.zero_threshold.to_bits(),
                threshold.to_bits(),
                "{threshold:?} round-trips by bit pattern"
            );
        }
    }

    /// Nothing about a rejected histogram panics, and nothing about it is
    /// admitted: every malformed `zero_threshold` produces a typed
    /// [`RwRejection`] and an empty admitted set.
    #[test]
    fn corrupt_zero_thresholds_all_produce_typed_rejections() {
        // Two NaN payloads, including the Prometheus stale marker's, so a
        // check written as a bit-pattern comparison against the canonical
        // NaN would not pass this.
        let stale_marker_nan = f64::from_bits(0x7ff0_0000_0000_0002);
        for threshold in [
            f64::NAN,
            -f64::NAN,
            stale_marker_nan,
            f64::INFINITY,
            f64::NEG_INFINITY,
            -1.0,
            -f64::MIN_POSITIVE,
            f64::MIN,
        ] {
            let mut h = histogram(1_000);
            h.zero_threshold = threshold;
            let out = normalize_histograms(vec![h]);
            assert!(out.histogram_points.is_empty(), "{threshold:?}");
            assert_eq!(
                out.rejected,
                vec![RwRejection::NativeHistogramZeroThresholdInvalid {
                    zero_threshold_bits: threshold.to_bits(),
                }],
                "{threshold:?}"
            );
        }
    }

    /// The acceptance test for issue #1858, and the reason it lives here
    /// rather than once per crate: the defect existed on both ingest
    /// surfaces, so a fix applied to one of them has to fail.
    ///
    /// It also pins the predicate rather than the outcome of one comparison.
    /// A check spelled `if zero_threshold < 0.0 { reject }` is false for
    /// NaN (every comparison with NaN is false), so it passes the negative
    /// case above and admits the NaN this asserts on.
    #[test]
    fn a_nan_zero_threshold_is_refused_on_both_ingest_surfaces() {
        use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
        use opentelemetry_proto::tonic::metrics::v1::{
            AggregationTemporality, ExponentialHistogram, ExponentialHistogramDataPoint, Metric,
            ResourceMetrics, ScopeMetrics, metric::Data as MetricData,
        };

        // Surface 1: Remote Write (RW1 and RW2 share this normalizer).
        let mut h = histogram(1_000);
        h.zero_threshold = f64::NAN;
        let rw = normalize_histograms(vec![h]);
        assert!(rw.histogram_points.is_empty(), "{:?}", rw.histogram_points);
        assert_eq!(rw.histograms_written, 0);
        assert_eq!(rw.histograms_dropped, 1);
        assert_eq!(
            rw.rejected,
            vec![RwRejection::NativeHistogramZeroThresholdInvalid {
                zero_threshold_bits: f64::NAN.to_bits(),
            }]
        );

        // Surface 2: OTLP, driven with the same shape through its own
        // normalizer and its own typed rejection.
        let otlp = ravel_otlp::normalize::normalize_metrics(
            &tenant(),
            ExportMetricsServiceRequest {
                resource_metrics: vec![ResourceMetrics {
                    scope_metrics: vec![ScopeMetrics {
                        metrics: vec![Metric {
                            name: "req_latency".to_string(),
                            data: Some(MetricData::ExponentialHistogram(ExponentialHistogram {
                                data_points: vec![ExponentialHistogramDataPoint {
                                    time_unix_nano: 1_000,
                                    zero_threshold: f64::NAN,
                                    ..Default::default()
                                }],
                                aggregation_temporality: AggregationTemporality::Cumulative as i32,
                            })),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
            },
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000,
        );
        assert!(
            otlp.histogram_points.is_empty(),
            "{:?}",
            otlp.histogram_points
        );
        assert!(otlp.points.is_empty(), "{:?}", otlp.points);
        assert_eq!(
            otlp.rejected,
            vec![Rejection::NativeHistogramZeroThresholdInvalid {
                zero_threshold_bits: f64::NAN.to_bits(),
            }]
        );

        // The sender-facing count both surfaces report a refusal through.
        assert_eq!(
            rw.rejected
                .iter()
                .map(RwRejection::rejected_count)
                .sum::<usize>(),
            1
        );
        assert_eq!(
            otlp.rejected
                .iter()
                .map(Rejection::rejected_count)
                .sum::<usize>(),
            1
        );
        // The OTLP counter reason an operator reads the refusal under: the
        // server's normalize-reject counter is fed by
        // `NormalizeRejectCounts::from_metric_rejections` over exactly this
        // list, so a refusal landing in the wrong class (or in none) is
        // visible here without a server in the loop.
        assert_eq!(
            otlp.rejected[0].admission_class(),
            Some(ravel_otlp::AdmissionClass::Structural)
        );
        assert_eq!(
            ravel_otlp::NormalizeRejectCounts::from_metric_rejections(&otlp.rejected),
            ravel_otlp::NormalizeRejectCounts {
                skew: 0,
                structural: 1,
                resolved_label_bytes: 0,
            }
        );

        // The text an operator reads: the server renders the OTLP
        // partial-success `error_message` from each rejection's `Display`,
        // so the field name has to be in it. Both surfaces name the field,
        // since a message that only said "invalid histogram" would not tell
        // a sender which field to fix.
        for rendered in [rw.rejected[0].to_string(), otlp.rejected[0].to_string()] {
            assert!(rendered.contains("zero_threshold"), "{rendered}");
            assert!(rendered.contains("NaN"), "{rendered}");
        }
    }

    /// The RSEG v5 reader rejects a record whose `count` is below its
    /// `zero_count` or below its bucket total as corrupted. Admitting one
    /// would write bytes that every later query reports unreadable, so it
    /// rejects here instead.
    #[test]
    fn count_below_its_bucket_total_is_rejected() {
        let mut h = histogram(1_000);
        h.count = Some(ResolvedCount::Int(5));
        assert_histogram_rejected(h, RwRejection::NativeHistogramCountInconsistent);
    }

    #[test]
    fn count_below_zero_count_is_rejected() {
        let mut h = histogram(1_000);
        h.zero_count = Some(ResolvedCount::Int(100));
        assert_histogram_rejected(h, RwRejection::NativeHistogramCountInconsistent);
    }

    #[test]
    fn histogram_timestamp_shares_the_scalar_skew_bounds() {
        let limits = IngestLimits::default();
        let mut s = series(vec![label("__name__", "h")], vec![]);
        // Far enough in the future to exceed max_future_skew_ns at an
        // ingest clock of 0.
        s.histograms = vec![histogram(i64::from(i32::MAX))];
        let out = normalize_resolved(
            &tenant(),
            request(vec![s]),
            &limits,
            &TenantRules::none(),
            0,
        );
        assert!(out.histogram_points.is_empty());
        assert_eq!(out.histograms_written, 0);
        assert_eq!(out.histograms_dropped, 1);
        assert!(
            matches!(
                out.rejected.as_slice(),
                [RwRejection::Otlp {
                    reason: Rejection::FutureSkew { .. },
                    ..
                }]
            ),
            "{:?}",
            out.rejected
        );
    }

    /// One malformed histogram must not take the series' other points with
    /// it: admission is per point, like scalar samples.
    #[test]
    fn a_rejected_histogram_leaves_the_rest_of_its_series_admitted() {
        let mut bad = histogram(2_000);
        bad.positive_deltas = vec![1, -5, 1];
        let mut s = series(vec![label("__name__", "mixed")], vec![sample(1_000, 1.0)]);
        s.histograms = vec![histogram(1_000), bad];
        let out = normalize_resolved(
            &tenant(),
            request(vec![s]),
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert_eq!(out.points.len(), 1, "the scalar sample");
        assert_eq!(out.histogram_points.len(), 1, "the well-formed histogram");
        assert_eq!(out.histograms_written, 1);
        assert_eq!(out.histograms_dropped, 1);
        assert_eq!(
            out.rejected,
            vec![RwRejection::NativeHistogramDeltaOutOfRange]
        );
    }

    /// A histogram and a scalar sample carrying the same label set are the
    /// same series identity on the wire; both points therefore resolve to
    /// one `SeriesId`. Storage resolves the resulting value-kind conflict
    /// downstream (crates/ravel-ingest), not here.
    #[test]
    fn histogram_and_scalar_points_in_one_series_share_its_series_id() {
        let mut s = series(vec![label("__name__", "mixed")], vec![sample(1_000, 1.0)]);
        s.histograms = vec![histogram(2_000)];
        let out = normalize_resolved(
            &tenant(),
            request(vec![s]),
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert_eq!(out.points.len(), 1);
        assert_eq!(out.histogram_points.len(), 1);
        assert_eq!(out.points[0].series_id, out.histogram_points[0].series_id);
    }

    /// Native histograms count toward the per-request data-point limit: one
    /// histogram sample is one stored point, the same as one scalar sample.
    #[test]
    fn histograms_count_toward_the_data_point_limit() {
        let limits = IngestLimits {
            max_data_points_per_request: 2,
            ..IngestLimits::default()
        };
        let mut s = series(vec![label("__name__", "h")], vec![sample(1_000, 1.0)]);
        s.histograms = vec![histogram(1_000), histogram(2_000)];
        let out = normalize_resolved(
            &tenant(),
            request(vec![s]),
            &limits,
            &TenantRules::none(),
            1_000_000,
        );
        assert!(out.points.is_empty());
        assert!(out.histogram_points.is_empty());
        assert_eq!(
            out.rejected,
            vec![RwRejection::Otlp {
                reason: Rejection::TooManyDataPoints { count: 3, max: 2 },
                count: 3,
            }]
        );
    }

    #[test]
    fn invalid_labels_reject_histogram_entries_too() {
        // No __name__: the whole series (its scalar samples AND its
        // histogram entries) is unidentifiable, so both reject together
        // rather than the histogram counter firing independently.
        let mut s = series(vec![label("job", "svc")], vec![sample(1_000, 1.0)]);
        s.histograms = vec![histogram(1_000), histogram(2_000), histogram(3_000)];
        let out = normalize_resolved(
            &tenant(),
            request(vec![s]),
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert!(out.points.is_empty());
        assert!(out.histogram_points.is_empty());
        assert_eq!(out.histograms_dropped, 0);
        assert_eq!(
            out.rejected,
            vec![RwRejection::Otlp {
                reason: Rejection::EmptyMetricName { count: 4 },
                count: 4,
            }]
        );
    }

    // --- exemplars (ADR-0047 decisions 1 and 2) ---

    const TRACE_ID_HEX: &str = "0123456789abcdef0123456789abcdef";
    const TRACE_ID_BYTES: [u8; 16] = [
        0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd,
        0xef,
    ];
    const SPAN_ID_HEX: &str = "fedcba9876543210";
    const SPAN_ID_BYTES: [u8; 8] = [0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32, 0x10];

    fn exemplar(ts_ms: i64, value: f64, labels: Vec<Label>) -> ResolvedExemplar {
        ResolvedExemplar {
            ts_ms,
            value,
            labels,
        }
    }

    fn series_with_exemplars(exemplars: Vec<ResolvedExemplar>) -> ResolvedSeries {
        let mut s = series(vec![label("__name__", "up")], vec![sample(1_000, 1.0)]);
        s.exemplars = exemplars;
        s
    }

    #[test]
    fn exemplar_with_well_formed_ids_is_carried_with_them_decoded_byte_for_byte() {
        let s = series_with_exemplars(vec![exemplar(
            1_000,
            2.5,
            vec![
                label(TRACE_ID_LABEL, TRACE_ID_HEX),
                label(SPAN_ID_LABEL, SPAN_ID_HEX),
                label("env", "prod"),
            ],
        )]);
        let mut cap = ExemplarCap::default();
        let result = normalize_with_exemplars(
            &tenant(),
            request(vec![s]),
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
            &mut cap,
        );

        assert_eq!(result.exemplars.len(), 1);
        let carried = &result.exemplars[0];
        assert_eq!(carried.series_id, result.output.points[0].series_id);
        assert_eq!(carried.exemplar.ts_ns, 1_000_000_000);
        assert_eq!(carried.exemplar.value_bits, 2.5f64.to_bits());
        assert_eq!(carried.exemplar.trace_id, TRACE_ID_BYTES);
        assert_eq!(carried.exemplar.span_id, SPAN_ID_BYTES);
        // The conventional id labels are consumed into the fixed-size arrays;
        // every other label stays a filtered attribute.
        assert_eq!(
            carried.exemplar.filtered_attributes,
            vec![label("env", "prod")]
        );
        assert_eq!(result.output.exemplars_dropped, 0);
    }

    #[test]
    fn two_exemplars_for_one_series_in_one_window_admit_the_newest_and_count_one_dropped() {
        let s = series_with_exemplars(vec![
            exemplar(1_000, 1.0, vec![label(TRACE_ID_LABEL, TRACE_ID_HEX)]),
            exemplar(5_000, 2.0, vec![]),
        ]);
        let mut cap = ExemplarCap::default();
        let result = normalize_with_exemplars(
            &tenant(),
            request(vec![s]),
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
            &mut cap,
        );

        // Both land in the window starting at 0 (10 s wide), so the cap keeps
        // one: the newest, since candidates are offered newest-first.
        assert_eq!(result.exemplars.len(), 1);
        assert_eq!(result.exemplars[0].exemplar.ts_ns, 5_000_000_000);
        assert_eq!(result.output.exemplars_dropped, 1);
    }

    /// FINDING 4: two exemplars on one series with identical `ts_ns` must break
    /// the tie deterministically. Candidates are sorted descending by `ts_ns`
    /// with a stable sort, so the first in wire order wins the tie and is
    /// offered to the cap first. Distinguishable values (1.0 then 2.0) let the
    /// assertion name the survivor; an unstable sort could keep either.
    #[test]
    fn identical_timestamp_exemplars_keep_the_first_in_wire_order() {
        // 300 exemplars over 5 timestamps, all inside the first 10 s window, so
        // the cap admits exactly one. The winner must be the first in wire
        // order among those at the newest timestamp.
        //
        // The size and the mixed timestamps are the point. `sort_unstable`
        // insertion-sorts a short slice, which preserves input order, so a
        // two-element or all-equal input cannot tell a stable sort from an
        // unstable one: an earlier version of this test passed against the
        // unfixed code. At this length, with duplicates among distinct keys,
        // swapping `sort_by_key` for `sort_unstable_by_key` does fail it.
        let timestamps_ms = [3_000i64, 9_000, 1_000, 9_000, 5_000];
        let mut exemplars = Vec::with_capacity(300);
        for round in 0..60i64 {
            for (slot, ts_ms) in timestamps_ms.iter().enumerate() {
                // Value encodes wire position, so the assertion names one
                // exemplar exactly.
                let position = round * 5 + slot as i64;
                exemplars.push(exemplar(*ts_ms, position as f64, vec![]));
            }
        }
        // The newest timestamp is 9 s, and its first appearance in wire order
        // is position 1.
        let expected_position = 1.0f64;

        let s = series_with_exemplars(exemplars);
        let mut cap = ExemplarCap::default();
        let result = normalize_with_exemplars(
            &tenant(),
            request(vec![s]),
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
            &mut cap,
        );

        assert_eq!(result.exemplars.len(), 1);
        assert_eq!(
            result.exemplars[0].exemplar.ts_ns, 9_000_000_000,
            "the newest timestamp in the window must win"
        );
        assert_eq!(
            result.exemplars[0].exemplar.value_bits,
            expected_position.to_bits(),
            "among equal timestamps the first in wire order must win"
        );
        assert_eq!(result.output.exemplars_dropped, 299);
    }

    #[test]
    fn two_exemplars_for_one_series_in_different_windows_are_both_admitted() {
        let s = series_with_exemplars(vec![
            exemplar(1_000, 1.0, vec![]),
            exemplar(12_000, 2.0, vec![]),
        ]);
        let mut cap = ExemplarCap::default();
        let result = normalize_with_exemplars(
            &tenant(),
            request(vec![s]),
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
            &mut cap,
        );

        // 1 s and 12 s fall in the windows starting at 0 and at 10 s.
        assert_eq!(result.exemplars.len(), 2);
        let mut carried: Vec<i64> = result.exemplars.iter().map(|e| e.exemplar.ts_ns).collect();
        carried.sort_unstable();
        assert_eq!(carried, vec![1_000_000_000, 12_000_000_000]);
        assert_eq!(result.output.exemplars_dropped, 0);
    }

    #[test]
    fn malformed_id_labels_leave_all_zero_ids_and_keep_the_exemplar_intact() {
        let s = series_with_exemplars(vec![exemplar(
            1_000,
            3.5,
            vec![
                // Too short, and not hex at all.
                label(TRACE_ID_LABEL, "abcd"),
                label(SPAN_ID_LABEL, "zzzzzzzzzzzzzzzz"),
                label("env", "prod"),
            ],
        )]);
        let mut cap = ExemplarCap::default();
        let result = normalize_with_exemplars(
            &tenant(),
            request(vec![s]),
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
            &mut cap,
        );

        assert_eq!(result.exemplars.len(), 1);
        let carried = &result.exemplars[0].exemplar;
        assert_eq!(carried.trace_id, [0u8; 16]);
        assert_eq!(carried.span_id, [0u8; 8]);
        assert_eq!(carried.ts_ns, 1_000_000_000);
        assert_eq!(carried.value_bits, 3.5f64.to_bits());
        // Nothing is lost: an id label that did not decode stays a plain
        // filtered attribute rather than being swallowed by the failed parse.
        assert_eq!(
            carried.filtered_attributes,
            vec![
                label(TRACE_ID_LABEL, "abcd"),
                label(SPAN_ID_LABEL, "zzzzzzzzzzzzzzzz"),
                label("env", "prod"),
            ]
        );
        assert_eq!(result.output.exemplars_dropped, 0);
    }

    #[test]
    fn exemplar_value_round_trips_nan_payload_and_negative_zero_by_bit_pattern() {
        let nan_bits = 0x7ff8_0000_dead_beef_u64;
        let s = series_with_exemplars(vec![
            exemplar(1_000, f64::from_bits(nan_bits), vec![]),
            exemplar(12_000, -0.0, vec![]),
        ]);
        let mut cap = ExemplarCap::default();
        let result = normalize_with_exemplars(
            &tenant(),
            request(vec![s]),
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
            &mut cap,
        );

        let mut bits: Vec<u64> = result
            .exemplars
            .iter()
            .map(|e| e.exemplar.value_bits)
            .collect();
        bits.sort_unstable();
        let mut expected = vec![nan_bits, (-0.0f64).to_bits()];
        expected.sort_unstable();
        assert_eq!(bits, expected);
        assert_ne!((-0.0f64).to_bits(), 0.0f64.to_bits());
    }

    #[test]
    fn cap_is_per_series_so_two_series_in_one_window_both_admit() {
        let mut first = series_with_exemplars(vec![exemplar(1_000, 1.0, vec![])]);
        first.labels = vec![label("__name__", "up"), label("job", "a")];
        let mut second = series_with_exemplars(vec![exemplar(1_500, 2.0, vec![])]);
        second.labels = vec![label("__name__", "up"), label("job", "b")];

        let mut cap = ExemplarCap::default();
        let result = normalize_with_exemplars(
            &tenant(),
            request(vec![first, second]),
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
            &mut cap,
        );

        assert_eq!(result.exemplars.len(), 2);
        assert_ne!(result.exemplars[0].series_id, result.exemplars[1].series_id);
        assert_eq!(result.output.exemplars_dropped, 0);
    }

    #[test]
    fn cap_spans_requests_when_the_caller_owns_it() {
        let limits = IngestLimits::default();
        let mut cap = ExemplarCap::default();
        let first = normalize_with_exemplars(
            &tenant(),
            request(vec![series_with_exemplars(vec![exemplar(
                1_000,
                1.0,
                vec![],
            )])]),
            &limits,
            &TenantRules::none(),
            1_000_000,
            &mut cap,
        );
        // Same series, same window, a separate request: the long-lived cap is
        // the only thing that can see the collision, which is why it is the
        // caller's (ADR-0047 decision 2).
        let second = normalize_with_exemplars(
            &tenant(),
            request(vec![series_with_exemplars(vec![exemplar(
                9_000,
                2.0,
                vec![],
            )])]),
            &limits,
            &TenantRules::none(),
            1_000_000,
            &mut cap,
        );

        assert_eq!(first.exemplars.len(), 1);
        assert!(second.exemplars.is_empty());
        assert_eq!(second.output.exemplars_dropped, 1);
    }

    #[test]
    fn exemplar_whose_timestamp_fails_event_time_bounds_is_dropped_and_counted() {
        let s = series_with_exemplars(vec![exemplar(i64::MAX, 1.0, vec![])]);
        let mut cap = ExemplarCap::default();
        let result = normalize_with_exemplars(
            &tenant(),
            request(vec![s]),
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
            &mut cap,
        );

        assert!(result.exemplars.is_empty());
        assert_eq!(result.output.exemplars_dropped, 1);
        // The series' own sample is unaffected: an exemplar is a hint, never a
        // reason to reject a measurement.
        assert_eq!(result.output.points.len(), 1);
    }

    /// The legacy entry point keeps working and now counts every exemplar it
    /// drops, including the ones the cap admits but this wrapper discards
    /// (nothing stores exemplars on this path yet; see `normalize_resolved`).
    #[test]
    fn exemplars_of_a_rejected_series_are_counted_dropped() {
        let admitted = series_with_exemplars(vec![
            exemplar(1_000, 1.0, vec![]),
            exemplar(5_000, 2.0, vec![]),
        ]);
        let mut rejected_series = series(vec![label("job", "svc")], vec![sample(1_000, 1.0)]);
        rejected_series.exemplars = vec![exemplar(1_000, 1.0, vec![])];

        let out = normalize_resolved(
            &tenant(),
            request(vec![admitted, rejected_series]),
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        // The admitted series' two same-window exemplars: one loses the cap and
        // one is admitted-then-discarded by this wrapper. The rejected series
        // has no `SeriesId` to attach its one to. All three are dropped, so all
        // three are counted (FINDING 3: a discarded admission is still a drop).
        assert_eq!(out.exemplars_dropped, 3);
    }

    #[test]
    fn exemplars_are_dropped_and_counted_when_the_whole_request_is_too_large() {
        let limits = IngestLimits {
            max_data_points_per_request: 1,
            ..IngestLimits::default()
        };
        let s = series_with_exemplars(vec![
            exemplar(1_000, 1.0, vec![]),
            exemplar(12_000, 2.0, vec![]),
        ]);
        let mut with_two_points = s.clone();
        with_two_points.samples.push(sample(2_000, 2.0));

        let mut cap = ExemplarCap::default();
        let result = normalize_with_exemplars(
            &tenant(),
            request(vec![with_two_points]),
            &limits,
            &TenantRules::none(),
            1_000_000,
            &mut cap,
        );

        assert!(result.exemplars.is_empty());
        assert_eq!(result.output.exemplars_dropped, 2);
    }

    // --- metadata: accepted-and-dropped, counted ---

    #[test]
    fn metadata_dropped_is_request_level_tally() {
        use ravel_otlp::metadata::{MetricKind, MetricMetadata};
        let mut req = request(vec![series(
            vec![label("__name__", "up")],
            vec![sample(1_000, 1.0)],
        )]);
        // `metadata_dropped` is the resolved metadata list length now that the
        // tuple is surfaced rather than tallied (ADR-0085 Decision 1).
        req.metadata = (0..5)
            .map(|i| MetricMetadata {
                family_name: format!("m{i}"),
                kind: MetricKind::Unknown,
                help: String::new(),
                unit: String::new(),
            })
            .collect();
        let out = normalize_resolved(
            &tenant(),
            req,
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert_eq!(out.metadata_dropped, 5);
    }

    #[test]
    fn created_timestamps_dropped_is_always_zero_for_rw1() {
        let req = request(vec![series(
            vec![label("__name__", "up")],
            vec![sample(1_000, 1.0)],
        )]);
        let out = normalize_resolved(
            &tenant(),
            req,
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert_eq!(out.created_timestamps_dropped, 0);
    }

    #[test]
    fn created_timestamps_dropped_mirrors_resolved_tally() {
        let mut req = request(vec![series(
            vec![label("__name__", "up")],
            vec![sample(1_000, 1.0)],
        )]);
        req.created_timestamps_count = 3;
        let out = normalize_resolved(
            &tenant(),
            req,
            &IngestLimits::default(),
            &TenantRules::none(),
            1_000_000,
        );
        assert_eq!(out.created_timestamps_dropped, 3);
    }

    // --- request-level cap ---

    #[test]
    fn too_many_data_points_rejects_whole_request() {
        let limits = IngestLimits {
            max_data_points_per_request: 2,
            ..IngestLimits::default()
        };
        let req = request(vec![series(
            vec![label("__name__", "up")],
            vec![sample(1_000, 1.0), sample(2_000, 2.0), sample(3_000, 3.0)],
        )]);
        let out = normalize_resolved(&tenant(), req, &limits, &TenantRules::none(), 1_000_000);
        assert!(out.points.is_empty());
        assert_eq!(
            out.rejected,
            vec![RwRejection::Otlp {
                reason: Rejection::TooManyDataPoints { count: 3, max: 2 },
                count: 3,
            }]
        );
    }

    #[test]
    fn histogram_only_request_counts_toward_the_request_level_cap() {
        // No scalar samples at all: the request-level total must still
        // count native histogram entries (matching the per-series formula
        // in `normalize_series`), or a histogram-heavy request slips past
        // the cap while `samples.len()` alone stays at 0.
        let limits = IngestLimits {
            max_data_points_per_request: 2,
            ..IngestLimits::default()
        };
        let mut s = series(vec![label("__name__", "h")], vec![]);
        s.histograms = vec![histogram(1_000), histogram(2_000), histogram(3_000)];
        let out = normalize_resolved(
            &tenant(),
            request(vec![s]),
            &limits,
            &TenantRules::none(),
            1_000_000,
        );
        assert!(out.points.is_empty());
        assert_eq!(
            out.rejected,
            vec![RwRejection::Otlp {
                reason: Rejection::TooManyDataPoints { count: 3, max: 2 },
                count: 3,
            }]
        );
    }

    // --- cross-protocol identity vector ---

    #[test]
    fn classic_histogram_series_match_expected_series_ids_and_values() {
        let tenant = TenantId::new("t-fixture");
        let ts_ms = 1_700_000_000_000;
        let base_labels = |extra: &[(&str, &str)]| -> Vec<Label> {
            let mut labels = vec![
                label("__name__", ""), // overwritten per-series below
                label("job", "svc"),
                label("instance", "i-1"),
            ];
            labels.remove(0);
            for (n, v) in extra {
                labels.push(label(n, v));
            }
            labels
        };

        let mut series_list = Vec::new();
        for (le, value) in [("0.1", 1.0), ("1", 3.0), ("10", 6.0), ("+Inf", 10.0)] {
            let mut labels = base_labels(&[("le", le)]);
            labels.push(label("__name__", "http_request_duration_seconds_bucket"));
            series_list.push(series(labels, vec![sample(ts_ms, value)]));
        }
        for (suffix, value) in [("_sum", 42.5), ("_count", 10.0)] {
            let mut labels = base_labels(&[]);
            labels.push(label(
                "__name__",
                &format!("http_request_duration_seconds{suffix}"),
            ));
            series_list.push(series(labels, vec![sample(ts_ms, value)]));
        }

        let out = normalize_resolved(
            &tenant,
            request(series_list),
            &IngestLimits::default(),
            &TenantRules::none(),
            ts_ms * 1_000_000 + 1,
        );
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
        assert_eq!(out.points.len(), 6);

        let expect_id = |metric_name: &str, extra: &[(&str, &str)]| {
            let mut labels = vec![label("job", "svc"), label("instance", "i-1")];
            for (n, v) in extra {
                labels.push(label(n, v));
            }
            SeriesId::compute(&tenant, metric_name, &LabelSet::new(labels).expect("valid"))
                .expect("id")
        };

        let bucket_ids: Vec<_> = [("0.1", 1.0), ("1", 3.0), ("10", 6.0), ("+Inf", 10.0)]
            .iter()
            .map(|(le, _)| expect_id("http_request_duration_seconds_bucket", &[("le", le)]))
            .collect();
        let sum_id = expect_id("http_request_duration_seconds_sum", &[]);
        let count_id = expect_id("http_request_duration_seconds_count", &[]);

        for (i, (_, expected_value)) in [("0.1", 1.0), ("1", 3.0), ("10", 6.0), ("+Inf", 10.0)]
            .iter()
            .enumerate()
        {
            assert_eq!(out.points[i].series_id, bucket_ids[i]);
            assert_eq!(out.points[i].sample.value, *expected_value);
        }
        assert_eq!(out.points[4].series_id, sum_id);
        assert_eq!(out.points[4].sample.value, 42.5);
        assert_eq!(out.points[5].series_id, count_id);
        assert_eq!(out.points[5].sample.value, 10.0);
    }

    /// `normalize_resolved` discards the exemplars the cap admits, so its
    /// IPCrypt tally counts the sample label and not the exemplar's, while
    /// `normalize_with_exemplars` returns the exemplar and counts both.
    #[test]
    fn normalize_resolved_tally_counts_no_discarded_exemplar() {
        use ravel_ipcrypt::policy::{Variant, parse_policy_file};
        use ravel_ipcrypt::render::RenderOutcome;
        use ravel_types::TenantHash;

        let sanitize = |key: &str| ravel_otlp::normalize::sanitize_label_name(key.to_string());
        let policy = parse_policy_file(
            "[defaults]\nrules = [{ key = \"client.ip\", variant = \"deterministic\" }]\n",
            sanitize,
        )
        .expect("policy parses");
        let rules = TenantRules::resolve(
            &policy,
            "acme",
            &TenantHash([9u8; 16]),
            &[7u8; 32],
            sanitize,
        )
        .expect("rules resolve");
        let ruled_series = || {
            let mut s = series(
                vec![label("__name__", "up"), label("client_ip", "192.0.2.1")],
                vec![sample(1_000, 1.0)],
            );
            s.exemplars = vec![exemplar(1_000, 0.5, vec![label("client_ip", "192.0.2.2")])];
            s
        };
        let encrypted =
            |tally: &IpcryptTally| tally.count(Variant::Deterministic, RenderOutcome::Encrypted);

        let mut cap = ExemplarCap::default();
        let kept = normalize_with_exemplars(
            &tenant(),
            request(vec![ruled_series()]),
            &IngestLimits::default(),
            &rules,
            1_000_000,
            &mut cap,
        );
        assert_eq!(kept.exemplars.len(), 1);
        assert_eq!(encrypted(&kept.output.ipcrypt_tally), 2);

        let discarded = normalize_resolved(
            &tenant(),
            request(vec![ruled_series()]),
            &IngestLimits::default(),
            &rules,
            1_000_000,
        );
        assert_eq!(discarded.points.len(), 1);
        assert_eq!(discarded.exemplars_dropped, 1);
        assert_eq!(encrypted(&discarded.ipcrypt_tally), 1);
    }

    proptest::proptest! {
        /// Arbitrary exemplar input never panics, and never turns an exemplar
        /// into a stored record without accounting for it: every exemplar in
        /// the request is either carried or counted dropped, exactly once.
        #[test]
        fn arbitrary_exemplars_never_panic_and_are_always_accounted(
            wire in proptest::collection::vec(
                (
                    proptest::prelude::any::<i64>(),
                    proptest::prelude::any::<f64>(),
                    proptest::collection::vec(
                        ("[a-z_]{0,4}|trace_id|span_id", "[0-9a-zA-Z]{0,34}"),
                        0..4,
                    ),
                ),
                0..8,
            ),
        ) {
            let exemplars: Vec<ResolvedExemplar> = wire
                .into_iter()
                .map(|(ts_ms, value, labels)| ResolvedExemplar {
                    ts_ms,
                    value,
                    labels: labels
                        .into_iter()
                        .map(|(name, value)| Label { name, value })
                        .collect(),
                })
                .collect();
            let total = exemplars.len();
            let mut cap = ExemplarCap::default();
            let result = normalize_with_exemplars(
                &tenant(),
                request(vec![series_with_exemplars(exemplars)]),
                &IngestLimits::default(),
                &TenantRules::none(),
                1_000_000,
                &mut cap);
            proptest::prop_assert_eq!(
                result.exemplars.len() + result.output.exemplars_dropped,
                total
            );
        }
    }
}
