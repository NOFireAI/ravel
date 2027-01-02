# ADR-0016: OTLP explicit-bounds histograms and summaries explode to Prometheus-convention series

Status: Accepted

Amends: none
Amended-by: ADR-2708, ADR-5698

## Context

ravel-otlp normalizes only Gauge and Sum today; OTLP `Histogram`
(explicit bucket bounds), `Summary`, and `ExponentialHistogram` points
are rejected with `UnsupportedMetricType`. This ADR decides the first
two. `ExponentialHistogram` is ADR-0017: it genuinely cannot be
flattened without losing the sparse bucket structure, so it is a
different decision with a different cost.

An OTLP `HistogramDataPoint` is one atomic message per timestamp: count,
optional sum, `bucket_counts` (per-bucket, not cumulative; length =
len(explicit_bounds) + 1), strictly increasing `explicit_bounds`,
optional min/max, exemplars, flags. It is semantically a classic
Prometheus histogram but not wire-identical: Prometheus represents the
same data as N independent float series (`name_bucket{le="X"}` with
cumulative counts, `name_sum`, `name_count`), which is exactly what
Remote Write transmits and exactly what Ravel's scalar sample path
already stores. `SummaryDataPoint` is the same story with
`{quantile="X"}` value series instead of cumulative buckets.

## Alternatives

1. A structured histogram value type in the segment format, one atomic
   sample per timestamp. Preserves point-in-time atomicity across
   buckets and avoids series multiplication, but:
   - It requires opening the format-change procedure for data that has
     a lossless scalar representation, while RW-ingested classic
     histograms (ADR-0015) arrive pre-exploded as N series and would be
     stored scalar regardless. One logical shape would then live in two
     storage representations depending on arrival protocol, and every
     query-path feature (histogram_quantile, rate over buckets,
     label_values on le) would have to unify them forever.
   - The atomicity it preserves is not something the Prometheus
     ecosystem relies on: RW receivers (Prometheus itself, Mimir,
     Thanos) ingest classic histogram series with no cross-series
     atomicity, and PromQL is specified against the exploded shape.
   Rejected.
2. Explode into Prometheus-convention scalar series (chosen): each
   `HistogramDataPoint` becomes one sample on each of
   `{name}_bucket{le="<bound>"}` (cumulative counts, one per explicit
   bound), `{name}_bucket{le="+Inf"}` (= count), `{name}_sum` (when sum
   is present), and `{name}_count`; each `SummaryDataPoint` becomes
   `{name}{quantile="<q>"}` per quantile plus `{name}_sum` and
   `{name}_count`. Zero storage change; the query engine sees one
   representation of classic histograms regardless of ingest protocol.

The trade is stated, not hidden: explosion multiplies series (a
10-bucket histogram is 13 series) and drops cross-bucket write
atomicity (bucket series of one point can even land via different
shards and become visible at slightly different times). Both costs are
the ones the entire Prometheus ecosystem already pays and its query
semantics are defined against; the schema-sharing catalog (ADR-0027)
specifically amortizes the per-series metadata cost, since all bucket
series of a histogram share one label schema differing only in the `le`
value ordinal.

## Decision

Option 2, implemented in ravel-otlp (extension of the existing
normalizer, not a new crate: the input surface is still OTLP).

Exactness rules, the load-bearing details:

- Cumulative accumulation: `le=bound_i` carries
  sum(bucket_counts[0..=i]); `+Inf` carries the point's `count`.
  Accumulation is overflow-checked; fixed64 counts convert to f64 with
  the same precision caveat every Prometheus counter already has
  (exact to 2^53).
- Label-value formatting for `le` and `quantile` must match the
  OTel-to-Prometheus mapping used by the collector's
  prometheusremotewrite exporter (Go shortest-representation float
  formatting) byte-for-byte. This is series identity: the same
  histogram arriving OTLP-exploded and RW-classic must produce
  identical SeriesIds, and Rust's default shortest f64 formatting
  differs from Go's in edge cases (exponent forms). The formatting
  function is pinned by golden vectors generated from the Go
  implementation.
- Cumulative temporality only; delta points are rejected with the
  existing `UnsupportedTemporality` (delta-to-cumulative conversion
  requires cross-request state, which stateless compute forbids). This
  matches the existing Sum rule. (A delta point can be stored without that
  conversion, see the ADR-5698 delta amendment below.)
- Data-point flags: a `NoRecordedValue` point maps to Prometheus stale
  markers on the exploded series, matching the collector's mapping, so
  staleness semantics survive the protocol boundary.
- Sanitization, resource-attribute mapping, admission limits, and skew
  bounds are unchanged from the existing gauge/sum path; the exploded
  series pass through the same `build_point`-equivalent checks
  per-series. Two request-level bounds specific to the explosion were
  added later (see the ADR-2708 D2 amendment below).
- min/max fields have no Prometheus-convention representation and are
  dropped with a per-request counter (visible, not silent); same for
  histogram exemplars pending ADR-0017's exemplar decision.
- Rejection stays atomic per data point: if any exploded series of a
  point fails admission (label limits, skew), the whole data point is
  rejected with one Rejection, so a histogram is never stored with
  some buckets missing. Nothing is partially exploded.

## Consequences

- No storage or format change; no new dependencies; the change is
  contained in ravel-otlp (and its differential tests).
- The `UnsupportedMetricType` rejection surface shrinks to
  ExponentialHistogram only (until ADR-0017 storage lands).
- Correctness gate, extending the ADR-0011 discipline: (a) golden
  differential vectors against the collector's prometheusremotewrite
  mapping for bucket/quantile label formatting and staleness flags;
  (b) cross-protocol identity: the same logical histogram ingested as
  OTLP and as RW classic series (ADR-0015) yields identical SeriesIds
  and samples.
- Admission accounting changes shape: one OTLP data point admits as N
  normalized points. Per-request data-point limits keep counting OTLP
  data points (the wire unit senders reason about), while downstream
  buffer sizing sees the multiplied count; the plan's tickets carry a
  measurement note for max_data_points_per_request sizing. The label bytes
  the explosion copies are now bounded per request too (see the ADR-2708 D2
  amendment below).
- ravel-otap's normalizer mirrors ravel-otlp point-for-point and gains
  the same explosion when its metrics tables carry histogram/summary
  payloads; that lands as a follow-up ticket under the OTLP-vs-OTAP
  differential gate, not silently.

## Amendment (2026-10-10): ADR-2708 D2 bounds the explosion's label copies

<!-- amendment-applies: sections="Decision|Consequences" pointer="ADR-2708 D2 amendment" -->

Each exploded series carries its own copy of the data point's labels, so one
classic histogram point builds `bounds + 3` label sets and one summary point
`quantiles + 2`. The per-point attribute and length limits did not bound the
product, and nothing bounded a summary's quantile count. ADR-2708 D2 adds two
bounds, both in `IngestLimits` and neither configurable:

- `max_summary_quantiles` (64) rejects a summary data point with more
  quantiles, the way `max_histogram_buckets` (160) already rejects a classic
  histogram data point with more bounds. Rejection stays atomic per data
  point.
- `max_resolved_label_bytes_per_request` (256 MiB) rejects the whole request
  when a read-only projection of the label bytes normalization would build
  exceeds it. The projection weights each point by the multiplicity above.

Series identity, label formatting and the exactness rules above are unchanged.
ADR-2708 D2 is normative for the projection and its budget charge.

## Amendment (2027-01-01, #5720): ADR-5698 explodes delta histograms too

<!-- amendment-applies: sections="Decision" pointer="ADR-5698 delta amendment" -->

This is the ADR-5698 delta amendment. The reason the Decision gives for
"cumulative temporality only" rules out converting a delta point, not storing
it. With the gate of ADR-5698 open, the OTLP and OTAP normalizers explode a
delta `Histogram` data point by the rules above, and each exploded series is a
delta scalar: `_bucket`, `_sum` and `_count` hold the change over the point's
own interval, at `time_unix_nano`. Names, `le` values, staleness, exemplars,
limits and the atomic rejection are those of a cumulative point.

"Cumulative accumulation" in the Decision is the running sum across the buckets
of one data point, and it applies to a delta point as well: `le` buckets are
cumulative in `le`, not in time. Nothing is added from one data point to the
next.

The gate is closed by default, and no server opens it before #5721. (Since #5721
`ravel-server` opens it while `rseg` 8 is active; see the server gate amendment in
ADR-5698.) While it is closed a delta point is rejected with `UnsupportedTemporality`, as the Decision
says, and the rejection names the reason. Unspecified temporality is rejected
with the gate open or closed. Summaries carry no temporality and do not change.

Refs: #5720
