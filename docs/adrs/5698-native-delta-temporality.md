# ADR-5698: Delta-temporality metrics are stored as they arrive, with temporality recorded per series per object

Status: Accepted (2026-12-30); implemented (#5716 to #5721, as the amendments
below record). Epic #5698. The number is the epic issue number. It bumps
RSEG to version 8 (class A, family `rseg`) and the queryfrag protocol
version. It depends on ADR-0716 (accepted with this ADR; its decisions 1 to 3,
issues #716 and #789, were built first). This ADR does not restate its
decisions.

Amends: ADR-0016

## Context

Ravel rejects every OTLP Sum, Histogram and ExponentialHistogram whose
aggregation temporality is not cumulative
(`crates/ravel-otlp/src/normalize.rs:674,704,732`;
`crates/ravel-otap/src/normalize.rs:3005,3586`). The whole metric is
dropped, the response is HTTP 200 with `partial_success`, and the points are
counted under `ravel_admission_rejected_total{reason="structural"}`.
`docs/guides/ingest.md` calls the restriction permanent and sends the
operator to the SDK temporality preference or to the collector's
`deltatocumulative` processor.

The recorded reason is ADR-0016's: converting delta to cumulative needs
state that survives across requests, and ingest keeps none. That reason
rules out conversion. It does not rule out storing the delta points. A
delta point is self-contained: it is the increase over its own interval, so
no earlier point is needed to interpret it, and no reset detection is
needed after a restart. The `deltatocumulative` processor is exactly the
cross-request state that Ravel's ingest avoids, moved into the operator's
collector, where it also pins every series to one collector instance.

What the tree has today:

- No place records temporality. Series identity is tenant, name and labels
  (ADR-0005: type is metadata, not identity). RSEG 7 has one `value_kind`
  byte per series per object, 0 scalar or 1 histogram, and readers reject
  any other value (`crates/ravel-segment/src/reader.rs`,
  `SegmentError::InvalidValueKind`). `m/meta` holds type, help and unit per
  metric family, best effort and latest write wins, so no query answer may
  rest on it.
- PromQL `rate`, `increase`, `irate` and `resets` assume cumulative samples
  (`crates/ravel-promql/src/functions/rate.rs`, `histogram.rs`). The
  kernels see samples only; `SeriesData` carries labels and samples.
  `sum_over_time` already sums floats and native histograms.
- OTLP `start_time_unix_nano` is dropped on every metric path.
- Duplicate samples at one `(series, ts)` are resolved at query time: the
  greatest `(created, epoch, seq, in-page index)` wins, then value bits
  (`crates/ravel-query/src/dedup_order.rs`).
- Compaction fails a bucket in which one series has two value kinds across
  inputs (`crates/ravel-maintain/src/build.rs`, "mixed value kinds").
  ADR-0716 fixes that by grouping on `(series_id, value_kind)`.
- No downsampling exists. ADR-0118 designs a rollup whose `rate` and
  `increase` rows assume cumulative data.

This epic makes no performance claim, so the deliver-epic Stage 0 profile
is skipped. The bands below are correctness bands.

## Decision

```mermaid
flowchart LR
  SDK[OTLP or OTAP delta point] --> N[normalize: keep value, ts = time_unix_nano]
  N -->|"rseg active below 8"| R[reject: UnsupportedTemporality]
  N -->|"rseg active at 8 or more"| B[shard buffer, kind = delta scalar or delta histogram]
  B --> S[RSEG 8: value_kind 2 or 3 per series]
  S --> C[compaction groups by series_id and value_kind]
  S --> Q[scan: every run carries its kind]
  Q --> P[PromQL: rate and increase sum the points in the window]
  Q --> L[SQL samples: temporality column]
```

1. **Delta points are stored unchanged.** A delta Sum point, a delta
   classic Histogram (exploded to `_bucket`, `_sum`, `_count` as ADR-0016
   does) and a delta ExponentialHistogram (a native histogram) are stored
   with the value they carry and the timestamp `time_unix_nano`. Nothing is
   accumulated, at ingest or anywhere else. Unspecified temporality stays
   rejected. Naming is unchanged: a monotonic delta Sum gets the same
   `_total` suffix as a cumulative one. A non-monotonic delta Sum is stored
   as a delta scalar with no suffix.

2. **Temporality lives in RSEG `value_kind`.** RSEG 8 is RSEG 7 with the
   `value_kind` domain widened from {0, 1} to {0 scalar, 1 histogram,
   2 delta scalar, 3 delta histogram}. No other byte changes. Temporality
   is then durable, per series, per object, under the checksum that already
   covers SERIES_META. Series identity does not change, and the object key
   layout does not change. A delta native histogram sample is written with
   `reset_hint` GAUGE, which is what Prometheus uses for a histogram that
   is not a counter; the kind, not the hint, is what the query engine reads.

3. **RSEG 8 follows ADR-4233, class A.** The release that introduces it
   reads and writes {7, 8}, keeps writing 7 until `compat activate`, and
   every `rseg` producer takes its version from `sys/compat`. Ingest
   accepts delta only while the active `rseg` version is 8 or more. Below
   that it rejects as today, and the rejection text says that activation is
   what is missing. An unkeyed deployment (`--tenant-hash-unkeyed`) builds
   no `sys/compat` view, cannot activate, and writes its built-in version,
   which stays 7: delta needs a keyed deployment. An unkeyed server rejects
   delta with its own text that says so, and does not point the operator
   at an activation command that would refuse. (The check that rejects is in
   the normalizers, see the normalizer gate amendment below. What a server does
   that does not know the active version is in the server gate amendment below.) An RSEG 8 object with no delta series is byte-identical
   to its RSEG 7 form apart from the version field (and the footer crc32c
   that covers it; see the RSEG 8 as-built amendment below). Retiring the RSEG 7
   reader is a later release, on a certificate. The producers are the ones
   docs/compatibility.md lists for `rseg` (ingest flush, compaction,
   `maintain migrate`, the erasure rewrite). All of them already read the
   version from the policy (the server-side ones do; `ravel-cli` does not,
   see the RSEG 8 as-built amendment below). All of them need one more change: the segment
   writer derives `value_kind` from the page variant today (histogram
   page, or not), and its series and run inputs carry no kind, so a
   rewriter that passed a delta series through unchanged would stamp it
   scalar and turn it into a cumulative counter with no error. The writer
   input gains an explicit kind, and compaction, `maintain migrate` and
   the erasure rewrite carry each input series' kind to its output. The
   `format-drill` test version is defined as the newest real version plus
   one, so it moves from 8 to 9. ADR-3694 (Proposed) mentions a possible
   RSEG 8 for a value encoding; whichever is accepted second takes 9.
   (ADR-3694 is Accepted, see the ADR-3694 status correction below.)

4. **A series may change temporality, so ADR-0716 lands first.** Ingest
   keeps its per-buffer rule: one kind per series per buffer,
   `WriteError::SeriesValueKindMismatch` otherwise, with the four kinds
   distinct. Across flushes a series can change kind. Today that fails
   compaction for the bucket (#716) and the erasure rewrite (#789), so one
   SDK reconfiguration would stop both. ADR-0716 fixes them by grouping on
   `(series_id, value_kind)`; its rule is written over the kind's encoding
   byte and holds for four values as it does for two. This epic's first
   wave is #716 and #789, and no task that accepts delta is dispatched
   before they are on main. If those two cannot land, this epic is
   blocked, not redesigned around them.

5. **Duplicates.** Dedup is per `(series, kind, ts)`, in the existing
   provenance order. ADR-0716 gives storage that contract ("no dedup
   across kinds"); the query-time fold (`crates/ravel-query`,
   `sample_fold.rs` and `dedup_order.rs`) was not verified to key on kind,
   and a cumulative scalar and a delta scalar are both an f64, so the
   query task must make the kind part of the key and pin it with a test
   that puts both kinds at one timestamp. (The key as built is series,
   timestamp and temporality, see the PromQL read path amendment below.)
   A retried request carries the same points at the same timestamps,
   so a retry changes no query answer; this is the property delta ingest
   needs and the existing dedup already gives it. Two different delta
   values at one `(series, ts)` come from two writers sharing one identity,
   which the OpenTelemetry single-writer rule forbids; one of them is
   served and the other is not. Ingest counts the case where it can see it,
   inside one shard buffer, in
   `ravel_ingest_delta_timestamp_collisions_total`. A collision across two
   flushes is not counted, and the ingest guide says so.

6. **Start time is not stored.** A delta point's value is attributed to its
   timestamp. `increase` over a window is the sum of the points whose
   timestamps fall in the window. Storing `start_time_unix_nano` would add
   a column to every delta sample to support interval splitting at window
   edges, which Prometheus-style evaluation does not do for cumulative data
   either.

7. **PromQL semantics over a delta series.**
   - The sum below is the compensated fold `sum_over_time` uses
     (`kahan_sum_inc`, `functions/over_time.rs`), so `increase(m[r])` and
     `sum_over_time(m[r])` return the same bits over one delta window.
   - `rate`, `increase`, `irate` and `resets` over a subquery whose inner
     samples are delta return a typed Unsupported error. A subquery reduces its
     inner expression to floats on a step grid, which loses the kind and
     can repeat one delta point at several steps; native histograms in a
     subquery are refused today for the same kind of reason. (Which delta
     samples count is in the PromQL evaluation amendment below.)
   - `increase(m[r])`: the sum of the samples in the window, in timestamp
     order. No extrapolation.
   - `rate(m[r])`: that sum divided by the range in seconds.
   - `irate(m[r])`: the last sample divided by the seconds between the last
     two samples; no result with fewer than two samples.
   - `resets`: 0. `changes`, `delta`, `deriv`, `idelta`, `*_over_time` and
     instant selectors operate on the stored values, as for a gauge.
   - Native histograms follow the same rules through histogram addition.
     `histogram_quantile` is unchanged, because it takes the output of the
     rate.
   - A window that holds both cumulative and delta samples of one series
     yields no result for that series at that step, with a warning
     annotation that names the series. This is the rule Prometheus applies
     to a window that mixes floats and histograms. It closes #676 for the
     temporality case only.
   A selector that matches some cumulative and some delta series evaluates
   each series by its own kind. (The answers for `absent_over_time`, for a
   staleness marker, for two kinds at one timestamp and for a subquery are in
   the PromQL evaluation amendment below. What an alert rule does with such a
   window is in the alert evaluation amendment.)

8. **The kind travels with the run, not the series.** One series can hold
   both temporalities inside one window (decision 7), so a single field
   per series cannot describe it. `SeriesData` holds its samples as runs
   that each name their kind, and a worker emits one `SeriesFrame` or
   `HistogramFrame` per `(series, kind)` with the temporality in a new
   field of the frame. A reader that ignored the field would
   compute last minus first over delta samples, so this is not an additive
   field under the no-bump rule: the queryfrag protocol version is raised.
   The version check is an exact match and does not look at the data
   (`check_protocol_version`, `crates/ravel-query/src/distrib/codec.rs`),
   so during the rollout slice exchange between a coordinator and a worker
   on different versions is off for every query, with or without delta
   series, and those slices run coordinator-local. Answers stay correct.
   (The shape of `SeriesData`, the frames a worker sends and the effect on
   federation are in the PromQL read path amendment below.)

9. **SQL.** The `samples` table gains a `temporality` column (`cumulative`
   or `delta`). Without it a SQL sum over a mixed tenant is silently wrong.
   (Its type, its row identity and the slices a worker serves are in the SQL
   temporality column amendment below.)

10. **OTAP parity.** OTAP accepts delta Sum and delta Histogram under the
    same gate. ExponentialHistogram stays rejected on OTAP at any
    temporality, as today. `label_projection.rs` charges label bytes for
    delta metrics in the same change that normalize accepts them. Remote
    Write carries no temporality and is unchanged.

11. **Compaction does not aggregate.** It merges delta runs as it merges
    cumulative ones. Summing aligned intervals into coarser points is
    downsampling; it belongs to ADR-0118, whose rollup rows for `rate` and
    `increase` need a delta case before that tier is built. This ADR
    records that requirement and builds nothing for it.

### Bands the acceptance tests pin

| Claim | Assertion |
|---|---|
| `increase` over n delta points | bit-identical to `sum_over_time` over the same window (the compensated fold, in timestamp order) |
| Subquery | `rate`, `increase`, `irate` and `resets` over a subquery with delta inner samples return the typed Unsupported error |
| Kind kept by rewriters | each output series of compaction, `maintain migrate` and the erasure rewrite has its input's `value_kind`, for kinds 2 and 3 |
| Unkeyed deployment | a delta request to an unkeyed server is rejected with the keyed-deployment text and writes no RSEG 8 object |
| Retry | the same delta request sent twice gives the same answer as sent once |
| Restart | a server restart between two delta points changes no answer and logs no reset |
| Temporality change | a bucket with one series in kinds 0 and 2 compacts, and sample conservation holds |
| Gate | with `rseg` active at 7, a delta request is rejected and no RSEG 8 object is written |
| Reachability | a delta Sum sent to the OTLP HTTP endpoint of `ravel-server` is returned by `/api/v1/query` with `increase` |

## Rejected alternatives

- **Convert delta to cumulative at ingest.** It needs per-series running
  totals that survive a restart and are shared by every ingest replica.
  That is state outside object storage, which the invariants forbid, or a
  read of the series' last value on every write.
- **A reserved label such as `__temporality__="delta"`.** It needs no RSEG
  change, and a temporality change becomes a new series. It lost because
  it puts type into identity against ADR-0005, it shows up in every
  `by`/`without` and join, and an older query node would ignore the label
  and return a cumulative rate over delta data with no error. With
  `value_kind` an older reader fails closed on `InvalidValueKind`.
- **A family-level flag in `m/meta`.** That record is best effort and
  latest write wins, and it is per family, while temporality can differ
  per series and over time.
- **A new SERIES_META column next to `value_kind`.** It changes the layout
  rather than a value domain, and it would need its own grouping rule in
  compaction, where ADR-0716's `(series_id, value_kind)` key already
  separates the kinds.
- **Reuse `reset_hint` GAUGE as the marker.** It exists only for native
  histograms, and `histogram_rate` computes last minus first under it.
- **Store start time.** See decision 6.
- **Sum aligned intervals at compaction.** See decision 11; it also makes
  compaction lossy for data whose intervals are not aligned.
- **Add the mixed-window increases together.** A cumulative segment and a
  delta segment of one series in one window can be added, but the boundary
  sample's meaning depends on which SDK instance wrote it, and Prometheus
  gives no precedent. A visible gap for at most one range after a change
  is the exact answer.

## Consequences

- Operators of a keyed deployment can drop `deltatocumulative` after
  activating RSEG 8. An unkeyed deployment keeps needing it.
  `docs/guides/ingest.md`, the README support matrix, ADR-0016's
  cumulative-only sentence, `deploy/otel/collector-config.yaml` and
  `docs/guides/observability.md` change in the tasks that change the
  behaviour.
- ADR-0016 is Accepted, so its cumulative-only sentence is changed by an
  amendment section in that file with a pointer marker
  (docs/adrs/README.md, "Amending an ADR"), in the task that accepts delta
  histograms.
- #676 stays open for the float and histogram mix. Decision 7 settles the
  mixed window for temporality only, with the same rule #676 is asked to
  weigh.
- docs/segment-format.md, docs/compatibility.md (inventory row for 8),
  docs/query-engine.md and the ravel-cli inspectors change with the format
  task. The format bump carries a changelog fragment naming metrics. What
  the format task found is in the RSEG 8 as-built amendment below.
- Migration class A. No rewrite is needed: an RSEG 7 object is valid
  forever under the two-version window and converges by retention and
  rewrite on touch.
- Fuzz and property tests cover RSEG 7 and 8, with corrupt `value_kind`
  bytes above 3 and delta kinds presented under version 7.
- The dozen tests that pin today's rejection
  (`crates/ravel-otlp/src/normalize.rs`, `crates/ravel-otap/tests/`,
  `services/ravel-server/src/ingest.rs`) are rewritten to pin the gate.
- A delta series sampled less often than the query range leaves windows
  with no points and therefore no result, where a cumulative series would
  interpolate across them. The query guide states it.
- Found while researching, not fixed here: the rejection text says "sums"
  when it fires for histograms (`crates/ravel-otlp/src/limits.rs:218`).

## Correction (2026-12-30, #5701): ADR-3694 is Accepted, not Proposed

<!-- amendment-applies: sections="Decision" pointer="ADR-3694 status correction" -->

This is the ADR-3694 status correction. Decision 3 calls ADR-3694
"Proposed". Its status is Accepted, dated 2026-11-13.

That acceptance claims no RSEG version. ADR-3694 adopts no value encoding:
it says a candidate that passes "is proposed in its own ADR with an RSEG v8
bump", and no such ADR exists. So "whichever is accepted second takes 9"
does not move this ADR to 9. This ADR takes RSEG 8, as its header and
decisions 2 and 3 say, and a later value-encoding ADR takes the next free
version.

Refs: #5701

## Amendment (2026-12-30, #5716): RSEG 8 as built

<!-- amendment-applies: sections="Decision|Consequences" pointer="RSEG 8 as-built amendment" -->

This is the RSEG 8 as-built amendment. The format task (#5716) built
decisions 2 and 3 and found four things the text above states wrongly or
leaves out.

The bytes. Decision 3 says an RSEG 8 object with no delta series is
byte-identical to its RSEG 7 form apart from the version field. Two byte
ranges differ: the version byte in the trailer and the footer crc32c, which
covers it. Nothing else does, in the dense or the sparse form; the test
`v8_object_without_delta_series_differs_from_v7_only_in_version_field`
asserts the exact ranges.

The producers. Decision 3 says every `rseg` producer already reads its
version from the policy. The server-side producers do. `ravel-cli` load,
compact and migrate install no `sys/compat` policy for metrics and write 7
after activation, which is the documented rule for a process with no
policy. A bucket holding both versions reads correctly. `ravel-cli`
compaction refuses a bucket with an RSEG 8 input rather than write it down.

Parts already compacted. A metrics part compacted at 7 has no production
path to 8: the background walk never re-encodes parts, and the command
that does writes 7. Such parts leave by retention. So certifying `rseg` 8,
the step that lets a later release retire the RSEG 7 reader, waits for
retention to remove them. Delta ingest does not wait for it: activation is
enough.

Reads before the query tasks. Until #5718 and #5719 land, a delta series
is refused and not read as a cumulative one. One refusal point in the
segment fetcher covers PromQL, alert evaluation, SQL `samples`,
distributed workers and `ravel-cli export`; the answer is a 422 that names
the kind. The refusal covers every series the pushed-down matchers select
in a segment, so a statement can be refused for a delta series it would
not have returned. Label and series listings, cache warming and exemplar
reads still list a delta series, because they read no samples. (Since #5718
the fetcher no longer refuses for PromQL, alert evaluation and distributed
metric slices, see the PromQL read path amendment below. Since #5721 it no
longer refuses for SQL `samples`, see the SQL temporality column amendment
below.)

Two gaps are left open as their own issues: an explicit
`migrate --target-version 8` on a signal with no live data can raise the
format floor above what a policy-less writer writes, and the erasure
rewrite does not refuse an input above the version it writes.

## Amendment (2026-12-31, #5718): the PromQL read path as built

<!-- amendment-applies: sections="Decision|Amendment (2026-12-30, #5716): RSEG 8 as built" pointer="PromQL read path amendment" -->

This is the PromQL read path amendment. The task that carries temporality
through the metrics read path (#5718) settled three points.

Where a delta series is refused. The RSEG 8 as-built amendment above says one
refusal point in the segment fetcher covers every reader. That now holds only
for SQL `samples`, `ravel-cli export` and the other callers of the public
sample fetches. PromQL queries, alert evaluation and distributed metric slices
fetch delta samples tagged as such, and the PromQL evaluator refuses each
window that holds one, with the same 422. A query over a delta series whose
windows hold no delta sample is answered. #5719 replaces that refusal with
decision 7. (It has, see the PromQL evaluation amendment below. SQL `samples`
no longer refuses either, see the SQL temporality column amendment below.)

The dedup key (decision 5). It is series, timestamp and temporality, within
each channel: scalar samples and native histograms are still merged apart
(ADR-0716), so the key names temporality and not the four-valued kind. The
rule is in `crates/ravel-segment/src/merge/`, the one merge implementation, for
the k-way merge and for the streaming fold. The order that picks a winner
inside one key does not change. `ravel_promql::series_merge::merge_series`,
which a rollup builder calls, still refuses a delta run.

The shape (decision 8). A series holds one vector of samples in timestamp
order, the cumulative sample first where both share a timestamp, plus
temporality runs that name each index where the temporality changes. The runs
are empty when every sample is cumulative. A worker sends one frame per series
and fetched run, each of one temporality, and not one frame per `(series,
kind)`; the coordinator folds them into one series.

The protocol version is 6. Decision 8 says that slices between versions run
coordinator-local and answers stay correct. That is true inside one cluster. A
query federated to a cluster on another protocol version has no local
fallback: it fails with a retryable 503, or returns a partial result with a
warning under `skip-unavailable`, until both clusters run the same version.

Refs: #5718

## Amendment (2026-12-31, #5719): PromQL evaluation as built

<!-- amendment-applies: sections="Decision|Amendment (2026-12-31, #5718): the PromQL read path as built" pointer="PromQL evaluation amendment" -->

This is the PromQL evaluation amendment. #5719 replaced the evaluator's refusal
with decision 7. PromQL queries and alert evaluation answer over a delta series
(a rule over a mixed window is refused, see the alert evaluation amendment);
SQL `samples` and `ravel-cli export` still refuse it (SQL no longer does, see the
SQL temporality column amendment below). Decision 7 left four points open,
settled here.

`absent_over_time` over a window that holds both kinds. The rule "no result for
that series" is for functions that reduce a series. `absent_over_time` asks
whether the window holds any sample, and it does, so it does not report 1 and
raises no warning.

Staleness markers. They are dropped before the kind of a window is decided, so a
marker written under the other kind does not make a window mixed. For an instant
selector, a marker beside a live sample of the other kind at one timestamp is
dropped too. A timestamp that holds only markers and is the most recent one
makes the series absent, whatever kind they were written under, as for a
cumulative series.

Instant selectors. The answer is the stored value of the most recent sample in
the lookback, whatever its kind. Older samples of the other kind do not matter,
so the warning of a mixed window is not raised for them. When the most recent
timestamp holds a live sample of each kind, the series has no result and the
mixed-window warning names it. The rule that picks the largest value bits among
samples at one timestamp applies within one kind. Native histograms follow the
same rule.

Subqueries. "Whose inner samples are delta" means that evaluating the inner
expression found a live delta sample inside a window it used: the lookback of an
instant selector, also when the sample served from it is cumulative, or the range
of a range selector. The check is made when a window is used and not when
samples are fetched, because a range query fetches once for many steps. It
covers the whole inner expression, so `rate(max_over_time(m[5m])[1h:1m])` is
refused over a delta series as `rate(m[1h:1m])` is. The rule refuses no other
function. A subquery over native histograms stays refused for its own reason.

Warnings. One query names at most 10 series, the first in label order, and one
more warning counts the others, so that a fleet that switches temporality does
not put a warning per series in every response.

The rule applies within floats and within native histograms. A window in which
one series has floats and native histograms is evaluated as before (#676),
whatever their temporality.

No ingest path writes a delta series yet: #5717 and #5720 wire that. (Since
#5721 OTLP and OTAP ingest do, see the server gate amendment below.)

Refs: #5719

## Amendment (2027-01-01, #5881): a mixed window refuses an alert rule

<!-- amendment-applies: sections="Decision|Amendment (2026-12-31, #5719): PromQL evaluation as built" pointer="alert evaluation amendment" -->

This is the alert evaluation amendment. Decision 7 gives a series no value in a
window that holds both temporalities, and says so in a warning. The alert
evaluator dropped that warning. The rule then saw one series less: a firing alert
resolved, and a `sum` was too low, with no trace of why.

The evaluator now refuses the rule for that tick, as it refuses one whose
federated coverage is partial (ADR-0071). The alerts of the rule keep their
state, no transition is written, the failure counts on
`ravel_alert_rules_failed_total`, and `lastError` names the first series and
the number of the others. Other warnings and infos change nothing.

The whole rule is refused, not the affected series alone. An aggregation has
dropped the series before the evaluator sees the result, and the result does not
show which values that changed.

The cost: one series that switches holds back every alert of the rule, new ones
included, until the last sample of the old kind leaves the window. For a range
function that is at most the longest range in the expression after the switch,
plus an `offset` and the range of an enclosing subquery where the expression has
them. An instant selector is held back only while the most recent timestamp it
picks holds a sample of each kind: until a newer sample arrives, or for the
lookback. A series that two senders keep writing, one under each kind, holds the
rule back for as long as its window holds samples of both, and a window that a
fixed `@` timestamp pins over the switch does not move past it.

The evaluator reads the fact by type (`Annotations::mixed_temporality`) and not
from the text of a warning. The fact does not cross a process boundary. A worker
and a federated cluster return samples with their temporality, a worker asked for
a pushed-down count declines a delta series, and the alerting process runs the
evaluation itself. The HTTP and JSON shapes are unchanged. The audit record of
the query is the one an answered query has, since the query did answer.

`/api/v1/analytics` and the `ravel_analyze_timeseries` MCP tool still drop the
warning; that is not changed here. (They return it since #5928, see the server
gate amendment below.)

Refs: #5881

## Amendment (2027-01-01, #5720): the gate is in the normalizers

<!-- amendment-applies: sections="Decision" pointer="normalizer gate amendment" -->

This is the normalizer gate amendment. Decision 3 says ingest accepts delta only
while the active `rseg` version is 8 or more, and not where that is decided.
There are two checks, for two reasons.

The normalizers decide which points a request loses. The gate is the field
`delta` of `IngestLimits` (`crates/ravel-otlp/src/limits.rs`): accept, or refuse
with a cause. OTLP and OTAP requests lose only the points they cannot store, and
a request that mixes cumulative and delta metrics has to keep that. OTLP answers
with a partial success. OTAP acknowledges the batch, and the lost points show
only in `ravel_admission_rejected_total`, as for its other rejected points. The
ingest router cannot give this: it refuses a whole batch that holds
a delta point while `rseg` 8 is not active (#5717). That check stays, as the one
that protects the stored data from a caller that skips the normalizers or read
the version too early.

One function, `IngestLimits::admit_temporality`, reads the gate for the OTLP
normalizer, its label-byte projection and the OTAP normalizer, whose own
projection follows the decisions that normalizer made. So a projection cannot
charge nothing for a metric that is built, as long as the OTLP projection and
normalizer of one request are given the same limits.

The causes are `rseg` 8 not active, with the active version; no format
activation policy in this process, which is an unkeyed deployment; and not
enabled in this process, the default. The class (`UnsupportedTemporality`) and
the metric label (`reason="structural"`) do not change. Unspecified temporality
has its own text and is refused with the gate open or closed. No text says
"sums" for a histogram any more.

A normalized point carries its temporality, and the conversion into an ingest
point maps it to the delta kinds. A delta native histogram gets `reset_hint`
GAUGE twice: in the OTLP normalizer, so that the normalized point is right for a
reader other than the flush, and at the ingest flush, which also serves callers
that build a delta histogram without the normalizer.

No caller opens the gate yet: the server and `ravel-cli` use the default.
#5721 opens it, and until then every shipped process rejects delta. (It has, for
`ravel-server`, see the server gate amendment below.)

Refs: #5720

## Amendment (2027-01-01, #5721): the SQL `samples` table as built

<!-- amendment-applies: sections="Decision|Amendment (2026-12-30, #5716): RSEG 8 as built|Amendment (2026-12-31, #5718): the PromQL read path as built|Amendment (2026-12-31, #5719): PromQL evaluation as built" pointer="SQL temporality column amendment" -->

This is the SQL temporality column amendment. Decision 9 names the column and
nothing else about it. #5721 comes in two parts; this is the first, the read
side. No server accepts a delta point yet, so on every server the column holds
`cumulative` in every row. The second part opens ingest. (It has, see the server
gate amendment below.)

The column. `temporality` is the last column of `samples`, a `Utf8` that is
never null and holds `cumulative` or `delta`. It is not a dictionary: the other
short fixed strings of the SQL tables (`logs.severity_text`, `alerts.state`) are
`Utf8`, a dictionary column keeps its dictionary type in Arrow IPC and Flight
where a client expects a string, and no page cursor carries a dictionary value.
The cost is 14 bytes for each cumulative row (4 of offset, 10 of text) in the
Arrow arrays a worker sends the coordinator. In a local scan, consecutive
batches of one temporality share one constant array while none is longer than
it.

The column raises what a distributed scan charges to a bounded
`max_bytes_scanned` by more than that. The coordinator charges each decoded
batch with `get_array_memory_size`, which counts a shared buffer once for each
array that references it, and a batch decoded from a Flight frame has one buffer
for all its columns. By that arithmetic the charge for a cumulative row grows by
about half (predicted, not measured), whether or not the statement selects
`temporality`. Without a limit, which is the default, nothing is refused.

What is refused. The SQL scan asks for delta samples through a fetch of its own
(`SegmentFetcher::fetch_soa_with_delta_phase_accounted`), which returns each
series with its stored kind. The other public sample fetches refuse a delta
series as before, and `ravel-cli export` is their one caller in the shipped
code. So a SQL statement no longer fails because its matchers select a delta
series.

Native histograms. A cumulative native histogram is not a row of `samples`: it
is skipped, counted in the statement's skipped series, and the response says so
in a warning. A delta one is treated the same, with the same warning text.

The dedup key (decision 5) is series, timestamp and temporality, as on the
PromQL read path. A cumulative and a delta sample of one series at one timestamp
are two rows. The order that picks a winner inside one key does not change.

The row identity that pages a result is `ts`, `series_id`, `temporality`, in
that order, and the planner appends whichever of them the statement projects and
its `ORDER BY` lacks. A statement that projects the first two and not the third
is no longer a total order: two rows can tie. It keeps paging by the two keys it
has, and the tool ends a page before a group of equal rows that does not fit, so
no row is skipped. Where a tied pair is larger than the page, the tool ends the
walk with a bounded page and no cursor, as it does for any such group.

A page cursor made before this change is refused as expired. A cursor is bound
to the server process that made it, so one from an older build names another
process, and the tool answers `cursor_expired`. Behind that check, the planner
refuses a position of two values where the identity has three.

Slices between versions. A worker's answer to a samples slice has one column
more, so its ticket moves from version 8 to version 14. The layout is the same
and only the version byte differs. The bytes have to change although the
statement does not, because an older worker would accept a version 8 slice and
answer without the column. It refuses version 14 on its version byte. The
coordinator then tries one other worker and after that reads the slice itself,
as it does for any worker that fails. A new worker refuses a version 8 ticket
that claims a slice, so an older coordinator reads its slices itself too. While
a fleet runs both versions the answers stay right and the scan is not spread.

A client ticket, for the whole snapshot, stays version 8 byte for byte. It
carries the statement, so the server that redeems it plans it again. During a
rolling upgrade a `SELECT *` ticket therefore returns the columns of the server
that redeems it, which can differ from the schema the other server announced. A
ticket whose statement names `temporality` is refused by an older server, which
has no such column.

Totals. A `SUM(value)` over a tenant that holds both temporalities adds running
totals to changes, which has no meaning. The engine does not refuse it. The
query guide says to filter or group by the column.

ES|QL reads `logs` only, so the column does not appear there.

Refs: #5721

## Amendment (2027-01-01, #5721): the server decides the gate for each request

<!-- amendment-applies: sections="Decision|Amendment (2026-12-31, #5719): PromQL evaluation as built|Amendment (2027-01-01, #5881): a mixed window refuses an alert rule|Amendment (2027-01-01, #5720): the gate is in the normalizers|Amendment (2027-01-01, #5721): the SQL `samples` table as built" pointer="server gate amendment" -->

This is the server gate amendment, the second part of #5721. `ravel-server`
accepts delta points over OTLP HTTP, OTLP gRPC and OTAP while `rseg` 8 is active.
`ravel-cli load` builds cumulative points and does not change.

Where it is decided. The active version changes while a process runs, so the
gate is not part of the limits a server builds when it starts. A request that
holds a delta metric asks the metrics router
(`IngestRouter::check_delta`), and its projection and its normalizer get the one
answer. The router answers from the `sys/compat` view it checks the write
against. There is no second view and no second refresh.

What an unknown version gets. Decision 3 names two answers, accept and reject. A
third state exists: the view is past its 10 minute horizon, or never read the
record. A rejection there would be wrong for good on a store where 8 is active,
and its sender does not retry. So the request is refused whole with the router's
retryable answer: HTTP 503, gRPC `UNAVAILABLE`, or the OTAP batch status
`UNAVAILABLE`. None of its points is stored or counted as rejected.

What that costs. A blind view is one that never read the record, in a process
that found no sign of an activation, for example because its role has no grant on
`sys/compat`. ADR-4233 lets such a process write at the baseline, and a request
without delta points still does. A request with delta points does not: it is
refused with its cumulative points until the view has read. Before this change
such a server dropped the delta points and stored the rest. The remedy is the
grant that every server role needs for an activation.

A change inside a request. The router checks again when it takes the write.

| Decided | By the time of the write | Answer | Stored |
|---|---|---|---|
| open | view stale | retryable refusal of the whole request | nothing |
| closed | `rseg` 8 active | the partial success that was decided | the cumulative points, at the version now active |
| closed | view stale | retryable refusal, no partial success | nothing |
| closed, delta points only | not asked again | the partial success that was decided | nothing |

From open to closed for good does not happen: one view never goes back to a
lower version.

Exponential histograms follow decision 10. OTLP stores a delta one as a native
histogram, and OTAP rejects every one with its own cause, also with the gate
open.

Operator visibility is what existed. A rejected point counts in
`ravel_admission_rejected_total{reason="structural"}`, a refusal for an unknown
version in `ravel_compat_publish_refused_total{reason="view_stale"}`, and
`ravel_compat_active_write_version{family="rseg"}` and `ravel-cli compat status`
show the active version. There is no counter of accepted delta points.

The warnings of the analytics surfaces. The alert evaluation amendment says that
`/api/v1/analytics` and the `ravel_analyze_timeseries` MCP tool drop the
mixed-window warning. They return it since #5928.

Refs: #5721
