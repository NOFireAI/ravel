# ADR-2708: fixes for the P1 findings of the 0dab65b6 due-diligence review

Status: Accepted (2026-10-09). Issue #2708 (epic). Stage 0 was skipped: this
epic makes no performance claim. The one resource figure it relies on is
measured: a 3.75 MiB OTLP gauge request and a 15.6 MiB classic-histogram
request each OOM-killed a 2 GiB container of the published 0.23.0 image
(#2710).

Amends: ADR-0016 (the bound on label copies), ADR-0051 (section 6, an eighth `reason` value), ADR-0098 (label byte projection), ADR-1295 (durable `sys/auth` tenancy on a keyed bucket), ADR-1642 (the flush permit share and deadline)
Amended-by: ADR-4233, ADR-4561, ADR-5213

No persistent format changes. RSEG, RLOG and RSPAN bytes, commit records,
catalog objects, the object key layout and the `ravel-series-v1` canonical
identity bytes are unchanged. `proto/ravel/queryfrag.proto` already carries
the `UNSUPPORTED` code decision 5 uses. OTAP series identities change only
because their input gains the resource labels the OTLP path already derives
(decision 4).

## Context

An independent review at 0dab65b6 (v0.23.0-2) ruled six defects P1 after an
adversarial second pass. Each issue carries the review's evidence, scenario
and proving test:

| Issue | Defect |
|---|---|
| #2709 | The federation startup guard does not see durable `sys/auth` tenancy, so an unmapped `--remote-cluster` serves another tenant's series |
| #2710 | OTLP ingest admits a request by point count, while normalization deep-copies label prefixes per point, so one small request can OOM a shared gateway |
| #1921 | One flush permit per shard actor is shared by every tenant, so a throttled tenant times out its neighbours' strict writes |
| #2711 | OTAP metrics ingest drops resource identity, so series from different services merge |
| #2712 | A bulk-format bump makes a signal's history unqueryable, the refusal reads as corruption, compaction stalls on the old input, and nothing reports it at startup |
| #2713 | Alert transitions are RLOG objects, so an RLOG bump stops alert evaluation for affected tenants |

The review also found a P2 that shares #1921's code: a flush queued for the
shard permit re-derives its lifetime at grant (`crates/ravel-ingest/src/shard.rs:2565-2567`)
while its ingest hour stays pinned at flush open (`:2260`), so it can publish
into an hour the catalog has sealed (review ids C-01, A-F1). Combined with
retention, those buffered rows can be deleted inside the retention window.

Project policy binds two decisions. Before v1.0 there is no backward
compatibility constraint, so a refused flag spelling or a changed series
identity needs a changelog fragment, not a migration. And the pre-1.0 format
posture (ADR-0531, ADR-0066 decision 1) is forward-only; the N/N-1 reader
window is #16 task T11, scheduled for v1.0, and stays out of this epic.

## Where each decision sits

```mermaid
flowchart LR
  subgraph Startup
    G1["D1 federation guard counts durable auth"]
    G5["D5c format-window check: warn or refuse"]
  end
  subgraph Ingest
    O["OTLP HTTP/gRPC"] --> P["D2 projected label-byte bound, quantile cap, budget charge"]
    A["OTAP gRPC"] --> R["D4 resource labels from RESOURCE_ATTRS, same bound"]
    P --> N["normalize"]
    R --> N
    N --> S["shard actor"]
    S --> F["D3 per-tenant share of 4 permits; hour-bounded deadline"]
    F --> St[("object store")]
  end
  subgraph Read
    Q["PromQL, SQL, Flight, fragments"] --> V["D5a version refusal is UNSUPPORTED, not corrupt"]
    E["alert evaluator fold"] --> AF["D6 skip and count an out-of-window object"]
  end
  subgraph Maintain
    C["compaction scan"] --> H["D5b hold an out-of-window bucket, continue"]
  end
  St --> Q
  St --> E
  St --> C
```

## Decisions

### D1. Durable `sys/auth` tenancy counts as a dynamic resolver (#2709)

`ensure_federation_tenant_mapping` (`services/ravel-server/src/lib.rs:361-367`)
gains the fact that durable auth is installed, computed in `main.rs` by one
shared helper, `durable_auth_enabled(mode, deployment_key_present)`, which is
also the predicate `start()` uses to append `DurableBearerResolver`
(`lib.rs:2463-2491`). `dynamic_resolver_reason` (`lib.rs:244-273`) gains an
arm naming it. On a keyed bucket in All, Gateway or Query mode, an unkeyed
`--remote-cluster` is therefore refused at startup, and the "mapping can never
fire" check (`lib.rs:409`) no longer refuses `tenant=<durable-only tenant>`
(review id O-R1), because that check already keys on `dynamic_resolver_reason`.

Behaviour change: the unkeyed single-tenant spelling is refused on every keyed
bucket; `tenant=` is required there. Changelog `changed` fragment.

### D2. OTLP requests are bounded by projected resolved-label bytes (#2710)

Before normalization allocates anything, one read-only pass computes the
bytes normalization would build: per resource, the resource-label prefix; per
point, `multiplicity x (prefix + name + attribute bytes + per-label overhead)`,
where multiplicity is 1 for gauges and sums, `bounds + 3` for classic
histograms and `quantiles + 2` for summaries, and a run of consecutive points
with identical raw attributes counts once (the label memo's own hit rule).
A request over `max_resolved_label_bytes_per_request` is rejected whole. The
bound applies to all three OTLP signals, which share the defect class: logs
copy stream attributes per record and traces merge resource attributes per
span. Each signal projects what its own normalizer copies:

| Signal | Limits struct | Rejection variant | Projection unit | Partial-success field | Budget charge site |
|---|---|---|---|---|---|
| metrics | `IngestLimits` | `Rejection::ResolvedLabelBytesExceeded` | per point, as above | `rejected_data_points` | `crate::ingest::handle_export` |
| logs | `LogIngestLimits` | `LogRejection::ResolvedLabelBytesExceeded` | per record: resource and scope stream attributes plus record attributes, each with the per-label overhead | `rejected_log_records` | `crate::logs_ingest::handle_export_logs` |
| traces | `SpanIngestLimits` | `SpanRejection::ResolvedLabelBytesExceeded` | per span: merged resource attributes plus span attributes, each with the per-label overhead | `rejected_spans` | `crate::traces_ingest::handle_export_traces` |

On the direct OTLP/HTTP logs path the logs projection is summed during the
walk, and the pieces are built before the charge (see the direct OTLP log
decode amendment below).

The rule for every row is the same: the projection counts every attribute
byte the normalizer would copy for that unit, so a projection that undercounts
the normalizer's real allocation is a defect, not a tuning choice. The logs
and traces projections get no run-collapsing rule unless their normalizer
already shares the copy for identical consecutive records. The per-label
charge and what it rests on are stated exactly in the label-byte accounting
amendment below.

HTTP and gRPC reach each signal through the one handler named in its row.
OTAP metrics do not pass through `handle_export` (`services/ravel-server/src/otap_grpc.rs:298-302`);
D4 applies the same projection and charge in the OTAP handler before its own
normalization.

Defaults, compiled into the three limits structs like the existing request
limits, with the same value in each:
- `max_resolved_label_bytes_per_request = 256 MiB`. The heaviest legitimate
  full request is about 220 MB (100,000 points x about 2.2 KB of labels);
  typical collector batches of 10,000 points or fewer (about 22 MB at the
  same 2.2 KB per point) pass with about 12x margin.
- `max_summary_quantiles = 64` (metrics only), checked per point like `max_histogram_buckets`
  (160). Prometheus client summaries emit 3 to 5.

The projected bytes are also charged to the ingest byte budget at the
handler named in the table, before normalization, and released just before the router
takes its own charge, the same non-coexistence rule the decode charge follows
(`services/ravel-server/src/otlp_http.rs:736-740`). A shed returns the existing
429 / `RESOURCE_EXHAUSTED`. This covers HTTP and gRPC in one place.
On the direct OTLP/HTTP logs path the charge is taken once the pieces exist
and is still released before the router's charge (see the direct OTLP log
decode amendment below).

The rejection is a whole-request partial success (HTTP 200 with
`rejected_data_points`), as `TooManyDataPoints` and `TooManyExplodedPoints`
already are. Changing all whole-request rejections to a 4xx is a separate
decision, not taken here.

### D3. Flush permits: four per shard, a per-tenant share, and an hour-bounded deadline (#1921, C-01)

Defaults: `--max-inflight-flushes` goes from 1 to 4 (raised to 8 by the flush
slots amendment below). A new
`--max-inflight-flushes-per-tenant` defaults to `max(1, N - 1)`. The shard
actor keeps one FIFO semaphore and counts spawned, unreaped flushes per
(shard, tenant). An ordinary trigger for a tenant already at its share is
deferred through the existing refusal path (`shard.rs:2165-2199`). A tenant
with no flush in flight is never refused by the queued-flush cap
(`shard.rs:2037-2046`); its overshoot is at most one window per active tenant,
bounded by the byte budget as the memory-backstop exemption already is. One
hung tenant can then hold at most N - 1 permits, and a co-resident tenant's
flush takes the last one and acks in one healthy round trip. Two hung tenants
on one shard can still exhaust it; that is the aggregate bound ADR-1642
defends. All three actors (metrics, logs, spans) change together. The flag
is also a `RavelCluster` field.

Raising permits does not change resident buffered memory. A flush holds its
window and its admission charge from pin time, before it waits for a permit
(`crates/ravel-ingest/src/shard.rs:2475-2489`, `2509-2510`), so a window is
resident and charged whether it is queued or executing. What bounds the
number of resident windows is unchanged by this decision and has exemptions:

| Bound | Covers | Does not cover |
|---|---|---|
| `max_queued_flushes` (8, issue #1740) | ordinary triggers | backstop-crossing triggers (`crates/ravel-ingest/src/config.rs:610-620`), and, new here, a tenant with no flush in flight |
| ingest byte budget, `Bounded` (512 MiB default) | every charged window, exempt or not | encode-side memory |
| ingest byte budget, `Unlimited` (`--max-ingest-buffer-bytes 0`) | nothing | everything: resident memory is bounded only by stall length, as config.rs already documents for the backstop exemption |

The new exemption adds at most one window per active tenant on the shard, so
under `Unlimited` it grows with the tenant count. This ADR does not bound the
`Unlimited` case; an operator who disables the budget already accepts an
unbounded queue under a stall.

What permits bound is encode-side memory the budget does not see: the encoded
object and, for logs, the writer's resolved-row copy, held while the rows'
charge is still outstanding. Modelled upper bound under `Bounded`: at most 2x
the charged bytes of the flushes executing at once (1x for metrics and spans,
2x for logs), so at most 2x the budget (1 GiB at defaults) for any permit
count. One path sits outside that ratio. A native histogram charges 16 bytes a
point against up to `32 + 8 * (buckets + spans + custom_values)` object bytes
(`crates/ravel-ingest/src/config.rs:409-420`), and `target_bytes` gates only
an undeferred trigger: a deferred trigger keeps merging into the same buffer
(`config.rs:694-702`). D3 adds a deferral cause (a tenant at its share), so
such an object could grow with the stall's length until the buffer crosses
its backstop. D3 therefore adds an object-size backstop: a buffer whose
object estimate (`flush_est_bytes`) has reached 4x `target_bytes` (32 MiB at
defaults; configurable since issue #3662, see the flush-object-backstop-multiple
amendment below) fires as a backstop crossing does, exempt from both the
per-tenant share deferral and the queued-flush cap, so its object stops
growing there and waits for a permit with its size fixed. That bounds a
deferred object at about 4x `target_bytes` plus one batch on every signal
(or the configured multiple's `target_bytes`, see the same amendment). The
16-byte charge
itself is unchanged; charging a native-histogram point by its object
contribution changes when such a tenant sheds and is left to #2737, which
needs a measurement first. Charging the encode output to the budget was
rejected: a failed charge would drop rows a buffered write already
acknowledged, and a waiting charge parks a runtime thread.

Nothing consumes grant order: `writer_seq` is a sort tie-break
(`crates/ravel-catalog/src/catalog.rs:2666-2671`) and
docs/catalog-and-mvcc.md:647-649 forbids inferring completeness from it.

The deadline at grant becomes `min(now + max_flush_lifetime,
end(pinned hour) + max_flush_lifetime)`. A flush granted past that bound is
abandoned in the queue without a PUT and counted under a new reason. The
bound sits inside the maintain seal, `end(H) + max_flush_lifetime +
clock_skew_allowance` (65 minutes at defaults, the seal retention uses), and
inside the fold seal (80 minutes); the 5-minute skew margin covers a commit
PUT (withdrawn by the #4561 amendment below) the store applies after the
client gave up, since one attempt is bounded by the 20 s request timeout.

This reverses part of #1739 deliberately. #1739 re-derived the deadline at
grant so a buffered flush queued behind a stall keeps its full lifetime and
its rows reach the store. That is still true while the wait stays inside the
pinned hour's bound. Past it, the trade is between a late publish into a
sealed hour (invisible to token-less queries, and deletable by retention with
no trace) and a counted abandon, which README and docs/consistency-model.md
already document for buffered mode ("a flush whose store calls exceed the
flush lifetime budget is abandoned, and it drops rows that are already
acknowledged"). The counted abandon wins. Strict writes are unaffected: their
10 s ack deadline expires long before. With the per-tenant share, a co-resident
tenant no longer waits behind another tenant's stall, so this path is left to
a tenant whose own prefix is failing. The test
`buffered_flush_queued_behind_a_stall_reaches_the_store_past_lifetime` keeps
its meaning inside the hour and gains a sibling that crosses it.

The --max-inflight-flushes help text (#1648) and the `s3.rs:683-697` comment
(review id DOC-FLUSH-1) are corrected in the same change to separate the two
stall modes. A timed-out create-if-absent PUT is not retried inside
object_store (a PUT is not idempotent there), so a pure hang holds a permit
about 101 s: five 20 s attempts plus backoff. A retryable status such as
`503 SlowDown`, the throttling case the flag documents, is retried inside
object_store regardless, so one Ravel attempt can take about 200 s
(`retry_timeout + request_timeout`) and five attempts approach 1000 s,
bounded first by the flush deadline. The s3.rs comment's figure, about 200 s
per logical operation (180 s `retry_timeout` plus one 20 s `request_timeout`),
is right for retryable statuses and stays; what changes is its claim that a
request timeout is retryable, which does not hold for a create-if-absent PUT.

### D4. OTAP decodes RESOURCE_ATTRS and builds resource labels with the OTLP builder (#2711)

The OTLP resource-label builder (`crates/ravel-otlp/src/normalize.rs:1672-1733`)
becomes a public, proto-independent function over `(key, value)` pairs; the
OTLP path calls it through a thin adapter so its output cannot change. The
OTAP normalizer reads the METRICS root's `resource.id` (delta-encoded per
record batch), decodes RESOURCE_ATTRS (`parent_id` is UInt16, quasi-delta),
builds the prefix once per resource id per batch, and prefixes it into every
point and exploded series. Rejections and the dropped-attribute count mirror
OTLP exactly (`TooManyResourceAttributes`, `ResourceAttributesDropped`,
`Grouped`). SCOPE_ATTRS is not read: OTLP ignores scope identity too, and
reading it would break parity. A null resource is an empty prefix, as OTLP's
`resource: None` is. The D2 bound applies to OTAP with the same projection.

Two defects in the same attribute decoder are fixed with it: `flatten_attrs`
accepts only plain `StringArray` keys and values, while the OTel Arrow spec
allows dictionary encoding, so a dictionary-encoding producer loses every
data-point attribute silently; and the attribute type constants must be
checked against the vendored spec and a real exporter's output before the
resource decoder reuses them.

Behaviour change: OTAP points that carried resource attributes now get `job`,
`instance` and allowlisted labels, so they start new series; earlier OTAP
series keep their old identity. Changelog `fixed` fragment.

### D5. A format crossing is loud and contained, not reversible (#2712)

No reader window is widened (owner policy, ADR-0531; #16 T11 owns that).
Instead:

a. **Classification.** `UnsupportedVersion` becomes its own variant in the
   metrics, logs and spans fetch errors instead of being wrapped as
   corruption (`crates/ravel-sql/src/logs_scan.rs:3476-3488`,
   `crates/ravel-query/src/fetcher.rs:3286-3291`, `span_fetcher.rs:158-163`,
   `log_fetcher.rs:7720-7725`, `engine.rs:2601-2606`). Clients get a
   distinct message ("stored object version N is outside this build's reader
   window; it needs migration"), PromQL answers 422 (`ApiError::Unsupported`),
   SQL reports it through its client message, and distributed fragments use
   `Code::Unsupported`.
b. **Compaction.** An out-of-window input makes compaction hold that bucket
   (`CompactionOutcome::HeldOutOfWindow`), count it, and continue to later
   hours, instead of failing the whole shard scan (`crates/ravel-maintain/src/scan.rs:79`).
   The scan cursor does not advance past a held bucket: the advance stops at
   the hour before the first held hour, even when later hours compact in the
   same pass (today `highest_done` takes every later completed hour).
c. **Startup check.** `--format-window-check {warn|refuse}`, default `warn`,
   reads each known tenant's catalog HEAD entries (`segment_format_version`)
   and the commit records of unsealed hours for every RLOG, RSPAN and RSEG
   signal including alerts and audit, and reports the count per (signal,
   version) outside the reader window; `refuse` exits non-zero naming the
   signal and version. No bucket listing. Advisory: the version field is a
   writer stamp, so the check is a report, not a proof. Default `warn`
   because a false refusal is an outage. (The startup-check amendment below
   records what the shipped check reads, and replaces this default with
   `off`.)
d. **Release notes.** A guard script fails a change to a reader `VERSION`
   constant unless a changelog fragment names every signal that format
   carries (RLOG: logs, alerts, audit). The format-change skill points at it.

### D6. The alert fold skips and counts an out-of-window object (#2713)

In the alert history fold (`fold_commit_entries` in
`services/ravel-server/src/alerting.rs`, at its `RlogReader::new` call),
`LogSegError::UnsupportedVersion` skips that object and increments
`ravel_alert_history_records_skipped_total{reason="unsupported_version"}`
with a warn line naming the tenant. Corruption and store errors still abort
the fold and report `history_unavailable`. The affected identity keeps its
memo copy, or is absent on a cold fold; the worst outcome is a duplicate
notification for a still-live condition, inside the at-least-once contract
(ADR-0043), never a missed page. The memo advances, the object falls below
the watermark, and retention deletes it on its normal schedule. (The
skipped-object amendment below bounds this for a rollback past a bump. An
object newer than the reader window no longer skips: see the newer-version
refusal amendment below.)

The `RavelAlertPipelineBlocked` description (`deploy/prometheus/ravel.rules.yaml`)
and its reprint in docs/guides/observability.md are corrected: the liveness
gauge is process-wide, so a single stalled tenant does not trip
`RavelAlertLoopStalled`. A per-tenant liveness signal is out of scope: ADR-0044
allows `tenant_hash` only for configured tenants and folds every other tenant
into `tenant_hash="other"`, so a liveness gauge on that label would hide a
stall in exactly the tenants it does not name. It needs its own design.

## Rejected alternatives

- **D1: query-time rule** (an unkeyed remote serves only the static tenants
  known at startup). It silently drops the remote for a durable-only tenant
  with no partial marker, does not fix O-R1, and moves a startup contract into
  a hot path in a second crate. **Counting `sys/auth` entries at startup**
  fails because onboarding needs no restart.
- **D2: structural label sharing** (one `Arc` of the prefix across exploded
  series, a larger memo). It touches `LabelSet` across ravel-types, ingest,
  OTAP, remote write and the segment writers, must keep the canonical series
  bytes identical, and does not close the gauge case: a k-cycle of attribute
  sets defeats a k-1 entry memo. **Copying the Remote Write 2.0 budget**
  (`crates/ravel-remote-write/src/rw2.rs:121-137`): it is incremental and 1 GiB
  per request, larger than the container that died.
- **D3: a per-tenant permit alone** changes nothing at N = 1. **Releasing the
  permit across backoff** still makes a co-resident flush wait one 20 s
  attempt. **Re-pinning the hour at grant** (the review's first suggestion):
  re-stamping `created_unix_ns` at grant reorders last-write-wins between one
  writer's flushes (an older flush granted later would win over newer data),
  and moving only the bucket breaks the bound between a record's bucket and
  its data that the read side relies on. The abandon is the documented
  buffered contract and is counted.
- **D4: reading SCOPE_ATTRS** breaks OTLP parity.
- **D5: a durable "oldest version present" field** in the provisioning record
  is a persistent format change, and deletes could not lower it correctly.
  **A retirement verb** that deletes held objects is a durability-tier
  change and needs its own ADR; D5c makes the held population visible, which
  is the pre-1.0 need. **An N/N-1 window** is #16 T11.
- **D6: a framed alert-record format** that survives RLOG bumps is a new
  persistent format with a second decoder, and does not help audit records.
  **Keeping the previous RLOG reader** for alerts reverses the posture and the
  old reader code no longer exists after a bump.

## Consequences

- Behaviour changes, each with a changelog fragment: an unkeyed
  `--remote-cluster` is refused on keyed buckets (D1); oversized OTLP requests
  get a whole-request partial success (D2); the default flush concurrency is 4
  with a per-tenant share of 3, and a buffered flush whose queue wait crosses
  its hour's bound is abandoned and counted (D3); OTAP series with resource
  attributes start new series (D4); version refusals answer 422 /
  `UNSUPPORTED` instead of 500 / corrupt, and startup warns about
  out-of-window objects (D5); alert evaluation continues past an out-of-window
  object (D6).
- A shard's queued-flush depth is no longer capped at `max_queued_flushes`
  (8, issue #1740) alone: a tenant with no flush in flight bypasses the cap,
  and so does a buffer at its object-size backstop, as a buffer at its memory
  backstop already does. Depth grows by one window per active tenant plus the
  backstop windows, and under a bounded budget the 512 MiB ingest byte budget
  bounds the total (D3).
- A deferred flush's object is capped at about 4x `target_bytes` (D3,
  configurable since issue #3662, see the flush-object-backstop-multiple
  amendment), which bounds the native-histogram case the 16-byte charge
  leaves uncounted; the charge itself is #2737.
- A held bucket (D5b) pins the scan cursor for its (tenant, signal, shard)
  until retention removes it, so every maintenance pass for that key re-walks
  the hours after it instead of resuming from the cursor. The cost is bounded
  by the retention window; no migration or retirement path shortens it before
  1.0.
- Amendment pointers: ADR-1642 (D3), ADR-0016 and ADR-0098 (D2), ADR-0011
  (D4), ADR-0043 (D6). (The last two were never added and are not owed: see
  the pointer correction below.)
- Not in scope: the review's P2 and P3 findings; per-tenant alert liveness;
  a retirement verb; the N/N-1 window; the same label amplification in Remote
  Write beyond its existing budget.

## Tasks

Waves share no crate and no file. A high-risk task rides alone. Every task
that adds an enum variant or a required field owns the crates that match or
construct it (checked with callers: `Rejection` reaches ravel-otap,
ravel-remote-write and ravel-cli; fetch-error variants reach ravel-server;
`CompactionOutcome` reaches ravel-server, ravel-cli, ravel-sim and
ravel-bench; ingest config fields reach ravel-cli, ravel-bench and the
operator), which is why the waves are serial.

| Task | Ticket | Crates | Risk | Wave |
|---|---|---|---|---|
| A. federation guard | #2709 | ravel-server (+ ravel-query doc comments) | low | 1 |
| I. format-bump release-note guard | #2725 | scripts, skill | low | 2 |
| B. OTLP projected label-byte bound, quantile cap, budget charge | #2710 | ravel-otlp, ravel-server, ravel-otap, ravel-remote-write, ravel-cli | medium | 2 |
| C. per-tenant flush share, default 4, hour-bounded deadline | #1921 | ravel-ingest, ravel-server, ravel-operator, ravel-cli, ravel-bench | high | 3 |
| D. alert fold skips out-of-window objects | #2713 | ravel-server, ravel-logseg (test helper) | medium | 4 |
| E. OTAP resource identity, OTAP bound, dictionary attributes | #2711 | ravel-otlp, ravel-otap, ravel-server | high | 5 |
| F. version refusal classified as unsupported | #2722 | ravel-query, ravel-sql, ravel-server | medium | 6 |
| G. compaction holds an out-of-window bucket | #2723 | ravel-maintain, ravel-server, ravel-cli, ravel-sim, ravel-bench | high | 7 |
| H. startup format-window check | #2724 | ravel-server | medium | 8 |

Every task except I carries an end-to-end test through a real server entry
point (startup, the OTLP or OTAP handler, the alert loop, a query route or a
maintain tick).

## Amendment (2026-10-10): label-byte accounting for D2 (#2710)

<!-- amendment-applies: sections="D2. OTLP requests are bounded by projected resolved-label bytes (#2710)" pointer="label-byte accounting amendment" -->

D2 says the projection counts every byte the normalizer copies. This
amendment states how, as implemented in `crates/ravel-otlp/src/label_projection.rs`.

- **The per-label charge.** Every label or attribute a normalizer keeps is
  charged `label_bytes(name_len, value_len)`: the element slot
  (`RESOLVED_LABEL_OVERHEAD_BYTES`, 64 bytes, at least the 48 of a metric
  `Label` or span attribute pair and the 56 of a log attribute pair) plus
  the name length
  plus the value length. Every projection uses this one formula, including
  the `le="+Inf"` label of a classic histogram.
- **Lengths are allocations.** The formula charges lengths, so every name
  and value string a normalizer keeps is held at exact capacity: each passes
  through `exact_capacity`, and the resource-prefix, scope and nested
  attribute vectors are shrunk when built. Without it an integer value
  formatted by `to_string` keeps about 20 bytes whatever its length, and a
  float such as `1e260` keeps a 520-byte buffer for 261 bytes.
- **Reserved slots for empty values.** The gauge, sum and
  exponential-histogram paths size the label vector from the raw attribute
  count, then drop empty-valued attributes, so each dropped attribute still
  occupies a slot. Each is charged `RESOLVED_LABEL_OVERHEAD_BYTES`.
- **Two unfilled slots per exploded point.** A classic histogram or summary
  point's `_count` and `_sum` series each reserve an `le` or `quantile` slot
  and never fill it, so each exploded point is charged two more slots.
- **ADR-0051.** The whole-request rejection is counted under a new eighth
  admission reason, `reason="resolved_label_bytes"`, recorded in ADR-0051's
  own amendment.

Property tests in `normalize.rs`, `logs_normalize.rs` and
`traces_normalize.rs` check, per metric, per log record and per span, that
every kept name and value has capacity equal to its length and that the
projection is at least what normalization allocated.

Each OTLP handler (metrics, logs, traces) projects a request once, charges
that projection to the ingest budget, and passes the same
`ProjectedLabelBytes` to the normalizer's `_projected` entry point, so a
request is walked once (#2782). The plain normalizer entry points still
project for themselves.

## Amendment (2026-10-11): what a skipped alert object leaves (#2713)

<!-- amendment-applies: sections="D6. The alert fold skips and counts an out-of-window object (#2713)" pointer="skipped-object amendment" -->

D6 says a skipped object's alert keeps its memo copy or is absent, so the
worst outcome is one duplicate notification. That holds when the skipped
object is older than every readable transition for its alert, which is the
forward-bump case D6 was written for. The fold actually keeps, for each
alert, the memo copy, else the newest readable transition, else nothing. If
a deployment is rolled back to a build that cannot read the newest objects,
the skipped object can be the alert's latest transition while an older
readable one remains, and that older state stands in for it. An alert whose
resolve was skipped then still reads as firing, so a new firing episode pages
only at the rule's next repeat window, and not at all on a rule with repeats
disabled. This is accepted: before 1.0 the format posture is forward-only (D5, and
the N/N-1 reader window is #16 T11), so a rollback past a bump is the case
already expected to lose readability, and the skip still keeps the tenant's
other rules evaluating. The skip also applies only to an object whose bytes match its
commit record's content hash, since the RLOG reader checks the trailer
version before the footer CRC. (The rollback case here, an object newer
than the reader window, now refuses the tick instead: see the newer-version
refusal amendment below.)

## Amendment (2026-10-11): what the startup check reads (#2724)

<!-- amendment-applies: sections="D5. A format crossing is loud and contained, not reversible (#2712)" pointer="startup-check amendment" -->

D5c asks the startup check to read the commit records of unsealed hours and
also forbids a bucket listing. Both cannot hold: a commit record's key carries
the writer's id, so finding the records of an unsealed hour needs a LIST. The
shipped check keeps the no-listing rule. It reads each statically known
tenant's catalog HEAD and snapshot parts, for metrics, logs, spans, alerts and
audit, and nothing else. Two limits follow:

- **Hours not yet folded are not checked.** An object written by an older or
  newer writer into the unsealed tail is invisible to the check until the fold
  seals that hour. This is the window a rolling deploy most often crosses, so
  the check is a report on folded history, not on the tail.
  `ravel-cli maintain audit-versions` covers the stored objects of metrics,
  logs and spans directly.
- **Only statically known tenants are checked:** those named by
  `--tenant-token`, `--tenant-token-file`, `--maintain-tenant` and
  `--alert-rules-file`. Tenant discovery would need a LIST too, so a tenant
  known only through a dynamic resolver (OIDC, an mTLS header, durable
  `sys/auth` tokens) is not checked, and a deployment with no static tenant
  logs that it checked nothing.

Only metrics, logs and spans are ever folded (the server's fold loop and
`ravel-cli catalog fold --signal` cover those three), so the alerts and audit
catalogs have no HEAD and the check reports nothing for them. Out-of-window
alert objects are handled by D6's skip in the alert evaluator; no startup check
covers audit objects. The check still reads those two HEADs, and the maintain
IAM role's bootstrap list grant names them, so their absence reads as absent
rather than denied (#2724).

Owner decision (2026-10-11): D5c's default of `warn` is replaced by `off`, a
third value under which startup does not run the check and reads nothing.
`warn` and `refuse` download every statically known tenant's folded catalog
before any listener binds and can take up to `--format-window-check-timeout`
(20 s by default), close to an operator's liveness window, so the check runs
only when an operator asks for it. `warn` and `refuse` are unchanged.

## Amendment (2026-11-02): eight flush slots per shard by default (#3645)

<!-- amendment-applies: sections="D3. Flush permits: four per shard, a per-tenant share, and an hour-bounded deadline (#1921, C-01)" pointer="flush slots amendment" -->

Owner decision (2026-11-02): `--max-inflight-flushes` defaults to 8, up from
D3's 4, so `--max-inflight-flushes-per-tenant` resolves to 7 when unset. The
`--max-queued-flushes` default of 8 is unchanged and still not below the
permit count.

At 4, a single busy tenant overloads a shard on the logs ingest benchmark
(#3645). The tenant spends most of its time at its share, so its ordinary
size and age triggers are refused and its buffer grows to the object
backstop. Those flushes take five to ten times longer to encode, which keeps
the tenant at its share. At a fixed 150k lines/s offered on 8 vCPU, every
window at 4 permits (share 4) stored about 115k. At 8 (share 8), two of four
instance windows held about 152k with no drops (#3645, comments 6574471828
and 6575073635). That measurement set the share to 8; the default ships 7 of
8, one permit below it. The mechanism turns on the tenant reaching its share,
and 7 of 8 permits is still twice the 3 of 4 a tenant had before, so the
measurement supports the default but does not pin it; the next measured run
uses the shipped default.

What 8 does not do: two of those four windows still entered the overloaded
state, so the share refusal and the backstop can still sustain it. The fix for
that is a separate change (#3662). What it costs: up to twice the concurrent
PUTs per shard and twice the flushes in flight, each still charged to the
ingest byte budget as D3 states. The isolation D3 buys is unchanged in kind: a
stalled tenant leaves one of eight permits free instead of one of four.
`ravel-cli load` keeps its own `--max-inflight-flushes` default of 4.

## Amendment (2026-11-02): the object backstop's multiple is configurable (#3662)

<!-- amendment-applies: sections="D3. Flush permits: four per shard, a per-tenant share, and an hour-bounded deadline (#1921, C-01)|Consequences" pointer="flush-object-backstop-multiple amendment" -->

D3 fixed the object-size backstop at 4x `target_bytes`, hardcoded as
`OBJECT_BACKSTOP_TARGET_MULTIPLE` in `crates/ravel-ingest/src/config.rs`. It
is now a configurable field, `IngestConfig::flush_object_backstop_multiple`,
defaulting to 4 (today's behaviour is unchanged until an operator sets it)
and refused at 0 by `IngestConfig::validate` (a multiple of 0 would fire the
backstop on every buffer regardless of size, defeating the per-tenant share
entirely). `ravel-server` exposes it as `--flush-object-backstop-multiple`
(env `RAVEL_FLUSH_OBJECT_BACKSTOP_MULTIPLE`, default 4, refused at 0 by
`Cli::validate`), threaded into all three `IngestConfig`s the server builds
(metrics, logs, spans), the same way `--max-inflight-flushes-per-tenant`
already is. `object_backstop_crossed` reads
`config.target_bytes.saturating_mul(config.flush_object_backstop_multiple)`
in place of the former hardcoded product; nothing else about D3's deferral,
share, or deadline logic changes.

## Amendment (2026-11-15): a newer-version alert object refuses the tick (#4239)

<!-- amendment-applies: sections="D6. The alert fold skips and counts an out-of-window object (#2713)|Amendment (2026-10-11): what a skipped alert object leaves (#2713)" pointer="newer-version refusal amendment" -->

From ADR-4233 (decision 4, hazard H3), an alert history object written by a
newer build, one whose RLOG trailer version is above the newest this build
reads, refuses the evaluator's tick, while an older out-of-window object
keeps D6's counted skip. The `UnsupportedVersion` arm in
`fold_commit_entries` splits on `version >
ravel_logseg::footer::SUPPORTED_VERSIONS.newest()`, after the same
content-hash check D6 already applied to both cases. The reader window is
contiguous, so a version it rejects that is not above its newest is below
its oldest.

A refused tick returns the typed `UnreadableHistoryVersion` error, reports
`outcome="history_unavailable"`, keeps the previous durable state, writes no
transition and no state memo, and counts the refusal on
`ravel_alert_history_newer_version_refusals_total`. With no memo written the
object stays in every later fold, so the refusal repeats on each tick that folds that history until the
evaluator runs a build whose RLOG reader window includes that version (roll
forward). This replaces the rollback outcome the skipped-object amendment
accepted: a skip there let an older readable state stand in for the alert's
latest transition, which ADR-4233 lists as a hazard rather than an accepted
cost. `ravel_alert_history_records_skipped_total{reason="unsupported_version"}`
keeps its name and now counts only objects older than the window, the
forward-bump case D6 was written for.

## Amendment (2026-11-21, #4561): the skew margin does not cover an applied-late commit PUT

<!-- amendment-applies: sections="D3. Flush permits: four per shard, a per-tenant share, and an hour-bounded deadline (#1921, C-01)" pointer="#4561 amendment" -->
<!-- amendment-supersedes: phrase="the 5-minute skew margin covers a commit" pointer="#4561 amendment" -->

D3 says the 5-minute skew margin covers a commit PUT the store applies after
the client gave up, because one attempt is bounded by the 20 s request
timeout. That sentence is withdrawn. The timeout bounds how long the client
waits for one attempt (docs/object-store-contract.md), not when the store
applies it, so nothing bounds how late an issued PUT can land. The same 5
minutes is also already spent on the lag a writer may have behind the store
and still pass its clock-lag check, so a writer near that lag has little of
the margin left.

The hour-bounded deadline is unchanged and still keeps every commit PUT a
writer issues inside the maintain and fold seals. A PUT that lands after
the maintain seal is handled on the maintenance side: with the late-commit
fence on, compaction, the migrate primitive and the raw-L0 erasure rewrite
leave a commit record stamped at or after the bucket's cutoff out of their
plans and keep it (ADR-4561).

## Amendment (2026-12-15): the direct OTLP log decode amendment (ADR-5213, #5213)

<!-- amendment-applies: sections="D2. OTLP requests are bounded by projected resolved-label bytes (#2710)" pointer="direct OTLP log decode amendment" -->

ADR-5213 (epic #5213) adds a direct path for clean OTLP/HTTP log requests:
a walker reads the wire bytes once and builds one columnar piece per shard,
with no prost message tree and no normalized rows. It changes D2 for that
path only. Metrics, traces, gRPC logs and every logs request that bails to
prost keep D2 as written.

- **The projection is summed during the walk.** It uses the same total and
  the same `max_resolved_label_bytes_per_request` limit as the separate
  projection walk. A request over the limit bails, and the prost path
  refuses it as today (ADR-5213 decision 2).
- **The charge is taken once the pieces exist.** `charge_projected_labels`
  takes the projection charge after the walk, not before the records are
  built. A shed is still 429. The charge is still released before the
  router takes its own charge. For a gzip body the inflate charge is
  released before the projection charge is taken, in today's order
  (ADR-0069's direct OTLP log decode amendment). An identity body has no
  inflate charge. So the budget a request holds is the same with the
  direct path on and off (ADR-5213 decision 5).
- **The bound on the pieces built before the charge.** D2 bounds a request
  before normalization allocates. The direct path allocates its pieces
  during the walk, before the charge, so a different bound replaces D2's
  for them (ADR-5213, Consequences): a request's pieces hold at most its
  wire bytes, plus 4 bytes per cell, plus the per-column overhead that the
  walker's distinct-column cap bounds. The walked bytes are themselves
  capped as today: `MAX_REQUEST_BODY_BYTES` (16 MiB) for an identity body
  and `MAX_DECOMPRESSED_OTLP_BODY_BYTES` (64 MiB) for an inflated gzip body
  (ADR-0069, 2026-09-07 amendment). Test
  `pieces_hold_at_most_the_documented_bound` (crates/ravel-otlp) pins this
  bound. Test `a_shed_projection_allocates_nothing_near_the_label_bytes`
  (services/ravel-server/tests/label_charge_allocations.rs) pins both
  orders: the row path's charge before normalization, and the direct path's
  charge after the walk.

## Correction (2026-12-30, #5776): ADR-0011 and ADR-0043 carry no pointer and need none

<!-- amendment-applies: sections="Consequences" pointer="pointer correction" -->

This is the pointer correction. The Consequences list promises amendment
pointers in ADR-0011 for D4 and in ADR-0043 for D6. Neither was added, and
neither ADR names this one. Two reviews of the ADR link backfill (#5701)
read both decisions against those ADRs and found that they change nothing
either ADR decides. D4 changes how the OTAP normalizer builds resource
labels, and D6 says what the alert fold does with an object outside its
window. So this ADR does not amend them, and its `Amends:` line does not
list them. Of the five pointers that list promises, three exist (ADR-1642,
ADR-0016, ADR-0098). ADR-0051 and ADR-1295, which the `Amends:` line also
names, carry a pointer too.

Refs: #5776
