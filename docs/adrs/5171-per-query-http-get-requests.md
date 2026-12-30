# ADR-5171: A per-query count of the HTTP requests behind GET calls

Status: Accepted (2026-12-14). Issue #5171, under epic #5164. The number is
the issue number. This ADR changes no query answer and no stored object. It
adds a request tally to `ravel-object-store`, one counter to
`QueryAccounting`, one field to statement stats and, in a later task, one
additive field to a wire message under `proto/`. It amends ADR-0927
decision 8 and ADR-4991's cost reporting.

Amends: ADR-0927 (decision 8), ADR-4991 (cost reporting)
Amended-by: ADR-5259

## Context

ADR-0927 decision 8 says every request figure in this repository is a
logical-call count, because `object_store` retries below the store trait
(docs/adrs/0927-metricsbench-benchmark-contract.md:262-275). Issue #928 made
the issued requests observable for the process: the HTTP connector the store
adapters install counts each request into `ravel_store_attempts_total`
(crates/ravel-object-store/src/s3/connector.rs:1-23). ADR-0927 decision 9
forbids deriving a query's cost from that process-global counter.

Both were written about retries. A second source of the difference needs no
retry. `S3Store::get_whole_object` reads a `GetRange::Full` above
`max_request_body_bytes` (replaced by a setting, see the 2026-12-16 amendment)
as `ceil(size / chunk)` requests
(crates/ravel-object-store/src/s3.rs:2554, :810), and the chunk is capped at
the 8 MiB `MULTIPART_PART_SIZE` (s3.rs:180). The store's module docs note
that such a read makes `attempts` exceed `calls` with no retry
(crates/ravel-object-store/src/instrument.rs:54-57). Every per-query figure
still counts that read as one, because `QueryAccounting::record_s3_request`
is charged once per store call
(crates/ravel-types/src/accounting.rs:236-262).

Measured on the 1B searchbench tenant (395 objects, 13,614,109,271 bytes),
run `s0r-20261214T211123Z`, binary `4a7fb7c74`:

| figure | value | source |
|---|---|---|
| GETs one full-scan statement reports (`stats.phases`) | 435 | issue #5164, comment 7716119445, measured 2026-12-14 |
| HTTP GETs the same statement issues | 1,584 | same comment; `stats.phases` plus `ravel_store_attempts_total` less `ravel_store_calls_total` |
| Requests the split adds, from object sizes | 1,149 over 298 objects | same comment; `ceil(size / 8 MiB) - 1` summed over the footprint |
| S3 `GetRequests` against the store counter, four windows | equal in each (29,792; 45,881; 36,294; 5,664) | same comment; CloudWatch request metrics |

Three things read the count of store calls as a count of requests:

- The searchbench kit judges on `gets_key = "s3GetRequests"`
  (benchmarks/searchbench/kit/prereg.toml:37), and ADR-4991 calls the stats
  log "per-query cold and hot S3 GETs"
  (docs/adrs/4991-searchbench-on-s3.md:203-205).
- `max_s3_requests` (ADR-0075) bounds store calls. The `record_s3_request`
  doc comment says a bound on issued requests "needs the attempt count
  threaded up through the fetch return path first".
- `LogSegmentFetcher::ranged_projection_pays`
  (crates/ravel-query/src/log_fetcher.rs:1985) weighs the bytes a projection
  saves against a break-even that prices a whole-object read as one request,
  whatever the object's size.

## Decision

```mermaid
flowchart LR
    C[HTTP connector<br/>one count per request] -->|adds to the tally in scope| T[request tally<br/>set by the caller]
    T -->|read when the call returns| F[fetch path<br/>charge sites]
    F -->|tally minus 1| A[QueryAccounting<br/>extra GET requests]
    A --> P[per-phase snapshots]
    A -->|proto field 17, T1d| W[worker to coordinator]
    P --> J[stats.phases s3GetHttpRequests<br/>calls plus extra]
    J --> K[searchbench stats log]
```

### 1. A request tally the caller sets around a store call

`ravel-object-store` exports a request tally: a counter slot a caller installs
around the future of a store call and reads when the call returns, on success
or on error. It is a tokio task-local, the mechanism `InGetPhase` and the
scheduler's request budget already use across the store's decorators
(crates/ravel-object-store/src/get_latency.rs:438-460,
crates/ravel-object-store/src/scheduling.rs:116-120).

The HTTP connector adds one to the tally in scope for each HTTP request it
records as an attempt, in the same place as its existing `record_attempt`:
a request issued under a store operation and, on GCS and Azure, to the
store's own authority. The S3, GCS and Azure adapters
install that connector (connector.rs:5-6,
crates/ravel-object-store/src/gcs.rs:283,
crates/ravel-object-store/src/azure.rs:446). `object_store` runs each request
on the task that awaited the operation, the concurrent ranged GETs of a split
read included (connector.rs:27-39), so a tally set by the caller of
`get` sees them all.

The tally therefore counts the HTTP requests the connector counts as attempts
while the call ran: each request of a split read and each retry. On GCS and
Azure the connector counts only requests to the store's own authority
(gcs.rs:285, azure.rs:448), so a request the adapter sends elsewhere is not
in the tally. A backend with no connector leaves it at 0. A request issued
with no tally in scope adds nothing.

No trait method and no field of `GetOutcome` changes.

### 2. `QueryAccounting` counts the requests beyond one per store call

`QueryAccounting` gains one counter, `s3_get_extra_requests`: the HTTP
requests issued for GET calls beyond one per call. A charge site that awaits
a store GET sets a tally around it and adds `tally.saturating_sub(1)`, whether
the call succeeded or failed. The count of HTTP requests is the count of store
calls plus this counter, so it is never below the count of store calls.

`record_s3_request` and every existing figure keep their meaning and their
timing. The counter is not added to `total_s3_requests()`
(crates/ravel-types/src/accounting.rs:669), so nothing that enforces on that
total changes. `merge_snapshot` (accounting.rs:452) names its counters by
hand; it gains this one.

The sites wired are the fetchers in `ravel-query` (logs, metrics, spans,
KEY_IDX) and the catalog's resolve funnel
(crates/ravel-catalog/src/catalog.rs:1403-1408). A read served from a cache
issues no store call and adds nothing.

The figure is a lower bound in these cases, and the docs list them:

- a read dropped mid-flight by a LIMIT, a TopK early stop or a deadline;
- a charge site this ADR does not wire, which includes the Parquet reads;
- a backend with no connector, and a request the connector does not record
  as an attempt (decision 1); a GET call's own requests all run under its
  operation, so the second case arises only for a request another layer
  issues beside the call;
- a slice run by a worker, until decision 3's field lands, and after it a
  worker that predates the field;
- an attempt of the statement that was discarded: `stats.phases` covers the
  attempt that succeeded (docs/query-engine.md:5911).

LIST and HEAD get no extra counter here.

### 3. The wire message adds one field, in its own task

`QueryAccountingSnapshot` in `proto/ravel/queryfrag.proto` gains
`uint64 s3_get_extra_requests = 17`. It is additive, with no version bump.
ADR-0996 decision 3 added field 16 the same way.

The message goes from a worker to the coordinator inside one query and is
never stored, so no migration class of ADR-0066 applies and no reader is ever
retired for it. A coordinator and a worker exchange frames only at the same
`PROTOCOL_VERSION`, and a skewed worker's slices run on the coordinator
(crates/ravel-query/src/distrib/codec.rs:70-76, :424-430). This ADR does not
bump that version. Between two builds at the same protocol version, one with
the field and one without, an absent field decodes as 0, which reads as "no
extra requests" for that slice.

Nothing reads field 17 except the stats renderers. Other counters of the same
message are read for enforcement, `max_bytes_scanned` among them
(crates/ravel-query/src/distrib/mod.rs:445-449); this ADR changes none of
them.

### 4. Statement stats report the count

- `stats.phases[]` (crates/ravel-sql/src/stats_json.rs) gains
  `s3GetHttpRequests`: that entry's `s3GetRequests` plus its extra requests.
- `stats.accounting` gains the same field. One renderer builds it for SQL,
  ES|QL and analytics (services/ravel-server/src/query.rs:31-38).
- `s3GetRequests` stays the count of store calls on both.

These stay counts of store calls and are named as such in
`docs/query-engine.md`: the PromQL response's own accounting
(crates/ravel-query/src/http/json.rs), `stats.ioShape`'s `getRequests` and
`requests`, `SliceReport.record_get_requests` and `PhaseReport.get_requests`
(proto/ravel/queryfrag.proto:528, :539), and
`ravel_query_s3_requests_total`.

### 5. The searchbench kit records it

The adapter's `query` writes `s3GetHttpRequests` to the stats log when the
server reports it and leaves it out when the server does not; it never writes
0 for a missing field (benchmarks/searchbench/ravel/query:69-73 defaults a
missing figure to 0 today). `prereg.toml` names the key, and the judge prints
it per pass beside `s3GetRequests`, or prints that it is missing. No band is
set here. A band is pre-registered on the tracking issue before the next 1B
run.

### 6. What this ADR leaves alone

Each of these is a separate decision:

- what `max_s3_requests` bounds;
- how the fetch policy prices a whole-object read;
- whether a whole-object read is split at all.

## Rejected alternatives

- **Redefine `s3GetRequests` as the count of HTTP requests.** Published
  bands are stated in store calls, ADR-0118's "Store GETs per call" row among
  them (docs/adrs/0118-exact-rollup-tier.md:227). A silent change of meaning
  moves them.
- **Carry the count on `GetOutcome`.** It is built in 13 files across four
  crates. Two outcomes in the metrics fetcher are synthesized, for a cache
  hit and for a rebuilt read (crates/ravel-query/src/fetcher.rs:2147, :4966),
  and would each need a defined value. A failed read returns no outcome, so
  its requests would go uncounted.
- **Carry a second absolute count instead of the extra requests.** Every
  site that charges a GET would have to charge both, and a slice with no
  count would read as fewer HTTP requests than store calls.
- **Take a query's count from `StoreMetrics` deltas.** ADR-0927 decision 9
  rejects it: ingest, compaction and concurrent queries share those counters.
- **Compute `ceil(size / chunk)` in the fetcher.** It copies an adapter rule
  into another crate, is wrong for other backends, and cannot see a retry.
- **Let the connector reach a `QueryAccounting` handle.** The accounting
  handle is passed explicitly (crates/ravel-types/src/accounting.rs:246-250).
  The tally keeps the store crate free of accounting types: the connector
  counts, and the caller charges.
- **Stop splitting whole-object reads.** That removes this source and leaves
  retries uncounted. It also touches the request-timeout floor the split
  exists for.

## Consequences

- A caller must set the tally on the task that awaits the store call. A site
  that hands the call to another task sets it there.
- A statement that reads whole objects above 8 MiB reports more HTTP requests
  than store calls on a quiet bucket.
- The kit's request figures for earlier runs stay as recorded. They are
  store calls.
- Until T1d lands, a distributed query's figure leaves out its workers' extra
  requests.

Expected figures once the field exists, same tenant and read shape:

| figure | expected | source |
|---|---|---|
| Q16 `s3GetRequests` | 435 | measured 2026-12-14, issue #5164 comment 7716119445 |
| Q16 `s3GetHttpRequests`, summed over phases | 1,584, more under retries | predicted: 435 plus the 1,149 the split adds, same comment |

## Other ADRs this changes

- ADR-0927 decision 8: a per-query count of HTTP GET requests now exists
  beside the count of store calls. The decision's rule for a figure that is a
  logical count stays.
- ADR-4991: the stats log's `s3GetRequests` is store calls, and the log also
  carries `s3GetHttpRequests`.

Each gets its own dated section in its own file, with markers, in the task
that makes it true.

## Task decomposition

T1a, T1b and T1c land in sequence. T1d follows T1b and can share a wave with
T1c: they touch different crates.

| ID | title | crates | acceptance test | risk |
|---|---|---|---|---|
| T1a | the request tally, counted by the connector | ravel-object-store, docs/object-store-contract.md | against the adapters' fake endpoints: a `Full` read above the chunk tallies `ceil(size / chunk)`, a ranged read and a read at or under the chunk tally 1, a read retried before its headers and one re-requested during its body each tally one more; two reads overlapping on two tasks each see only their own; `get`, `get_pinned` and `get_with_pin` on S3, and `get` on GCS and Azure | medium |
| T1b | the extra-requests counter and the charge sites | ravel-types, ravel-query, ravel-catalog | per phase, exact, over a test store that adds k to the tally per call: a ranged read with k above 1 in one phase, a whole read with a different k in a second, none in a third; a failed GET with a tally of 3 adds 2; a hot run adds 0; a worker summary folded through `merge_snapshot` keeps the counter | medium |
| T1c | `s3GetHttpRequests` in statement stats, the kit and the docs | ravel-sql, services/ravel-server, benchmarks/searchbench, docs | through `/api/v1/sql`: two phases with different extra requests and a third with none show `s3GetHttpRequests` equal to `s3GetRequests` plus the extra, per phase; `stats.accounting` equals the sum over phases; `s3GetRequests` is unchanged; the kit prints "missing" for a server without the field | low |
| T1d | wire field 17 and its codec | proto, ravel-query (distrib) | a codec round trip keeps the field; a snapshot encoded without it decodes to 0; a coordinator that folds a worker's summary reports the worker's extra requests | medium |

T1a adds a tally no caller sets yet. T1b is what first makes it reachable.
T1d's first step is to establish which distributed paths return a worker's
accounting at all.

## Amendment (2026-12-16, #5259): the whole-read bound is a setting

<!-- amendment-applies: sections="Context" pointer="2026-12-16 amendment" -->
<!-- amendment-supersedes: phrase="`max_request_body_bytes`" pointer="2026-12-16 amendment" -->

ADR-5259 decision 2 replaces the bound the Context describes.
`S3HttpConfig::max_request_body_bytes`, derived from the request timeout and
capped at `MULTIPART_PART_SIZE`, no longer exists. A `GetRange::Full` above
the setting `S3HttpConfig::max_whole_read_bytes` (8 MiB by default, 64 MiB
since the 64 MiB default amendment below, set on
`ravel-server` with `--s3-max-whole-read-bytes`) is read as
`ceil(size / setting)` requests, and the setting is no longer capped at the
multipart part size. Where the Context says "the chunk", read that setting.
The figures this ADR measured were taken at the default, where the two
coincide, so none of them changes. The line numbers the Context cites in
`crates/ravel-object-store/src/s3.rs` predate the change.

## Amendment (2026-12-19, #5331): the 64 MiB default amendment

<!-- amendment-applies: sections="Amendment (2026-12-16, #5259): the whole-read bound is a setting" pointer="64 MiB default amendment" -->
<!-- amendment-supersedes: phrase="8 MiB by default" pointer="64 MiB default amendment" -->

ADR-5259 task T3 sets the default of `S3HttpConfig::max_whole_read_bytes` to
64 MiB (67,108,864 bytes). The figures this ADR measured, the 1,584 HTTP GETs
and the 1,149 the split adds among them, were taken with the setting at
8 MiB, and stay as recorded for that setting. At the new default, ADR-5259's
Outcome section records 435 HTTP GETs per try for Q16 and Q27 on the same
tenant (issue #5259 comment 7856828070), so a statement reports more HTTP
requests than store calls on a quiet bucket only when it reads whole objects
above the setting.

