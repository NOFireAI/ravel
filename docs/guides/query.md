# Query

![query path](../diagrams/query-path.svg)

## Run a query

These commands run against the [README quickstart](../../README.md#quickstart)
stack, which listens on `127.0.0.1:4318` and accepts the bearer token
`demo-token`. The examples further down use `devtoken`; substitute your own.

A PromQL instant query:

```sh
curl -s -H "Authorization: Bearer demo-token" \
  'http://127.0.0.1:4318/api/v1/query?query=system_cpu_load_average_1m'
```

A SQL query over metrics:

```sh
curl -s -X POST http://127.0.0.1:4318/api/v1/sql \
  -H "Authorization: Bearer demo-token" \
  -H "Content-Type: application/json" \
  -d '{"query":"SELECT * FROM samples LIMIT 5"}'
```

A log query, through PromQL's reserved `ravel_log_lines` name. The quickstart
Collector logs mostly at startup, so a short window can be empty:

```sh
curl -s -H "Authorization: Bearer demo-token" \
  --data-urlencode 'query=sum by (job) (count_over_time(ravel_log_lines[1h]))' \
  'http://127.0.0.1:4318/api/v1/query'
```

| To do this | Read |
|---|---|
| Query metrics with PromQL, and see which constructs are refused | [Endpoints](#endpoints), [PromQL support](#promql-support) |
| Count or measure log lines with PromQL | [PromQL over logs](#promql-over-logs) |
| Query `samples`, `logs`, `spans`, `alerts`, `audit` or `exemplars` with SQL | [SQL queries](#sql-queries) |
| Query logs with ES\|QL (needs a build with the `esql` cargo feature, which the published image lacks) | [ES\|QL queries](#esql-queries) |
| Read your own write | [`min_commit_token`](#min_commit_token) |
| Know the limits a query runs under | [Query budgets](#query-budgets) |
| Read an error status | [HTTP status codes](#http-status-codes) |
| Fetch one trace | [the traces guide](traces.md) |

## Endpoints

The query routes below are served on `--listen-http`. All but two require the
same tenant authentication as ingest: `Authorization: Bearer <token>`, or the
dev header if `--dev-insecure-tenant-header` is set. The two exceptions are:

- `/api/v1/status/buildinfo` takes no credential.
- `/api/v1/metadata` answers an empty object to a request it cannot resolve.

A build with the `esql` cargo feature also registers
`POST /api/v1/esql` (see [ES|QL queries](#esql-queries)). The maintenance
route `POST /api/v1/admin/fold` is not a query route.

`POST /api/v1/sql`, `POST /api/v1/esql` and `POST /api/v1/analytics` return a
described-schema JSON envelope, documented with each. The Prometheus-shaped
endpoints return the Prometheus-compatible JSON envelope:

```json
{"status": "success", "data": {...}}
{"status": "error", "errorType": "bad_data", "error": "..."}
```

[The HTTP API reference](../reference/http-api.md#query-routes) lists every
route with its parameters, status codes and cargo feature.

### `GET/POST /api/v1/query`

Instant query. Parameters:

- `query` (required)
- `time` (optional, Prometheus timestamp format, defaults to now)
- `min_commit_token` (repeatable)
- `timeout` (optional)

```sh
curl -G http://127.0.0.1:4318/api/v1/query \
  -H "Authorization: Bearer devtoken" \
  --data-urlencode 'query=demo_requests_total{job="checkout"}' \
  --data-urlencode 'time=1732400000'
```

```json
{
  "status": "success",
  "data": {
    "resultType": "vector",
    "result": [
      {"metric": {"__name__": "demo_requests_total", "job": "checkout"}, "value": [1732400000, "42"]}
    ]
  }
}
```

### `GET/POST /api/v1/query_range`

Range query. Parameters:

- `query`, `start`, `end`, `step` (all required)
- `min_commit_token` (repeatable)
- `timeout` (optional)

```sh
curl -G http://127.0.0.1:4318/api/v1/query_range \
  -H "Authorization: Bearer devtoken" \
  --data-urlencode 'query=demo_requests_total' \
  --data-urlencode 'start=1732400000' \
  --data-urlencode 'end=1732400300' \
  --data-urlencode 'step=30s'
```

```json
{
  "status": "success",
  "data": {
    "resultType": "matrix",
    "result": [
      {"metric": {"__name__": "demo_requests_total"}, "values": [[1732400000, "40"], [1732400030, "41"]]}
    ]
  }
}
```

### `GET /api/v1/labels`

Label names across matched series. Parameters:

- `match[]` (optional, repeatable). Omit it to match every series in the
  window.
- `start`, `end`
- `min_commit_token` (repeatable)

```sh
curl -G http://127.0.0.1:4318/api/v1/labels \
  -H "Authorization: Bearer devtoken" \
  --data-urlencode 'match[]=demo_requests_total'
```

```json
{"status": "success", "data": ["__name__", "instance", "job"]}
```

### `GET /api/v1/label/{name}/values`

Values seen for one label name. The parameters are the same as for `/labels`.

```sh
curl -G http://127.0.0.1:4318/api/v1/label/job/values \
  -H "Authorization: Bearer devtoken"
```

```json
{"status": "success", "data": ["checkout", "payments"]}
```

### `GET/POST /api/v1/series`

Series that match one or more selectors, as label sets with no values.
Parameters:

- `match[]` (required, repeatable, at least one)
- `start`, `end`
- `min_commit_token` (repeatable)

```sh
curl -G http://127.0.0.1:4318/api/v1/series \
  -H "Authorization: Bearer devtoken" \
  --data-urlencode 'match[]=demo_requests_total{job="checkout"}'
```

```json
{"status": "success", "data": [{"__name__": "demo_requests_total", "job": "checkout"}]}
```

`/series` without `match[]` is a `400 bad_data` error
(`missing required parameter "match[]"`). `/labels` and `/label/{name}/values`
accept a request without `match[]` and match every series in the window.

When `start` and `end` are unset, `/labels`, `/label/{name}/values`, and
`/series` use the hour before now as their window.

With more than one `match[]` selector, each selector resolves its own catalog
snapshot, and Ravel unions the results by series identity. The selectors do
not share one snapshot for the request.

### `GET /api/v1/status/buildinfo` and `GET /api/v1/metadata`

Two routes Grafana's built-in Prometheus datasource probes on every datasource
save. They take no parameters.

```json
{"status": "success", "data": {"version": "0.42.0", "revision": "", "branch": "", "buildUser": "", "buildDate": "", "goVersion": ""}}
```

`version` is the version of Ravel, not of Prometheus. `revision` is the git
SHA of the build when the build exported `RAVEL_GIT_SHA`. Otherwise it is
empty.

`/api/v1/metadata` returns the per-metric type, help, and unit for each metric
whose ingest carried them, in the Prometheus shape: `data` maps each family
name to a length-1 array of `{type, help, unit}`. The optional `metric` and
`limit` query parameters filter to one family and cap the number of names, as
in Prometheus. The route resolves the tenant from the same bearer credential
as the other query routes, and serves it from a per-process, per-tenant
cache: one object read per tenant per refresh horizon, never a read per
request.

Metadata is best-effort:

- A metric ingested over a path that sent no type, help, or unit has no entry.
- A request that carries no resolvable tenant gets
  `{"status": "success", "data": {}}`. This endpoint never returns `401`.

See [the ingest guide](ingest.md#metric-metadata-and-otlp-name-suffixing) for
the OTLP name suffixing that decides the family names.

### `GET/POST /api/v1/query_exemplars`

Returns the trace references that metric samples carried, for a metric
selector over a `start`/`end` window. It takes the Prometheus `query`,
`start`, and `end` parameters and returns the Prometheus exemplar shape.
Ravel stores exemplars only from OTLP ingest. See
[correlation.md](correlation.md) for the Grafana metric-to-trace link.

### `POST /api/v1/analytics`

Runs a range evaluation and applies one analytic to each series of the
result: change point detection or summary statistics. It takes a JSON body,
shares the query listener and needs no cargo feature. The response carries the
`warnings` that `/api/v1/query_range` returns for the same query, and its
`infos` when there are any. The schema, the operations, and the status table
are in
[analytics.md](../analytics.md#endpoint).

## PromQL support

Ravel supports function calls, aggregations, binary operators, subqueries,
unary and paren expressions, the `@` modifier, and vector matching.

The generated conformance table in
[docs/query-engine.md](../query-engine.md#promql-conformance-adr-0035) is
authoritative. It classifies every construct as supported, intentionally
rejected, or an accepted divergence. Its counts come from a Ravel-only run;
agreement with Prometheus is a separate row of that table, with no measured
figures in the committed copy.

Ravel rejects these constructs with a typed `422 unprocessable_entity` error
that names the construct, never a panic and never silently wrong data:

| Rejected | Error names it as |
|---|---|
| `histogram_stddev(x)` over native histograms | `histogram_stddev` |
| `histogram_stdvar(x)` over native histograms | `histogram_stdvar` |
| `x{job="a" or job="b"}`, an or-grouped matcher | `label matcher or-group` |
| `a + fill(0) b`, vector-matching fill values | `fill-in values` |
| `avg_over_time(x[5m:1m])` over native histograms, a subquery over native histograms | `subquery over native histograms` |
| `rate(x[5m:1m])` over a [delta series](#delta-series), also `increase`, `irate` and `resets` | `rate over a subquery that reads delta samples` |

The experimental aggregation operators `limitk` and `limit_ratio` parse but are
also rejected with a typed error naming the operator: they are outside the
stable language and out of the scored surface, and not implemented (see
[the query engine spec](../query-engine.md)).

Subqueries are supported. Ravel refuses only the two subqueries in the table: one
whose inner expression matches native-histogram data, and a counter function
over one that reads delta samples.

A bare vector selector has these properties:

- It accepts all four matcher operators: `=`, `!=`, `=~`, `!~`.
- Absent-label semantics match Prometheus. An absent label reads as an empty
  string for every operator:
  - `{foo=""}` matches series without `foo`.
  - `{foo=~".*"}` matches everything, including series without `foo`.
  - `{foo!=""}` matches only series where `foo` is present and non-empty.
  - `{foo=~""}` matches only series where `foo` is absent. The regex is
    anchored, so this is `^(?:)$`, which only an empty string satisfies.
- Regex matchers are always fully anchored (`^(?:pattern)$`), the same as
  Prometheus. As a result, `job=~"api"` does not match `job="api-server"`.
- It accepts `offset` in the standard positive form (look backward) and in the
  negative form (look forward, experimental in upstream PromQL too).
- The lookback is a fixed 5 minutes. At evaluation instant `T` (shifted by
  `offset` if present), the value of a series is its most recent sample with a
  timestamp in `(T - 5m, T]`. The start of the window is exclusive: a sample
  at the start, 5 minutes old, is not used. A series with no sample in that
  window is omitted from the result. It is not reported as absent or zero.

### Delta series

A delta-temporality sample is the change over its own interval, where a
cumulative sample is a running total. OTLP and OTAP ingest store delta samples
[once `rseg` 8 is active](ingest.md#delta-temporality-metrics). PromQL evaluates
them by rules of their own:

- `increase(m[5m])` is the sum of the points in the window, and `rate(m[5m])`
  is that sum divided by 300. Neither extrapolates, and one point is enough.
  `irate` needs two points. `resets` is 0.
- **A sparse series gives gaps.** A step whose window holds no point has no
  value. Use a range at least as long as the interval between points.
- **An instant selector shows one interval's change.** `m` returns the most
  recent point, not a running total, and `sum(m)` adds one change per series.
  For the change over a period, use `increase`.
- Every other range function works on the points as stored: `max_over_time` is
  the largest single change.

When a sender switches a series between cumulative and delta, a window that
holds both has no value for that series, and the response carries a warning
that names it (up to 10 series; one more warning counts the rest). The gap is
at most one range long. An alert rule evaluated in
that gap is refused: its alerts keep their state and `lastError` names the
series ([Alerting](alerting.md#a-series-that-switches-temporality)).
`/api/v1/analytics` and the `ravel_analyze_timeseries` MCP tool analyze the
values around the gap and return the same warning.
`absent(rate(m[5m]))` returns 1 in the gap if no other series has a value;
`absent_over_time(m[5m])` does not.

`rate`, `increase`, `irate` and `resets` over a subquery that reads delta points
are rejected with a 422. Put the function inside the subquery instead:
`max_over_time(rate(m[5m])[1h:1m])` is answered for a float series.

SQL names the temporality of each row in a column of
[the `samples` table](#the-samples-table). `ravel-cli export` refuses a delta
series.
[The query engine spec](../query-engine.md#delta-value-kinds-which-surfaces-evaluate-them-adr-5698)
has the full rules.

## PromQL over logs

You can query the `logs` signal through the PromQL HTTP API with two reserved
metric names:

- `ravel_log_lines`: one sample per log line, with value `1`.
  `count_over_time` counts lines.
- `ravel_log_bytes`: one sample per log line. The value is the length of the
  `body` of the line in bytes. `sum_over_time` sums bytes.

These names chart log volume and error rate, for example from a Grafana
Prometheus datasource. They return counts, not the lines themselves; read
lines with [SQL over `logs`](#the-logs-table).

`/api/v1/query`, `/api/v1/query_range` and `/api/v1/metadata` serve these two
names as they serve any other metric name. The discovery endpoints treat a
log selector in `match[]` as they treat a metrics selector:

- `/api/v1/series` returns its matching label sets.
- `/api/v1/labels` returns the label names that those sets carry.
- `/api/v1/label/{name}/values` returns the values of that label. For
  `__name__`, the values include the two reserved names.

### Log selector routing

Ravel answers a vector selector from the logs signal only when its `__name__`
matcher is an `=` equality on `ravel_log_lines` or `ravel_log_bytes`. For
example, `ravel_log_lines{job="api"}` is a log selector.
`{__name__=~"ravel_log_.*"}` is never a log selector, and neither is a `!=`
matcher. Every other selector resolves against the metrics signal, including
one that only resembles a reserved name.

### Label mapping

A log record becomes one sample. Ravel builds its label set in this precedence
order, and the first writer wins on a key collision:

1. `__name__`: `ravel_log_lines` or `ravel_log_bytes`, from the selector.
2. `job` and `instance`: the same derivation that ingest uses for metrics (see
   [the ingest guide](ingest.md)).
3. `otel_scope_name` and `otel_scope_version` when non-empty, and
   `otel_scope_<attr>` for each scope attribute.
4. Every remaining resource attribute, sanitized to a label name. Unlike
   metrics ingest, this mapping has **no allowlist**: every resource attribute
   that the stream of the record carries becomes a label, not only a fixed
   set.
5. `severity_text` when non-empty. It is the one per-record (not per-stream)
   field promoted to a label.

Only scalar attributes become labels:

- A string is used as it stands.
- An integer, double or boolean is rendered the way the SQL `attrs` map
  renders it.
- A byte string, list or map is skipped, because none has a faithful single
  label value.
- An attribute whose value is empty is skipped, so an empty attribute never
  differs from an absent one.

To sanitize a name for use as a label, Ravel rewrites the first character to
`[A-Za-z_]` and every later character to `[A-Za-z0-9_]` in place. For example,
`k8s.pod.name` becomes `k8s_pod_name`. Metrics ingest applies the same rule.

The `__`-prefixed namespace is reserved. Ravel drops an attribute whose
sanitized name lands there. The only `__` label on a log-derived series is the
`__name__` that the mapping sets to the reserved metric name.

A **stream** is a resource-and-scope attribute set. It is not the same thing
as a query-time series:

- Two streams merge into one series when their resource, scope, and per-record
  `severity_text` map to the identical label set. Their samples interleave and
  none are dropped.
- The records of one stream split into distinct series when they have
  different `severity_text` values (for example, `ERROR` and `INFO` from the
  same pod), because `severity_text` is part of the label set.

Two records at the same timestamp in the same series are never deduplicated or
merged. Both remain distinct samples, ordered by ascending `value.to_bits()`.
`ravel_log_lines` always has value `1`, so its same-timestamp lines have no
defined order beyond that bit-pattern tie-break.

### The `__body__` matcher

`__body__` matches the body of a log record, by whole-body equality
(`__body__="exact text"`) or by a fully-anchored regex
(`__body__=~".*timeout.*"`). It is a matcher only. It never appears in a
returned label set, and it has no effect on series identity or on the merge
and split rules. Multiple `__body__` matchers in one selector AND together.

### `rate()` on log series

`rate()` has no log-specific meaning. To get lines per second over a log
selector, divide `count_over_time` by the seconds of the window, as for any
counter-shaped `count_over_time`:

```promql
count_over_time(ravel_log_lines{job="api"}[5m]) / 300
```

### Budgets and reserved names

A log selector uses the same [query budgets](#query-budgets) as a metrics
selector. `max_samples`, `max_series`, `max_segments`, `max_bytes_scanned`,
and `max_s3_requests` are shared totals across every selector in a query,
metrics and log alike, and exceeding one is the same typed `422`.

`/api/v1/label/__name__/values` lists the reserved names as follows:

- A request with no `match[]` gets both `ravel_log_lines` and
  `ravel_log_bytes`.
- A request where at least one `match[]` selector is a log selector gets both,
  even when that selector names only one of them.
- A request whose selectors name only metrics gets metrics names only.

The names are listed even on a tenant that never ingested a log.
`/api/v1/metadata` always includes both, each with a fixed `type`, `help`,
and `unit`, under the same `metric` and `limit` filters as a metrics name.

### Local evaluation only

The query coordinator answers a log selector directly against object storage.
It does not fan out over `--distributed-query` federation the way a metrics
selector does: a federated deployment answers it from the coordinator's local
view, without a cluster-wide merge.

### Examples

Error lines per job over the last 5 minutes:

```sh
curl -G http://127.0.0.1:4318/api/v1/query \
  -H "Authorization: Bearer devtoken" \
  --data-urlencode 'query=sum by (job) (count_over_time(ravel_log_lines{severity_text="ERROR"}[5m]))'
```

```json
{
  "status": "success",
  "data": {
    "resultType": "vector",
    "result": [
      {"metric": {"job": "api"}, "value": [1732400000, "128"]}
    ]
  }
}
```

Log volume in bytes for lines whose body mentions a timeout:

```sh
curl -G http://127.0.0.1:4318/api/v1/query \
  -H "Authorization: Bearer devtoken" \
  --data-urlencode 'query=sum(sum_over_time(ravel_log_bytes{job="api", __body__=~".*timeout.*"}[1h]))'
```

```json
{
  "status": "success",
  "data": {
    "resultType": "vector",
    "result": [
      {"metric": {}, "value": [1732400000, "5312"]}
    ]
  }
}
```

## `min_commit_token`

To guarantee that a query sees a write, pass the commit token from the
`x-ravel-commit-token` header of the ingest response as `min_commit_token`.
Only a strict write's response carries one; a buffered write, the OTLP and
OTAP default, has no token to pass.
Repeat the parameter if you have more than one token, for example from a
request that flushed to multiple shards.

The catalog resolves each token directly to its commit record. It does not
depend on a listing that can race the write. If the catalog cannot resolve a
token, the query fails with `503 unavailable`. It does not return a snapshot
older than the one you asked for. See
[docs/guides/ingest.md](ingest.md#commit-tokens-and-read-your-write).

### Qualifying a token by table (SQL)

On `POST /api/v1/sql` a token may carry the table it bounds as a prefix:
`<table>:<token>`, for example `logs:<token>`. The value is split once, at
its first colon; a token itself contains no colon. Each token then bounds only
its own table's snapshot.

- On a statement that reads one of `samples`, `logs`, `spans`, `alerts`,
  `audit` and `exemplars`, a token may be unqualified or qualified with that
  table's name. The token that bounds `exemplars` is the one that the metrics
  write returned.
- On a statement that reads two or more of them, every token must be
  qualified. An unqualified token is an HTTP 400 that names the tables in the
  order `samples`, `logs`, `spans`, `alerts`, `audit`, `exemplars`:
  `qualify min_commit_token with one of samples, logs, as <table>:<token>`.
- The qualifier must equal one of the statement's signal table names exactly,
  in lower case. `Logs:`, `log:`, or a table the statement does not read is an
  HTTP 400 that quotes the qualifier (cut to 64 bytes) and lists the tables
  the statement reads.
- A statement that reads only Parquet tables takes no token: a Parquet table
  has no commit tokens, so any `min_commit_token` on it, unqualified or
  qualified with the Parquet table's name, is an HTTP 400.
- An empty qualifier (`:<token>`) or a part after the colon that is not a
  token is an HTTP 400, `invalid min_commit_token`.

All of these are refused before any catalog or object-store request. A
qualified token whose commit the table cannot see is the same `503
unavailable` as an unqualified one.

A join of `samples` and `logs` that must see one metrics write and one logs
write passes each write's token, qualified:

```json
{
  "query": "SELECT samples.ts, samples.value, logs.body FROM samples JOIN logs ON samples.ts = logs.ts ORDER BY samples.ts",
  "min_commit_token": [
    "samples:<token from the metrics write>",
    "logs:<token from the logs write>"
  ]
}
```

Flight SQL takes the same forms in its `x-ravel-min-commit-token` request
metadata, one metadata entry per token, under the same rules:

- A refusal under those rules carries the same text, as `INVALID_ARGUMENT` at
  `GetFlightInfo`, where the SQL endpoint answers 400.
- A value that does not parse is `INVALID_ARGUMENT`,
  `invalid x-ravel-min-commit-token`, quoting the value.
- A token whose commit a table cannot see is `UNAVAILABLE`.

`POST /api/v1/esql` takes no `min_commit_token`. A trace lookup
(`GET /api/traces/{trace_id}`) reads only `spans`, so its token is
unqualified or `spans:<token>`.

## Query budgets

Every query is bounded. A query that exceeds a bound gets a typed error, never
a silent truncation:

| Budget | Default | Error when exceeded |
|---|---|---|
| Segments touched | fixed: 1,000,000 <!-- pin: server:--max-segments --> (`--max-segments`) | `query matched {count} segments, exceeding the limit of {max}` |
| Distinct series | fixed: 10,000 <!-- pin: server:--max-series --> (`--max-series`) | `query matched {count} series, exceeding the limit of {max}` |
| Samples materialized | fixed: 10,000,000 <!-- pin: server:--max-samples --> (`--max-samples`) | `query matched {count} samples, exceeding the limit of {max}` |
| Concurrent segment fetches | derived: `max(8, 2 x cores)` (`--promql-fetch-fanout`, or `--store-get-concurrency` for the shared object-store GET ceiling) <!-- pin-allow: derived: max(8, 2 x cores) --> | (not user-visible; throughput knob only) |
| Wall-clock deadline | fixed: 11m <!-- pin: server:--gc-max-query-duration --> (`--gc-max-query-duration`) | `query exceeded its deadline of {deadline}` |
| Catalog list requests | 100,000 <!-- pin: const:catalog.max_list_requests --> | `query window too wide: it would issue an estimated {estimate} catalog list requests, over the limit of {limit}; narrow the query time range and retry` |
| Bytes scanned | unlimited (opt in via `query_defaults.max_bytes_scanned`) <!-- pin-allow: no manifest key: query_defaults.max_bytes_scanned is unlimited unless set --> | `query scanned {scanned} bytes, exceeding the budget of {max}` |
| Object-store requests | derived from the deployment's shard count and flush cadence <!-- pin-allow: derived: ravel_query::derive_max_s3_requests_for from shards, flush cadence and seal margin --> | `query issued {requests} S3 requests, exceeding the budget of {max}`, followed by `; the catalog's unsealed tail is {tail} s, longer than the {threshold} s a catalog whose fold is keeping up can show, so the fold is behind and the tail is what the budget was spent on: check ravel_catalog_fold_last_success_timestamp_seconds before raising the budget` when the refusal was caused by a lagging fold (see "Segment admission" in [the query engine reference](../query-engine.md)) |

`timeout` lowers the deadline per request. It takes Prometheus duration syntax
like `30s`/`5m`, or bare float seconds. It cannot raise the deadline above the
configured default of the server.

SQL queries have one more bound: a per-query byte ceiling on the DataFusion
memory pool. The default is 50% <!-- pin-allow: derived: 50% of the host memory --> of the memory of the host, which is the whole
SQL share of the tenant (~15 GiB on a 30 GiB host). See
[Operator-configurable budgets](#operator-configurable-budgets-server-flags).
A query that exceeds it gets an HTTP 422 `execution` error that names the
pool, never a truncated result.

The ceiling bounds the memory that the query holds at one instant (what a
scan has decoded, the batch it hands downstream, and the aggregate state the
operators above it accumulate), not the bytes it produces over its lifetime.
A full-table scan over `logs` does not exhaust the pool only because it is
large: the logs scan streams one block at a time and releases each block
before it decodes the next. An `ORDER BY` or a high-cardinality `GROUP BY`
over a large result is what accumulates.

### Operator-configurable budgets (server flags)

Nine of these budgets are process-wide server flags. None is per-tenant. An
unset flag resolves at startup: the concurrency flags follow the core count,
the two SQL ceilings follow memory (shares of `MemTotal`, capped by the
cgroup memory limit in a container), and the segment, series and sample caps
are fixed on every host. Ravel uses a nonzero flag value verbatim, with one
exception: it clamps the per-query SQL pool to an explicit per-tenant ceiling
that is set below it. The "Reference host" column is what a 16-core, 30 GiB
host resolves to.

| Flag | Sets | Default (unset) | Reference host |
|---|---|---|---|
| `--fetch-concurrency <N>` | legacy: sets the three rows below together (source `legacy-flag`) | derived: `max(8, 2 x cores)` <!-- pin-allow: derived: max(8, 2 x cores) --> | 32 |
| `--store-get-concurrency <N>` | the process-wide object-store GET ceiling, one `GetLimiter` that every fetcher and engine in the process shares | derived: `max(8, 2 x cores)`, capped at 64 on a loopback store endpoint <!-- pin-allow: derived: max(8, 2 x cores), capped at 64 on a loopback store endpoint --> | 32 |
| `--sql-partition-count <N>` | the SQL scan partition count, DataFusion `target_partitions` | derived: `max(8, 2 x cores)`, capped at 32 on a loopback store endpoint <!-- pin-allow: derived: max(8, 2 x cores), capped at 32 on a loopback store endpoint --> | 32 |
| `--sql-aggregate-partition-count <N>` | the partition count of an exact-typed aggregate statement over `logs` sent to `/api/v1/sql` | derived: 64 on exactly 16 cores, capped at 32 on a loopback store endpoint; the `--sql-partition-count` value on any other core count, or when that flag or `--fetch-concurrency` is set <!-- pin-allow: derived: 64 on exactly 16 cores, capped at 32 on a loopback store endpoint; the --sql-partition-count value on any other core count, or when that flag or --fetch-concurrency is set --> | 64 (32 on a loopback store) |
| `--promql-fetch-fanout <N>` | the PromQL/analytics per-query segment fetch fan-out, per selector | derived: `max(8, 2 x cores)` <!-- pin-allow: derived: max(8, 2 x cores) --> | 32 |
| `--max-segments <N>` | segments one query fans out over | fixed: 1,000,000 <!-- pin: server:--max-segments --> (host-independent) | 1,000,000 |
| `--max-series <N>` | distinct series per query | fixed: 10,000 <!-- pin: server:--max-series --> (host-independent) | 10,000 |
| `--max-samples <N>` | samples per query, and the selector-cache cap derived from it | fixed: 10,000,000 <!-- pin: server:--max-samples --> (host-independent) | 10,000,000 |
| `--sql-max-query-bytes <BYTES>` | the per-query SQL memory pool | derived: 50% of MemTotal, the tenant's share (256 MiB if unknown) <!-- pin-allow: derived: 50% of MemTotal, the tenant's share --> | 16,106,127,360 |
| `--sql-tenant-max-bytes <BYTES>` | the per-tenant SQL memory ceiling | derived: 50% of MemTotal (1 GiB if unknown) <!-- pin-allow: derived: 50% of MemTotal --> | 16,106,127,360 |

Two combinations fail startup:

- `--fetch-concurrency` together with any of `--store-get-concurrency`,
  `--sql-partition-count`, or `--promql-fetch-fanout`. The error names both
  flags. `--sql-aggregate-partition-count` combines with any of them.
- A value of `0` in any of these five flags. The error names that flag.
  Configuration resolution raises it before any fetcher, engine, or SQL
  session exists.

The per-query SQL pool never exceeds the per-tenant ceiling. Which side moves
depends on what the operator set:

| Operator set | Result |
|---|---|
| `--sql-tenant-max-bytes` below the per-query pool | The pool is lowered to the ceiling. A ceiling that the operator set is never raised. |
| `--sql-max-query-bytes` above a derived or fallback tenant ceiling | The ceiling is raised to match the pool. |
| Neither flag | The derived values already satisfy the order. |

Startup logs both adjustments, `clamped` and `raised` on the resolved lines,
plus a WARN. It logs every resolved value, one line per setting with its
source (`derived`, `derived-loopback-cap` for a `store_get_concurrency`,
`sql_partition_count` or `sql_aggregate_partition_count` capped on a loopback
store, `flag`, `fallback`, or `legacy-flag`; `sql_aggregate_partition_count`
also has `derived-16-cores` and `sql-partition-count`):

```
INFO performance default resolved setting="fetch_concurrency" value=32 source="derived"
INFO performance default resolved setting="store_get_concurrency" value=32 source="derived"
INFO performance default resolved setting="sql_partition_count" value=32 source="derived"
INFO performance default resolved setting="sql_aggregate_partition_count" value=64 source="derived-16-cores"
INFO performance default resolved setting="promql_fetch_fanout" value=32 source="derived"
INFO performance default resolved setting="cache_max_bytes" value=8053063680 source="derived"
```

`--logs-fetch-policy latency-first` resolves these three concurrency settings
the same way as every other policy. It is the unset policy against a loopback
`--s3-endpoint`. On real S3 it pays off only after you raise the three
settings explicitly, and it has a memory caveat. Before you turn it on, read
the fetch-policy table in
[Operations: configuration](operations/configuration.md#logs-fetch-policy-and-store-cost-profile).

`--max-segments` exempts only the narrow recent set (roughly the last couple
of hours). Everything older counts toward the cap, including compacted L0/L1
objects. A wide scan over a tenant with many sealed objects reaches the cap
directly. Raise this flag for such a workload.

`--sql-max-query-bytes` bounds the DataFusion memory pool of one SQL query.
`--sql-tenant-max-bytes` bounds the memory that one tenant can hold across its
concurrent SQL queries. It is the multi-tenant isolation ceiling. At the
derived defaults it equals the per-query pool: one statement can use the whole
share, and a second concurrent statement gets what the first left. Neither
flag counts columns a scan is served from the decoded column-block cache:
those count against the process memory budget only. Both flags apply only in
a build with the `sql` feature.

The `--limits-file` cannot set per-tenant SQL budgets: its per-tenant query
overrides are not consulted at query time.

`max_bytes_scanned` is **not** a flag. It is a `--limits-file` entry
(`query_defaults.max_bytes_scanned`, default Unlimited). See
[admission-limits.md](admission-limits.md). `--max-s3-requests` is a flag.
When you omit it, Ravel derives it from `--shards` and the flush cadence.

`--gc-max-query-duration` sets the wall-clock deadline that the engine
enforces. Unset, it is a fixed **11 minutes** on every host. It must be **`<=`** the
durable `sys/gc.max_query_duration` of the tenant (default 1h<!-- pin: const:gc.max_query_duration -->), which the
derived value satisfies. Ravel **rejects a higher value at startup** with a
hard error and does not clamp it. If you need a longer engine deadline, raise
`sys/gc.max_query_duration` first (`ravel-cli gc-config set`).

The catalog-list budget caps the LIST requests one query's catalog lookup
issues (100,000 by default):

- A wide window, such as a `start` of `0` (epoch), is not refused up front.
  The catalog reads it with a prefix scan that lists only the objects that
  exist, so a wide but sparse window answers.
- Every LIST page counts against the budget as it is issued. A lookup that
  reaches the budget stops listing and is refused with an error that reports
  the estimate and the limit.
- To correct the error, move `start` forward. The listing runs from `start`
  to the current hour, so changing `end` does not help.

[Catalog resolution](../catalog-and-mvcc.md) holds the full listing contract.

<a id="sql-over-samples-logs-and-spans"></a>

## SQL queries

`POST /api/v1/sql` serves six signal tables from one endpoint:

- `samples` (metrics)
- `logs`
- `spans` (traces)
- `alerts` (alert state transitions)
- `audit` (audit records)
- `exemplars` (the exemplars stored with metrics, one row each; the
  [query engine reference](../query-engine.md#sql-over-exemplars-the-exemplars-table-adr-5697)
  lists its columns)

The server parses the `FROM` clause of the query before it plans, and
registers only the tables the query names. A query can join two or more of
the six, for example `samples` and `logs` on their timestamps:

```sql
SELECT samples.ts, samples.value, logs.body
FROM samples JOIN logs ON samples.ts = logs.ts
ORDER BY samples.ts
```

The request body, auth, window (`start`/`end`), and `min_commit_token`
handling are the same for all six tables. ES|QL reads `logs` only. Flight SQL,
a gRPC service on `--listen-grpc` in the published image, serves the same
tables to ad-hoc statements; it answers prepared statements with
`unimplemented`.

### Joins across tables

A join reads one snapshot per signal, with no ordering between them: it may
see a span whose log lines are not visible yet, or the reverse.

- An HTTP retry resolves every table again. Flight SQL runs joins too, and a
  `DoGet`, retried or not, reads exactly the snapshots of every table that
  `GetFlightInfo` resolved.
- The join runs on the server that received the query, under the query's one
  memory pool. That pool's ceiling is best-effort for a join: join operators
  grow their memory without a check against the limit, so a join over budget
  is not guaranteed to fail with the memory error.
- Every `min_commit_token` must be qualified with the table it bounds,
  `samples:<token>` or `logs:<token>`, and each token waits only for its own
  table; an unqualified one is an HTTP 400 before any catalog listing (see
  [Qualifying a token by table](#qualifying-a-token-by-table-sql)). Flight SQL
  qualifies its `x-ravel-min-commit-token` metadata the same way and refuses
  an unqualified one with `INVALID_ARGUMENT` at `GetFlightInfo`.
- An alias or CTE name may not be a table name.
  `FROM samples AS logs JOIN logs AS l`, `WITH logs AS (...)` beside another
  table, or a subquery aliased `logs` is an HTTP 400 (Flight SQL: `INVALID_ARGUMENT`) naming both
  names, before any catalog listing. Rename the alias. Aliasing a table by its
  own name, `FROM logs AS logs`, is allowed.
- A `LIKE` on `logs.<column>` behaves as it does in a query over `logs`
  alone, including `ESCAPE` and a non-string typed attribute column. A `LIKE`
  on a column of `logs` aliased under another name (`FROM logs AS l` ...
  `l.body LIKE ...`) uses the built-in operator, which accepts only the
  backslash escape and string operands.

A `GROUP BY ... LIMIT n` with no `ORDER BY` and at least one aggregate feeds
its final aggregate only the rows of the first `n` groups each partition
sees (for `n` up to 1024 by default), so its memory follows `n` rather than
the number of groups, and every group it returns is aggregated over all of
its rows (see the
[query engine](../query-engine.md#bounded-groups-for-an-unordered-group-by--limit-adr-3985)).

A `GROUP BY ... ORDER BY <group key> LIMIT n` whose keys and aggregate states
are not floating point cuts its final aggregate back to its best `n` groups
whenever a partition reaches `2n` (for `n` up to 1024 by default), and every
group it returns carries the same aggregates as under the plan that builds
every group (see the
[query engine](../query-engine.md#bounded-keys-for-group-by--order-by-group-key-limit-adr-4002)
for the full conditions).

### Parquet tables

The same endpoint also serves the Parquet tables of the tenant. A query can
join Parquet tables with each other and with any of the six signal tables, over
this endpoint and Flight SQL. Ravel reads the Parquet manifests first, then one
snapshot of each signal table the query names.

A Parquet table called `exemplars` can exist from before Ravel had a signal
table of that name. A query that names `exemplars` is then refused, with an
HTTP 400 or `INVALID_ARGUMENT` over Flight SQL, and reads neither table.
`DROP TABLE exemplars` removes the Parquet table, and the name then reads the
signal table.

Three checks compare the query's total reads, Parquet and signal together,
against its budgets:

- the `max_s3_requests` check made as each signal table resolves, which counts the Parquet manifest reads;
- the Parquet reader's `max_s3_requests` and `max_bytes_scanned` check before each Parquet read;
- each signal table scan's check of both as it fetches.

A `min_commit_token` bounds the signal tables only. Qualified with a Parquet table's
name it is an HTTP 400. On a query that names only Parquet tables, any token
is a 400 over HTTP and `INVALID_ARGUMENT` over Flight SQL.

A row window filters the rows of the signal tables and leaves the Parquet rows
whole.
Beside a Parquet table, a `samples` filter on `__name__` does not prune
segments by metric name: the `samples` scan reads every segment in the
window.

### Integer `sum` overflow

`sum` over an integer column returns a `BIGINT` (`BIGINT UNSIGNED` for
unsigned input) and is exact: it never returns a wrapped total. When the
total does not fit the result type, the query fails with an HTTP 422,
`errorType` `execution`, and the error `aggregate sum overflowed its Int64
result type: the exact integer total is out of range, and no wrapped value
is returned; cast the argument to DOUBLE for an approximate sum` (`UInt64`
for unsigned input). Flight SQL returns the same text with
`FAILED_PRECONDITION`.

- Only the final total is checked, so a total that fits is returned even if
  a running total passed the limit on the way.
- The check applies to `sum(DISTINCT ...)`, to a `FILTER` clause, and to a
  window `sum`, where each frame's total is checked.
- `sum(v + 1)`, `sum(1 + v)` and `sum(v - 1)` with an integer literal are
  exact too: the result is the exact `sum(v) + 1 * count(v)`. Over rows
  `9223372036854775807` and `-9223372036854775807`, `sum(v + 1)` returns 2
  even though the first row's `v + 1` leaves `BIGINT`; only a total that does
  not fit fails. Every such term over one column shares one sum and count, so
  ninety `sum(v + k)` columns cost about one. With `DISTINCT`, as
  `sum(1 - v)`, or as a window `sum`, the argument is still computed per row.
- Other arithmetic inside the argument is not checked: `sum(v * 2)` wraps in
  `v * 2` before the sum sees it.
- A `sum` over a `DOUBLE` or `DECIMAL` is unchanged.

ES|QL's `STATS SUM` over a
long reads null on overflow instead (see [ES|QL queries](#esql-queries)).

### `DISTINCT ON`

`SELECT DISTINCT ON (...)` is supported only when its `ORDER BY` fully
determines the row it keeps for each group. Every selected column must also
be an `ORDER BY` term, written as the plain column:

```sql
SELECT DISTINCT ON (series_id) series_id, ts, value
FROM samples
ORDER BY series_id, ts DESC, value
```

This returns the latest sample of each series. The same statement without
the trailing `value` is refused with an HTTP 400 that names `DISTINCT ON`,
even though `ts` is unique within a series, and so is a `DISTINCT ON` with
no `ORDER BY`. The rule keeps the result the same on every run: without it,
two rows that tie on the `ORDER BY` could differ in a selected column.

A statement that calls `first_value` directly, as an aggregate or a window
function, is refused with an HTTP 400.

### Parquet table DDL

The same endpoint creates and drops Parquet tables:

```sh
curl -X POST http://127.0.0.1:4318/api/v1/sql \
  -H "Authorization: Bearer devtoken" \
  -H "Content-Type: application/json" \
  -d '{"query": "CREATE EXTERNAL TABLE clicks STORED AS PARQUET LOCATION '\''s3://lake/data/clicks/'\''"}'

curl -X POST http://127.0.0.1:4318/api/v1/sql \
  -H "Authorization: Bearer devtoken" \
  -H "Content-Type: application/json" \
  -d '{"query": "DROP TABLE clicks"}'
```

This example's server was started with `--tenant-token devtoken=acme;ddl
--parquet-profiles profiles.json`, and the location was granted with:

```sh
ravel-cli --parquet-profiles profiles.json tenant parquet-grant add \
  --tenant acme --location s3://lake/data/clicks/ --profile lake
```

The `;ddl` suffix is on the tenant half of the token mapping, so
`Authorization` still carries only the plain token (`devtoken`). The grant
and the token mapping must agree on the same tenant (`acme` in both).

What a DDL statement needs:

- The `ddl` capability, which is absent by default. Without it, Ravel refuses
  `CREATE` and `DROP` with 403 `forbidden`. A bearer token whose tenant is
  written `TENANT;ddl` (`--tenant-token NAME=TENANT;ddl`) holds it, and so
  does an OIDC token whose `--oidc-ddl-claim` claim is `true`.
- A `LOCATION` inside a location grant recorded for the tenant.
- `--parquet-profiles PATH` on the server, pointing at the credential-profile
  file that the grant resolves against. Without that flag, no Parquet table
  is queryable at all.

The server routes a statement to the DDL path when its first keyword, after
whitespace and comments, is `CREATE` or `DROP`, whatever comes after that
keyword. A success is a JSON body with `outcome` (`created`, `dropped`, or
`noop`) and the table name, even when `Accept` asks for Arrow. A `CREATE` of
a table that already exists is a 409. A `DROP` of a missing table is a 404.

The response and the per-query cost family do not carry the object-store
requests and bytes of a DDL statement. `/metrics` reports them per phase in
the
[`ravel_sql_ddl_*` families](observability.md#sql-ddl-statements-and-their-store-cost-ravel_sql_ddl_).

Each statement that changes a table writes its next manifest version. No
statement writes a version above 4294967296 (2^32): Ravel refuses a statement
that needs one with a 422 that names the table, the version and that bound.
A version above the bound can only have been put into the bucket directly.
Queries and DDL ignore it and keep using the newest version at or below the
bound. An operator removes it with `ravel-cli parquet repair` (see
[repairing a forged Parquet table version](operations/maintenance.md#repairing-a-forged-parquet-table-version)).

### The `samples` table

The `samples` table columns are `ts` (`Timestamp(ns)`), `value` (`Float64`),
`series_id` (`FixedSizeBinary(16)`), `labels` (a dictionary-encoded
`Map(Utf8, Utf8)`), and `temporality` (`Utf8`). None of them is null.

`temporality` says how to read `value`: in a `cumulative` row it is a running
total or a gauge, in a `delta` row it is the change over one interval. Every row
holds `cumulative` until a server
[accepts delta metrics](ingest.md#delta-temporality-metrics).

A series whose sender switched has rows of both. If it has a cumulative and a
delta sample at one timestamp, those are two rows. A retry of a request adds no
row.

`SUM(value)` over rows of both temporalities adds running totals to changes, and
Ravel does not refuse it. On a tenant that holds both, filter on `temporality`
or group by it. The sum of delta points is the change over the period they
cover:

```sql
SELECT sum(value) AS requests
FROM samples
WHERE label(labels, '__name__') = 'http_requests_total'
  AND temporality = 'delta'
  AND ts >= TIMESTAMP '2027-01-01T00:00:00'
  AND ts < TIMESTAMP '2027-01-01T01:00:00'
```

The same sum over the `cumulative` rows of a counter adds its running totals
together. For the change of a cumulative counter use `increase` in PromQL.

No column can hold a native histogram, so **native-histogram samples are not
rows in `samples` and no query over it can see them**:

- On a tenant that exports native histograms, `SELECT count(*) FROM samples`
  counts the scalar samples only.
- On a histogram-only tenant it answers 0.
- The same applies to every aggregation over the table.

Query native histograms through PromQL, which has a full histogram model. Do
not reconcile a totals count against SQL.

A JSON response whose scan met histogram data and excluded it says so in a
top-level `warnings` array of strings beside `status`, `data`, and `stats`,
with the same shape and omit-when-empty rule as on the PromQL endpoints. A
response with no `warnings` key is a complete answer over what the table can
represent. An Arrow IPC response
(`Accept: application/vnd.apache.arrow.stream`) and Flight SQL have no
envelope to carry the warning, so a client on those encodings must assume
that the exclusion applies to its tenant.

```json
{
  "status": "success",
  "data": { "columns": [ ... ], "rows": [ [ 2 ] ] },
  "stats": { ... },
  "warnings": [
    "native-histogram samples are excluded from the samples table, which has no column that can hold one; this result omits them, so counts and aggregations over samples are short by the histogram population"
  ]
}
```

### The `logs` table

The `logs` table columns are `ts`, `observed_ts` (both `Timestamp(ns)`),
`severity_num`, `severity_text`, `body`, `trace_id`, `span_id`, `flags`, and an
`attrs` `Map(Utf8, Utf8)`. The `attrs` map merges the resource, scope, and
per-record attributes of each record. See docs/query-engine.md for the full
schema and semantics.

Under the default `cost-based` fetch policy a logs scan reads small objects
whole, in one request each. `ravel-server --logs-wanted-bytes-reads`
(`RAVEL_LOGS_WANTED_BYTES_READS`) changes that. It is off by default until its
effect is measured. With it on, an object over 512 KiB is probed and read in
ranges instead once the last eight objects the scan opened show that it wants
few enough of their bytes for the extra requests to pay. The response reports
what the scan did under `stats.pruning`. With the flag off the counts are 0
and the figures `null`:

- `wantedBytesSegments.ranged` and `wantedBytesSegments.whole` count the
  objects decided this way.
- `probesDeclined` counts the objects read whole because the query's request
  or byte budget had no room for the probe.
- `wantedFraction` is the share of the last objects' bytes the scan wanted.
- `measuredFirstByteMicros` and `measuredThroughputBytesPerSecond` are the
  figures the scan measured from its own requests. They are `null` when it
  measured none, as with `--store memory`, and the decision then uses the
  store cost profile's latency and throughput.

The `scan` entry of `stats.phases` counts the requests and bytes:
`wantedProbeGetRequests` and `wantedProbeWireBytes` for the probes,
`wantedRangeGetRequests` and `wantedRangeWireBytes` for the ranges, and
`wantedBridgedWireBytes` for the unwanted bytes read between two ranges that
were joined. See the
[query engine spec](../query-engine.md) for the rule.

### The `alerts` table

The `alerts` table columns are:

- `ts_ns` (`Timestamp(ns)`, the event time of the transition)
- `alert_id`, `rule_id`, `state` (all `Utf8`)
- `generation` (`Int64`)
- `writer_id` (`Utf8`)
- `writer_epoch` and `writer_seq` (both `UInt64`)
- an `attrs` `Map(Utf8, Utf8)` that carries the `label.<k>` and
  `annotation.<k>` entries of the rule alongside the promoted keys

`state` takes four values: `pending`, `firing`, `resolved`, and `suppressed`.

The table is raw history, one row per state transition. It never holds a
folded "current state" row. Current state is a query over that history: the
row that sorts first per `alert_id` under `ts_ns DESC, writer_epoch DESC,
writer_seq DESC, writer_id DESC`. The three write-identity columns make that a
total order. Two evaluators can overlap briefly at a lease handover and write
the same `alert_id` at the same `ts_ns`:

```sql
SELECT alert_id, state FROM
  (SELECT *, ROW_NUMBER() OVER (PARTITION BY alert_id
   ORDER BY ts_ns DESC, writer_epoch DESC, writer_seq DESC, writer_id DESC) AS rn
   FROM alerts) WHERE rn = 1 ORDER BY alert_id
```

See the [alerting guide](alerting.md) for what writes those transitions.

### The `audit` table

The `audit` table columns are `ts_ns` (`Timestamp(ns)`), `severity_text`,
`body` (both `Utf8`), and an `attrs` `Map(Utf8, Utf8)`. The table is generic.
`attrs['kind']` selects the record kind (`query` for the query-audit trail,
`legal_hold`, `reshard`), and the fields of each kind are in the same map.
Resolution is per tenant hash, so a tenant reads only its own records.

The maintenance process writes legal-hold and reshard records, so any
deployment that took those actions has them.

With the query audit enabled (`--audit-mode required` or `best-effort`; it is
off by default), every query surface in the query-serving modes (`all` and
`query`) writes a query-audit record for each query that it executes. [The
audit guide](audit.md) describes when a record is written and what it carries.
A query over `audit` is itself audited and appears in the trail that a later
query reads. Under the default `--audit-mode off` the `audit` table holds no
`kind = query` rows for this process.

### Typed attribute columns

An operator can declare per-tenant *typed attribute columns* in addition to
the fixed columns. A typed attribute column is an attribute key promoted to a
native column that has the name of the key. A typed comparison or aggregate
over it then needs no `CAST` over the stringified map. The native types are
`Int64`, `Boolean`, `Dictionary(Int32, Utf8)` (for a `str` column), and
`Binary`.

A declared `str` column is dictionary-encoded. The client sees this change
from the plain `Utf8` column that it had before the declaration:

| Wire | What the client sees |
|---|---|
| Flight SQL | The column stays a dictionary. It is not hydrated back to plain `Utf8`. |
| HTTP JSON | The row *values* are unchanged: a string per row, and `null` for an absent or type-mismatched cell. The declared `columns[].type` of the response envelope reports `Dictionary(Int32, Utf8)` instead of `Utf8`. |
| Arrow IPC | The schema and every batch column carry the dictionary type verbatim. |

Declared keys still appear in `attrs`. A declaration comes from the
`--typed-attr-column` flags of the server, or from the durable per-tenant
override that `ravel-cli typed-attr-column set` writes. A query on a column
that is not a column of the table, a typed attribute column or a
[log body path column](#log-body-path-columns) gets an unknown-column error. A row whose
stored value has another type reads NULL and is not cast.

A predicate on a typed attribute column prunes blocks before decode, so it is
no slower than the equivalent `attrs['k']` filter:

- A selective `i64`/`bool` comparison, `BETWEEN`, or `i64` `IN (...)` skips
  blocks through the RLOG skip index (`status_code > 500`, `is_active = true`,
  `status_code IN (200, 404)`).
- A `str`/`bytes` equality prunes through POSTINGS, like `attrs['k'] = 'v'`.
- An `i64`, `str` or `bytes` equality against a literal of the column's type
  (`status_code = 500`, `region = 'ap-south-1'`), and `trace_id = '<32 hex
  digits>'`, also probe the exact-key index of each object when the tenant
  indexes the field (see
  [exact-key index fields](operations/configuration.md#exact-key-index-fields)).

The exact-key probe reads the index's prefix once and at most one small
bucket per key. An object that does not hold the value is dropped after those
reads, and an object that does reads only the blocks holding it. This reads
fewer bytes, but possibly more requests, since every probed object pays those
index reads. Equalities joined by `AND` narrow together. An `OR`, a negation,
a column inside an expression (`status_code + 0 = 500`), and a column the
tenant does not index issue no index read. The response reports the dropped
objects in `stats.pruning.segmentsPrunedByKeyIndex`, the dropped blocks in
`stats.pruning.blocksPrunedByKeyIndex`, and the index reads under the
`keyIndex` entry of `stats.phases`.

A logs `SELECT *`, or another projection wide enough to trigger
[TopK late materialization](../query-engine.md#topk-late-materialization-adr-0774),
under `ORDER BY ... LIMIT k` runs in two passes: the first scans the filter
and sort columns to pick the `k` winning rows, the second fetches the rest of
the columns for those rows only. The response reports the second pass under
the `fetch` entry of `stats.phases`: its GETs, its wire bytes (as transferred,
range reads included), its cache hits, misses and served bytes, its
decompressed bytes and the objects it opened. A statement that selects or filters
on a [log body path column](#log-body-path-columns) runs in one pass, and `SELECT *`
selects every one that the tenant declares. The first pass is reported
under the same phases as any other scan. `fetch` is 0 on a statement that runs no second
pass, and the phases still sum to `stats.accounting`.

Pruning is always widen-only, because Ravel applies the original predicate
again above the scan. The coarser range of the `IN` envelope and any
type-mismatched shape (`!=`, a range on a `str` column, a float compared to an
`i64` column) change only which blocks the fetch reads, never which rows
return.

Two caveats apply:

- The `str`/`bytes` equality half gets no pruning benefit on an object whose
  POSTINGS section predates the current writer.
- A name that also carries a non-`str` column anywhere declines equality
  pruning for that name.

See
[typed attribute columns](operations/configuration.md#typed-attribute-columns)
and [the query engine spec](../query-engine.md) for the full contract.

### Log body path columns

An operator can also declare a field inside a JSON log body as a column of the
`logs` table, with a type (`str`, `i64` or `bool`) and a name
([declared log body paths](operations/configuration.md#declared-log-body-paths)).
It works the same for a map body and for a string body that holds a JSON
object. `ravel-cli body-path suggest` shows an operator which paths a tenant's
logs have
([choosing body paths](operations/configuration.md#choosing-body-paths-to-declare)).

With the path `user`, `id` declared as the `i64` column `user_id`, and the key
`http.route` declared as the `str` column `http.route`, take these three log
bodies:

```text
{"user":{"id":7},"http.route":"/a"}
{"user":{"id":3},"http.route":"/b"}
plain text
```

```sql
SELECT "http.route", COUNT(*) AS n, SUM(user_id) AS total
FROM logs
WHERE user_id < 100
GROUP BY "http.route"
ORDER BY "http.route"
```

| http.route | n | total |
|---|---|---|
| /a | 1 | 7 |
| /b | 1 | 3 |

- Put a name with a dot or an upper case letter in double quotes.
- The third body is not a JSON object, so both of its columns are `NULL` and the
  predicate drops it. A value of another JSON type is `NULL` too: a body with
  `"id":"7"` has no `user_id`.
- The column is not an attribute. `attrs['user_id']` reads the log attribute
  `user_id`, if there is one, and not the body.
- Logs stored before the declaration answer too, from the body text, at a higher
  cost. `stats.pruning.bodyPathFallbackObjects`, `bodyPathFallbackRows` and
  `bodyPathFallbackBodyBytes` in the response show how much was read that way.
- A predicate on the column drops blocks only in an object that has the column: a
  comparison, `BETWEEN` or `IN` on an `i64` column, and an equality on a `str`
  column whose path is indexed. Keep a time range on the query.
- ES|QL has the column under the same name: `FROM logs | WHERE user_id == 7`.

### Declaring typed attribute columns

To load a dataset and to declare its typed columns are **two separate steps**,
in this order:

1. **Load** the data with `ravel-cli load --parquet ...` (see
   [ingest.md](ingest.md#bulk-import-ravel-cli-load---parquet)). The
   loader writes data objects only. It never touches tenant config.
2. **Declare** the typed columns with `ravel-cli typed-attr-column set`. This
   is a control-plane write: a durable CAS that replaces the whole list. You
   can pass the columns explicitly as `KEY:TYPE` specs, or derive them from
   the same `--mapping` that the load used:

   ```sh
   ravel-cli typed-attr-column set acme --from-mapping map.toml
   ```

`--from-mapping` turns every `[[attribute]]` and `[[resource_attribute]]`
entry into a typed attribute column of the same-named type (`str`/`i64`/`bool`/
`bytes`):

- You can declare a resource (stream-level) key, because a typed attribute
  column reads the merged resource+scope+record attribute view.
- An `f64`-typed entry is **skipped with a per-key warning**, because no `f64`
  typed attribute column type exists. The other entries are still written.
- A key declared twice is rejected, and nothing is written.
- A key that collides with a fixed logs column name is rejected, and nothing
  is written.
- A key that starts with `__ravel_` (case-sensitive) is rejected, and
  nothing is written. That prefix is reserved for Ravel's own synthetic
  columns. A stored tenant record that already declares `__ravel_` keys
  keeps them, except a key that starts with `__ravel_body:`, which resolves
  to no column.

**Queries do not see a new declaration instantly.** A `set` is durable at
once, but a query-serving process resolves it behind a **staleness horizon**
(60s by default) and can keep using the previous declaration until then. No
restart is needed. Wait for the horizon to pass before you assert that a new
declaration reads as a typed attribute column.

An attribute that overflowed the dynamic-column budget of the load (see
[ingest.md](ingest.md#the-dynamic-column-budget-and-its-warnings)) stays
queryable through `attrs['<key>']`, declared or not.

### Log query examples

A `ts` range scan. `ts` is a timestamp, so the bounds are `TIMESTAMP` literals,
not bare integers:

```sh
curl -X POST http://127.0.0.1:4318/api/v1/sql \
  -H "Authorization: Bearer devtoken" \
  -H "Content-Type: application/json" \
  -d '{
        "query": "SELECT ts, severity_text, body FROM logs WHERE ts >= TIMESTAMP '\''2026-07-30 00:00:00'\'' ORDER BY ts LIMIT 100",
        "start": 1785369600.0,
        "end": 1785373200.0
      }'
```

A word or phrase content search with `has_word(body, 'literal')`. It pushes
down to the RLOG bloom-accelerated scan and matches whole tokens. For example,
`timeout` matches `connection timeout` but not `timed out`:

```sh
curl -X POST http://127.0.0.1:4318/api/v1/sql \
  -H "Authorization: Bearer devtoken" \
  -H "Content-Type: application/json" \
  -d '{"query": "SELECT ts, body FROM logs WHERE has_word(body, '\''timeout'\'') ORDER BY ts"}'
```

A filter by an attribute value, with the `attrs['k']` subscript:

```sh
curl -X POST http://127.0.0.1:4318/api/v1/sql \
  -H "Authorization: Bearer devtoken" \
  -H "Content-Type: application/json" \
  -d '{"query": "SELECT ts, body FROM logs WHERE attrs['\''service.name'\''] = '\''api'\'' ORDER BY ts"}'
```

The `attrs` column merges the resource, scope, and log record attributes into
one map; when more than one sets the same key, the record's value wins. A key
that no record carries returns zero rows, not an error.

The `ts` range selects which objects Ravel reads; attribute equality does not
change that. Inside an object:

- An equality on an indexed field or a typed attribute column prunes blocks
  through the POSTINGS index before decode.
- `has_word` prunes through the token bloom filter, and so does a
  combination of `has_word` calls with `AND`, `OR` and `NOT` on the same one
  of `body` or `severity_text`. A `NOT` never prunes a block.
- Ravel applies any other attribute predicate to the decoded records.

### Exact-key `IN` lists

An `IN` list on a key-index column is a lookup of up to 1,024 keys at once.
It works on a typed attribute column the tenant declared in its `key_index`
list, on the logs `trace_id` when `index_trace_id` is on, and on the spans
`trace_id`:

```sh
curl -X POST http://127.0.0.1:4318/api/v1/sql \
  -H "Authorization: Bearer devtoken" \
  -H "Content-Type: application/json" \
  -d '{"query": "SELECT name, start_ts FROM spans WHERE trace_id IN ('\''00112233445566778899aabbccddeeff'\'', '\''ffeeddccbbaa99887766554433221100'\'', '\''0123456789abcdef0123456789abcdef'\'', '\''fedcba9876543210fedcba9876543210'\'')"}'
```

The rows are the union of what each key's `=` lookup returns. Ravel reads
only the objects and blocks that hold one of the keys: it checks the key
index of each folded part first, then the key index inside each object it
still has to read. `stats.keyIndex.keysProbed` is the number of distinct
keys the part-level check used, and 0 when the lookup skipped that check.

A trace id is a 32-character hex string or a 16-byte binary literal
(`X'0011...'`). A typed column's values must be literals of exactly its
type: integers for an `i64` column, strings for a `str` column, binary
literals for a `bytes` column.

These lists return the right rows but use no key, so Ravel reads the time
window's objects without the key index:

- a list of more than 1,024 distinct values;
- `NOT IN`, a list mixing types, or a list holding `NULL` or an expression;
- a list inside an `OR`.

A key list of 2 to 1,024 distinct values uses its key set, two or three values
included: the planner rewrites a list that short into `=` comparisons
joined by `OR`, and Ravel reads those comparisons as the list. Writing the
`OR` by hand, `user_id = 7 OR user_id = 9`, does the same. An `OR` that
mixes columns, compares with anything but `=`, or holds a value the list
would refuse uses no key. One value becomes a plain `=`, which also uses
the key.

Of these, an `IN` list (not `NOT IN`) on a declared `i64` column, outside an
`OR`, still skips the blocks whose values all fall outside the list's
smallest-to-largest range, as a range comparison does. The other lists read
those objects in full.

A list beside a second key comparison, such as
`user_id IN (...) AND user_id = 7`, uses both keys inside each object but
skips the part-level check.

A list of literals costs much less of the statement complexity limit than
other SQL: one unit for the list plus one per 64 values. A list of up to
4,096 literals fits, so a lookup of 1,000 keys has room for the rest of the
statement. A list of more than 4,096 literals is an HTTP 400 that names the
list limit; split it into several statements. The 64 KiB request body limit
still applies: 1,000 hex trace ids take about 37 KB.

### Matching pseudonymized addresses

An attribute under an `--ipcrypt-config` rule stores the IPCrypt ciphertext of
the address, not the address
([Pseudonymization (IPCrypt)](../ingest.md#pseudonymization-ipcrypt)). Two SQL
functions turn an address into the value a rule stores for it under your
tenant, so a query can still find the rows for a known address:

- `ipcrypt_encrypt(ip, epoch)` matches a `variant = "deterministic"` rule.
- `ipcrypt_prefix_encrypt(ip, epoch)` matches a `variant = "prefix"` rule.

Neither takes a key. Each derives the key from the deployment key and the
tenant of the query, so the same address gives each tenant a different value.

The server registers both functions for a query only when all four hold:

- the query is a `POST /api/v1/sql` request. No other query surface registers
  them for any caller: Flight SQL, explain (including the MCP `sql_explain`
  tool and `ravel-cli sql-explain`), ES|QL, alert rules and the MCP tools
  carry no capability;
- the caller holds the `ipcrypt` capability: a token whose tenant is written
  `TENANT;ipcrypt` or `TENANT;ddl,ipcrypt`, or an OIDC token whose
  `--oidc-ipcrypt-claim` claim is `true`
  ([capabilities](operations/configuration.md#the-ddl-ipcrypt-and-agents-capabilities));
- the server has a deployment key (`--tenant-hash-key-file`);
- the query audit does not record query text in plaintext: `--audit-mode off`
  (the default), or `--audit-text redacted`. Under `--audit-text plaintext`
  the address in the call would be written to the audit table as typed.

Otherwise a call is refused like a call to an unknown function: on
`POST /api/v1/sql`, HTTP 422 with the same planning error, and on every
other surface, the unknown-function error that surface returns.

Take the variant and the epoch from the rule in the policy file. A query
server does not read that file, so the epoch has no default: pass the rule's
`epoch`, which is 1 when the rule does not set one. A wrong variant or a wrong
epoch matches nothing, with no error. After a rotation, rows written before
it carry the old epoch's value, so OR one comparison per epoch, the current
one and each one in `retired_epochs`:

```sh
curl -X POST http://127.0.0.1:4318/api/v1/sql \
  -H "Authorization: Bearer devtoken" \
  -H "Content-Type: application/json" \
  -d '{"query": "SELECT ts, body FROM logs WHERE attrs['\''client.ip'\''] = ipcrypt_encrypt('\''203.0.113.7'\'', 2) OR attrs['\''client.ip'\''] = ipcrypt_encrypt('\''203.0.113.7'\'', 1) ORDER BY ts"}'
```

- `ip:port` and `[ipv6]:port` are accepted, and the port is kept, so the
  result matches what ingest stored for the same form. Under
  `deterministic` an IPv4 address comes back as IPv6 text, so
  `192.0.2.1:8080` comes back as `[<ipv6>]:8080`.
- A string that is not an address, and a NULL argument, give NULL, which
  matches nothing.
- An epoch of 0 or less, or above 4294967295, is an error.
- Range predicates and CIDR containment over raw addresses do not work on an
  encrypted key. Under `prefix`, IPv6 addresses in one /64 need not share a
  text prefix.

### At-least-once rows

Log rows are at-least-once. A client retry after a lost ack ingests the batch
again, and logs have no query-time dedup, unlike metrics, so a `SELECT` or
`COUNT(*)` returns the retried rows as extra rows. A `COUNT` over logs is
therefore a lower-bounded count, not an exact one, for any window that a
retry can have touched. The same terms apply to span rows in the `spans`
table.

The `x-ravel-idempotency-key` suppresses this for keyed sequential retries.
Unkeyed ingest gets plain at-least-once. See
[consistency-model.md](../consistency-model.md#duplicates-and-idempotency)
for the full contract.

## ES|QL queries

`POST /api/v1/esql` runs one ES|QL statement over the tenant's logs. The
route exists only in a build with the `esql` cargo feature, which the
published image does not carry; build `ravel-server` with
`--features esql` to get it. The request, response and status codes are in
the [HTTP API reference](../reference/http-api.md#apiv1esql).

A statement that counts errors per service in 5-minute buckets:

```esql
FROM logs
| WHERE @timestamp >= NOW() - 1 hour
| STATS errors = COUNT(*) WHERE log.level == "ERROR"
    BY window = BUCKET(@timestamp, 5 minutes), service.name
| SORT window ASC, service.name ASC
```

The supported language:

- Source commands: `FROM logs` and `ROW`. `ROW` reads nothing from storage.
- Processing commands: `WHERE`, `EVAL`, `KEEP`, `DROP`, `RENAME`,
  `STATS ... BY` (with a per-aggregate `WHERE`), `SORT` and `LIMIT`.
- Functions: `NOW()`, `BUCKET(@timestamp, <duration>)`, and the aggregates
  `COUNT`, `SUM`, `MIN`, `MAX` and `AVG`.
- Operators: comparison, arithmetic, `AND`, `OR`, `NOT`, `IS NULL`,
  `IS NOT NULL`, and `IN` over literal values. A time-duration literal such
  as `1 hour` or `5 minutes` shifts a date.
- Column types: `keyword`, `long`, `double`, `boolean`, `date_nanos` and
  `null`.

The [ES|QL conformance report](../esql-conformance.md) lists every form in
Ravel's inventory of the language, whether the parser, the binder and the
executor accept it, and the syntax, execution and transport figures.

`FROM` accepts `logs` only. Another source, a pattern such as `logs*`, a
second source, a remote source and `METADATA` are each refused.

Field names map onto the `logs` table this way:

- `@timestamp` is the `ts` column, typed `date_nanos`.
- `message` is the `body` column.
- `observed_ts`, `severity_num`, `severity_text`, `trace_id`, `span_id` and
  `flags` are the native columns of the same names.
- A declared typed attribute column, or a
  [log body path column](#log-body-path-columns), has its declared type. One
  named `message` or `@timestamp` is not reachable: those names are the body and
  the record's time.
- Any other name, such as `log.level` or `service.name`, reads that key
  from the `attrs` map, which merges the resource, scope and record
  attributes with the record's value winning, as a `keyword`. A row without the key reads null. After a `KEEP` or a `STATS`,
  only the columns it kept or produced resolve.

### ES|QL time window

The statement's own `@timestamp` bounds choose the segments read: the `WHERE` conditions joined by `AND` ahead of the first
`LIMIT`, `STATS`, or stage that redefines `@timestamp`, compared against a
date constant such as `NOW() - 1 hour`. The request's `start` and `end`
narrow that window. The window is a row filter too, so the bounds it fills
in when the statement gives none also filter rows:

- With no upper bound from the statement or the request, the window ends at
  the query clock, and a row timestamped after the query clock is not
  returned. Elasticsearch returns such future-dated rows; give an upper
  bound to read them.
- With no lower bound from either, the window starts at the Unix epoch. A
  statement with no lower bound can therefore read the tenant's whole
  retention, and the catalog list request budget can refuse it with 422
  (`query window too wide`).

### ES|QL row limits

A statement that does not end in its own `LIMIT` returns at most 1,000 rows. A final `LIMIT` above 10,000 runs as `LIMIT 10000`, and the
response's `warnings` says so. A `LIMIT` before a later stage limits that
stage's input, so it changes the answer:

```esql
FROM logs
| SORT @timestamp DESC
| LIMIT 100
| STATS recent_errors = COUNT(*) WHERE log.level == "ERROR"
```

counts the errors among the latest 100 rows, not all errors.

### ES|QL refusals and audit

Everything else is refused with a typed 400 before the statement runs: `LIKE`
and `RLIKE`, casts, other functions such as `TO_UPPER`, calendar intervals
such as `1 month`, query parameters, query settings, and other commands.
The message names the construct and where it starts. For `FROM metrics` it
reads:

```text
line 1:6: source [metrics] is not supported
```

A statement that does not parse is refused the same way and takes no slot
from the query concurrency ceiling.

Integer overflow, integer division or remainder by zero, and a double result
that is not finite each read null, as in ES|QL. Elasticsearch attaches a
warning for each; this endpoint does not.

An ES|QL request whose statement parses and is admitted writes one query
audit record with `query.language` set to `esql`, whether the statement then
succeeds or fails. A request refused before that writes none: one that fails
authentication, a body the endpoint refuses (`params`, an unknown field, a bad
`start`, `end` or `timeout`), a statement that does not parse, and one the
admission limit refuses. A request whose client disconnects before the
statement ends writes none either. See the [audit guide](audit.md#query-text) for how its text is
redacted.

## Alerting on these queries

Alert rules run these same PromQL and SQL queries on a schedule. They notify a
sink when a threshold trips or a detection query returns rows. The rules file,
the modes that evaluate it, and the sinks are in the
[alerting guide](alerting.md).

## HTTP status codes

| Status | `errorType` | When |
|---|---|---|
| 200 | n/a | Success. |
| 400 | `bad_data` | Bad or missing parameter, PromQL parse error, invalid time range, step <= 0. |
| 401 | `unauthorized` | Tenant authentication failed or was not provided. |
| 403 | `forbidden` | A SQL `CREATE` or `DROP` from a caller without the `ddl` capability. |
| 404 | `not_found` | A plain `DROP TABLE` naming a missing table. |
| 409 | `conflict` | A plain `CREATE EXTERNAL TABLE` naming a table that already exists. |
| 422 | `execution` | The query cannot be served as written, or a budget refused it. See below. |
| 500 | `internal` | Permanent data corruption in stored objects. Not retryable. See below. |
| 503 | `unavailable` | A transient fault. Retryable. See below. |
| 504 | `timeout` | Query exceeded its deadline. |

A 422 is one of these:

- A well-formed DDL statement the tenant cannot serve, such as a `LOCATION`
  outside its grants.
- An intentionally rejected PromQL construct (the set listed under
  [PromQL support](#promql-support): `histogram_stddev`/`histogram_stdvar`
  over native histograms, an or-grouped label matcher, vector-matching fill
  values, a subquery over native histograms, or the experimental
  `limitk`/`limit_ratio` operators).
- A query budget exceeded: segments/series/samples, bytes scanned,
  object-store requests, the catalog-list window ceiling, or the SQL memory
  pool. A Flight SQL statement served by the distributed fan-out reports a
  worker's refusal under the bytes, requests, segments or series budget
  with the same status and message the worker sent.
- A process memory budget refusal of a segment fetch or a catalog decode, on
  PromQL and SQL alike. The message is the budget's own, naming either the
  bytes requested against the ledger's limit or the host's available memory
  against the gate's floor.
- A stored data object (RSEG, RLOG or RSPAN) whose format version is outside
  this build's reader window and whose bytes match the content hash recorded
  for it. The message is
  `stored object version N is outside this build's reader window; it needs migration`,
  and the object key is logged
  server-side only. The exception: a Flight SQL statement served by the
  distributed fan-out (`--distributed-query`) reports a worker's refusal of
  such an object as an internal error when the commit record declares a
  version inside the window and only the object's trailer does not.

A 500 covers a corrupt catalog record, segment, field, or key, including a
data object whose trailer names an out-of-window version but whose bytes do
not match their recorded content hash, and a non-monotonic sample sequence.
It also covers catalog, erasure, rewrite, provisioning and supersession
records that fail to decode or break their format rules; the
[HTTP API reference](../reference/http-api.md#query-status-codes) lists each.
The message is a fixed internal-error string; the storage-layer detail is
redacted and logged server-side.

A 503 covers a transient catalog or segment fetch failure, an unresolvable
`min_commit_token`, a snapshot invalidated by concurrent GC/compaction, and
a catalog object or provisioning record written in a format version above
the highest this build reads, which a peer on a newer build can read during
a rolling upgrade (the reference lists each). Three nearby faults answer
otherwise:

- A checksum mismatch on a catalog or segment read answers 500.
- A memory budget refusal of a segment fetch or a catalog decode answers 422
  (the DDL footer-read refusal still answers 503).
- A decode job for a catalog snapshot part, postings or column-statistics
  object that panics, or that the read CPU gate cancels at shutdown, answers
  no error: the query still answers exactly, by a slower path.

## Background

PromQL over logs, the two reserved metric names, the label mapping, and the
coordinator-local (non-federated) evaluation are
[ADR-1103](../adrs/1103-promql-over-logs.md).
