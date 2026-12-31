# ADR-5697: Tempo-compatible trace read API and cross-signal correlation

Status: Accepted (2026-12-30). Implemented (2026-12-31); open: the logs
phase of decision 7 is not measured on real storage (#5792). Built: the probe
and trace-by-id routes of decisions 1 and 2 (#5711), search and tags of
decisions 3 and 4 (#5714), the `exemplars` table of decision 5 (#5713), both
halves of decision 6 (the SQL window rule, #5709, and the block prune,
#5710), and the MCP tool of decision 7 (#5712), mounted with the process's
own alert rules (the shipped-tool amendment below).
Date: 2026-12-30
Issue: #5697.
Builds on: ADR-2707 (exact-key index), ADR-3692 (key routing and key
sets), ADR-2904 (cross-signal SQL statements), ADR-0047 (exemplars),
ADR-1374 (MCP server), ADR-0039 (Prometheus HTTP API compatibility).
Amends nothing. Ships the tool ADR-1374 lists as Phase 2
(`ravel_correlate_signals`) and leaves ADR-2983 as it stands.

Amends: none

## Context

Ravel stores spans, logs, metrics and exemplars in one bucket. A user who
works in Grafana Explore cannot open a trace stored in Ravel, and an agent
that starts from an alert has to compose several tool calls and work out
the keys itself.

### What exists

- `GET /api/traces/{trace_id}` returns the spans of one trace as Ravel's
  SQL row envelope, and 200 with zero rows for an unknown id
  (`services/ravel-server/src/traces.rs`). Grafana's Tempo data source
  expects an OTLP-shaped trace at that path and cannot read this body.
- Lookup by `trace_id` is exact and indexed: RSPAN v5 sorts by
  `(trace_id, start_ts)`, carries a mandatory KEY_IDX section, and the
  catalog builds `.kidx` leaves for it by default. Logs have the same
  index when the tenant sets `index_trace_id`.
- Span search predicates already prune: a bloom on `service.name` and span
  `name`, and per-block bounds on time, duration and status.
- MCP `ravel_get_trace` returns one trace as a tree and can attach logs.
  `QueryBackend::exemplars` is implemented and no tool calls it.
- One SQL statement can join `spans` and `logs`. There is no `exemplars`
  table.
- ADR-2983 decides how a join passes its keys to the other scan. It is
  accepted, not built, and gated on #1370.

### What is missing

1. Any route a Grafana tracing data source can use (#1869, #1987).
2. A SQL table over exemplars, so a statement can go from a metric to its
   traces.
3. Two pruning gaps on `trace_id` statements: the SQL endpoint's one-hour
   default on a pinned id (#2934), and no block prune for
   `trace_id IS NOT NULL` on logs (#5192 item 1).
4. An MCP tool that starts from an alert.

### Measured baseline

No new measurement was taken. The join cost this ADR works around is on
record in the ADR-2983 Stage 0 amendment: `spans JOIN logs ON trace_id`
reads 548 of 548 logs objects and 3.8 GB at about 10 s p50, whether the
build side holds 1 trace or 10,240. A literal one-id list on `logs` in
the same run reads 1 object and 4.8 MB. The Tempo routes make no
performance claim.

## Decision

```mermaid
flowchart LR
  G[Grafana Tempo data source] -->|/tempo/api/...| F[tempo module, ravel-server]
  A[Agent] -->|tools/call ravel_correlate_signals| M[ravel-mcp]
  F --> Q[QueryService]
  M --> Q
  Q -->|trace by id| K[KEY_IDX and .kidx route]
  Q -->|search| S[spans scan: bloom, SKIP_IDX]
  Q -->|exemplars| E[RSEG EXEMPLARS section]
  Q -->|logs by key list| L[logs key_in route]
  K --> O[(object storage)]
  S --> O
  E --> O
  L --> O
```

### 1. The Tempo surface lives under a `/tempo` prefix

A Grafana Tempo data source is configured with the URL
`http://<ravel>/tempo`. The existing `GET /api/traces/{trace_id}` keeps its
path, body and status codes. The prefix follows the convention other
multi-API stores use for a Prometheus surface, and it removes the collision
between Tempo's `/api/traces/<id>` and the route Ravel already serves.

The routes are in a new `tempo` module of `ravel-server`, behind the `sql`
feature like `traces`, merged into both the plain and the mTLS routers.
Authentication and tenant resolution are the same `TenantResolver` chain as
every other query route. `X-Scope-OrgID` is not read: the tenant comes from
the credential, which a Grafana data source sends as a bearer token or a
custom header.

### 2. Routes served

(The recorded-fixture amendment below changes the v2 trace row and drops
the v1 tag routes. The merged-attributes amendment replaces the encoder's
round-trip property.)

| Route | Behaviour |
|---|---|
| `GET /tempo/api/echo` | 200, body `echo` |
| `GET /tempo/api/status/buildinfo` | Ravel's version in Tempo's field names |
| `GET /tempo/api/traces/{id}` | Tempo's v1 JSON trace (top-level `batches`, ids base64), or the `tempopb.Trace` protobuf on `Accept: application/protobuf`; 404 with no body when no span is found |
| `GET /tempo/api/v2/traces/{id}` | the same trace under `trace` (top-level `resourceSpans` inside it), with `status` and `message` omitted when complete |
| `GET /tempo/api/search` | search, decision 3 |
| `GET /tempo/api/v2/search/tags`, `GET /tempo/api/search/tags` | tag names, decision 4 |
| `GET /tempo/api/v2/search/tag/{tag}/values`, `GET /tempo/api/search/tag/{tag}/values` | tag values, decision 4 |

Trace by id reuses `TraceLookup` and `QueryService::trace_request`, so the
no-window rule, the incomplete-trace semantics and the cost accounting are
those of the existing route. The encoder is a pure function from the
`spans` row batch to the OTLP trace message, with a property test against
the OTLP ingest mapping in `ravel-otlp`: ingest then read returns the
spans that were sent.

`start` and `end` are unix seconds, as in Tempo. Parameters this ADR does
not list (`span_pruning`, `q` on v2 trace by id, `Accept:
application/vnd.grafana.llm`) are refused with 400 and the parameter's
name, never ignored.

What is checked and what is not. The response shapes above, the 404, the
base64 ids, `echo` and the build-info fields were read from Tempo's source
and API reference on 2026-12-30. What Grafana's data source sends was not
checked: which trace route and `Accept` it uses, its health probe, the
TraceQL its search builder emits, whether search goes over plain HTTP or
the streaming service, and the parameters on its tag calls. Those rows,
and decisions 3 and 4, are provisional until the first task settles them.

The first task runs one pinned Grafana version against one pinned Tempo
through a recording proxy (probe, trace by id from an exemplar link, the
search builder with each field set, tag and value listing) and checks in
the request and response pairs as a fixture. This ADR's tables are then
amended to what the fixture shows before any route is written, and the
route tests replay the fixture. If the builder emits an operator outside
decision 3's subset on a default query, the subset grows to cover the
builder or search is cut from the epic; it does not ship refusing the
builder's own output.

### 3. Search is a closed TraceQL subset, not a TraceQL engine

(The recorded-fixture amendment below widens the subset and fixes the
response fields. The merged-attributes amendment states what an attribute
condition matches, which is not what Tempo matches. The round-two
amendment states the window of the second read. The three-read amendment
replaces the two reads.)

`GET /tempo/api/search` accepts either `q` or the legacy `tags`,
`minDuration` and `maxDuration` parameters, plus `limit`, `start`, `end`
and `spss`.

`q` accepts one spanset filter: `{}` or `{ c1 && c2 && ... }`, where each
condition is one of:

| Condition | Maps to |
|---|---|
| `resource.service.name = "v"` | `service.name` equality (bloom) |
| `name = "v"` | span name equality (bloom) |
| `duration > d`, `>=`, `<`, `<=` | duration bounds (SKIP_IDX) |
| `status = error`, `ok`, `unset` | status equality (SKIP_IDX) |
| `span.<key> = "v"`, `resource.<key> = "v"`, `.<key> = "v"` | attribute equality, string values |

Anything else (`||`, `!=`, regex, structural operators, pipelines,
aggregates, non-string attribute values) is a 400 whose body names the
unsupported construct and its position. There is no partial evaluation: a
query is answered exactly or refused.

(The real-Grafana amendment below moves what the response says in `metrics`
to a header.)
(The three-read amendment below replaces the reads, not the limits.)
Search is two reads through `QueryService` under the normal budgets.
The first is one `spans` scan with the filter, which yields the matching
spans and the newest `limit` distinct trace ids. The second reads the root
span and the time bounds of those traces with `trace_id IN (...)`, the key
set arm of ADR-3692, whose cap is 1,024 ids. Each read reports its
requests and wire bytes under its own phase. Without `start` and `end` the
window is the last hour, and the response says so in `metrics`. Results
are one row per trace, newest first, with `traceID` (hex),
`rootServiceName`, `rootTraceName`, `startTimeUnixNano`, `durationMs` and
up to `spss` matched spans in `spanSets`. A trace whose root span is not
stored has no root fields, and its duration covers the spans found.
`limit` defaults to 20 and is capped at 1,000, under the key set cap.

### 4. Tags are answered from what the scan can prove

(The recorded-fixture amendment below fixes the tag names, the `q`
parameter and the limit. The real-Grafana amendment below moves the note and
the truncation mark to a header.)

Tag names: the intrinsics of decision 3 and `resource.service.name`.
Attribute names are not enumerated. Tag values are served for
`resource.service.name`, `name` and `status`, by a bounded
`DISTINCT` over the window (default one hour, limit 1,000, and the
response marks a truncated list). Values of any other tag return an empty
list with a `metrics` note that the tag is not enumerable, so Grafana's
editor still works and free text still filters.

### 5. An `exemplars` SQL table

`ravel-sql` gains a sixth signal table, `exemplars`, with columns `ts`,
`value`, `series_id`, `labels`, `trace_id` (`FixedSizeBinary(16)`,
nullable) and `span_id` (`FixedSizeBinary(8)`, nullable). It reads the
RSEG EXEMPLARS section through the path `/api/v1/query_exemplars` uses,
moved under the read CPU gate (#2768). Label predicates and the request
window select series and segments the way that endpoint's selectors do.
The table is reachable from HTTP SQL and Flight SQL, and joins under
ADR-2904's rules. A join on its `trace_id` gets no key transfer, like
every other join until ADR-2983 is built. No format changes. (The
exemplars-table amendment below adds a column, says what the window
selects, and refuses the name while a Parquet table holds it.)

### 6. Two pruning fixes on `trace_id` statements

- #2934: `SqlRequest` carries whether the window was given. A `spans`
  statement that pins `trace_id` by equality and gives no window resolves
  the whole tenant, as the trace route does.
- #5192 item 1: `trace_id IS NOT NULL` on `logs` prunes every block whose
  PAGE_DIR has no `trace_id` page.

Join key transfer is not in this ADR. ADR-2983 already decides it and
#1370 gates it. Nothing here blocks or changes it.

### 7. MCP tool `ravel_correlate_signals`

(The round-two amendment below fixes the alert window, the logs window
and the eval case. The shipped-tool amendment below keeps the first 6 hours
of a long window and records what shipped.)

One call, one of three starting points, one answer.

Input: exactly one of `alert_id`, `trace_id`, or `service` with
`time_range`. Optional `time_range` for the first two, `max_traces`
(default 5, cap 20) and `max_logs` (default 100).

Steps, each reported as its own phase with requests and wire bytes:

1. **Resolve the start.** For `alert_id`: read the alert's transitions
   from the `alerts` table. The window is from 15 minutes before the first
   pending or firing transition to the resolved transition, or to now. The
   service is the first present of the labels `service.name`,
   `service_name`, `service`, `job`. The exemplar selector is built from
   the rule, loaded by the alert's `rule_id`: for a PromQL rule it is the
   alert's labels minus the labels the rule itself adds, which are series
   labels, plus the metric names in the rule's query. A SQL or scalar
   rule's alert carries only rule labels and names no series, so step 2 is
   skipped and the answer says so. The same holds when the rule is no
   longer loaded.
2. **Exemplars.** Read exemplars for the matched series in the window and
   take the distinct trace ids, newest first, up to `max_traces`.
3. **Traces.** If step 2 gave ids, look each up by id. If it gave none,
   search spans by service and window, errors first, then longest. The
   answer states which of the two happened.
4. **Logs.** One `logs` read with `trace_id IN (<the ids>)` in the window,
   the literal key-list shape and not a join. When the tenant has no
   `index_trace_id` the read is scoped by window and service instead, and
   the answer says the index is off.

Every step that found nothing is named in the answer with what was asked.
The tool never returns an empty success. Budgets, audit, redaction and the
response envelope are ADR-1374's.

`tools/list` with the agents tools is 24,066 of 24,576 bytes. The cap is
not raised. The new tool's entry is budgeted at 1,400 bytes, paid for by
shortening existing descriptions, and the tests that pin the tool count,
the byte size and `docs/reference/mcp.md` move in the same change.

### 8. Scope and tests

(The round-two amendment below replaces the pre-registered figure for
step 4. The recorded-fixture amendment below moves the reachability test to the
v2 route, and the merged-attributes amendment defines what "equals the
ingested one" means.)

- No persistent format, proto schema, key layout or series identity
  changes.
- Pre-registered figure for step 4, on the ADR-2983 Stage 0 corpus (548
  logs objects in the window, `index_trace_id` on): with 20 ids the logs
  phase opens at most 20 objects more than the ids' own objects would
  need and fewer than 548, and moves under 5% of the 3.8 GB the join
  moves. A miss is 548 objects opened or more than 190 MB. The band is
  derived from the one-id figure (1 object, 4.8 MB), not measured, and
  the task that ships the tool measures it. The `trace_id IS NOT NULL`
  prune carries no figure: #5192 records its effect as unknown, so its
  task states blocks pruned on the searchbench corpus and claims no time.
- `benchmarks/mcp-eval/corpus/D3.json` expects a refusal and a workaround
  for a logs and spans question. Its expectation changes to the new tool
  in the same change.
- Reachability: `ravel_server::tempo_trace_by_id_returns_stored_spans`
  drives `GET /tempo/api/traces/{id}` through the HTTP router against a
  `MemoryStore` tenant and asserts the decoded OTLP span set equals the
  ingested one; `mcp_e2e` drives `ravel_correlate_signals` through
  `tools/call` from a stored alert to its exemplar's trace and logs and
  asserts the per-phase request counts.
- `README.md`, `docs/guides/traces.md`, `docs/guides/correlation.md`
  (ends at a Ravel data source), `docs/reference/http-api.md` and
  `docs/reference/mcp.md` change with the code.

## Rejected alternatives

- **Change `GET /api/traces/{id}` to the Tempo shape, or switch on
  `Accept`.** It breaks existing callers, or makes one path return two
  unrelated bodies by a header Grafana does not let a user set per
  request. The unknown-trace status also differs (200 against 404).
- **Jaeger query API.** Grafana's exemplar link and Explore search are
  built around the Tempo data source, and the Jaeger gRPC surface is a
  second transport. One façade is enough to remove the second backend.
- **A full TraceQL engine.** Structural operators and pipelines need a
  trace-at-a-time evaluator, which is a query engine, not a façade. The
  closed subset covers the Explore search builder's fields and refuses the
  rest exactly.
- **A `trace_id` bloom in RSPAN or the catalog.** The exact key index
  already answers the lookup in at most two ranged GETs per part. A bloom
  would be a format change that prunes less.
- **Evaluate unsupported TraceQL approximately.** Returning the matches of
  the supported half of a query is a silent approximation.
- **Implement ADR-2983 here.** It is decided, it is gated on #1370 (a
  memory-safety defect in join operators), and it is a high-risk change to
  both scans. Folding it in ties a read façade to that gate.
- **Do the correlation as one SQL join inside the tool.** Until ADR-2983
  is built the join reads the whole logs window. Two reads with a literal
  key list hit the index today.
- **Raise the MCP `tools/list` cap.** The cap bounds what every agent
  session pays in context before its first call. One tool does not justify
  moving it.

## Consequences

- Grafana can use Ravel as a Tempo data source for trace by id, exemplar
  links and the search builder. TraceQL beyond the subset is refused with
  a message; users who need it still need Tempo.
- Ravel takes on a compatibility surface that Grafana can change. The
  recorded fixture pins one Grafana version; a new version is a fixture
  refresh and possibly a route.
- Search cost is a spans scan of the window. A selective service or name
  prunes by bloom; an attribute-only filter reads every block in the
  window, under the normal budgets.
- The correlation tool depends on exemplars for its best path. OTAP and
  Remote Write ingest drop exemplars today, so tenants on those paths get
  the search fallback.
- `spans JOIN logs ON trace_id` in SQL stays as slow as ADR-2983's Stage 0
  measured until that ADR is built.
- Closes #1869, #1987 and #2934, and item 1 of #5192.

## Amendment (#5708): what Grafana sends, from a recorded fixture

<!-- amendment-applies: sections="2. Routes served|3. Search is a closed TraceQL subset, not a TraceQL engine|4. Tags are answered from what the scan can prove|8. Scope and tests" pointer="recorded-fixture amendment" -->

Grafana 13.4.1 was run against Tempo v3.0.0 through a recording proxy on
2026-12-30. The pairs are in
`services/ravel-server/tests/fixtures/tempo/`, with the image digests and
the steps to record again. This section settles what decision 2 left
provisional. Where it differs from decisions 2, 3 and 4, it wins.

### Confirmed as written

- Save and test calls `GET /api/echo`.
- `GET /api/traces/{id}`: JSON with top-level `batches` and base64 ids,
  protobuf on `Accept: application/protobuf`, 404 with no body for an
  unknown id.
- `GET /api/status/buildinfo` fields: `version`, `revision`, `branch`,
  `buildUser`, `buildDate`, `goVersion`.
- Search goes over plain HTTP as `GET /api/search` with `q`, `limit`,
  `start` and `end` in unix seconds, and reads JSON.

### Changed

(The round-two amendment below withdraws `!=` from item 2.)

1. **Grafana reads a trace from the v2 route as protobuf.** It sends
   `GET /api/v2/traces/{id}?start=&end=` with `Accept:
   application/protobuf` and never calls the v1 route. The body is a
   message with the trace in field 1 and metrics in field 2. An unknown id
   on v2 is a 200 with an empty trace (`{"trace":{},"metrics":{}}` in
   JSON, four bytes in protobuf), not a 404; Grafana turns that into its
   own "not found in the selected time range". `/tempo/api/v2/traces/{id}`
   does the same. The v1 route keeps its 404. The reachability test of
   decision 8 drives the v2 route with the protobuf `Accept`, and the
   recorded bytes are the oracle for the field numbers.
2. **The search subset is what the builder emits, plus `!=`.** The builder
   writes conditions without spaces around the operator
   (`duration>100ms`), joins fields with `&&`, and writes two values in
   one field as a parenthesised group:
   `{(resource.service.name="a" || resource.service.name="b")}`. The
   subset therefore also accepts a parenthesised `||` group whose arms are
   equalities on one field, and `!=` on every field that takes `=`. A
   `||` across different fields, `=~` and `!~` stay refused with a 400.
   The regex operators were not recorded; the builder offers them as a
   non-default choice, and a user who picks one gets the refusal message.
3. **Search response fields.** Each trace carries both `spanSets` and the
   deprecated single `spanSet`, as Tempo does. A matched span carries
   `spanID`, `name`, `startTimeUnixNano`, `durationNanos` and the
   attributes the query named. `serviceStats` is not returned: it needs
   every span of every trace, which the second read does not fetch.
   `traceID` is the full 32 hex characters; Tempo strips leading zeros and
   Ravel does not. Grafana's default request carries no `spss`, so the
   default of 3 applies.
4. **Only the v2 tag routes are served.** Grafana calls
   `GET /api/v2/search/tags?limit=5000` and
   `GET /api/v2/search/tag/{tag}/values?limit=5000&tag={tag}&q=...`, with
   no `start` or `end`, and never the v1 tag routes, which are dropped
   from decision 2's table. `{tag}` is scoped: `resource.service.name`,
   `name`, `status`, `span.<key>`. `q` holds the other filters of the
   builder; it is parsed with decision 3's subset and applied as the
   scan's filter, and a `q` outside the subset is a 400. The limit cap is
   5,000, not 1,000. Tag names are returned in Tempo's shape, as three
   scopes: `intrinsic` with `duration`, `name` and `status`, `resource`
   with `service.name`, and `span` empty. Tag values are
   `{"type","value"}` objects, `keyword` for `status` and `string`
   otherwise.

### Still not verified

(The real-Grafana amendment below answers the first item.)

- Whether Grafana reads `spanSets` or `spanSet`. Both are returned.
- Whether the builder lets a user type a span tag the tag list does not
  offer. If it does not, attribute filters are reachable only from the
  TraceQL tab until tag names are enumerated.
- Grafana with streaming enabled. It is off by default and the `/tempo`
  routes do not serve it.

## Amendment (review of #5706): stored span attributes are one merged string map

<!-- amendment-applies: sections="2. Routes served|3. Search is a closed TraceQL subset, not a TraceQL engine|8. Scope and tests" pointer="merged-attributes amendment" -->

Decisions 2, 3 and 8 were written as if a stored span kept what OTLP
sent. It does not. Ingest merges resource, scope and span attributes into
one map per span, with resource winning over scope and scope over span
(`merge_attrs`, `crates/ravel-rspan/src/record.rs`), and stores every
value as a string, rejecting array and key-value-list values
(`convert_value`, `crates/ravel-otlp/src/traces_normalize.rs`). The
dropped-attribute, dropped-event and dropped-link counts are not stored.
The `spans` table exposes that one `attrs` map and a `service_name`
column. Nothing in this ADR changes the stored form.

### What the trace routes return

(The round-two amendment below takes the reserved keys and the scope out
of the span's attributes.)

The encoder places attributes by a fixed rule, because the stored row
does not say where they came from:

- `service.name` goes on the resource. Spans are grouped into one
  resource per service name.
- Every other attribute goes on the span, as a string value.
- Each resource has one scope with no name and no attributes.

So a trace read back differs from the trace sent in these ways, and the
guide lists them: resource and scope attributes other than `service.name`
appear on each span; numbers, booleans and bytes appear as strings; a
span attribute that a resource or scope attribute of the same key
shadowed at ingest is gone; scope name and version, array and
key-value-list attributes and the dropped counts are absent.

The round-trip property in decision 2 and the assertion in decision 8 are
replaced by this: the spans a trace route returns equal the ingested
spans after the ingest normalizer and the placement rule above are
applied to them. The test computes that expected value from the ingested
request with the normalizer the server uses, and compares ids, parent,
name, times, status, events, links, service name and the attribute map
exactly.

### What an attribute condition matches

(The round-two amendment below withdraws `!=`.)

In decision 3 and its amendment, `span.<key>`, `resource.<key>` and
`.<key>` all mean the same thing: the span's stored attribute map holds
`<key>` with that string value. `resource.service.name` alone reads the
`service_name` column. This differs from Tempo in three ways, each a
deliberate, stated deviation and not an error:

- The scope prefix does not restrict where the attribute was set.
  `{resource.http.method="POST"}` matches a span whose `http.method` was
  a span attribute.
- A span attribute shadowed by a resource or scope attribute of the same
  key matches on the shadowing value.
- Values compare as strings. `{span.http.status_code="200"}` matches an
  integer 200. A numeric literal (`span.http.status_code=200`) stays
  refused, as decision 3 says.

The same holds for `!=` and for `q` on the tag value route. The
deviation is visible in two places: `docs/guides/traces.md` states it
beside the search route, and every search and tag response carries
`"attributeScopes":"merged"` in its `metrics` object (the real-Grafana
amendment below moves it to a header). Refusing the
scoped forms was the alternative; it loses because the builder writes
`span.<key>` for every tag filter, so refusing them refuses the builder.

Within that definition the rule of decision 3 stands: a query is answered
exactly against the stored map or refused.

## Amendment (review of #5706, round two): windows, the cost figure, reserved keys

<!-- amendment-applies: sections="3. Search is a closed TraceQL subset, not a TraceQL engine|7. MCP tool `ravel_correlate_signals`|8. Scope and tests" pointer="round-two amendment" -->

### The trace routes decode the reserved keys

Ingest stores span kind, trace state, flags, events and links in the
attribute map under five reserved keys (`RESERVED_ATTR_KEYS`,
`crates/ravel-otlp/src/traces_normalize.rs`), and scope name and version
as `otel.scope.name` and `otel.scope.version`. The encoder does not
return any of them as span attributes:

- `_kind`, `_trace_state` and `_flags` are decoded into the span's kind,
  trace state and flags.
- Events and links are built from `_events_raw` and `_links_raw`, which
  keep array and key-value-list attributes the `events` column drops.
- `otel.scope.name` and `otel.scope.version` go back on the scope. Spans
  are grouped by service name, then by scope name and version.

So scope name and version are not lost, and the list of differences in
the merged-attributes amendment loses that item. The comparison in the
reachability test adds kind, trace state, flags and scope.

The `/tempo` trace routes take an id of 1 to 32 hex characters and pad it
on the left with zeros. Tempo v3.0.0 answers 200 for the 30-character
form of the recorded trace id, and its own search results carry ids in
that form.

### `!=` is withdrawn

The recorded-fixture amendment added `!=`, and neither it nor the
merged-attributes amendment said whether a span without the key matches.
The builder's default operator is `=` and no recorded request carries
`!=`. It is out of the subset and refused with a 400, like the regex
operators, until a recorded Tempo answer fixes its meaning.

### The second search read uses the request's window

(In the three-read amendment below, both later reads do.)

The read that fetches root spans and time bounds for the matched trace
ids uses the same `start` and `end` as the first. A root span outside the
window gives no root fields, and `durationMs` covers the spans inside the
window.

### The alert window is one episode

(The shipped-tool amendment below keeps the first 6 hours of a long window,
not the last.)

An `alert_id` is a hash of the rule and its labels, so it is the same
across every firing. Step 1 does not read all transitions of the id. It
takes one episode: the latest run of pending and firing transitions, from
the first transition after the previous resolved one to the next resolved
one, or to now. With `time_range`, it is the latest episode that overlaps
the range. The window is 15 minutes before the episode's first transition
to its end, cut to at most 6 hours ending at the episode's end (replaced by
the shipped-tool amendment below), and the
answer states the window used and whether it was cut.

### The logs window for a `trace_id` start

With `trace_id` and no `time_range`, step 4 reads logs from 5 minutes
before the earliest span found to 5 minutes after the latest span end.
If the lookup finds no span there is no window, the logs step is skipped
and the answer says so. The tool does not read logs over the whole
tenant.

### The pre-registered figure for step 4

Decision 8's band (fewer than 548 objects, under 190 MB at 20 ids) was
extrapolated from the one-id list and is withdrawn. The same run measured
a 100-id list, and it does not scale that way:

| Literal `trace_id IN` list on logs | objects opened | wire bytes | source |
|---|---|---|---|
| 1 id | 1 of 548 | 4,835,567 | ADR-2983 Stage 3 figures, `logs_trace_in_1`, run `investigations-20261106T154511Z-47463-23195` |
| 100 ids | 548 of 548 (520 by the tier-1 probe, 28 scanned) | 1,051,558,209 | same run, `logs_trace_in_100` |
| join, any build size | 548 of 548 | 3,806,990,963 | same run, Journey C logs scan |

No list between 1 and 100 ids was measured, so there is no figure for the
tool's default of 5 ids or its cap of 20. The band is therefore set
against a twin and marked predicted: on that corpus, the logs phase of a
tool call that resolves N ids moves no more than 1.1 times the wire bytes
and opens no more objects than a literal `trace_id IN` list of the same N
ids run as SQL in the same pass, at N = 1, 5 and 20. A miss is any figure
above that. The N = 1 twin must also sit inside the measured one-id row
above. The task that ships the tool runs the three twins and reports
them; until then the tool's logs cost at 5 and 20 ids is unknown, and at
20 ids it may be hundreds of megabytes.

### The eval case

`benchmarks/mcp-eval/corpus/D3.json` asks for a SQL join and expects the
refusal, with its expectation in `benchmarks/mcp-eval/expected/D3.json`.
The MCP SQL tools still refuse a statement that names two tables, so D3
stays as it is. The tool gets a new case in the same journey, with its
own corpus and expected files.

## Amendment (#5712): the shipped-tool amendment, a long window keeps its first 6 hours

<!-- amendment-applies: sections="7. MCP tool `ravel_correlate_signals`|Amendment (review of #5706, round two): windows, the cost figure, reserved keys" pointer="shipped-tool amendment" -->
<!-- amendment-supersedes: phrase="cut to at most 6 hours ending at the episode's end" pointer="shipped-tool amendment" -->

`ravel_correlate_signals` ships in
`crates/ravel-mcp/src/tools/correlate_signals.rs`. This records one changed
rule and the choices the decision left open.

### The cut keeps the onset

A window over 6 hours is cut to its first 6 hours, not its last. A person
who answers an alert needs what happened around the onset: the exemplars,
traces and logs from when the condition began to hold. The last 6 hours of
a day-long episode show a system that has been broken for 18 hours. The
answer still states the window and that it was cut.

### How transitions are read

- The read is bounded by `time_range`, or by the 24 hours before the call.
  An alert with no transition there is an answer that names the bound, not
  a failure.
- When that read holds no resolved transition before the episode, and did not
  stop at its cap of 1,000 transitions, a second read takes the alert's one latest transition before the bound. An alert
  that has fired for longer than the bound is found from it. The read runs
  under half of the budget left, and the resolve phase states its requests.
  The request budget is checked after the catalog resolve returns, so on an
  alert with a long unfolded history the listing can pass that half before
  the read is refused; the spend is charged and later phases check what is
  left.
- The onset counts as seen only when the episode's first transition follows
  a resolved one, or nothing is stored before the bound. Otherwise the answer
  says that the window may start late, and why.

### Where the rule comes from

Alert rules are not stored. Each process loads them from its own
`--alert-rules-file`, and an alert record carries the `rule_id` and labels
but not the query. So the exemplar selector depends on the process that
answers. The tool asks its backend for the rule, and says which case holds
when there is no selector:

1. a SQL rule
2. a scalar rule
3. a rule id that is not among the loaded rules
4. a query that does not parse
5. a route that was mounted without rules

`ravel_server::start` mounts the route on both listeners with
`ravel_server::mcp::router_with_alert_rules` and `config.alerting.rules`, so
the fifth case is one for an embedder that calls `ravel_server::mcp::router`.
A query process started without the rules file is in the third case, even
while another process evaluates the rule.

The selector uses the metric names the rule's query states literally. The
answer names each selector that states none, and each whose other matchers
were left out.

### The service label

Decision 7 names four labels and does not say how `job` is compared. OTLP
ingest writes `job` as `<service.namespace>/<service.name>`, and spans and
logs carry the plain name. So a `job` that holds a slash is compared
verbatim, and when that matches nothing, by the part after the last slash.
The answer states the label, the forms searched and the one that matched.

### Budget and audit

One budget covers the call: each step runs under what the steps before it
left, the exemplar step included. The exemplar read checks
`max_store_requests` and `max_bytes_scanned` before each segment it fetches,
and `max_segments`, over the sealed segments, once before the first. The
catalog resolve before them is counted and not refused midway.

The logs describe of the resolve phase takes no budget, because it resolves no
catalog. A resolve of the tenant's whole logs catalog has no request bound, the
tool used nothing from it, and the process's one catalog has no way to refuse
a single request of one resolve. So the tool asks only for the indexed keys,
which come from the tenant's configuration. One exception remains: when the
process has no fresh copy of that configuration, the describe reads it with
at most one store request, which no budget covers and no figure reports. The copy is
shared by every call of the process, and `ravel_describe_data` leaves the same
read out of its figures. `ravel_describe_data` itself resolves the catalog as
before.

- A budget the caller named, or the deadline, ends the call's later steps
  when a read meets it, and the answer names the step.
- A limit of the server's own on the exemplar read (a budget the caller did
  not name, or the cap of 100,000 matched exemplars) does not. The answer
  names the limit and its value, the read is charged what it spent, and step
  3 searches by service. A memory or listing limit carries no value, and the
  answer then has the refusal's own text.
- The dotted labels of the alert cannot be part of the exemplar read's
  selector, so exemplars of other series count toward the 100,000, and the
  answer says so when that cap is met.

A search asks for one trace more than `max_traces`. When that one comes back,
it is dropped, and the answer says that more traces match and names a next
step. The logs step reads the kept traces alone.

Each read writes its own audit record under the call's one `query.id`, as
ADR-1374's call-identity amendment has it for a tool with several service
calls.

### Size and cost

`tools/list` went from 16,177 to 17,011 bytes with the query tools, and from
24,066 to 24,462 bytes with the agents tools, against the 24,576-byte cap.
The repeated descriptions of `max_response_bytes` and `evidence_ref`, and a
few others, were shortened to pay for the new entry.

The three twins of "The pre-registered figure for step 4" ran on a
`MemoryStore` tenant of 24 small log objects, one trace each, folded with
key-index leaves. At 1, 5 and 20 ids the logs step and the literal list each
opened exactly 1, 5 and 20 objects, and the logs step issued no more store
requests and moved no more than 1.1 times the wire bytes
(`correlate_signals_logs_phase_costs_no_more_than_its_sql_twin` in
`services/ravel-server/tests/mcp_e2e.rs`). The wire-byte band on the Stage 0
corpus is still unmeasured, so the cost at 5 and 20 ids on real storage
stays unknown.

## Amendment (#5714): the three-read amendment, search aggregates before it lists

<!-- amendment-applies: sections="3. Search is a closed TraceQL subset, not a TraceQL engine|Amendment (review of #5706, round two): windows, the cost figure, reserved keys" pointer="three-read amendment" -->
<!-- amendment-supersedes: phrase="Search is two reads through `QueryService`" pointer="three-read amendment" -->

Decision 3 finds the traces and lists their spans in one read. As first
built, that read computed the match count and the newest start of each trace
with window functions over every matching span. DataFusion plans those as
`WindowAggExec`, which collects its whole input and concatenates it without a
memory reservation and cannot spill. Grafana Explore sends `q={}` when the
Search tab opens, so the default request did this to every span of the last
hour.

### The reads

(The real-Grafana amendment below moves the phases to a header.)

Search is up to three reads, named by their phase in `metrics.phases`:

1. `newest` groups the matching spans by `trace_id`, takes the largest
   `start_ts` of each trace, and returns the first `limit` ids by that start,
   newest first, and then by id.
2. `match` lists the first `spss` matching spans of each of those traces, by
   start and then span id. It repeats the filter and adds
   `trace_id IN (...)`. It numbers the spans with `ROW_NUMBER`.
3. `roots` groups all spans of those traces by `trace_id` for the time bounds,
   the count of matching spans and the root span. The root is the smallest
   `(start_ts, span_id)` among the spans without a parent, taken with `MIN`
   over a struct, so no window function is needed.

When `newest` returns no id, the other two do not run. All three use the
request's window. They share the deadline and the request and byte budgets,
and each writes its own audit record. Each read resolves its own snapshot, so
spans that arrive or are erased between two reads can make `matched` differ
from what `match` listed. A trace missing from a later read is left out.

`spss` is capped at 100, and more is a 400. A filter that fits the first
statement and not the later ones is refused before the first runs, so the
refusal does not depend on what the tenant holds.

### Why the aggregation comes first

It is the only read over every matching span of the window, and it needs two
columns of each and the ones the filter names. Above the scan it keeps one
group per trace. The listed columns are read only for the blocks that hold
one of at most `limit` traces.

### What this does not bound

- The scan still holds its partition. `SpansScanExec` adds every batch that it
  emits to its reservation and does not shrink it before it ends, so the
  charged memory of `newest` grows with the spans in the window: 24 bytes for
  each span with `q={}`. Over the 60,000 spans of the test below, a search
  answered from a ceiling of 1.8 MB, and in the first form from 7.5 MB. A
  search over the ceiling is refused.
- The decoded blocks, or rows, that the scan builds its batches from stay in
  memory until its partition ends, and have no charge of their own.
- `match` and `roots` are charged for every span of each block that holds one
  of the traces, not for the spans of those traces alone. The scan prunes
  blocks by the key index, and the filter above it drops the other rows. When
  the traces are spread over all blocks of the window, these two reads scan
  the window with the wider columns.
- `match` sorts the matching spans of the found traces. The sort is charged to
  the query's pool, and grows with the matching spans of those traces.

No statement of a search plans a `WindowAggExec`. The one window function
left, `ROW_NUMBER` in `match`, runs as `BoundedWindowAggExec` over sorted
input. `no_search_statement_collects_its_input_in_a_window` and
`a_search_of_every_span_fits_a_ceiling_below_its_listed_columns` in
`services/ravel-server/tests/tempo_api.rs` hold both.

## Amendment (#5713): the exemplars-table amendment, one more column and a taken name

<!-- amendment-applies: sections="5. An `exemplars` SQL table" pointer="exemplars-table amendment" -->

Date: 2026-12-31. Issue: #5713.

- **A seventh column.** The table also has `exemplar_labels`, of the type of
  `labels`: the exemplar's own attributes, as `/api/v1/query_exemplars`
  renders them beside the ids. Decision 5 lists six columns and leaves the
  attributes out, so a reader of the table could not see them.
- **The window selects segments, not rows.** The request window bounds the
  segments that the resolve returns, as for `samples`. An exemplar outside
  the window that sits in a returned segment is a row, unless the statement
  filters on `ts`. The endpoint also drops each exemplar outside
  `[start, end]`, so decision 5's "the way that endpoint's selectors do" holds
  for label selection and for the segments, and not for the rows at the
  window's edges.
- **A taken name is refused.** `exemplars` was a legal name for a tenant's
  Parquet table (ADR-2040 D1) until this table took it. A statement that names
  `exemplars` while the tenant has a live Parquet table of that name is refused
  with an HTTP 400, or `INVALID_ARGUMENT` over Flight SQL, and reads neither
  table. To answer from the signal table would be a silent change of answer for
  the tenant whose query meant the Parquet table, and to answer from the
  Parquet table would be the same for one that meant the exemplars.
  `DROP TABLE exemplars` frees the name, and the name then reads the signal
  table. A Flight ticket that pins a Parquet table called `exemplars`, minted
  by an older server, is refused at `DoGet`.
- **What the refusal costs.** On an executor with Parquet sources, which the
  server always installs, a statement that names `exemplars` looks the name up
  first: one LIST, and one GET of the newest manifest when the name has
  versions, charged to the `resolve` phase. A statement that does not name
  `exemplars` makes no look-up. A look-up that fails fails the statement with
  the store's error.
- **A rolling upgrade.** A server of the older version still answers the name
  from the Parquet table until it is replaced.

## Amendment (#5864): the real-Grafana amendment, Ravel's own facts leave the body

<!-- amendment-applies: sections="3. Search is a closed TraceQL subset, not a TraceQL engine|4. Tags are answered from what the scan can prove|Amendment (#5708): what Grafana sends, from a recorded fixture|Amendment (review of #5706): stored span attributes are one merged string map|Amendment (#5714): the three-read amendment, search aggregates before it lists" pointer="real-Grafana amendment" -->
<!-- amendment-supersedes: phrase="in its `metrics` object" pointer="real-Grafana amendment" -->

Date: 2026-12-31. Issues: #5864, #5827.

The recorded fixture shows what Grafana sends, and not whether it can read
what Ravel answers. `grafana_reads_traces_and_searches_from_ravel` in
`services/ravel-server/tests/grafana_tempo_e2e.rs` asks that of a pinned
Grafana.

### What was observed, and where

1. **A Grafana 13.4.1 container, before this change** (the run that #5864
   reports). The health check passed. Trace by id passed for a stored and for
   an unknown id. The first search failed inside Grafana with
   `unknown field "attributeScopes" in tempopb.SearchMetrics`.
2. **The plugin's own code, after this change, without Grafana.** The host that
   made this change has no Docker. The test's requests went to a small HTTP
   server around the Go code of `grafana-tempo-datasource` at commit
   1b5ba775af36. Its version is 13.5.1, the one the image bundles, and its
   changelog lists one change after that, a configuration schema. Every check of the test passed:
   health, trace by id, the four searches and the two tag lists. With
   `attributeScopes` put back in the body, the same run failed with the message
   of item 1.

3. **The pinned Grafana 13.4.1 container, after this change.** The whole test
   passed: health, trace by id for a stored and an unknown id, the four
   searches and the two tag lists. This is `interop-nightly` run 52929521450 on
   the branch of this change, 2026-12-31, with five of five tests run.
   `interop-nightly.yml` repeats it every night.

### Bodies hold what Tempo's messages define

The plugin decodes a search answer with `jsonpb.Unmarshal` into
`tempopb.SearchResponse` (`pkg/tempo/search.go`), which refuses an unknown
member at any depth. So the bodies of the search and tag routes hold only the
members of Tempo's messages. The plugin passes the tag bodies on undecoded, and
the same rule holds for them, so that a later decoder does not break them.

- `metrics.inspectedBytes` is the wire bytes of all reads of the request, as a
  string, and is absent at 0. Ravel does not fill the other members of
  `metrics`, because it does not measure what they count.
- `attributeScopes`, `defaultWindow`, `phases`, `truncated` and `note` move,
  with the same names and values, to the response header
  `x-ravel-tempo-metrics`, as compact JSON. Characters outside printable ASCII
  are `\u` escapes. A tag name in `note` is cut to its first 128 characters,
  which keeps the value under 2,048 bytes. An error response has no such
  header.
- `durationMs` is a `uint32` in Tempo's message, and the decoder refuses a
  larger number, so one trace over 49.7 days failed a whole search. Such a trace
  has the value 4294967295. The `durationNanos` of its spans stay exact.

`tempo_json_bodies_hold_only_members_tempo_defines` in
`services/ravel-server/tests/tempo_api.rs` checks the member names without
Docker.

### Answers to what was open

Each is read in the plugin's source at the commit above, and the run of item 2
used the traces table.

- **`spanSets` or `spanSet`.** Both, by table. The traces table takes `spanSet`
  and falls back to `spanSets`. The spans table reads `spanSets` alone. Ravel
  keeps returning both.
- **Trace ids of 32 digits.** Taken as they are. The id is an opaque string in
  the traces table, and the editor treats a query of hex digits alone as a trace
  id. The run opened a trace by its 32 digits.
- **The frames.** A trace is one frame `Trace`, a row for each span. A search is
  one frame `Traces` with `traceID`, `startTime`, `traceService`, `traceName`,
  `traceDuration` and `nested`, newest first. Each value of `nested` is a list
  of `Spans` frames, with a column for each attribute that a listed span
  carries.

### Found and not changed

The plugin skips the spans of a resource that has no attributes
(`resourceSpansToRows` in `pkg/tempo/trace_transform.go`). Ravel puts only
`service.name` on a resource, so a trace whose spans have no service name opens
in Grafana as an empty trace, without an error. The placement rule of the
merged-attributes amendment stands until that is decided.

### Not shown by any run

- Whether the builder lets a user type a span tag. The plugin's source allows
  a typed value in the tag field (`SearchField.tsx`); nobody has tried it in a
  browser.
- The exemplar link that `deploy/grafana/provisioning/datasources/ravel.yaml`
  provisions. The test provisions its own data source.
- Grafana with streaming enabled.
