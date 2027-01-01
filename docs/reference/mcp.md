# MCP tools reference

> The `POST /mcp` route exists in builds compiled with the `mcp` cargo
> feature, and is mounted when `--mcp` is passed; both are off by default.
> All ten tools are served: `ravel_capabilities`, `ravel_describe_data`,
> `ravel_find_labels`, `ravel_explain_query`, `ravel_query_sql`,
> `ravel_query_promql`, `ravel_search_logs`, `ravel_get_trace`,
> `ravel_analyze_timeseries` and `ravel_correlate_signals`.
> `ravel_capabilities` lists them in
> `tools.enabled`; its `tools.catalogued` list, for a declared name a build
> does not serve, is empty.

The tools use the Model Context Protocol over `POST /mcp`. Each tool lists
what it takes, what it returns, its bounds, and the failure classes that it
can produce. See [the MCP server guide](../guides/mcp-server.md) for the tool
grouping, the envelope fields, and the empty-result checklist.

## Tools

Each tool's subsection below is generated from the catalog the server
advertises in `tools/list`: its title, description and annotations, and each
argument with its JSON type and whether it is required. Tools appear in the
order `tools/list` lists them. Arguments are listed required first, then
optional, each group sorted by name; inside an object type, a field marked
`?` is optional. Do not edit the subsections by hand: regenerate them with

```sh
RAVEL_UPDATE_MCP_REFERENCE=1 cargo test -p ravel-mcp --test mcp_reference
```

### Query tools

<!-- BEGIN GENERATED MCP TOOLS -->
#### `ravel_capabilities`

- Title: Capabilities
- Description: Protocol and server version, enabled tools, effective budget ceilings, dialect summaries, tenant hash, enabled signals
- Annotations: `readOnlyHint: true`, `destructiveHint: false`, `openWorldHint: false`

No arguments.

#### `ravel_describe_data`

- Title: Describe data
- Description: Effective schema, indexed keys, metric families, freshness watermark, coverage window, committed row count (an upper bound)
- Annotations: `readOnlyHint: true`, `destructiveHint: false`, `openWorldHint: false`

| Argument | Type | Required | Description |
| --- | --- | --- | --- |
| `signal` | string | yes |  |
| `cursor` | string | no |  |

#### `ravel_find_labels`

- Title: Find labels
- Description: Metric names, label names, or label values for a selector
- Annotations: `readOnlyHint: true`, `destructiveHint: false`, `openWorldHint: false`

| Argument | Type | Required | Description |
| --- | --- | --- | --- |
| `time_range` | object {`end_ns`: string, `start_ns`: string} | yes |  |
| `deadline_ms` | integer | no |  |
| `filter` | string | no |  |
| `label_name` | string | no |  |
| `max_response_bytes` | integer | no | Envelope cap; default 512 KiB, floor 256 KiB. |
| `selector` | string | no |  |

#### `ravel_explain_query`

- Title: Explain query
- Description: Validate a SQL statement, estimate its cost, and return the plan shape. No scan runs.
- Annotations: `readOnlyHint: true`, `destructiveHint: false`, `openWorldHint: false`

| Argument | Type | Required | Description |
| --- | --- | --- | --- |
| `query` | string | yes |  |
| `time_range` | object {`end_ns`: string, `start_ns`: string} | yes |  |
| `deadline_ms` | integer | no |  |
| `max_response_bytes` | integer | no | Envelope cap; default 512 KiB, floor 256 KiB. |

#### `ravel_query_sql`

- Title: Query SQL
- Description: One SELECT over one table
- Annotations: `readOnlyHint: true`, `destructiveHint: false`, `openWorldHint: false`

| Argument | Type | Required | Description |
| --- | --- | --- | --- |
| `query` | string | yes |  |
| `time_range` | object {`end_ns`: string, `start_ns`: string} | yes |  |
| `cursor` | string | no |  |
| `deadline_ms` | integer | no |  |
| `evidence_ref` | string | no | Refused as `unsupported`. |
| `max_bytes_scanned` | integer | no |  |
| `max_response_bytes` | integer | no | Envelope cap; default 512 KiB, floor 256 KiB. |
| `max_rows` | integer | no | Rows returned; default 200, ceiling 5,000. |
| `max_segments` | integer | no |  |
| `max_store_requests` | integer | no |  |

#### `ravel_query_promql`

- Title: Query PromQL
- Description: Instant or range PromQL evaluation
- Annotations: `readOnlyHint: true`, `destructiveHint: false`, `openWorldHint: false`

| Argument | Type | Required | Description |
| --- | --- | --- | --- |
| `query` | string | yes |  |
| `allow_partial_coverage` | boolean | no | Absent means no consent: a partial-coverage result is refused. |
| `deadline_ms` | integer | no |  |
| `evaluation_time` | string | no | Set alone for an instant evaluation, without `time_range` and `step`. |
| `evidence_ref` | string | no | Refused as `unsupported`. |
| `max_bytes_scanned` | integer | no |  |
| `max_response_bytes` | integer | no | Envelope cap; default 512 KiB, floor 256 KiB. |
| `max_rows` | integer | no | Series rows returned; default 200, ceiling 5,000. |
| `max_segments` | integer | no |  |
| `max_store_requests` | integer | no |  |
| `step` | string | no | A duration with a unit, such as `30s`. The step and every time must be a whole millisecond. |
| `time_range` | object {`end_ns`: string, `start_ns`: string} | no | Set together with `step` for a range evaluation. Exactly one of this pair or `evaluation_time` must be present. Steps run from `start_ns` while below `end_ns`. |

#### `ravel_search_logs`

- Title: Search logs
- Description: Typed log search compiled to SQL, ordered by (ts, observed_ts). Rows grouped by attribute key set; __ravel_group_attrs lists attributes the group shares once
- Annotations: `readOnlyHint: true`, `destructiveHint: false`, `openWorldHint: false`

| Argument | Type | Required | Description |
| --- | --- | --- | --- |
| `time_range` | object {`end_ns`: string, `start_ns`: string} | yes |  |
| `cursor` | string | no |  |
| `deadline_ms` | integer | no |  |
| `evidence_ref` | string | no | Refused as `unsupported`. |
| `has_word` | string | no | Rows whose body holds these words as a run of whole tokens. |
| `max_bytes_scanned` | integer | no |  |
| `max_response_bytes` | integer | no | Envelope cap; default 512 KiB, floor 256 KiB. |
| `max_rows` | integer | no | Rows returned; default 200, ceiling 5,000. |
| `max_segments` | integer | no |  |
| `max_store_requests` | integer | no |  |
| `predicates` | array of object {`key`: string, `op`: string (`eq`, `ne`, `in` or `exists`), `value`?: string or array of string} | no |  |
| `severity` | string | no | trace, debug, info, warn, error or fatal: that level or above. |
| `trace_id` | string | no | 32 hex characters, either case. |

#### `ravel_get_trace`

- Title: Get trace
- Description: Every span of one trace id, ordered by start time, with __ravel_depth and __ravel_parent (root, present, missing, not_returned, cycle)
- Annotations: `readOnlyHint: true`, `destructiveHint: false`, `openWorldHint: false`

| Argument | Type | Required | Description |
| --- | --- | --- | --- |
| `trace_id` | string | yes | 32 hex characters, either case. |
| `deadline_ms` | integer | no |  |
| `evidence_ref` | string | no | Refused as `unsupported`. |
| `include_logs` | boolean | no | With `true`, the log records that carry trace_id in time_range (required) come back in `logs`. |
| `max_bytes_scanned` | integer | no |  |
| `max_response_bytes` | integer | no | Envelope cap; default 512 KiB, floor 256 KiB. |
| `max_rows` | integer | no | Spans returned; default 200, ceiling 5,000. |
| `max_segments` | integer | no |  |
| `max_store_requests` | integer | no |  |
| `time_range` | object {`end_ns`: string, `start_ns`: string} | no | Omitted, the lookup reads every span the tenant retains. |

#### `ravel_analyze_timeseries`

- Title: Analyze timeseries
- Description: change_point or summary over a PromQL range result
- Annotations: `readOnlyHint: true`, `destructiveHint: false`, `openWorldHint: false`

| Argument | Type | Required | Description |
| --- | --- | --- | --- |
| `op` | string (`change_point` or `summary`) | yes |  |
| `query` | string | yes |  |
| `step` | string | yes | A duration with a unit, such as `30s`. The step and every time must be a whole millisecond. |
| `time_range` | object {`end_ns`: string, `start_ns`: string} | yes |  |
| `deadline_ms` | integer | no |  |
| `evidence_ref` | string | no | Refused as `unsupported`. |
| `max_response_bytes` | integer | no | Envelope cap; default 512 KiB, floor 256 KiB. |
| `max_rows` | integer | no | Series rows returned; default 200, ceiling 5,000. |

#### `ravel_correlate_signals`

- Title: Correlate signals
- Description: From exactly one of alert_id, trace_id or service to exemplars, traces and logs. Reports each phase's cost and what it found or why it was skipped
- Annotations: `readOnlyHint: true`, `destructiveHint: false`, `openWorldHint: false`

| Argument | Type | Required | Description |
| --- | --- | --- | --- |
| `alert_id` | string | no |  |
| `deadline_ms` | integer | no |  |
| `max_bytes_scanned` | integer | no |  |
| `max_logs` | integer | no | Default 100, cap 5,000. |
| `max_response_bytes` | integer | no |  |
| `max_rows` | integer | no | Spans returned; default 200, ceiling 5,000. |
| `max_segments` | integer | no |  |
| `max_store_requests` | integer | no |  |
| `max_traces` | integer | no | Default 5, cap 20. |
| `service` | string | no | Needs time_range. |
| `time_range` | object {`end_ns`: string, `start_ns`: string} | no |  |
| `trace_id` | string | no |  |

<!-- END GENERATED MCP TOOLS -->

### What each query tool returns

The rules an input schema cannot carry, and each tool's output blocks,
bounds and failure classes.

| Tool | Notes | Output blocks used | Bounds | Failure classes |
| --- | --- | --- | --- | --- |
| `ravel_capabilities` | `tools.enabled` lists the query catalog's served tools, then the six Ravel Agents tools when the server serves them; without them it names none of the six. `tools.catalogued` lists any query tool the catalog declares without serving (empty in this build) | `data` | none; reads no data | `unauthorized`, `invalid_argument`, `internal` |
| `ravel_describe_data` | `signal` is `metrics`, `logs` or `traces`. The committed row count is an upper bound, summed from commit records before duplicate collapse and pending erasure | `data` (`kind`, `name`, `value` rows: `table`, `column`, `indexed_key`, `family`), `scope`, `visibility`, `coverage`, `accuracy` (`exact: false` on page one, for the row count), `presentation`, `budget` | 100 <!-- pin: const:mcp.describe_data.families_per_page --> metric families per page; the schema declares no budget input, and a page is bounded by `max_response_bytes`, 512 KiB <!-- pin: const:mcp.max_response_bytes --> default, 256 KiB <!-- pin: const:mcp.max_response_bytes_floor --> floor | `unauthorized` (the credential resolves to no tenant), `invalid_argument` (a `signal` outside the three, an argument the tool cannot use, an `evidence_ref`), `budget_exceeded` (a catalog decode the memory budget refused, or a window too wide to resolve), `unavailable` (a storage or catalog fault, a failed metric metadata read, the server at its concurrent-query limit, an audit event not made durable), `deadline` (the call's deadline elapsed), `cursor_expired`, `cursor_invalid` (a cursor refused under [Cursor rules](#cursor-rules)), `internal` (corrupt stored catalog data) |
| `ravel_find_labels` | A call carrying neither a `selector` nor a `label_name` is refused, whatever its `filter`. See [Which list `ravel_find_labels` returns](#which-list-ravel_find_labels-returns) | `data`, `scope`, `coverage`, `presentation` | at most 2,000 <!-- pin: const:mcp.find_labels.resolution_segments --> segments admitted for resolution, fewer when the effective `max_segments` is lower; `max_response_bytes` 512 KiB <!-- pin: const:mcp.max_response_bytes --> default, 256 KiB <!-- pin: const:mcp.max_response_bytes_floor --> floor. No `max_rows`: a page is bounded by bytes, and a page cut short reports through `presentation.bytes_cap_hit` and `presentation.rows_omitted` | `unauthorized` (the credential resolves to no tenant), `missing_argument` (no `time_range`, or neither `selector` nor `label_name`), `invalid_argument` (an empty `selector`, `label_name` or `filter`, an `evidence_ref`, a selector that does not parse), `unsupported` (a selector that is not a bare vector selector, or one with an `@` modifier or `or`-grouped matchers; a stored object outside this build's reader window), `budget_exceeded` (a budget or memory refusal of the series resolution; see [Failure classes](#failure-classes)), `deadline` (the call's deadline elapsed), `unavailable` (a storage fault, partial coverage, the server at its concurrent-query limit, an audit event not made durable), `internal` (corrupt stored data) |
| `ravel_explain_query` | SQL only: see [Explaining a statement](#explaining-a-statement) | `data` (effective schema as `data.columns`, zero rows), `scope`, `visibility`, `budget` (the estimate beside `effective`), `plan` (a text block that the explain tool alone populates) | compares the estimate against the effective budget | `unauthorized`, `missing_argument`, `invalid_argument`, `validation`, `unsupported` (a statement the SQL engine cannot plan), `budget_estimate_exceeds_ceiling`, `budget_exceeded` (a server ceiling the snapshot resolve passed, such as `max_segments`), `deadline`, `unavailable`, `internal` |
| `ravel_query_sql` | The `SELECT` is read-only, its rows are filtered to `time_range`, and it is paged by a keyset cursor. See [Running a statement](#running-a-statement) | `data`, `scope` (`order_by` is the effective order, tiebreak included), `visibility`, `presentation`, `budget` | `max_rows` 200, ceiling 5,000; `max_response_bytes` 512 KiB <!-- pin: const:mcp.max_response_bytes --> default, 256 KiB <!-- pin: const:mcp.max_response_bytes_floor --> floor | `unauthorized`, `missing_argument`, `invalid_argument`, `validation`, `unsupported` (an `evidence_ref`; a statement the SQL engine cannot plan or execute; a result column the JSON encoding cannot hold; spill scratch storage that is missing, unwritable or full; a stored object outside this build's reader window), `budget_exceeded` (a budget or memory refusal of the SQL engine; see [Failure classes](#failure-classes)), `deadline`, `unavailable`, `snapshot_invalidated`, `cursor_expired`, `cursor_invalid`, `internal` |
| `ravel_query_promql` | Exactly one mode: `time_range` with `step`, or `evaluation_time`. One row per series. See [Evaluating PromQL](#evaluating-promql) | `data` (`series`, `samples`), `scope` (the instant or range, the step alignment, the lookback), `coverage`, `accuracy`, `budget` | `max_rows` 200 series, ceiling 5,000; past it the result is `ok_bounded` with no cursor; a range of at most 11,000 steps; `max_response_bytes` 512 KiB <!-- pin: const:mcp.max_response_bytes --> default, 256 KiB <!-- pin: const:mcp.max_response_bytes_floor --> floor, a series over it cut to a prefix of its samples | `unauthorized` (the credential resolves to no tenant), `missing_argument` (no `query`), `invalid_argument` (both modes or neither, a malformed `step` or range, a range over 11,000 steps, an empty `query`, a query that does not parse), `unsupported` (an `evidence_ref`; a construct the evaluator does not implement, an ambiguous match, an invalid regular expression or destination label name; a stored object outside this build's reader window), `budget_exceeded` (a budget or memory refusal, a subquery resolution over its point limit among them; see [Failure classes](#failure-classes)), `deadline` (the call's deadline elapsed), `unavailable` (a storage fault, partial coverage the call did not consent to, the server at its concurrent-query limit, an audit event not made durable, a nested-subquery evaluation budget), `internal` (corrupt stored data, an evaluation that panicked, a sample the tool cannot serialize) |
| `ravel_search_logs` | Compiled to one SQL `SELECT` over `logs`. The shared attributes of a group are listed once per group. See [Searching logs](#searching-logs) | `data` (`__ravel_group`, `__ravel_group_attrs`, then the `logs` columns), `scope` (`predicates_applied`, `order_by`), `visibility`, `presentation`, `budget` | `max_rows` 200, ceiling 5,000; `max_response_bytes` 512 KiB <!-- pin: const:mcp.max_response_bytes --> default, 256 KiB <!-- pin: const:mcp.max_response_bytes_floor --> floor | `unauthorized`, `missing_argument`, `invalid_argument`, `validation`, `unsupported` (an `evidence_ref`; the compiled statement refused as on `ravel_query_sql`), `budget_exceeded` (as on `ravel_query_sql`), `deadline`, `unavailable`, `snapshot_invalidated`, `cursor_expired`, `cursor_invalid`, `internal` |
| `ravel_get_trace` | Rows of the `spans` table, each with its depth in the span tree and whether its parent was returned. With `time_range`, only spans that start inside it are returned. See [Span tree](#span-tree). With `include_logs`, the trace's log records too; see [Logs leg](#logs-leg) | `data` (`__ravel_depth`, `__ravel_parent`, then the `spans` columns), `scope`, `presentation`, `budget`, and with `include_logs` `logs` | `max_rows` 200, ceiling 5,000; past it the result is cut, with status `ok_bounded`, `presentation.row_cap_hit` set and no cursor; `max_response_bytes` 512 KiB <!-- pin: const:mcp.max_response_bytes --> default, 256 KiB <!-- pin: const:mcp.max_response_bytes_floor --> floor | `unauthorized`, `invalid_argument`, `unsupported` (an `evidence_ref`; a statement refused as on `ravel_query_sql`), `budget_exceeded` (as on `ravel_query_sql`), `deadline`, `unavailable`, `internal` |
| `ravel_analyze_timeseries` | One row per series, reported as a heuristic. `max_bytes_scanned`, `max_segments` and `max_store_requests` are refused with `unsupported`. See [Analyzing a series](#analyzing-a-series) | `data`, `scope` (the range, the step alignment, the lookback), `coverage`, `accuracy` (`exact: false`, naming the heuristic), `presentation`, `budget` | `max_rows` 200 series, ceiling 5,000; past it the result is `ok_bounded` with no cursor; at most 1,000 matched series; a range of at most 11,000 steps; `max_response_bytes` 512 KiB <!-- pin: const:mcp.max_response_bytes --> default, 256 KiB <!-- pin: const:mcp.max_response_bytes_floor --> floor; every row reports the method's minimum point count | `unauthorized` (the credential resolves to no tenant), `missing_argument` (no `query`, `time_range`, `step` or `op`), `invalid_argument` (a range refused as on `ravel_query_promql`, an unknown `op`, an empty `query`, a query that does not evaluate to a range vector), `validation` (the evaluator refused the query, such as an ambiguous match, an invalid regular expression, or a subquery resolution over its point limit), `unsupported` (an `evidence_ref`, or a per-call `max_bytes_scanned`, `max_segments` or `max_store_requests`; a stored object outside this build's reader window), `budget_exceeded` (more than 1,000 matched series, with `failure.counter` `series`; a budget or memory refusal of the evaluation, or a window too wide to resolve; see [Failure classes](#failure-classes)), `deadline` (the call's deadline elapsed), `unavailable` (a storage fault, partial coverage, the server at its concurrent-query limit, an audit event not made durable), `snapshot_invalidated` (the snapshot was invalidated under the evaluation), `internal` (corrupt stored data, an analysis that failed, a call the tool cannot serialize) |
| `ravel_correlate_signals` | Exactly one of `alert_id`, `trace_id` or `service`; `service` needs `time_range`. Runs four phases, `resolve`, `exemplars`, `traces` and `logs`, and reports each one. See [Correlating signals](#correlating-signals) | `data` (`phase`, `kind`, `value`), `scope` (the window), `coverage`, `accuracy`, `presentation`, `budget` | `max_traces` 5, cap 20; `max_logs` 100, ceiling 5,000; `max_rows` 200 spans, ceiling 5,000; `max_response_bytes` 512 KiB <!-- pin: const:mcp.max_response_bytes --> default, 256 KiB <!-- pin: const:mcp.max_response_bytes_floor --> floor; no cursor | `unauthorized`, `missing_argument` (`service` without `time_range`), `invalid_argument` (two starts or none, a malformed id, a zero count, an `evidence_ref`), and any class of the alerts read in the `resolve` phase. A logs describe that fails there is a reason in its row, and a later phase that fails is a `failed` phase row, not a failed call |

`ravel_capabilities` and `ravel_describe_data` return metadata only. No tool
emits an `evidence` block in this build, and no tool redeems an
`evidence_ref`; see [Evidence references](#evidence-references) for what each
tool does with one.

`ravel_get_trace` runs the same lookup as `GET /api/traces/<trace_id>`
(see [Fetching one trace by id](../guides/traces.md#fetching-one-trace-by-id)).
`time_range` is optional. Without it, the lookup resolves from time zero and
reads every folded part and the unsealed tail the tenant still retains, so its
cost grows with retention. With it, the bounds are kept exactly. Unlike the
HTTP route, where `start` and `end` only choose which objects are read, the
tool also drops every span that starts outside `time_range`.
`include_logs: true` adds the trace's log records; see [Logs leg](#logs-leg).

#### Logs leg

`include_logs` defaults to false. False or omitted, the envelope is exactly
the one the call returns without the argument: no `logs` key, no added
warning, no added store read. With `true`, `time_range` is required (its
absence is refused as `missing_argument` before anything is read), and
after the span lookup the tool runs `ravel_search_logs`'s own statement for
that `trace_id` and window, `SELECT * FROM logs WHERE "trace_id" = X'...'`
ordered by `ts` then `observed_ts`. Its records come back in a top-level
`logs` block, in that order, with the columns `ravel_search_logs` returns
(its `__ravel_group` and `__ravel_group_attrs` columns first).

| `logs` field | Value |
| --- | --- |
| `status` | `ok`; `ok_bounded` when a cap cut the records; `skipped`; `failed` |
| `failure` | on `failed`: `class` and `message`, the class one of the failure classes above (`budget_exceeded`, `deadline`, `unavailable`, ...) |
| `skipped_reason` | on `skipped`: why the leg did not start |
| `columns`, `rows`, `row_count` | the records returned, and how many the executor answered |
| `row_cap_hit`, `bytes_cap_hit`, `rows_omitted` | whether `max_rows` or `max_response_bytes` cut the records, and how many were left out |
| `visibility` | the leg's own snapshot and ingest watermark, the shape of the top-level `visibility`; null on `skipped` and `failed` |
| `coverage` | whether the leg's own read was complete, the shape of the top-level `coverage`; null on `skipped` and `failed` |
| `budget` | the leg's own `actual` and `estimate`, with `estimate_is_upper_envelope` always false |
| `span_lookup_budget` | the span lookup's own `actual`, `estimate` and `estimate_is_upper_envelope` |

Two operations. The span lookup and the leg each resolve segments, so they
can see different snapshots and ingest watermarks. The top-level
`visibility` and `coverage` describe the span lookup only, and
`logs.visibility` and `logs.coverage` the leg only: judge whether the log
records are complete from `logs.coverage` and `logs.visibility`, never from
the top-level blocks. The top-level `budget` is the sum of the two (see
Cost below).

Cost. No trace index covers logs: the leg reads the logs in `time_range`
and keeps the records carrying the trace id, so its cost follows the
window's log volume, not the trace's size. A logs key index on `trace_id`,
where the tenant declares one, can skip objects. A leg that started adds a
warning saying so. The top-level `budget.actual` and `budget.estimate` are
the whole call's: the span lookup's figures plus the leg's, per key. A
figure null on either side is null in the sum, a key only one side reports
keeps that side's value, and the `unbounded` lists are merged. The leg's estimate is not an upper envelope, so a call with
`include_logs: true` reports `estimate_is_upper_envelope: false`.

Bounds. The call's scan budgets are shared across the call like its
deadline: the leg runs under what is left of the one deadline and of each
of `max_bytes_scanned`, `max_store_requests` and `max_segments`, that is
the effective budget less the span lookup's `budget.actual` figure for it
(`bytes_scanned`, `store_requests`, `segments_read`). When nothing is left
of the deadline or of any one of those budgets after the span lookup, the
leg does not start: `status` is `skipped` and `skipped_reason` names what
ran out. A leg that fails (a budget, the deadline, an engine error) is
`failed` with its failure class, and the spans are returned as they would
be without it; the call's `status` and `failure` describe the spans only.
A failure message over 512 serialized bytes is cut there, ends with the
`...[truncated]` marker, and is counted in
`presentation.scalars_truncated`. `max_rows` applies to spans and to log
records separately. `max_response_bytes` is shared, spans first: the
records that fit beside the spans are kept, in order, and the rest are
counted in `logs.rows_omitted`; the limit holds for the final envelope. A
`logs` block that does not fit beside zero spans loses its columns and so
every record, and one still over the cap then has `logs.visibility` and
`logs.coverage` null as well, keeping its status, counts and spend.
The leg mints no cursor. A leg cut by either cap adds a `ravel_search_logs`
next step naming the `trace_id` and the window, the route that pages
through the rest.

#### Span tree

The tool adds two columns in front of the `spans` columns. They describe
the tree over the rows returned; the row order stays `(start_ts, span_id)`.

| Column | Value |
| --- | --- |
| `__ravel_parent` | `root`: the span has no parent id, or one of zeros only. `present`: a returned span has the parent's id. `missing`: no returned span has it, and the result is complete. `not_returned`: no returned span has it, and the result is not complete. `cycle`: following parents from this span leads back to it |
| `__ravel_depth` | how many returned ancestors the span has: 0 for a `root`, and 0 for a span whose parent is `missing` or `not_returned`. Null for a `cycle` span, and for a span whose ancestors lead into a cycle |

A result is complete when `presentation.row_cap_hit` and
`presentation.bytes_cap_hit` are false, `presentation.rows_omitted` is 0,
and `coverage.complete` is true. In any other result an absent parent is
`not_returned`, never `missing`: it may be among the rows the caps
dropped. A `missing` parent is not among the spans the lookup returned:
it was never stored, it is no longer retained, or, with a `time_range`, it
starts outside the window.

When two returned spans share a span id, the first in row order is the
parent: its children resolve to it, and their depth follows it.

The labels are computed after the row and byte caps, over the rows that
survive them. The byte cap is applied with both columns already filled
with the widest value each can take, and the real values are written
afterwards, so the two columns cannot push the response past the cap the
byte fit applied.

`next_steps` names the remedy:

- `widen_time_range`: a parent is `missing` and the call named a
  `time_range`. The parent may start outside it; widen or drop the window.
- A parent is `not_returned`: the step for the cap that cut the trace,
  chosen by [the cap step rule](#cap-next-steps) and led by "a parent was
  not returned". It is `raise_max_rows` only when the row cap cut the
  trace with `max_rows` below 5,000; `raise_max_response_bytes` when the
  byte cap dropped spans; `narrow_time_range` when the binding cap is at its
  ceiling.
- `read_full_cells`: the byte cap shortened cells and dropped no span.

Otherwise none of these steps is listed, including for a `missing` parent
when the call named no `time_range`.

The two column names carry the reserved `__ravel_` prefix. A new declared
typed attribute column whose key starts with `__ravel_` is refused, so no
new declaration can take either name. The one exception is a tenant config
record stored before that rule: its declared `__ravel_` keys are still read
and served, apart from those that start with `__ravel_body:`.

### Ravel Agents tools

Six more tools join `tools/list`, after the ten above, only when the server
is built with both the `mcp` and `agents` features and run with both `--mcp`
and `--agents`. In every other build or run `tools/list` is the ten-tool
catalog, byte for byte. Each call runs in process through the agents client
route it names, with the MCP request's own headers, so the route's resolver
and its `agents` capability check decide it: a principal without the
capability gets `unauthorized`. Every one of them is served. Each call is
bounded by its effective deadline, the `budget.effective.deadline_ms` its
envelope reports: a route that has not answered by then ends the call with
`deadline`. A `ravel_agent_send` that ends that way may or may not have
accepted its input, so it says the outcome is unknown and adds the
`resend_with_the_same_key` next step.

Only `ravel_agent_events` applies a row cap. Its envelope reports the page
size it used, `max_rows` held to 1,000, as both `presentation.max_rows` and
`budget.effective.max_rows`. The other five tools never cut their rows at
`max_rows`, so their envelopes, and every failed agents call, report
`presentation.max_rows` as 0 and carry no `max_rows` in `budget.effective`.

The subsections below are generated from the agents catalog. They appear on
this page whatever the build; the paragraphs above say when a server serves
them.

<!-- BEGIN GENERATED MCP AGENTS TOOLS -->
#### `ravel_agent_describe`

- Title: Describe agent
- Description: An agent's identity, state version, open turn and inbox depth, without its state
- Annotations: `readOnlyHint: true`, `destructiveHint: false`, `openWorldHint: false`

| Argument | Type | Required | Description |
| --- | --- | --- | --- |
| `key` | string | yes |  |
| `kind` | string | yes |  |
| `deadline_ms` | integer | no |  |
| `max_response_bytes` | integer | no | Envelope cap; default 512 KiB, floor 256 KiB. |

#### `ravel_agent_send`

- Title: Send to agent
- Description: Accept one input into an agent's inbox and return its operation. A repeat with the same idempotency_key returns the same operation and accepts nothing new
- Annotations: `readOnlyHint: false`, `destructiveHint: false`, `idempotentHint: true`, `openWorldHint: false`

| Argument | Type | Required | Description |
| --- | --- | --- | --- |
| `handler` | string | yes |  |
| `idempotency_key` | string | yes | Becomes the send's request id: a repeat with the same key answers the same operation and accepts nothing new. |
| `key` | string | yes |  |
| `kind` | string | yes |  |
| `deadline_ms` | integer | no |  |
| `max_response_bytes` | integer | no | Envelope cap; default 512 KiB, floor 256 KiB. |
| `payload` | any JSON | no | The handler's input, any JSON value. |

#### `ravel_agent_operation`

- Title: Agent operation
- Description: An operation's status, and the effect blocking it
- Annotations: `readOnlyHint: true`, `destructiveHint: false`, `openWorldHint: false`

| Argument | Type | Required | Description |
| --- | --- | --- | --- |
| `operation` | string | yes | The handle a send answered. |
| `deadline_ms` | integer | no |  |
| `max_response_bytes` | integer | no | Envelope cap; default 512 KiB, floor 256 KiB. |

#### `ravel_agent_state`

- Title: Agent state
- Description: An agent's state at its current version, open turn and inbox
- Annotations: `readOnlyHint: true`, `destructiveHint: false`, `openWorldHint: false`

| Argument | Type | Required | Description |
| --- | --- | --- | --- |
| `key` | string | yes |  |
| `kind` | string | yes |  |
| `deadline_ms` | integer | no |  |
| `max_response_bytes` | integer | no | Envelope cap; default 512 KiB, floor 256 KiB. |

#### `ravel_agent_events`

- Title: Agent events
- Description: An agent's events in order, one page after the cursor
- Annotations: `readOnlyHint: true`, `destructiveHint: false`, `openWorldHint: false`

| Argument | Type | Required | Description |
| --- | --- | --- | --- |
| `key` | string | yes |  |
| `kind` | string | yes |  |
| `cursor` | string | no | Resume after this cursor; omitted reads from the oldest event. |
| `deadline_ms` | integer | no |  |
| `max_response_bytes` | integer | no | Envelope cap; default 512 KiB, floor 256 KiB. |
| `max_rows` | integer | no | Events per page; default 200, at most 1,000. |
| `operation` | string | no | Only this operation's events. |

#### `ravel_agent_blocked_effects`

- Title: Blocked effects
- Description: An agent's effects in doubt and the reconcile request that unblocks each
- Annotations: `readOnlyHint: true`, `destructiveHint: false`, `openWorldHint: false`

| Argument | Type | Required | Description |
| --- | --- | --- | --- |
| `key` | string | yes |  |
| `kind` | string | yes |  |
| `deadline_ms` | integer | no |  |
| `max_response_bytes` | integer | no | Envelope cap; default 512 KiB, floor 256 KiB. |

<!-- END GENERATED MCP AGENTS TOOLS -->

| Tool | Returns | Agents route | Bounds | Failure classes |
| --- | --- | --- | --- | --- |
| `ravel_agent_describe` | One row: agent id, incarnation, state version, content type, state size in bytes, active turn and mailbox depth, without the state itself | `GET /api/v1/agents/state` | `max_response_bytes` 512 KiB <!-- pin: const:mcp.max_response_bytes --> default, 256 KiB <!-- pin: const:mcp.max_response_bytes_floor --> floor | `unauthorized`, `invalid_argument`, `deadline`, `unavailable`, `internal` |
| `ravel_agent_send` | Accept one input into an agent's inbox; the only tool that writes. `idempotency_key` is sent as the request id | `POST /api/v1/agents/send` | `max_response_bytes` 512 KiB <!-- pin: const:mcp.max_response_bytes --> default, 256 KiB <!-- pin: const:mcp.max_response_bytes_floor --> floor; one row: `operation`, `accept_seq`, `duplicate`. A repeat with the same key answers the same operation with `duplicate: true` and accepts nothing new | `unauthorized`, `invalid_argument`, `deadline`, `unavailable`, `internal` (an `outcome_unknown` answer and a `deadline` both add the `resend_with_the_same_key` next step) |
| `ravel_agent_operation` | One operation's status, accept sequence and blocking effect | `GET /api/v1/agents/operation` | `max_response_bytes` 512 KiB <!-- pin: const:mcp.max_response_bytes --> default, 256 KiB <!-- pin: const:mcp.max_response_bytes_floor --> floor; one row; a blocked operation's next step names the blocking effect | `unauthorized`, `invalid_argument`, `deadline`, `unavailable`, `internal` |
| `ravel_agent_state` | The agent's state, active turn and mailbox | `GET /api/v1/agents/state` | `max_response_bytes` 512 KiB <!-- pin: const:mcp.max_response_bytes --> default, 256 KiB <!-- pin: const:mcp.max_response_bytes_floor --> floor; the route bounds the state itself by `--agents-max-state-bytes` | `unauthorized`, `invalid_argument`, `deadline`, `unavailable`, `internal` |
| `ravel_agent_events` | One page of the agent's events in `event_seq` order, optionally one operation's | `POST /api/v1/agents/events` | `max_rows` 200, at most 1,000; a full or byte-capped page carries `presentation.cursor`, the last event it kept | `unauthorized`, `invalid_argument`, `cursor_expired` (with a `restart_from_oldest_cursor` next step), `deadline`, `unavailable`, `internal` |
| `ravel_agent_blocked_effects` | Effects in doubt, each with the inspector's text and the two reconcile requests that unblock it | `GET /api/v1/agents/effects` | `max_response_bytes` 512 KiB <!-- pin: const:mcp.max_response_bytes --> default, 256 KiB <!-- pin: const:mcp.max_response_bytes_floor --> floor | `unauthorized`, `invalid_argument`, `deadline`, `unavailable`, `internal` |

The `tools/list` result is 17,011 bytes with the ten tools and 24,462
bytes with all sixteen, against a budget of 24,576 bytes. A test pins both
figures exactly.

### Explaining a statement

`ravel_explain_query` explains SQL only, and runs no scan.

| Statement | Answer |
| --- | --- |
| fails SQL validation | `validation`, with the engine's text and a `next_steps` entry naming `ravel_query_promql` |
| not a `SELECT` | `unsupported` |
| names two tables | `invalid_argument` from the one-table rule, before the explain resolves anything |
| one `SELECT` over one table | the explain, compared against the effective budget |

The comparison pairs each bounded estimate with one budget:

| Estimate | Budget |
| --- | --- |
| `estimated_requests` | `max_store_requests` |
| `estimated_store_bytes` | `max_bytes_scanned` |
| admitted segments | `max_segments` |

Recent-exempt segments, from ingest hours the catalog has not folded, are
not admitted and do not count. When any estimate exceeds its budget the
answer is `budget_estimate_exceeds_ceiling`, and its message names the
factor to narrow by: the largest ratio of estimate to budget among the
ones that exceed.

An estimate component the server cannot bound is named in `warnings` as
unbounded, is never read as zero, and sets `estimate_is_upper_envelope` to
false.

- With no budget to compare against (`estimated_decompressed_bytes` on
  every table but `samples`), the call does not refuse.
- With a budget, the call refuses with `budget_estimate_exceeds_ceiling`,
  except on a Parquet table.
- On a Parquet table, `estimated_requests` and `estimated_store_bytes` are
  unbounded, because the manifests count a cold, full scan and an uncached
  footer or an evicted range costs more. The call does not refuse. A
  warning names each budget the explain did not check: the Parquet reader
  enforces `max_store_requests` and `max_bytes_scanned` at scan time and
  refuses the read that would cross either.

A tool that runs a PromQL, analytics or SQL query reports its estimate in
`budget.estimate` in the same spelling: a component the server cannot bound
is `null` there and is named in `budget.estimate.unbounded`, and
`estimate_is_upper_envelope` is true only when that list is empty. One
statement gets the same list and the same flag from `ravel_explain_query`
and from `ravel_query_sql`. A PromQL or analytics call takes its estimate
from the PromQL engine's estimator. The PromQL estimate covers the
coordinator's own resolve of the metrics snapshot; a query naming a log
metric (`ravel_log_lines` or `ravel_log_bytes`) also spends through the log
lane, and a federated query also spends through each remote that answered;
neither is in the estimate, so such a query reports every estimate component
unbounded and `estimate_is_upper_envelope` false. A distributed query whose
worker fan-out fell back to fetching locally spends twice on the same
segments and reports the same, and so does one with a slice that answered
after a retry or a reroute and carries the spend its abandoned attempts
reported.
Any other PromQL or analytics call has an empty list.

### Running a statement

`ravel_query_sql` checks the statement from its text, in this order, before
it reads anything:

| Statement | Answer |
| --- | --- |
| names two tables | `invalid_argument` from the one-table rule, with a `split_the_statement` next step |
| not a read-only `SELECT` | `unsupported` |
| fails SQL validation | `validation`, with the engine's text and a `next_steps` entry naming `ravel_query_promql` |
| cannot be paged: for example its own `LIMIT`, `OFFSET`, `FETCH` or `TOP`, an `ORDER BY` term that is not a projected column or may be NULL, or a float `ORDER BY` term | `invalid_argument` naming the planner's reason, with a `rewrite_the_statement` next step |
| no `ORDER BY`, and no projected row identity to order by (only `samples` has one: `ts`, `series_id` and `temporality`; projecting the first two is enough to page) | runs as written, unpaged |
| an `ORDER BY` term that is a `count(...)`, such as `count(*)`, `count(DISTINCT x)`, a count with `FILTER`, `-count(*)` or `count(*) OVER ()`, through an alias or written as the expression a projected column is defined as | runs, paged over page one's segment set |
| an `ORDER BY` term that is a `min(col)` or `max(col)` under a plain `GROUP BY`, where `col` is a NOT NULL column of the table of a signed or unsigned integer, string or nanosecond timestamp type with no time zone, such as `max(ts)` on `samples` or `max(severity_num)` on `logs`, through an alias or written as the expression a projected column is defined as | runs, paged over page one's segment set |
| an `ORDER BY` term that is a `sum(col)` or `sum(DISTINCT col)` under a plain `GROUP BY`, where `col` is a NOT NULL column of the table of a signed or unsigned integer type, such as `sum(duration_ns)` on `spans` or `sum(severity_num)` on `logs`, through an alias or written as the expression a projected column is defined as | runs, paged over page one's segment set; a page whose sum overflows `Int64` (signed column) or `UInt64` (unsigned) fails the call with the overflow error |
| an `ORDER BY` term that is an `avg(col)` or `avg(DISTINCT col)` under a plain `GROUP BY`, where `col` is a NOT NULL column of the table of type `Int8`, `Int16`, `Int32`, `Int64`, `UInt8`, `UInt16` or `UInt32`, such as `avg(duration_ns)` on `spans` or `avg(severity_num)` on `logs`, through an alias or written as the expression a projected column is defined as | runs, paged over page one's segment set |
| any other `ORDER BY` term computed from rows other than its own: an aggregate such as `sum(value)` (a `sum` over a float column), a `sum` with `FILTER`, `avg(value)` (an `avg` over a float column), `avg(writer_seq)` on `alerts` (an `avg` over a `UInt64` column), `mean(...)`, `min(value)` or `min(series_id)`, a `min` or `max` with `FILTER` or `OVER`, or under `ROLLUP`, `CUBE`, `GROUPING SETS` or no `GROUP BY`, a window function such as `row_number() OVER (...)`, a count over a `ROWS` frame or a named window, or a subquery, whether ordered by directly or through an alias | runs as written, unpaged |
| any other `SELECT` over one table | runs, paged |

A float `ORDER BY` term is refused because a NaN or infinite value has no
cursor position: the rows after it could not be reached. Order by another
column to page the same rows. The one float term that pages is an integer
`avg`, below, which is never NaN or infinite.

An `ORDER BY` term computed from other rows is a cursor position only over
the rows it was computed from. A row committed into one of page one's
ingest hours after page one can change an aggregate or window value for a
row already served and sort that row after the cursor, where a later page
would serve it again. So the cursor pins a digest of the segment set page
one resolved, and a later page of such a walk is served only when its own
resolve hashes to the same digest; otherwise it is `cursor_expired` with a
`rerun_page_one` next step and no rows. A commit, a compaction or an
erasure rewrite that changes the segments the window reads ends the walk.
A commit whose rows fall outside `time_range` does not, so a `time_range`
that ends before the most recent ingest pages stably.

A `count(...)` term pages this way because a count is not NULL. A `min` or
`max` term pages this way when the planner proves it is not NULL: under a
plain `GROUP BY` every group has at least one row, so the extreme of a NOT
NULL column is a value of that column, of the column's type. The argument
is read from the table, never from the projection, so `max(ts)` beside
`value AS ts` is the maximum of the table's `ts`. Float, Boolean and binary
columns are not on the list, and neither is `samples`' `series_id`, so
`min(series_id)` runs unpaged. A `sum` term pages under the same proof
when its column is an integer: the sum is `Int64` for a signed argument and
`UInt64` for an unsigned one, computed exactly, so it is the same at any
partition count. A sum past that range is an error, not a value: the page
that computes it fails the call, and no page is served in a wrapped order.
A float `sum` runs unpaged, because the engine adds partial sums in the
order its partitions finish, so two runs over the same segments can differ
in the last bits. An `avg` term pages under the same proof when its column
is `Int8` to `Int64` or `UInt8` to `UInt32`: the group's values are added
exactly and the sum is divided by the count once, so the `Float64` mean is
the same at any partition count. It is never NaN or infinite, and never
`-0.0`: a zero sum is `+0.0`. The cursor carries it bit for bit. An `avg`
over a `UInt64` or a float column runs unpaged, because it is a running
`f64` sum whose partial sums merge in the order the partitions finish, like
a float `sum`. The planner admits `avg` by that name only; `mean`, its
alias, runs unpaged. Any other such term is not proven non-null,
so the statement runs once, in its own order, and a capped result ends
`ok_bounded` with no cursor. To page it, order by a `count(...)`, by a
`min(col)`, `max(col)`, integer `sum(col)` or integer `avg(col)` the planner
proves, or by the row's own non-null columns, such as a grouping column.

Before it mints a cursor, the tool checks the page's last order values
against the plan the page ran under, the same check a later page's resume
position must pass. A last row whose values the plan would refuse ends the
page `ok_bounded` with a `narrow_time_range` next step instead of minting a
cursor that cannot be redeemed.

`time_range` filters rows, not only segments: a row whose timestamp is
outside the half-open window is not returned, even when its segment
overlaps the window.

A page holds at most `max_rows` rows. The tool appends a tiebreak to the
statement's `ORDER BY` where the table has one (`series_id` and
`temporality` on `samples`) and reports the whole order in
`scope.order_by`. A `samples` statement that does not project `temporality`
is not under a total order, because a series can have a cumulative and a
delta sample at one timestamp. Under a total order the
cursor resumes after the page's last row. Under an order that is not
total, a warning says so, and the page ends before the last group of rows
equal under the order; see [Page order](#page-order).

A page that ends a walk carries a `next_steps` entry saying why. In every
case but the last, a full page ends `ok_bounded` with no cursor; in the
last, a later page is refused:

| Case | Next step |
| --- | --- |
| The statement has no order to page by | `add_an_order_by` |
| The statement's order uses a value computed from other rows that it does not prove non-null | `order_by_the_rows_own_columns` |
| No complete group of equal rows fits the page | The step for the cap that cut the group, by [the cap step rule](#cap-next-steps), led by "more rows share one set of ORDER BY values than fit one page" |
| The last row's order values could not be read, or one is NaN or infinite | `narrow_time_range` |
| The cursor after the last row is over its 4 KiB bound, as a long string order value makes it | `narrow_time_range` |
| A later page of a walk ordered by a value computed from other rows resolved a different segment set than page one: `cursor_expired`, no rows | `rerun_page_one` |

A warning names the reason in each `ok_bounded` case but the first two,
where the next step alone says it. None of those is a failure.

Under an order on the row's own columns, a later page that resolved a
different segment set than page one is served, and carries a warning
starting `segment set changed since page one`: a row committed since may
appear on that page or be omitted. `ravel_search_logs` pages the same way.

A cursor is bound to the statement, `time_range` and the effective
`max_rows`; a call that changes any of them is refused as
`cursor_invalid`. A later page resolves at page one's instant and audits at
its own clock, as under [Redemption](#redemption).

### Searching logs

`ravel_search_logs` takes these filters, all optional and all combined
with `AND`:

| Input | Shape | Compiles to |
| --- | --- | --- |
| `predicates` | a list of `{"key", "op", "value"}`. `op` is `eq` or `ne` with one string `value`, `in` with a non-empty list of strings, or `exists` with no `value` | `"key" = v`, `"key" <> v`, `"key" IN (v, ...)`, `"key" IS NOT NULL` |
| `has_word` | a string holding at least one letter or digit | `has_word("body", 'term')`: the body holds the term's words as a run of whole tokens, case-insensitive |
| `severity` | `trace`, `debug`, `info`, `warn`, `error` or `fatal`, in either case | `"severity_num" >= n`, where `n` is 1, 5, 9, 13, 17 or 21: that level or above |
| `trace_id` | 32 hexadecimal characters, either case | `"trace_id" = X'...'` |

A predicate `key` must be a typed attribute column or a log body path column
of the tenant's `logs` table, or `trace_id` when it is an indexed key. The tool
reads both lists as `ravel_describe_data` reports them, at the call's own clock, and refuses
any other key as `invalid_argument` with a next step naming
`ravel_describe_data`. Each `value` must parse as the key's type: an `i64`
column takes a
decimal integer, a `bool` column `true` or `false`, a `bytes` column and
`trace_id` hexadecimal. `ne` follows SQL: a row where the key is null
matches neither `eq` nor `ne`.

Every check above runs before the statement does. The filters then compile
to `SELECT * FROM logs WHERE ... ORDER BY "ts", "observed_ts"`, which passes
the same one-table rule and SQL validation as a `ravel_query_sql`
statement. A caller value enters the statement only as a quoted literal,
never as statement text. `scope.predicates_applied` lists the compiled
conditions and `scope.order_by` the order. `time_range` filters rows, as on
`ravel_query_sql`.

A call with `predicates` makes two service calls, the column
lookup and then the statement, one after the other and both under the
call's one deadline, so the statement runs under what the lookup left.
`budget.actual` counts the statement only. Every page of such a call
carries a warning saying so; a call without `predicates` makes no lookup
and carries no such warning.

The result's first two columns are added by the tool, and the `logs`
columns follow in table order. The two tool columns carry the `__ravel_`
prefix of the `logs` schema's own synthetic names, so a typed
attribute column named `group` or `group_attrs` is returned once, under its
own name, beside them. A new declared key starting with `__ravel_` is
refused; only a tenant config record stored before that rule can still
declare one:

| Column | Value |
| --- | --- |
| `__ravel_group` | the row's attribute group, numbered from 0 in order of first appearance on the page. A group is the rows whose `attrs` have the same set of keys |
| `__ravel_group_attrs` | on the first row of each group, the attributes (key and value) every row of the group on the page carries, listed once; null on the group's other rows |
| `attrs` | the row's attributes that are not in its group's `__ravel_group_attrs` |

`attrs` holds the resource attributes beside the record's own. Groups are
computed per page. When the byte cap drops rows from the end of a page,
`__ravel_group_attrs` is still carried by every kept row of the group, but
it may list fewer attributes than the kept rows share. Timestamps are
nanosecond strings, as everywhere in the envelope.

The order `(ts, observed_ts)` is not total. A page never ends inside a
group of rows equal on that pair; see [Page order](#page-order). A page on
which no complete group fits returns the rows it has, `ok_bounded`, with no
cursor and the next step [the cap step rule](#cap-next-steps) gives for
the cap that cut the group. One row whose cells the byte cap shortened is
not a group cut: that page is `ok`, with no cursor and only the
`read_full_cells` step.

A cursor is bound to the filters, `time_range` and the effective
`max_rows`; a call that changes any of them is refused as
`cursor_invalid`. A later page resolves at page one's instant, as under
[Redemption](#redemption).

### Evaluating PromQL

`ravel_query_promql` checks its arguments before it reads anything:

| Arguments | Answer |
| --- | --- |
| `evaluation_time` alone | an instant evaluation at that time |
| `time_range` and `step` | a range evaluation |
| both modes, neither, `time_range` without `step`, or `step` without `time_range` | `invalid_argument`, with a next step naming the two modes |
| a `step` without a unit (`30`), zero, or one that does not parse | `invalid_argument` |
| `time_range.end_ns` not after `time_range.start_ns` | `invalid_argument` |
| a range of more than 11,000 steps, the engine's own limit | `invalid_argument`, with a next step naming the smallest whole-millisecond step that fits, or to narrow `time_range` |
| an instant, a bound or a step that is not a whole millisecond | `invalid_argument` naming the figure in nanoseconds |
| an `evidence_ref` | `unsupported` |

The engine evaluates at millisecond resolution. A time with a
sub-millisecond part is refused rather than rounded, because rounding
would evaluate a time the call did not name.

`time_range` is half-open, as on every other tool. The steps are
`start_ns + k * step` for every `k` with `start_ns + k * step < end_ns`,
so `end_ns` itself is not evaluated. `scope.time_range` reports the range
in nanosecond strings; an instant evaluation reports the instant as both
bounds. `scope.predicates_applied` carries the query, a line stating the
instant or the step alignment and the last step evaluated, and the 5 m
lookback: an instant selector at step `t` reads the latest sample in
`(t - 5m, t]`.

A vector or matrix result is one row per series, with two columns:
`series`, the label set, and `samples`, an object of parallel arrays.
`samples.ts_ns` holds nanosecond strings, `samples.value` follows the
precision rule (`NaN`, `+Inf` and `-Inf` as strings, the sign of zero
kept), and `samples.histogram` is present only when a step of the series
is a native histogram, whose `value` is then `null`. A scalar or string
result is one row with one `value` column.

`max_rows` counts series. Past it, the first `max_rows` series are
returned whole, `data.row_count` is the number of series the evaluation
produced, `presentation.rows_omitted` counts the rest, and the status is
`ok_bounded`. A PromQL result has no order a cursor could resume, so the
tool mints none; the `raise_max_rows` step says to raise `max_rows` or
narrow the query to see the others.

`max_response_bytes` bounds the samples too. When the series do not all
fit, the series that fit whole come back whole, in order. The first that
does not comes back with a prefix of its samples: `ts_ns`, `value` and
`histogram` cut to the same length, and `samples.samples_omitted`, a
string count, giving the samples left out. `samples` stays an object; it
is not cut to text as other oversized cells are. That series is dropped
instead when not one of its samples fits and a series before it was
kept. `presentation.cells_truncated` counts the cut series and
`presentation.rows_omitted` also counts every series dropped. A series
dropped makes the status `ok_bounded`; a cut series alone leaves it `ok`,
since every series is present. The next step, by
[the cap step rule](#cap-next-steps), says to widen `step` or narrow
`time_range` for fewer samples per series, or to narrow the query for
fewer series (an instant evaluation names only the last).

A result that skipped part of its coverage, such as an unreachable
federated cluster, is refused as `unavailable` unless the call sets
`allow_partial_coverage: true`, the class the HTTP route's 503 maps to.
The refusal carries a next step naming the argument. With consent the
result is returned with `coverage.partial: true`, `accuracy.exact: false`,
and `accuracy.approximation` saying the result omits the data the query
could not reach; `warnings` name what was skipped. The status stays `ok`
when no cap stopped the result, since `ok_bounded` and `ok_page` say a cap
did.

The log metric names `ravel_log_lines` and `ravel_log_bytes` are
queryable here as on `/api/v1/query`; see
[the query guide](../guides/query.md).

### Analyzing a series

`ravel_analyze_timeseries` evaluates `query` over `time_range` at `step`,
then runs `op` over each series of the result. Its range arguments follow
the [Evaluating PromQL](#evaluating-promql) rules exactly, through the same
check, and are refused with the same messages before anything is read: a
step with a unit, whole milliseconds, the end after the start, and at most
11,000 steps. An `op` other than `change_point` or `summary` is
`invalid_argument`. A query that does not evaluate to a range vector is
`invalid_argument`, and one matching more than 1,000 series is
`budget_exceeded`.

The call goes through the same service method as
`POST /api/v1/analytics`, so admission, the deadline clamp, the usage
record and the query audit event (language `analytics`) are the route's.
`scope` reports the range, the step alignment and the lookback as on
`ravel_query_promql`: each step reads the latest sample in `(t - 5m, t]`,
so the analysis is over the step values, not every stored sample.

The result is one row per series. Both ops are reported as heuristics:
`accuracy.exact` is `false`, and `accuracy.approximation` names the
method, its minimum point count, and how many of the series were
downsampled. Every row carries `series` (the label set), `points` (the
non-NaN step values analyzed), `nan_excluded`, `downsampled`, `min_points`
and `too_few_points`. A series with fewer than `min_points` points is a
row with `too_few_points: true` and null figures; the call does not fail.

| `op` | Figures | `min_points` | Downsampled |
| --- | --- | --- | --- |
| `change_point` | `kind` (`spike`, `dip`, `step_change`, `trend_change`, `distribution_change`, `stationary` or `indeterminable`), `ts_ns` (the change's timestamp, a nanosecond string, null when none was found), `score` | 22 | over 2,000 points, bucket-averaged to 2,000 before the search |
| `summary` | `median`, `mad`, `stddev`, `variance` (population) | 1 | never |

The figures follow the precision rule: `NaN`, `+Inf` and `-Inf` as
strings, the sign of zero kept.

`warnings` carries what the PromQL evaluator raised for `query`, its warnings
and then its infos, as on `ravel_query_promql`. An example is the warning that
a series has no value in a window that holds both cumulative and delta samples.
Such a warning leaves `coverage` complete.

`max_rows` counts series, as on `ravel_query_promql`: past it the first
`max_rows` rows are returned, `data.row_count` is the number of series
analyzed, and the status is `ok_bounded` with no cursor.

The tool takes no partial-coverage consent. A read that skipped part of
its coverage, such as an unreachable federated cluster, is refused as
`unavailable`, with next steps to retry or to read the partial series
through `ravel_query_promql` with `allow_partial_coverage: true`: an
analysis over a subset of the series is not marked anywhere in its rows.
The scan budgets `max_bytes_scanned`, `max_segments` and
`max_store_requests` are refused with `unsupported`, because the analytics
service call takes no per-request scan budget; the deadline and the query
engine's configured limits bound the read, as on `POST /api/v1/analytics`.

### Correlating signals

`ravel_correlate_signals` goes from one start to its traces and logs. It
runs four phases in order, and each phase is one row of `data` whether it
ran or not.

| Phase | What it reads |
| --- | --- |
| `resolve` | For `alert_id`, the alert's stored transitions: in `time_range` when the call has one, otherwise in the 24 hours before the call. When those do not show where the episode began, also the one latest transition before them. For every start, whether the tenant's logs index `trace_id`. |
| `exemplars` | For an `alert_id` start, the exemplars of the alert's series in the window. The distinct trace ids, newest exemplar first, up to `max_traces`. |
| `traces` | With trace ids, one lookup per id. Without, a search of the service's spans in the window: traces with an error span first, then by longest span, up to `max_traces`; `reasons` says when more traces match. `asked.mode` is `lookup` or `search`. |
| `logs` | One `logs` statement: `trace_id IN (<the ids>)` in the window, up to `max_logs` rows, earliest first. It is not a join. |

**The window.** An alert's id is the same each time it fires, so the call
takes one episode: the last run of pending and firing transitions in the
read, up to the resolved one. The window starts 15 minutes before the
episode's first transition and ends at the resolved one, or where the read
ends when there is none. A window over 6 hours is cut to its first 6 hours,
with `found.window_cut` set and a warning. A `service`
start, and a `trace_id` start with a `time_range`, use that range. A
`trace_id` start without one looks the trace up over every span the tenant
retains, and reads logs from 5 minutes before the earliest span to 5
minutes after the latest span ends.

With a window, a lookup returns only the spans that start inside it.

**An episode that began before the read** is found from the alert's latest
transition before it, a read of one record that runs under at most half of
the budget left. The request budget is checked after the catalog listing
returns, so on a long unfolded alert history the listing can pass that half
before the read is refused; the spend is charged either way.
`asked.earlier_transition_read` and
`found.earlier_transition_requests` state its range and its store requests,
which the `resolve` phase's total includes. `found.onset_seen` is `true` only
when the episode's first transition follows a resolved one or nothing is
stored before it. Otherwise `reasons` says why the window may start after the
onset.

**The service** of an alert is the first present of its labels
`service.name`, `service_name`, `service` and `job`. `found.service_label`
says which one it was and `found.service_compared` how it is compared with
the stored `service.name`: `verbatim`, or, for a `job` that holds a slash,
verbatim and then by the part after the last slash. OTLP ingest writes `job`
as `<service.namespace>/<service.name>` when the resource has a namespace.
The second form is searched only when the first matched nothing.
`asked.services` lists the forms searched, `found.service_matched` the one
that matched, and `reasons` says when it was the second, because a service of
that name in another namespace matches too.

**The exemplar selector** comes from the alert's rule: the metric names in
its PromQL query, and the alert's labels without the ones the rule adds. A
label whose name PromQL cannot write, such as `service.name`, is matched
against the returned series and listed in `asked.series_labels`. The rule's
own matchers are not applied, so an exemplar can come from a series the rule
does not read. `reasons` lists the selectors whose matchers were left out, and
the selectors that name no metric literally, such as
`{__name__=~"http_.*"}`, for which no exemplar is read.

The phase is `skipped`, with the reason, when the rule is a SQL rule or a
scalar one, or when no loaded rule has the alert's rule id. **The rules are
those of the process that answers**, from its own `--alert-rules-file`. Ravel
does not store rules, so a query process started without that file answers
that the rule is not loaded, even when another process evaluates it, and
reaches the alert's traces through the service search. To avoid that, pass the
same file to the query processes; under `--mode query` they then also take
part in [evaluating the rules](../guides/alerting.md).

**Whether logs index `trace_id`** is `found.logs_trace_id_indexed` in the
`resolve` phase, taken from the tenant's configuration. It decides how the logs
phase reads:

| Value | Reported when | The logs phase |
| --- | --- | --- |
| `true` | the configuration has `index_trace_id` on | reads by trace id |
| `false` | the configuration has it off, or the tenant has no configuration record | reads by window and `service.name` |
| null | the logs describe that answers the question failed or had no budget or time left | reads by window and `service.name` |

For `false` and null the logs phase gives the reason in its `reasons` and in
`warnings`. Null also sets `coverage.complete` to `false`, and its reason is the
describe's own. When the configuration read failed, or the stored record did
not validate, and the process holds no earlier copy, the reason says that the
tenant configuration could not be read. A process that does hold an earlier
copy answers from it, `true` or `false`, and the `resolve` phase's `reasons`
say that the configuration could not be refreshed.

When a `trace_id` start has no `time_range` and `max_rows` cut its spans, the
logs window comes from the spans that were read, so it may be short. The
`logs` phase says so, and a next step says to pass `time_range` or raise
`max_rows`.

`data` has three columns, `phase`, `kind` and `value`:

| `kind` | `value` |
| --- | --- |
| `phase` | `status` (`ok`, `empty`, `skipped` or `failed`), `asked`, `found`, `reasons`, `store_requests`, `wire_bytes`, `segments_read`. The three figures are null when a read of the phase failed without reporting what it spent. |
| `span` | one span from a lookup, keyed by `spans` column, nulls left out |
| `trace` | one trace from a search: `trace_id`, `errored` (`1` or `0`), `longest_ns`, `spans` |
| `log` | one log record, keyed by `logs` column, nulls left out |

The four `phase` rows come first, then spans or traces, then logs, so the
byte cap drops logs first. Nanosecond instants in `asked` and `found`, and every
integer column of a span, trace or log, are JSON strings; counts are
numbers.

The call has one budget and one deadline. Each phase runs under what the
phases before it left, and a phase with nothing left is `skipped` and says
which budget ran out. A failed read is charged what it reports as spent, and
one that reports nothing adds a warning that its cost is missing from
`budget.actual`. `coverage.complete` is `false` when a read failed or found
no budget left.

The logs describe of the `resolve` phase reads the tenant's configuration and
no catalog, so a tenant's number of log objects does not change its cost. It is
at most one store request when the process has no fresh copy of the
configuration, and none otherwise. That request is outside the call's budgets and is not in
`budget.actual`, because the copy serves every call of the process. The
describe is not made when the reads before it left nothing.

The exemplar read refuses at the limits it was given. `max_store_requests`
and `max_bytes_scanned` are checked before each metrics object is fetched, so
the bytes can pass the limit by at most the last object, and the read then
fails. The requests and bytes of its catalog resolve are counted but not
refused midway. `max_segments` counts sealed segments alone and is checked
once, before the first object is fetched.

What a refused exemplar read does to the rest of the call depends on whose
limit it met:

| Limit | The rest of the call |
| --- | --- |
| a budget the call named, or the deadline | stops: `traces` and `logs` are `skipped` and name the phase that used it up |
| a limit of the server's own: a budget the call did not name, or the cap of 100,000 matched exemplars | goes on without exemplar trace ids, through the service search, on what is left of the budget. `reasons` names the limit and its value, or for a memory or listing limit carries the refusal's own text |

Exemplars count toward the 100,000 before the labels in
`asked.series_labels` are compared, so those of other series count too, and
`reasons` says so. In any other phase, a budget or deadline failure stops the
later ones.

### Which list `ravel_find_labels` returns

| Arguments | List |
| --- | --- |
| `label_name: "__name__"`, with or without a selector | metric names. The two log pseudo-metrics are included when there is no selector or the selector names one of them |
| any other `label_name`, with or without a selector | the values of that label |
| `selector` only | the label names of the series the selector matches |
| neither | refused with `missing_argument` before any read |

A warning on every answer names which list ran, and says that the list is
observed from data over the window rather than declared, complete for the
window unless `coverage.partial` is true.

### Filtering a label list

`ravel_find_labels` takes an optional `filter`, a case-sensitive substring
match over the strings that the call is about to return.

- The filter applies after the list is produced and before the page cap. A
  returned page is complete for that filter, and a truncation report means
  that more matches exist.
- `scope.predicates_applied` reports the filter.
- The match is case-sensitive because label names and values are exact byte
  strings.
- An empty `filter` string is `invalid_argument`, not a request to match
  everything.
- A filter does not stand in for a selector or a label name. Those bound
  which data the call resolves, and a filter bounds only the output. A call
  that carries a filter and neither of the other two is still refused with
  `missing_argument`.

The page cap that follows the filter is the byte cap. This tool advertises
no `max_rows`. `max_response_bytes` bounds a page, default 512 KiB <!-- pin: const:mcp.max_response_bytes --> with a
256 KiB <!-- pin: const:mcp.max_response_bytes_floor --> floor. Every string that matches the filter and fits inside the byte
cap is on the page.

| Page | Report |
| --- | --- |
| The cap stopped the page short | `presentation.bytes_cap_hit` is set, `presentation.rows_omitted` counts what did not fit, `data.row_count` is the full match count, and the status is `ok_bounded`, not `ok`. |
| `bytes_cap_hit` is false | The page is the complete match set for that filter over the requested window. |

## The envelope

Every tool result carries this shape, on success and on failure. See
[the MCP server guide](../guides/mcp-server.md#the-result-envelope) for the meaning
of each field.

```json
{
  "status": "ok | ok_bounded | ok_page | error",
  "failure": null,
  "data": {"columns": [], "rows": [], "row_count": 0},
  "plan": null,
  "scope": {"signal": "", "table": "", "time_range": {}, "predicates_applied": [], "order_by": []},
  "ids": {"query_id": "", "audit_ref": ""},
  "visibility": {"snapshot_id": "", "ingest_watermark_hour": "", "pinned": false, "min_commit_tokens_applied": []},
  "coverage": {"complete": true, "partial": false, "fragments": [], "unindexed_predicates": []},
  "accuracy": {"exact": true, "approximation": null, "lower_bound_count": false},
  "presentation": {"max_rows": 200, "row_cap_hit": false, "bytes_cap_hit": false, "rows_omitted": 0, "cells_truncated": 0, "metadata_elided": 0, "entries_truncated": 0, "scalars_truncated": 0, "effective_max_response_bytes": 524288, "floor_applied": false, "cursor": null},
  "budget": {"effective": {}, "actual": {}, "estimate": {}, "estimate_is_upper_envelope": true},
  "evidence": [{"ref": "", "covers": "data.rows", "blake3_256": ""}],
  "warnings": [],
  "next_steps": [{"action": "", "detail": ""}]
}
```

Which figures are JSON strings and which are JSON numbers:

- Strings: every integer and timestamp cell in `data.rows`, whatever its
  magnitude; a float cell that is NaN or infinite (`"NaN"`, `"+Inf"`,
  `"-Inf"`); `scope.time_range.start_ns` and `end_ns`; and
  `visibility.ingest_watermark_hour`. Parse these as strings.
- Numbers: a finite float cell; `data.row_count`; every count and size in
  `presentation` (`max_rows`, `rows_omitted`, `cells_truncated`,
  `metadata_elided`, `entries_truncated`, `scalars_truncated`,
  `effective_max_response_bytes`); and every figure in `budget.effective`,
  `budget.actual` and `budget.estimate`, each of which is `null` instead
  where it is unlimited or unbounded.

A tool section below names any other string-encoded field its own `data`
carries, such as the PromQL samples' `ts_ns`.

`presentation.max_rows` and `budget.effective.max_rows` report a row cap only
where the tool applied one:

| Answer | `presentation.max_rows` | `budget.effective.max_rows` |
| --- | --- | --- |
| `ravel_query_sql`, `ravel_query_promql`, `ravel_search_logs`, `ravel_get_trace`, `ravel_analyze_timeseries` | the call's effective `max_rows` | the same value |
| `ravel_correlate_signals` | the call's effective `max_rows`, which counts spans; `max_logs` counts log rows | the same value |
| `ravel_capabilities`, `ravel_find_labels`, `ravel_explain_query` | 0 | absent |
| `ravel_describe_data` | 100, its metric families per page; the table, column and indexed key rows are not counted against it | absent |
| any refused or failed call | 0 | absent |

The `budgets` row of `ravel_capabilities` still lists `max_rows`, the value the
tools that apply it would run under.
[Ravel Agents tools](#ravel-agents-tools) states the same rule for the agents
tools.

`accuracy.lower_bound_count` is reserved and always `false`; no tool sets
it. A `COUNT` over `logs` or `spans` can include a row an at-least-once
retry stored twice, so it is an upper bound on distinct records, not a
lower bound.

A time input, such as a `time_range` bound, is either an RFC 3339 timestamp
in UTC (ending in Z or +00:00) or a decimal nanosecond epoch, both as
strings. A timestamp with any other offset is refused as
`invalid_argument`.

`visibility.min_commit_tokens_applied` echoes each token in the wire form the
caller sent: on a SQL call a token qualified by table reads `<table>:<token>`.

### Query ids and audit records

Every query tool call gets one id, a UUID minted when the call arrives.
`ids.query_id` carries it on every envelope that call returns, failures
included, and the `ids.query_id is not reported by this operation` warning
does not appear. The six Ravel Agents tools write no query audit record and
leave `ids.query_id` empty. `ids.audit_ref` stays empty on every tool.

Each service call a tool makes writes one `kind=query` audit record, and
every such record of an MCP call carries:

| Attribute | Value |
| --- | --- |
| `query.language` | `mcp:<tool>`, for example `mcp:ravel_query_sql` |
| `query.engine_language` | the language the engine ran, the one the same query over HTTP records: `sql` (which `ravel_explain_query`, `ravel_search_logs` and `ravel_get_trace` run), `promql`, `analytics`, `exemplars`, `describe_data`, `labels`, `label_values` or `series` |
| `query.id` | the call's `ids.query_id` |
| `query.text` | the statement the engine ran, as on the HTTP routes |

The record's body reads `mcp:<tool> query <status>`. A call that makes two
service calls writes two records under one `query.id`: `ravel_search_logs`
with `predicates` checks its keys with a `describe_data` call, then runs its
SQL page. `ravel_correlate_signals` writes one record per read it makes, each
trace lookup included, all under the call's one `query.id`. `ravel_find_labels` records its matcher set as `query.text`: the
selectors as the caller sent them, joined by `; ` as the HTTP routes join
them, or `{}` when the call names no selector. Text redaction under `--audit-text redacted` follows
`query.engine_language`, so an MCP SQL statement is redacted as SQL.

`ravel_capabilities` writes no audit record. It answers from compile-time
facts and the authenticated caller, reads no tenant data, and makes no
service call, so there is nothing to audit; its envelope still carries an
`ids.query_id`.

A query over the HTTP API keeps the engine's language in `query.language`
and carries neither `query.engine_language` nor `query.id`.

### The byte cap

`max_response_bytes` bounds the serialized size of this whole envelope, not
only `data.rows`. When the envelope exceeds the cap:

- The server drops rows from the end of `data.rows` until the envelope fits.
- `data.row_count` stays at the true count.
- The server sets `presentation.bytes_cap_hit` and
  `presentation.rows_omitted`.
- The server always keeps at least one row when the query produced one. It
  shortens the cells of that row under a per-cell budget and does not drop
  the row. A result whose only cut is shortened cells is `ok`; a tool that
  names cap steps adds the `read_full_cells` step of
  [the cap step rule](#cap-next-steps).
- A number, a timestamp, a boolean, and a hex-encoded binary id never
  shorten. A string or a structured value that exceeds the per-cell budget
  is cut to that budget.

Three counters say what the fit removed outside `data.rows`:

| Counter | Counts |
| --- | --- |
| `metadata_elided` | List entries dropped because their list was over its count bound, plus the cursor when it was dropped for being over its own bound. |
| `entries_truncated` | Entries kept but cut because the entry was over its own size bound. A cut entry carries a truncation marker. |
| `scalars_truncated` | Scalar cuts. Sub-bounded scalars are cut to their own bounds first. The allowance pass then cuts `plan`, the failure message, and the budget values. |

The cursor carries its own 4 KiB bound, separate from the scalar allowance.
A cursor over its bound is never cut, because cutting a token breaks its
authentication code. It is a server defect, and the server drops the cursor.

| Result | Report of the dropped cursor |
| --- | --- |
| Carries no other failure | The defect is the failure, and its class is `internal`. |
| Already failed | The original class, message, and counter stay, because they say why the call failed. `metadata_elided` and a warning that names the bound report the dropped cursor. |

`ravel_query_sql` is the exception. Its cursor carries the page's own order
values, so a long string value can put it over the bound without any server
defect. It measures the cursor when it mints one, and a page whose cursor
would be over the bound ends `ok_bounded` with no cursor, a warning, and a
`narrow_time_range` next step (see [Running a statement](#running-a-statement)).

### The row cap

The first-row guarantee applies to the byte cap. It does not apply to
the row cap. When the equal-group rule leaves no complete group inside
the row cap, the server returns the rows it has, up to the row cap.
The status is `ok_bounded`. The server mints no cursor. `next_steps`
carries the step [the cap step rule](#cap-next-steps) gives for the cap
that cut the group.

A result with rows and `ok_bounded` means more rows exist and the
server minted no cursor. An empty result is `ok` with `row_count` 0.

### Cap next steps

Every tool that names a remedy for a cap picks it by one rule, from what
the caps actually cut. A tool may lead the detail with its own context,
such as "a parent was not returned", and names its own way to ask for
fewer or smaller rows.

| What the caps cut | Status | Next step |
| --- | --- | --- |
| The byte cap dropped rows, and fewer than `max_rows` rows came back | `ok_bounded` or `ok_page` | `raise_max_response_bytes`, also naming the tool's way to smaller rows and the configured `max_response_bytes` ceiling (4 MiB <!-- pin: const:mcp.max_response_bytes_ceiling --> by default); at that ceiling, the tool's own smaller-rows action alone |
| The row cap stopped the result | `ok_bounded` or `ok_page` | `raise_max_rows`, also naming the tool's way to fewer rows; with `max_rows` at its 5,000 ceiling, `narrow_time_range` instead |
| The byte cap shortened cells and dropped no row | `ok`, no cursor, unless the page carries a cursor from its source | `read_full_cells`: below the configured `max_response_bytes` ceiling, raise `max_response_bytes`, naming that ceiling; at it, the cells cannot be returned in full. Either way, the tool's own way to read more of the cell, where it has one |
| Nothing | `ok` | none |

`ravel_correlate_signals` names a step for each of these caps that cut
something: `ravel_get_trace` for spans over `max_rows`, `ravel_query_sql` for
the traces of a search over `max_traces`, `ravel_search_logs` for log rows over
`max_logs`, and
`raise_max_response_bytes` for the byte cap. Each also names raising the cap,
unless the cap is at its ceiling; with the byte cap at its ceiling the step
is `lower_max_logs`.

A step never advises raising a cap that did not bind, or one already at
its ceiling. A result whose only cut is shortened cells is complete: no
row is missing, so there is no next page and no cursor minted for a cap.
Fewer rows cannot return more of a row that came back, so the
`read_full_cells` step never advises fewer rows. The tool's own way to
read more of the cell is:

| Tool | Way to read more of a shortened cell |
| --- | --- |
| `ravel_query_sql` | select fewer or narrower columns |
| `ravel_query_promql`, range | narrow `time_range` to a window after the last sample returned |
| `ravel_query_promql`, instant | none |
| `ravel_search_logs` | none |
| `ravel_get_trace` | none |
| `ravel_describe_data` | none |

A cursor the tool's source handed back, rather than one minted because a
cap cut the page, does not depend on the caps: a page carrying one is
`ok_page` with that cursor even when its only cut is a shortened cell.
`ravel_agent_events` is the tool that does this: an events page whose
only cut is a shortened payload carries the route's `next_cursor`.

## Snapshot identity and freshness

### `visibility.snapshot_id`

`visibility.snapshot_id` is a hash over seven inputs:

- the tenant hash
- the signal
- the half-open time range
- the minimum commit-token watermark
- the erasure predicates pending at resolve time
- the typed attribute columns and log body path columns declared
- the instant the resolve ran at

Two calls that resolve the same seven report the same `snapshot_id`. The id
identifies those inputs, not the set of segments that they resolved to. A
later call that reports the same value is not a promise that it read the same
objects.

Each of the seven avoids a collision across calls that are not the same
resolve:

- Without the tenant hash, two tenants that ask the same question of disjoint
  data report one id.
- Without the resolve instant, two calls a day apart over the same historical
  window report one id while they read different segments.

A cursor pins the same resolve inputs plus its keyset position, so every
page of one cursor sequence reports one id. A redemption resolves at the
instant the cursor was minted, not at the redeeming call's clock.

### `visibility.ingest_watermark_hour`

`visibility.ingest_watermark_hour` is the greatest ingest hour bucket among
the segments that the call's snapshot resolved to. It travels as the decimal
unix hour (whole hours since the epoch) in a JSON string, like every other
integer in the envelope. It is not `YYYYMMDDHH`, and it is not the
`YYYYMMDDTHH` text that appears in object keys.

It is an ingest-time bound, so no client clock moves it. It is not the
catalog's fold watermark. `watermark_hour` unqualified is the fold watermark
everywhere else in Ravel, and this field is a different quantity.

The fold watermark is a cost boundary. A resolve serves hours at or below it
from snapshot parts and lists everything above it live, so a query routinely
reads data that the fold has not reached. The fold watermark also lags an
acknowledged write by around 2 h 25 m. The parts add up to 2 h 25 m 30 s:

- up to 1 h from the write to the end of its ingest hour
- the 1 h flush lifetime
- the 5 m skew allowance
- the 15 m fold margin
- the fold's 5 m interval
- the 30 s HEAD cache

A resolve that returned no segments has no greatest ingest hour to report.
It reports the field empty and says which of two reasons applies in
`warnings`:

| Case | Warning |
| --- | --- |
| An empty resolve | `visibility.ingest_watermark_hour is absent: this operation resolved no segments` |
| A tool that never measures freshness | `visibility.ingest_watermark_hour is not reported by this operation` |

An empty resolve is a result, not a gap in the tool.

Event-time bounds are a different quantity. `coverage` reports what the data
covers in event time.

## Failure classes

| Class | Meaning |
| --- | --- |
| `unauthorized` | The credential does not resolve to a tenant. |
| `invalid_argument` | An argument is well-formed but not acceptable as given: two mutually exclusive fields set together, a value out of range, an empty `filter` string, a label list bounded by neither a selector nor a label name. |
| `missing_argument` | A required argument, most often a time input, was not sent. |
| `validation` | The query engine rejected the statement itself. The message is the engine's own text, safe to show. |
| `unsupported` | The request names a construct or an operation the tool does not implement. For `ravel_query_sql` this also covers a result column the JSON encoding cannot hold: the message is `column "<name>" of type <arrow type> cannot be encoded as JSON: <reason>; cast the column in the query to a type JSON can hold, or read it over /api/v1/sql with the Arrow IPC format`, and never carries the value. On `ravel_query_promql`, `ravel_find_labels`, `ravel_analyze_timeseries`, `ravel_query_sql`, `ravel_search_logs` and `ravel_get_trace` it also covers a stored object outside this build's reader window, which needs migration before this build can read it. |
| `budget_estimate_exceeds_ceiling` | `ravel_explain_query` found the statement's estimated cost above the effective budget. The failure names the factor to narrow by. |
| `budget_exceeded` | A running call passed one of its budgets. `failure.message` names the counter that tripped. `failure.counter` is set only where the MCP server enforces the limit itself, which today is the 1,000-series cap of `ravel_analyze_timeseries` (`series`); a budget the query service enforces leaves it `null`. Every MCP query tool that reads data, `ravel_describe_data`, `ravel_find_labels`, `ravel_explain_query`, `ravel_query_sql`, `ravel_query_promql`, `ravel_search_logs`, `ravel_get_trace` and `ravel_analyze_timeseries`, reports a budget or memory refusal of the query service as this class, with `failure.counter` `null`, as far as its read reaches it: a samples, series, segments, bytes-scanned or store-request budget, a distributed slice's response frames or frame bytes over their limit, a time window too wide to resolve, the memory budget refusing a fetch or a catalog decode, the allocator refusing an allocation the budget admitted, on `ravel_query_promql` a subquery resolution over its point limit (`ravel_analyze_timeseries` reports that one as `validation`), and on the four SQL-backed tools the SQL memory pool and the per-query spill quota. Spill scratch storage that is missing, unwritable or full stays `unsupported`. A nested-subquery evaluation budget is not in this class: `ravel_query_promql` reports it as `unavailable`. `/api/v1/sql` answers each of these refusals with the same HTTP 422 and Flight SQL with the same `FAILED_PRECONDITION` as before, and the PromQL, label and series HTTP routes with the same HTTP 422 `execution`. |
| `deadline` | The call passed its effective deadline. |
| `unavailable` | A transient storage or catalog fault. Retryable. |
| `snapshot_invalidated` | The pinned snapshot was invalidated by concurrent maintenance. Retryable once. |
| `cursor_expired` | The cursor's minting process or its deadline is gone, or an erasure it did not pin now reaches its signal and time range, or a `ravel_query_sql` walk ordered by a value computed from other rows resolved a different segment set than page one. |
| `cursor_invalid` | The cursor is over 1 MiB, does not decode, fails its integrity check, or does not match the tenant, the tool, or the arguments presented with it. [Redemption](#redemption) has the order of the checks. |
| `internal` | A server-side fault, including corrupt stored data. Not retryable. A fault the query service reports carries the service's own message. A fault in the server's MCP adapter whose cause is an internal error carries a fixed message, never the error's text, and the error goes to the server log once at warn with the tenant hash: a failed `ravel_analyze_timeseries` analytic is `the change_point analysis failed on the server` or `the summary analysis failed on the server`, and an internal failure to encode a `ravel_query_sql` or `ravel_get_trace` result as JSON is `internal query engine error`, the text `/api/v1/sql` returns for the same fault. The tool layer does the same for a `ravel_query_promql` sample or a `ravel_analyze_timeseries` call it cannot serialize: `a PromQL sample could not be serialized` and `the ravel_analyze_timeseries call could not be serialized`. An estimate component the adapter does not recognise is named in the message, since the name is compiled into the server and carries no request or stored data. A result whose shape the tool layer did not expect, such as a trace row without a span id, describes that shape in the message: the column it expected, and where a cell of another type stood there, that cell's type and never its content (`span_id holds a map cell, not a span id`). The content goes to the server log once at warn with the tenant hash. A result envelope that cannot be serialized at all is answered as a JSON-RPC internal error with the fixed message `the result envelope could not be serialized` and no `data`. |

A failure is a tool result with an error marker set, not a transport-level
error, so the calling model can read `next_steps` and correct itself.
Malformed JSON-RPC and an unknown tool name are the only cases answered at
the protocol level instead.

## Cursor rules

### What a cursor carries

A cursor is a token with a keyed message authentication code. The server
mints it fresh for each call and does not store it. It carries:

- the tenant hash
- the tool name
- a hash of the arguments
- the signal
- the half-open time range
- the minimum commit-token watermark that the page was resolved against
- which erasure predicates were pending
- a 32-byte digest of the typed attribute columns and log body path columns
  that were declared
- for `ravel_query_sql` and `ravel_search_logs`, a 32-byte digest of the
  segment set page one resolved
- the position to resume from

It pins a snapshot by these resolve inputs, not by enumerating segments.
The segment set is pinned as a digest over the sorted, deduplicated
data-object keys, so the token's size does not depend on how many segments
page one read. A data-object key embeds the object's content hash, so two
resolves with one digest read byte-identical segments.

Both kinds of column are pinned as a digest, not as a list, so the
token's size does not depend on how many columns a tenant declares. The digest is
taken over the set of columns: the key and type of a typed attribute column, and
the name, type and path of a log body path column. The order the columns are
listed in and any repeats do not change it. The pending erasure predicates are
carried whole, because redemption asks of each predicate in force whether
the cursor pinned it, and a digest cannot answer that.

### Redemption

A cursor stays valid until the protection horizon minus the grace period,
measured from its mint instant, which is the instant page one resolved: a
later page resolves at that same instant and carries it into the cursor it
mints, so every cursor of one walk shares one window. The deadline of the
call that minted a cursor does not bound it: a cursor is redeemed by a later
call, which runs under its own deadline.

Redeeming a cursor does two things. The server holds nothing in between
calls.

1. It resolves the snapshot against the pinned watermark, not against a
   fresh observation. This makes the re-resolve deterministic. The resolve
   runs at the instant the cursor was minted, not at the redeeming call's
   clock. The page's column and indexed key lookups and its
   query audit record's timestamp use the redeeming call's own clock.
2. It re-executes the original statement against that snapshot with a keyset
   predicate.

Redemption never compares the pinned watermark against a watermark observed
later. Commit tokens from different writers have no ordering between them to
compare. Whether a pinned token is still satisfiable is the catalog's answer
at resolve time.

Only the process that minted a cursor can redeem it, so a load balancer
needs sticky routing to a paging client. Before either step, the server
checks the token in this order and stops at the first failure:

1. A token over 1 MiB is refused unread, with `cursor_invalid`.
2. A token that is not valid base64, is too short, or carries another
   format's magic or version fails with `cursor_invalid`.
3. A token whose process field names another process fails with
   `cursor_expired`, without its integrity check: the process that minted
   it has restarted or is another replica, or the field was edited. The
   integrity check covers that field, so editing it can only turn the
   holder's own token into one no process redeems.
4. A token that fails its integrity check under this process's key, because
   any other byte was altered, fails with `cursor_invalid`, and so does a
   body that does not parse.
5. A cursor sent back for another tenant, to another tool, or with
   arguments that hash differently fails with `cursor_invalid`.
6. The four [expiry](#expiry) cases follow, each `cursor_expired`.

### Expiry

Redemption refuses a structurally valid, correctly bound cursor with
`cursor_expired` in four cases. In each case the caller re-runs the query.

- The effective deadline of the cursor has passed. That deadline is already
  clamped to the protection horizon minus the grace period. So this is also
  the check for a compaction having become free to take the pinned data
  apart.
- An erasure predicate is in force that the cursor did not pin, over the
  cursor's own signal, whose event-time window overlaps the cursor's time
  range. A windowless predicate overlaps every range. The overlap is judged
  on the signal and the range only, never on the predicate's matchers,
  because a cursor holds no records to match.
- The typed attribute columns and log body path columns the redeeming resolve
  observed hash to a different digest than the pinned one: a column was added,
  removed, renamed or retyped, a log body path column reads another path, or a
  name moved between an attribute and a body path. The same columns in another order
  do not expire it.
- A `ravel_query_sql` walk ordered by a value computed from other rows
  resolved a segment set whose digest differs from the pinned one. The
  refusal carries a `rerun_page_one` next step. Under any other order the
  page is served with a warning instead.

Those are the four cases that a redemption can detect. An erasure that arrives
after a cursor is minted and finishes before it is redeemed is in neither
erasure set. Its rewrite replaces data objects, so it changes the segment
set, and the fourth case refuses it for a walk that requires the pin; for
any other cursor no check refuses it. That case stays empty only while a
cursor cannot outlive an erasure:

| Quantity | Bound | Under the defaults |
| --- | --- | --- |
| Cursor lifetime | At most the protection horizon minus a 24 h grace | 1 h 05 m under the default horizon |
| Erasure completion | Cannot finish before its seal wait | 4 h 05 m under the default ingest lag |

An operator who raises the protection horizon lengthens the first without
moving the second. The grace that this server subtracts is a fixed 24 h. A
30 h horizon leaves a 6 h cursor lifetime, above the 4 h 05 m floor. Page two
can then come from a snapshot that an erasure has changed.

### Page order

`ravel_query_sql` mints a cursor only when the statement's `ORDER BY`,
plus a tiebreak the tool appends, is a total order over the projection.
When the tiebreak is not unique, the equal-group rule applies as for
`ravel_search_logs`. A page never ends inside a group of equal tuples.
The cursor points at the last complete group. Cursor paging continues.
An `ORDER BY` term computed from other rows (an aggregate, a window
function or a subquery) is a position only over fixed rows: a row committed
after page one can change its value for a row already served. A
`count(...)` term pages, and so does a `min(col)` or `max(col)` under a
plain `GROUP BY` over a NOT NULL integer, string or nanosecond timestamp
column. Every page of such a walk is computed over page one's segment set
or is refused with `cursor_expired`, so within the walk a row is not
served twice and not skipped. Any other such term carries no cursor, a
`sum` among them.

`ravel_search_logs` orders by `(ts, observed_ts)`. That pair is not
unique, because `logs` rows carry no row identity and ingest is
at-least-once. If a group of rows equal on the pair does not fit on the
page whole, the tool drops the whole group from the page, and the cursor
resumes after the last complete group. To request the second page, pass the
cursor from `presentation.cursor` back as `cursor`, with the same
arguments. As `ravel_query_sql` does, the tool checks the last row's
`(ts, observed_ts)` against the plan before it mints: a row whose values
the plan would refuse as a resume position ends the page `ok_bounded` with
no cursor and a `narrow_time_range` next step.

`ravel_get_trace` mints no cursor: it returns the trace's spans in one
page ordered by `(start_ts, span_id)`, and a trace larger than the row cap
comes back with status `ok_bounded` and `row_cap_hit` rather than paged.
Raise `max_rows` (up to 5,000) or narrow `time_range` to read more of it;
at the ceiling, only narrowing `time_range` reads more. Its logs leg mints
no cursor either; a cut leg points at `ravel_search_logs`, which pages.

When no complete group fits in the row cap, the server returns the
rows it has, up to the row cap, with status `ok_bounded` and no cursor.

### `ravel_describe_data` pages

`ravel_describe_data` also pages with a cursor. The response carries
`presentation.cursor` when a page did not hold every row: more than 100
families, or rows that `max_response_bytes` cut. Request the next page
with the same signal and that cursor. The cursor follows the same codec,
tenant binding, and lifetime as every other cursor, and it is refused as
`cursor_invalid` by any other tool and by a call naming another signal.

Rows come in kind order: one `table` row (segments, committed rows, the
event-time coverage window, `families_total`), then one `column` row per
fixed column, typed attribute column and log body path column, then one
`indexed_key` row per indexed key, then up to 100 `family` rows. The `value` of
a declared `column` row has `declared: true`. That of a log body path column
also has `body_path`, the keys of the path as a JSON array with the outermost key first; no other row has that
field. Within each kind, rows sort by
name in byte order (`Zeta` sorts before `alpha`). The `table` row is on
page one only. `committed_rows` is summed from commit records, so it
counts rows before duplicate collapse and before any pending erasure: an
upper bound on the rows a query reads back. Counting those needs segment
reads, which this tool does not do. Page one therefore reports
`accuracy.exact: false` with `accuracy.approximation` set to
`committed_rows is an upper bound: summed from commit records, counted
before duplicate collapse and before pending erasure`. A later page
carries no `table` row and reports `accuracy.exact: true`. Logs and traces have no metric families, and give the reason in
`families_absent_reason` and in `warnings`. So does a metrics tenant with
no metric metadata record: the reason is `the tenant has no metric metadata
record`.

A metrics call whose metric metadata read failed is not an empty page. It
fails with class `unavailable`, which is retryable, and a message saying
the metric metadata read failed. The server caches the outcome of that
read per tenant. For 60 seconds after the call that read it, a retry
fails the same way without reading the store again. After that the
cached failure is stale: a call starts a background reread unless one is
already in flight, and still fails. A failed reread leaves the entry
stale, so the first call after each failed reread completes starts
another; one reread is in flight at a time. Once a read of the record
succeeds, calls answer the families. Logs and traces
do not read the metric metadata record and are unaffected.

The order is keyset, `scope.order_by` `["kind", "name"]`: the cursor's
position is the last served row's kind and name, and the next page
resumes after it. A cut inside the `column` rows resumes at the next
column, then serves the indexed keys and the families; a cut inside the
`indexed_key` rows resumes at the next key, then serves the families; a
cut inside the `family` rows resumes at the next family. It is not an
offset.

A later page reads its column, key and family lists afresh rather than
from page one:

- The typed attribute columns and log body path columns are pinned. A changed
  set expires the cursor, as below.
- Fixed columns are the server's compiled table schema. They change only
  with the server binary.
- The logs indexed keys are the tenant's current declaration, and the
  traces indexed key is `trace_id`. Neither is pinned.
- The family list is not pinned: each page reads the tenant's metric
  metadata record again.

When the column or key that a position names is no longer listed, the
cursor expires (`cursor_expired`) and the page serves no rows. A row added
after page one whose name sorts after the position appears on a later
page. One whose name sorts before the position is not returned by any
later page of that sequence, and nothing reports it.
`families_total` is the count in the record the page read, so it can
differ between pages of one sequence. A later page says so in `warnings`.

A logs cursor carries a fixed-size digest of the typed attribute columns and
log body path columns, not the columns, so a tenant with thousands of them
pages like any other. A changed set expires the cursor, as below.

Page one's freshness watermark is pinned into that cursor. Every later
page reports the same value in `visibility.ingest_watermark_hour` and the
same `visibility.snapshot_id`. A later page runs its catalog resolve at
page one's instant. The pinned value is page one's measurement. A later page can
resolve over a superset of page one's segments, because the live listing
above the fold watermark picks up whatever has committed since. Everything
else on a later page runs on the call's own clock:

- the typed attribute and log body path column lookup and its 60-second freshness horizon;
- the indexed key lookup;
- the redemption deadline;
- the query audit record's timestamp and window end.

A column declared between pages is therefore seen once that horizon has
passed, and the page expires the cursor. A newer pending erasure on the
same signal, or a changed set of typed attribute columns or log body
path columns, expires the cursor (`cursor_expired`) and the page serves no rows. An erasure on
another signal does not. A resolve that found no segments reports no
watermark and sets `visibility.resolved_no_segments`.

`budget.actual` counts the catalog resolve only. The metric metadata
record read and the tenant configuration read are not counted, and every
page says so in `warnings`.

### Evidence references

No tool redeems an `evidence_ref` or emits an `evidence` block in this
build. What each tool does with an `evidence_ref` argument today:

| Tool | An `evidence_ref` argument |
| --- | --- |
| `ravel_query_sql`, `ravel_query_promql`, `ravel_search_logs`, `ravel_get_trace`, `ravel_analyze_timeseries` | Listed in the input schema, and refused with `unsupported` |
| `ravel_capabilities`, `ravel_describe_data`, `ravel_explain_query`, `ravel_find_labels`, `ravel_correlate_signals`, and the six Ravel Agents tools | Not in the input schema, and refused with `invalid_argument` |

The refusal comes before the tool reads anything, with no rows. A JSON
`null` is an absent argument and is not refused.

The budget arguments are the exception to a schema's list. The server reads
the six budget arguments (`max_rows`, `max_response_bytes`, `deadline_ms`,
`max_bytes_scanned`, `max_store_requests`, `max_segments`) from every tool
call before the tool runs, the Ravel Agents tools included, whether or not
the tool's schema lists them. One with the wrong type refuses the call with
`invalid_argument`; a well-typed one is clamped into the call's effective
budget. A tool can still refuse a budget it does not apply:
`ravel_analyze_timeseries` refuses `max_bytes_scanned`, `max_store_requests`
and `max_segments` as `unsupported`.

The rest of this section describes the design. Redeeming a reference
re-executes the tool with the reference's own arguments. The re-execution runs against the reference's
pinned snapshot while the pin is valid. The server then compares the
BLAKE3-256 digest of the canonical row bytes. The digest travels in the
evidence entry's `blake3_256` field, named for the function that produced
it.

After the pin expires, redemption re-executes fresh instead of using the
pin. It reports `pinned: false` and states whether the hash matched.
`cursor_invalid` and `cursor_expired` do not apply to an evidence reference
after its pin expires. A fresh re-execution runs instead of either
failure.

## Budget defaults and floors

| Budget | Default | Ceiling or floor | Caller can lower |
| --- | --- | --- | --- |
| `deadline_ms` | set by the server <!-- pin-allow: derived: the server deadline ceiling --> | server ceiling | yes |
| `max_rows` | 200 <!-- pin: const:mcp.max_rows --> | ceiling 5,000 | yes |
| `max_bytes_scanned` | server ceiling <!-- pin-allow: derived: the server ceiling --> | server ceiling | yes |
| `max_store_requests` | server ceiling <!-- pin-allow: derived: the server ceiling --> | server ceiling | yes |
| `max_segments` | server ceiling <!-- pin-allow: derived: the server ceiling --> | server ceiling | yes |
| `max_response_bytes` | 512 KiB <!-- pin: const:mcp.max_response_bytes --> | floor 256 KiB <!-- pin: const:mcp.max_response_bytes_floor --> | yes, raised to the floor if lower |
| `max_response_bytes` ceiling | 4 MiB <!-- pin: const:mcp.max_response_bytes_ceiling --> | fixed; the server builds its MCP budget configuration from defaults and has no setting to lower it | no; a larger request clamps to it |
| cursor or evidence token length | 1 MiB <!-- pin: const:mcp.max_token_bytes --> | fixed | no; a longer token is refused unread |
| `presentation.cursor` in the envelope | 4 KiB <!-- pin: const:mcp.max_cursor_bytes --> | fixed | no; a cursor over its bound is dropped, as an `internal` failure on an otherwise-successful result and as a counted drop with a warning on one that already failed; `ravel_query_sql` mints none over it and ends the page `ok_bounded` |
| metric families per `ravel_describe_data` page | 100 <!-- pin: const:mcp.describe_data.families_per_page --> | fixed | no |
| segments admitted for `ravel_find_labels` resolution | 2,000 <!-- pin: const:mcp.find_labels.resolution_segments --> | fixed | no |
| tokens in a SQL statement | 1,000 <!-- pin: const:sql.max_statement_complexity --> | fixed | no; a statement over it is refused before it is parsed, as `validation` |

The effective budget for a call is the smaller of the server's ceiling and
the value the caller sent, or the default when the caller sent none. The
server's ceilings come from two server-wide configurations: the query
engine configuration bounds `deadline_ms`, `max_bytes_scanned`,
`max_store_requests` and `max_segments`, and the MCP budget configuration
bounds `max_response_bytes`. `max_rows` has the fixed 5,000 ceiling. No
per-tenant ceiling applies in this build. A caller can never raise a value
past its ceiling.

The deadline bounds the whole tool call and is measured from the call's
start. A tool that makes more than one service call runs each under what
is left of it, and a service call that would start with nothing left fails
the call as `deadline` without running. Each service call takes its own
admission permit and releases it before the next one starts, so a call
never holds two.

## Protocol headers per revision

The server will serve both listed protocol revisions on the same `POST
/mcp` endpoint. It will re-authenticate every request against the bearer
credential regardless of revision. The `Origin` header will be validated
against the server's allowed-origins configuration on every request.

| Revision | Handshake | Headers this revision requires | Session |
| --- | --- | --- | --- |
| `2026-07-28` | none | `MCP-Protocol-Version`, `Mcp-Method`, `Mcp-Name` | none; each call stands alone |
| `2025-11-25` | `initialize` | none checked; `Mcp-Method` and `Mcp-Name` are not compared | `Mcp-Session-Id`, held in server memory |

The server checks these headers before the tool layer runs, and a refusal
is HTTP 400:

- A request with no `MCP-Protocol-Version` header is not refused. It is
  read as a client of the older revision, whose header checks are none.
- A `MCP-Protocol-Version` header that is not valid text, or that names a
  revision not in the table, is refused.
- On `2025-11-25`, no other header is checked.
- On `2026-07-28`, a body that is not a single JSON-RPC request object, and
  an `initialize` request, are not checked further. Any other request must
  carry an `Mcp-Method` header equal to its method. When its `params` carry
  a `name`, it must also carry an `Mcp-Name` header equal to that name;
  without one, `Mcp-Name` is not required.
