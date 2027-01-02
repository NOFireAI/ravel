# Audit

Ravel writes an immutable audit record for every SQL statement that it
executes when the query audit is enabled, every legal hold set or cleared,
and every reshard. The query audit is off by default; `--audit-mode required`
enables it. You read the
records through the `audit` SQL table. A Ravel process writes each record. A
client cannot write one.

## What is recorded

Every audit record carries a `kind` attribute. There are five kinds today.
A query selects one kind with `attrs['kind']`.

### `kind = query`

When the query audit is enabled, Ravel writes one record for every query that
it executes, after the query runs. It is off by default: set `--audit-mode
required` (or `RAVEL_AUDIT_MODE=required`) to enable it, or `best-effort`
(see [Write failures](#write-failures)). With the audit off, Ravel writes no
`kind = query` record. This applies to every query surface:

- `POST /api/v1/sql` and Flight SQL
- `GET /api/traces/{trace_id}`
- `GET /tempo/api/v2/traces/{trace_id}` and `GET /tempo/api/traces/{trace_id}`
- `GET /tempo/api/search`, one record for each statement that it runs: three,
  or one when nothing matches
- `GET /tempo/api/v2/search/tag/{tag}/values`, one record for the tags `name`
  and `resource.service.name`. For any other tag it runs no query and writes
  no record, and neither does `GET /tempo/api/v2/search/tags`
- `POST /api/v1/esql`, in a build with the `esql` feature
- `/api/v1/query` and `/api/v1/query_range`
- `/api/v1/labels`, `/api/v1/label_values`, and `/api/v1/series`
- `/api/v1/analytics`
- `/api/v1/query_exemplars`
- the query of an alert rule, each time the rule is evaluated (see
  [Alert rule evaluations](#alert-rule-evaluations))

The record comes from the execution path of the server. It does not come from
the request body or from the ticket that a client sent. A tenant cannot forge
a record.

The two `/tempo` trace routes write the record when the SQL statement ends,
before they build the Tempo body. A trace whose rows were read but
[do not encode](traces.md#what-a-trace-read-back-loses) is an error to the
client and an `ok` record. A search writes each statement's record before it
runs the next one, so a search refused at its second statement leaves an `ok`
record and an `error` record.

When a Flight SQL stream ends, cleanly or with an error, the server waits for
the record to be written before it sends that end to the client. Under
`required` a write failure turns the end into `Unavailable` (see
[Write failures](#write-failures)). A client that cancels a Flight SQL stream
part way through gets no such guarantee. The server submits that stream's
record, with status `error` and outcome `canceled`, on a background task, and
the stream does not wait for the write or act on its result. Under either mode, the record of a
cancelled Flight SQL stream is best-effort.

One group-commit pipeline writes the records of every surface. Ravel installs
the pipeline only in the query-serving modes (`all` and `query`), and only
when the audit is enabled. The `maintain` and `gateway` modes serve no query
surface and install no pipeline. At startup a query-serving process logs
`query audit resolved` with the mode it runs (`audit_mode="off"`,
`"required"`, or `"best-effort"`).

#### Write failures

The pipeline makes two writes for each batch: the data object, then its commit
record. Each write retries a transient object-store error (a timeout or a
throttle response) a few times with a short backoff. A non-transient error
fails the batch. An error that continues through every attempt also fails the
batch.

`--audit-mode` sets whether the pipeline runs, and what happens when it
cannot make a record durable:

| `--audit-mode` | Result |
|---|---|
| `off` (default) | No pipeline and no `kind = query` record. No token key is needed, and `/metrics` carries no `ravel_audit_*` family. |
| `required` | The query fails with a 503 (HTTP) or `Unavailable` (Flight). |
| `best-effort` | Ravel logs the failure, counts it on `ravel_audit_write_failures_total`, and lets the response proceed. |

An alert rule has no caller to answer. Under `required` the rule is refused
for that tick instead: see [Alert rule evaluations](#alert-rule-evaluations).

Use `required` where the trail is evidence. Use `best-effort` for a
deployment that prefers an unaudited response to a failed query.

Under `off`, a query-serving process (`all` or `query`) refuses to start when
`--audit-text`, `--audit-max-batch`, or `--audit-max-age` (or its environment
variable) is set, because each tunes a pipeline that `off` never installs. The
error names `--audit-mode required` as the fix. A `gateway` or `maintain`
process ignores those flags, as it always has. A deployment that relied on the audit
before it became opt-in, without naming the mode, must set
`--audit-mode required` when it upgrades.
A query-serving process under `off` with `RAVEL_AUDIT_TOKEN_KEY` set starts,
and logs a warning that the key is unused and that `--audit-mode required`
enables the audit.

#### Batching

`--audit-max-batch` sets how many records the pipeline groups into one write.
`--audit-max-age` sets how long a record waits before the pipeline forces its
group out. If you set neither flag, both take the defaults of the pipeline.

The pipeline writes a record immediately when all three of these conditions
are true:

- No other record is in the queue.
- The record was not submitted while a write was in progress.
- The pipeline picked up its previous record at least `--audit-max-age`
  earlier.

As a result, sequential queries do not wait for a batch. A record submitted
during the write of another record waits for that write, then for a full
`--audit-max-age`, then for its own write.

#### Shutdown

On shutdown, the server stops every listener first. Then it drains the
buffered records in one last group write. After that write, no query surface
can submit again. The drain is bounded at `--audit-max-age` plus five seconds,
and it also ends when `--shutdown-timeout` ends.

A query or an alert evaluation tick that did not stop in time can still try to
submit a record after that write. The record is refused. [Graceful
shutdown](operations/deployment.md#graceful-shutdown) says what an alert rule
does then.

- The write is one object PUT plus one commit record for each tenant in the
  batch, one tenant after the other. The server tries each PUT at most three
  times. Retries that the object-store client makes inside a try come on top.
- If `--audit-max-age` plus five seconds passes first, the drain is given up. A
  warning says that the buffered records are possibly not durable, and the
  shutdown goes on without them.
- If `--shutdown-timeout` ends first, the drain is cut off there. The buffered
  records are possibly not durable, and no warning names them. The shutdown
  counts as an overrun: `ravel_shutdown_drain_overrun_total` goes up, and the
  process logs an ERROR and exits with a non-zero code.
- The drain starts when the background tasks have stopped. The server waits for
  a task that runs long until nine tenths of `--shutdown-timeout` have passed. At
  most a tenth is then left for the drain. That is 2.5 s at the default of
  25 s<!-- pin: server:--shutdown-timeout -->, which is less than the five
  seconds, so a store that does not answer then causes an overrun.
- The final flush of metric metadata runs beside the drain and takes no time
  from it.

Records already written are unaffected. In `required` mode, no response was
released for the buffered records.

#### Query text

`--audit-text` sets how Ravel records the `query.text` attribute.

| `--audit-text` | What Ravel stores |
|---|---|
| `redacted` (default) | A tokenization that keeps the structure of the query. |
| `plaintext` | The query text verbatim. |

Under `redacted`, a `tok_<hex>` token replaces every string literal in a SQL
statement and every label-matcher value in a PromQL expression. Table names,
column names, metric names, label names, operators, keywords, and the
`LIMIT`/`OFFSET` counts stay readable. The same value gives the same token
everywhere. You can therefore correlate a record across queries and surfaces,
and Ravel does not store the value. Tokenization runs before the record
reaches the pipeline, so Ravel writes no verbatim text to the audit object or
to its commit record.

An ES|QL statement is redacted token by token:

- A string literal becomes a quoted `"tok_<hex>"` token.
- Every number other than a `LIMIT` count, such as the `13` in
  `severity_num >= 13`, becomes a quoted token of its text too. This
  includes an interval magnitude, such as the `5` in `5 minutes`: the unit
  word stays readable and the number does not.
- A `LIMIT` count stays readable.
- A comment becomes one space.
- The query of a `PROMQL` command is redacted as a PromQL expression, and
  the value of each of its `name=value` parameters becomes a quoted token.
- Field names, source names such as the pattern after `FROM`, commands,
  functions, operators and keywords stay readable.
- A statement that does not lex becomes one token over the whole text.

For example,

```esql
FROM logs | WHERE service.name == "checkout" AND severity_num >= 13 | LIMIT 100
```

is recorded as follows, where each `tok_…` is the full token of `checkout`
and of `13`:

```esql
FROM logs | WHERE service.name == "tok_…" AND severity_num >= "tok_…" | LIMIT 100
```

The token of `checkout` is the token a SQL statement's `'checkout'` literal
gets under the same key, so an ES|QL record correlates with SQL and PromQL
records.

`plaintext` is an explicit opt-in for a regime that requires the original
text. It puts everything that the query carried into the audit trail for the
whole retention window of that trail. This includes personal data in a
literal or in a matcher value.

#### Token key

The token key comes from `RAVEL_AUDIT_TOKEN_KEY`. The value is 64 hex
characters, for a 32-byte key. Ravel accepts hex only.

- If `RAVEL_AUDIT_TOKEN_KEY` is not set, Ravel derives the key from the
  deployment key that `--tenant-hash-key-file` configures.
- If neither is available, a query-serving process with the audit enabled
  refuses to start under `redacted`. It does not fall back to verbatim text.
- With the audit enabled, an unkeyed deployment (`--tenant-hash-unkeyed`)
  must set `RAVEL_AUDIT_TOKEN_KEY` or pass `--audit-text plaintext`.
- A `gateway` or `maintain` process never reads the key, because it writes no
  query-audit record. Neither does a process under `--audit-mode off`; a key
  set there is accepted and not used, and a query-serving process logs a
  warning about it.

Keep the key for as long as you keep the records tokenized under it. A
different key gives different tokens for the same value. Records written
under a lost key stay readable, but they do not correlate with later records.

The keys of the [receipt](#receipt-attributes) digests are derived from the
same key.

#### Attributes

- `query.language`: the surface that produced the record: `sql`, `esql`, `promql`,
  `labels`, `label_values`, `series`, `analytics`, or `exemplars`. A query
  made through an MCP tool call records `mcp:<tool>` here instead, for example
  `mcp:ravel_query_sql`. The query of an alert rule records `alert:promql` or
  `alert:sql`.
- `query.engine_language` and `query.id`: on the records of an MCP tool call
  and of an alert rule only. `query.engine_language` is the language the query
  engine ran (one of the values above). For a tool call, `query.id` is the
  call's id, the same value as the tool envelope's `ids.query_id`. A tool call
  that runs two queries writes both records under one `query.id`. See the
  [MCP reference](../reference/mcp.md) for which tools are audited. For an
  alert rule, `query.id` is the `rule_id`: one id covers every evaluation of
  the rule, and not one request. A statement that groups by `query.id` must
  group by `query.language` too, because the operator chooses the `rule_id` and
  a rule can keep it when its query changes from PromQL to SQL.
- `query.tenant`: the hex hash of the resolved tenant. The record names the
  tenant that Ravel authenticated, whatever identity the client claimed.
- `query.status`: `ok` or `error`, the outcome of the request, or `attempted`.
- `query.text`: the query text as that surface understands it, in the form
  that `--audit-text` selected. Under `redacted`, Ravel stores a text that it
  cannot parse as a single token over the whole text. The record then shows
  that the query ran, and its content is not stored.
- `query.window_start_ns` and `query.window_end_ns`: the resolved event-time
  range, in the terms that the request of that surface uses. On the record of
  a PromQL query that has a selector they are the window that the engine reads:
  see `query.window.basis` under [Receipt attributes](#receipt-attributes).
- `query.principal.subject` and `query.principal.subject_source`: who the
  caller is, and where that came from (`static_token`, `oidc` or `mtls`).
  Both are absent when no subject is configured for the caller's credential,
  and on the record of an alert rule, which has no caller. They are never
  written empty. A subject comes from a `subject=LABEL` entry on a
  static token or from the claim named by `--oidc-subject-claim`, never from a
  request header the caller chooses. On the mTLS listener it is the value the
  proxy forwards in the header named by `--mtls-subject-header`, recorded
  verbatim with source `mtls`; no other listener reads that header. It goes to
  audit records only, never to a query response.
- The [receipt attributes](#receipt-attributes): what the statement read, spent
  and returned.

`ts_ns` is the request timestamp. `body` is a one-line summary
(`sql query ok`). `severity_text` is `INFO` for `ok` and `ERROR` for `error`,
so you can select failed queries without parsing the map.

The number of records depends on the request:

| Request | Records |
|---|---|
| A query that reaches execution | One. |
| A SQL `CREATE` or `DROP` statement that passes the `ddl` capability check | Two: `attempted` before it touches storage, then `ok` or `error` with its outcome. |
| A DDL statement refused for the capability | One. |
| A request refused before that | None. |
| One evaluation of one alert rule | One. |

These requests are refused before that and write no record:

- A request that fails authentication.
- A body that is not valid JSON.
- A malformed `timeout`, `start` or `end`.
- A query that the fleet-wide admission limit refuses.
- An ES|QL request that carries `params` or an unknown field, or a statement
  that does not parse.

An ES|QL request whose client disconnects before its statement ends writes no
record either: the server writes the record when the statement ends, and the
disconnect drops the statement first.

An absent record therefore does not mean an absent request. To count
statements and not records, leave out the `attempted` rows.

`query.text` holds this text for each surface:

| `query.language` | `query.text` |
|---|---|
| `sql` | The SQL statement. |
| `esql` | The ES&vert;QL statement. |
| `promql`, `analytics` | The PromQL expression. |
| `labels`, `label_values`, `series` | The joined selector list. |
| `exemplars` | The selector. |
| `alert:promql`, `alert:sql` | The query of the rule, a PromQL expression or a SQL statement. |
| `mcp:<tool>` | The text for its `query.engine_language` above, except `mcp:ravel_find_labels`: its selectors as sent, joined by `; ` like the `labels` row, or `{}` with no selector. |

The window attributes hold this range for each surface:

| Surface | Recorded window |
|---|---|
| `sql`, `analytics` | The resolved range of the request. |
| `esql` | The statement's resolved window. A `ROW` statement has none, and neither does one that failed before its window was resolved: the record carries no window attributes. |
| A SQL `CREATE` or `DROP` statement | The statement's clock as both ends on its `attempted` and `ok` records. Its `error` record carries no window attributes. |
| `promql` instant query | The window it reads: the evaluation time, moved back by the 5 minutes that a selector looks back or by its range, and by its `offset`. An `@` puts it at the time it names. With several selectors, the one window that holds what each reads. |
| `promql` range query | The same over all steps: from the start of what the first step reads to the end of what the last step reads. |
| `promql` query with no selector, or one that does not parse | The times it asked for: `(t, t)`, or `(start, end)`. |
| `labels`, `label_values`, `series` | The resolved selector window. |
| `exemplars` | Its own resolved start and end. |
| Flight SQL statement | None: the record carries no window attributes. |
| Alert rule in PromQL | That of a `promql` instant query at the time of the tick. |
| Alert rule in SQL | The window its tables are resolved over: `--alert-sql-lookback`, 5 minutes by default, up to the time of the tick. |

The Flight path consumes the window earlier, when it pins the snapshot, and
the ticket does not carry it. A Flight SQL record says so with
`query.window.basis` `pinned`. On a Flight SQL record from a build that wrote
no such basis, read a `0`/`0` window as "not known at audit time". It is not an
empty window.

#### Alert rule evaluations

The [alert evaluator](alerting.md) runs the query of each rule on every tick.
With the query audit on, it submits one record for each of those queries when
the query ends. After the last query it waits once for all of the records,
before it writes a transition of any rule. A rule that changes no alert has a
record too, and so has a rule whose query failed.

A rule that runs no query has no record. That is so:

- when evaluation is off. A rule has no switch or schedule of its own: every
  rule of a tenant runs on every tick;
- on a replica that does not hold the evaluation lease of the tenant;
- on a tick that ends before it reaches the rule, such as one that could not
  read the alert history;
- for a SQL rule in a server that has no SQL executor.

What a failed write does depends on `--audit-mode`:

- `required`: the rule is refused for this tick. It writes no transition, its
  alerts stay in the state they had, and the next tick runs the query again.
  The refusal counts on `ravel_alert_rules_failed_total`, and `lastError` in
  `/api/v1/rules` is `alert rule refused: the audit record of its query could
  not be written`. One write can hold the records of several rules: when it
  fails, each of those rules is refused, and the other rules of the tick are
  evaluated. While the audit prefix cannot be written, no alert of the tenant
  fires or resolves.
- `best-effort`: the failure is counted on
  `ravel_audit_write_failures_total` and the rule is evaluated. One case
  differs: a submission that panics refuses its rule for the tick, as under
  `required`.

**Volume.** These records do not depend on how often anyone queries. While
one replica holds the lease of a tenant, they are at most, for that tenant:

```text
records per day = rules * 86400 / --alert-eval-interval-secs
```

At the default interval of 60 seconds <!-- pin: server:--alert-eval-interval-secs --> that is 1,440 records per rule per day.
The real number is lower, because the evaluator waits for the interval, plus up
to 10% jitter, after each tick ends. A second replica adds none while the other
holds the lease. The records are on the query-audit shard with every other
query record and expire with them, after `--audit-retention`. At its default of
90 days<!-- pin: server:--audit-retention -->, one rule keeps up to 129,600 records, and 100 rules keep up to
12,960,000. A write is two PUT requests, the data object and its commit record.
Records of one tenant that are queued together share a write, so a tick with
fast queries makes fewer writes than it has rules. When each query takes longer
than a write, each record can still be a write of its own. To lower the volume,
raise the interval or use fewer rules. `query.language` starts with `alert:` on every one of these records, so
a statement over `audit` can leave them out.

**Tick time.** The one wait for the records makes the tick longer, under
`required` and `best-effort` alike, and the evaluator puts no timeout of its
own on it:

- On a healthy store, the wait is the time of the writes that the records still
  need after the last query: the write in progress, then one for each
  `--audit-max-batch` records, and up to `--audit-max-age` more (see
  [Batching](#batching)). It does not grow with each rule.
- On a slow store, each write ends after at most 30 seconds, with its retries.
  One task writes the records of all tenants, one tenant after another. A tick
  also waits for the write in progress and for the writes ahead of its own, and
  each of those has its own 30 seconds.
- The records of a tick are queued together, so the reverse holds too: a tick
  of 1,000 rules can put four or five writes ahead of the record of another
  tenant's query.

The evaluator renews the lease of the tenant only at the start of a tick, so
ticks that become this long can let it expire. `--audit-mode off` avoids the
wait: it writes no record. See
[Time that the query audit adds](alerting.md#time-that-the-query-audit-adds).

#### Receipt attributes

Every `kind = query` record also carries an investigation receipt: what the
statement read, spent and returned. It is more attributes on the same record,
and changes neither when a record is written nor what `required` waits for.

Every value is a string. A reader can always tell "none" from "this server
could not tell":

- A field that the server could not supply is left off the record, and its
  name, without the leading `query.`, is in `query.receipt.unknown`.
- A field that does not apply to the statement is left off and not named.
- Neither is ever written as a zero or as an empty digest. A `0` was counted.

How much of the receipt a record fills in depends on what ran. Every record
has the key id when the server holds a [token key](#token-key), and then also
the fingerprint, unless redaction cannot parse the statement. This table names
what else is unknown:

| Record | `query.window.basis` | `query.cost.basis` | Named unknown |
|---|---|---|---|
| A SQL query that answered: `POST /api/v1/sql`, `GET /api/traces/{trace_id}`, the two `/tempo` trace routes, each statement of `GET /tempo/api/search`, the `/tempo` tag values route, or the SQL that an MCP tool call runs | `request` | `phases` | Nothing. |
| An ES&vert;QL `FROM` statement that answered | `statement` | `phases` | Nothing. |
| An ES&vert;QL `ROW` statement that answered | `none` | `pooled` | `strategy`, `budgets.report` and `budgets.exceeded`. |
| An analytics query that was evaluated | `request` | `phases` | The objects, the erasure state, `budgets.report`, `budgets.exceeded`, and all of `result` but the key id. |
| An analytics query that was evaluated and then refused for partial coverage | `request` | `phases` | The same, without the `result` fields: its state is `none`. |
| An exemplars query that answered | `request` | `pooled` | The same as for an analytics query that was evaluated, and `coverage` and `strategy`. |
| An MCP `ravel_explain_query` call, whether it answered or not | `request` | `pooled` | The objects, the erasure state, `coverage`, both `strategy` fields, `budgets.report` and `budgets.exceeded`. |
| Any query above that failed before it returned a result | As above, and `none` for an ES&vert;QL statement that failed before its window was resolved | `pooled` | The same as for an explain. |
| The `error` record of a SQL `CREATE` or `DROP` | `none` | `pooled`, or unknown when the task that ran the statement died | The same as for an explain. |
| A Flight SQL statement whose stream reached its end | `pinned` | Unknown | The HEAD identity of each table, the cost, both `strategy` fields, `budgets.report`, `budgets.exceeded` and `result.unstable`. |
| A Flight SQL statement whose stream the client dropped, or that failed after its stream started | `pinned` | Unknown | The same, and `coverage`. |
| A Flight SQL statement that failed before it had a stream | `pinned` | Unknown | The same, without `result.unstable`: its result state is `none`. |
| A PromQL instant query that answered: `/api/v1/query`, or `ravel_query_promql` with one time | `read`, or `instant` when the query has no selector | `phases` | `budgets.report` and `budgets.exceeded`. `strategy` when the query has no selector. |
| A PromQL range query that answered: `/api/v1/query_range`, or `ravel_query_promql` over a range | `read`, or `request` when the query has no selector | `phases` | The same. |
| A `labels`, `label_values` or `series` call that answered, `ravel_find_labels` included | `request` | `phases` | The same. |
| Any of these three refused for partial coverage | As above | `phases` | The same. |
| Any of these three that failed before it returned a result | As above, and `instant` or `request` for a PromQL query that is not valid | `pooled` | The objects, the erasure state, `coverage`, `strategy`, `budgets.report` and `budgets.exceeded`. |
| The query of an alert rule in PromQL | As for a PromQL instant query that ended the same way | As there | As there. |
| The query of an alert rule in SQL that answered | `read` | `phases` | Nothing. |
| The query of an alert rule in SQL that failed | `read` | `pooled` | The same as for an explain. |
| An MCP `ravel_describe_data` call whose reads finished and whose answer then failed, such as a later page whose cursor no longer holds | Unknown | Unknown | Every field but `outcome`, `result.state` and `result.rows`, and `refusal` when the outcome is `refused`. |
| Every other record: any other `ravel_describe_data` call that ran, and the `attempted` and `ok` records of a `CREATE` or `DROP` | Unknown | Unknown | Every field. |

A PromQL, `labels`, `label_values` or `series` record names two more fields
unknown in these cases: `objects.remote` when remote clusters were asked (see
[Receipts of a federated query](#receipts-of-a-federated-query)), and
`objects.<table>.head` when two `match[]` selectors of one call read different
HEADs of that table.

Recording `objects.<table>.head` adds no store request and no charge to the
catalog's memory budget: the server computes it from the HEAD that the resolve
already read.

The refusal `row_cap` has no writer yet: today every row or byte cap cuts the
result, and no cap refuses the statement.

A Flight SQL record takes the objects, the erasure state and the budgets from
the ticket that the client redeemed, so it has them whatever way the statement
ended. A statement that the server fans out to workers writes one record, over
the whole set that its ticket pins. A worker writes none for its slice.

| Attribute | Value |
|---|---|
| `query.receipt.version` | `1`. |
| `query.receipt.unknown` | The unknown fields, sorted and joined by `,`. Absent when there are none. |
| `query.fingerprint` | `v1:` and 32 hex characters: a keyed hash of the statement's redacted text with every literal token replaced by `?`. Two statements that differ only in the literals that redaction tokenizes have one fingerprint, under either `--audit-text`. A statement that redaction cannot parse has none, and the field is unknown. |
| `query.window.basis` | Where the two window attributes come from. `request`: the start and end of the request, with its defaults filled in. `instant`: the one evaluation time of the request, in both attributes. `read`: the window that the engine reads for a PromQL query, and not the time or range on the request. It goes from the earliest start to the latest end of the windows of the query's selectors, each of which the lookback, the range, a subquery, `offset` or `@` widened or moved. On the record of an alert rule in SQL it is the lookback that the evaluator resolves the statement's tables over, which no caller asked for. `statement`: the text of the statement. `pinned`: a snapshot pinned earlier. `none`: the statement has no window. The table above has the value that each record takes. A record with `pinned` or `none` carries no window attributes. |
| `query.objects.digest`, `query.objects.count` | The digest of the set of data objects that the statement's resolve returned, over all tables that it names, and how many. For Flight SQL that is the resolve of `GetFlightInfo`, whose set the ticket pins. 64 hex characters, no key. A statement that names no table, such as `SELECT 1`, read no object: its count is `0` and its digest is that of the empty set. An MCP paging cursor over the same statement and snapshot pins the same digest. A later page records the set that its own resolve returned, which equals the pinned set only when the set did not move. When it moved, a `ravel_query_sql` walk ordered by a value computed from other rows, such as a count, is refused: the record carries the moved set, outcome `refused` and refusal `cursor_pin`. A moved set alone does not refuse any other walk or a `ravel_search_logs` page: it is served with the warning `segment set changed since page one`, and the record carries the moved set and outcome `ok`. Unknown for a statement that reads a Parquet table, whose files this set does not cover. For a PromQL, `labels`, `label_values` or `series` query that was also sent to remote clusters, the digest and the count cover the objects of the local cluster only, and `query.receipt.unknown` holds `objects.remote`. |
| `query.objects.<table>.digest`, `query.objects.<table>.count` | The same for one table: `samples`, `logs`, `spans`, `alerts`, `audit` or `exemplars`. Present only for the tables that the statement names. When the server cannot tell which tables those are, `query.receipt.unknown` holds `objects.tables`. |
| `query.objects.<table>.head` | The catalog HEAD that the resolve of this table read: `v`, the HEAD's format version, `:` and the first 32 hex characters of its digest. Each table has its own. The digest leaves out which process folded the HEAD and when, so two folds that publish the same content have one value. `none` when the resolve had no HEAD that it could use. That is one of these cases, and the catalog does not tell them apart: the table has no HEAD, because it is never folded (`alerts` and `audit`) or no fold has published one yet; the HEAD could not be read or decoded, or names another signal; the server found no HEAD a short time ago and has not looked again, so that a table can record `none` for up to `head_cache_ttl` (30 seconds by default) after its first fold; or the window starts after the last hour that the server looks in. A server can answer from a HEAD that it holds in memory, and then records that one. Unknown on every Flight SQL record, because the ticket does not carry it, and in the case of two selectors above. |
| `query.erasure.count` | How many distinct erasure predicates were pending in the snapshot. `0` for a statement that names no table. |
| `query.erasure.digest` | `v1:` and 32 hex characters: a keyed hash of those predicates. For a statement that names no table it is the keyed hash of the empty set. Unknown when the server holds no key, whether or not the statement names a table. |
| `query.coverage`, `query.coverage.skipped` | `complete` or `partial`, and for `partial` how many clusters did not answer. SQL, Flight SQL and ES&vert;QL read one cluster and record `complete` when they answer. Analytics, PromQL, `labels`, `label_values` and `series` record `partial` when a remote cluster was skipped, whether the answer was served with `allow_partial` or refused. |
| `query.strategy` | How the scan was narrowed: `metadata_only`, `selective_indexed`, `exhaustive_scan` or `unclassified`, the value of `stats.io.planClass`. A `labels`, `label_values` or `series` call reads no samples and records `metadata_only`. |
| `query.strategy.count_index` | `outcome=n` pairs for the outputs of a count-index plan, zeros left out. Absent when no such plan ran. |
| `query.budgets.requested` | The budgets that the caller named, before any clamp: `bytes=..,requests=..,segments=..`, with only the named ones present. On an MCP tool call these are the call's own arguments, not the ceilings that the server put in for the ones it left out. Absent when the caller named none, which is every request to `POST /api/v1/sql`, `POST /api/v1/esql`, `POST /api/v1/analytics`, `GET /api/v1/query_exemplars`, `GET /api/traces/{trace_id}`, the two `/tempo` trace routes and the `/tempo` tag values route, the first statement of `GET /tempo/api/search`, every PromQL, `labels`, `label_values` and `series` request over HTTP, every Flight SQL statement, and every alert rule. On the later statements of a search, the caller named none either: `bytes` and `requests` are what the statements before it left of the server's budgets. |
| `query.budgets.enforced` | The three budgets that the statement ran under. A limit is a number or `unlimited`. Absent, and not named unknown, when none of the three applies: on an ES&vert;QL `ROW` statement and on the `error` record of a `CREATE` or `DROP`. An exemplars record has no `bytes`, because an exemplars read does not check that budget. The logs statement of `ravel_get_trace` runs under what the span lookup left of the call's budgets. |
| `query.budgets.report` | The report-only I/O budgets that have a limit, as `name=limit` pairs. They refuse nothing. |
| `query.budgets.exceeded` | The report-only budgets that the statement went past. An empty value says that all were checked and none was passed. |
| `query.cost.basis` | `phases` when the server has the cost of each phase. `pooled`, one total, only when it has no split by phase. An answer refused after its run keeps `phases`. The table above has the value that each record takes. |
| `query.cost.<phase>` | `get=..,list=..,head=..,wire_bytes=..,retried=..,retried_wire_bytes=..` for each of `resolve`, `plan`, `probe`, `scan`, `keyIndex` and `fetch`. The first three count store requests. `wire_bytes` counts GET response bytes as transferred. Every attempt is included, and the two `retried` figures are the share of discarded attempts. |
| `query.cost.total` | Under `pooled` only: `get=..,list=..,head=..,wire_bytes=..` over all phases and attempts. For a `CREATE` or `DROP` this leaves out the PUT requests, and the DELETE of the probe object that a `CREATE` writes: a receipt has a figure for neither. The read of the tenant's configuration that finds its typed attribute columns is in neither this nor a phase. |
| `query.outcome` | `ok`, `error`, `refused`, `timeout` or `canceled`. `query.status` keeps its meaning: it is `error` for each of the last four. A Flight SQL statement records `timeout` when its deadline passes while the server produces the first batch, and `error` when the deadline passes midway through its stream or before the client redeems the ticket. |
| `query.refusal` | With `refused`: `partial_coverage`, `budget_bytes`, `budget_requests`, `budget_segments`, `row_cap`, `cursor_pin`, `capability` or `admission`. `partial_coverage` is an analytics, PromQL, `labels`, `label_values` or `series` query with a skipped cluster whose request did not set `allow_partial`. `row_cap` is an answer refused over a row or byte cap. `cursor_pin` is a later page of `ravel_query_sql` or `ravel_search_logs` refused after its statement ran, because its cursor no longer holds: the object set moved under a walk that needs it unchanged, an erasure or a change to the typed attribute columns came after page one, or the cursor expired while the statement ran. It is also a later page of `ravel_describe_data` refused after its catalog read, because an erasure on its signal or a change to the typed attribute columns came after page one, or because the column or key that it resumes after is no longer listed. A moved object set does not refuse that tool. A cursor that has already expired when the call arrives is refused before the catalog read, and the call writes no record. `capability` and `admission` are recorded for a `CREATE` or `DROP`; any other query that the admission limit refuses writes no record. A statement refused over a budget with no code here, such as memory, records `refused` and names `refusal` unknown. So does a byte or request budget refusal from a scan of `samples`, `logs`, `spans`, `alerts`, `audit` or `exemplars` that reaches the server wrapped in a shared plan error (a plan with a repartition or a shared join build side), which loses the budget's kind on the way. A Parquet table scan keeps it. |
| `query.result.state` | `complete`: the caller got every row and the digest covers them. `truncated`: a row cap cut the result, an MCP response dropped rows, a `ravel_query_sql` or `ravel_search_logs` call failed after its statement ran, or the answer of a `ravel_describe_data` call failed after its reads finished. `truncated_digest`: the digest stops at its own cap of 1,000,000 rows, before the last row that the caller got; it is recorded in place of `truncated` when both apply. `incomplete`: a Flight SQL stream started and did not reach its end, because the client dropped it or the statement failed. It is recorded in place of `no_key` and `truncated_digest`. `no_key`: the server holds no key. `none`: the statement failed, a query was refused for partial coverage, `ravel_explain_query` only explained the statement, or a `labels`, `label_values` or `series` call read metadata and not data. |
| `query.result.rows` | The rows that the caller got. Under `incomplete`, the rows that the server had passed to its encoder, of which the last batch may not have reached the client. For PromQL, the samples: one for each series and step of a range query, and one for each series of an instant query. A scalar or string of an instant query is one row. An instant query that returns a matrix, such as `up[5m]`, has one row for each raw sample in the range. |
| `query.result.digest.rows` | The rows that the digest covers. Fewer than `query.result.rows` under `truncated_digest`, and more when an MCP response dropped rows or the call failed after the statement returned some. |
| `query.result.digest` | `v1:` and 64 hex characters. See [The result digest](#the-result-digest). |
| `query.result.unstable` | Why a repeat run over the same objects may give another digest, joined by `,`: `float_aggregate`, `order_dependent_aggregate`, `order_dependent_window`, `unordered_limit`. Absent when no rule applies. See [The result digest](#the-result-digest). |
| `query.result.key_id` | 8 hex characters that name the receipt keys. |

Outside Flight SQL, a statement that failed as it ran returned neither its
snapshot nor its cost by phase, so its record names the objects, the erasure state, the coverage and the
strategy unknown, and its cost is one total: what it had spent when it ended. An
answer refused after the run is different. The run returned its cost by phase,
and the record keeps it.

A PromQL, `labels`, `label_values` or `series` query that skipped a cluster
without consent is answered with a 503. Its record says `query.status` `error`,
`query.outcome` `refused` and `query.refusal` `partial_coverage`. A build before
this one wrote `ok` there, so a search of older records for refused queries
misses them.

The record of an analytics query is written when its evaluation ends and before
the analysis runs. A query that then matches too many series, or whose
operation fails, is answered with an error and has a record that says `ok`.

The receipt keys are derived from the [token key](#token-key), whatever
`--audit-text` says, and each tenant has its own. Under `plaintext` with no
token key, or with a `RAVEL_AUDIT_TOKEN_KEY` that is not 64 hex characters,
the server logs a warning and starts. Its records say `no_key` and name the
result digest, the fingerprint, the erasure digest and the key id unknown.
Ravel writes no unkeyed digest in their place, because a plain hash of a small
result, such as one count, can be recovered by guessing.

A digest is evidence about a set or a result that you already hold. It holds
neither the object list, the predicates nor the rows. A small result can still
be guessed and checked, as the next section says.

#### Receipts of a federated query

`query.objects.*` and `query.erasure.*` describe the cluster that wrote the
record, and only that one. A remote cluster resolves its own snapshot and does
not report it. When a PromQL, `labels`, `label_values` or `series` query was
also sent to remote clusters, `query.receipt.unknown` holds `objects.remote`,
whether they answered or not. `query.objects.digest` then covers less than the
answer was made from. `query.coverage.skipped` counts the clusters that did not
answer.

A record without `objects.remote` was answered from this cluster alone. That is
so for a query over `ravel_log_lines` or `ravel_log_bytes` only, which no remote
is asked for. On a record that names `objects.digest` unknown it says nothing.

#### What the receipt keys protect

The keys protect a small result from someone who can read the bucket and does
not hold the token key. That reader cannot compute the digest of a guess.

**They do not protect a result from its own tenant.** A principal that can run
SQL for the tenant and read its `audit` table can test a guess:

1. Run `SELECT 'guess' AS same_name`, with the column name and type of the
   recorded statement.
2. Read `query.result.digest` on the record of that statement.
3. Compare it with the digest on the old record. Both are made under the one
   key of the tenant, so equal digests confirm the guess.

The `tok_<hex>` tokens in `query.text` have the same property for a literal.
Ravel does not prevent this.

**An erasure does not close it.** Erasing a subject rewrites metrics, logs and
spans. It does not rewrite the digests on audit records that exist. A value
that a statement returned and that was erased later stays confirmable against
the old record for as long as Ravel keeps that record: the query-audit
retention, `--audit-retention`, by default 90 days<!-- pin: server:--audit-retention -->, and forever at `0`.
The same holds for a holder of the token key who can read the bucket.

#### The result digest

`query.result.digest` is a keyed BLAKE3 digest of the rows that the statement
returned, after any row cap. It covers at most the first 1,000,000 rows, in the
order the statement returned them. Past that cap `query.result.state` is
`truncated_digest`, and `query.result.digest.rows` says how many rows the
digest covers.

An MCP tool can drop rows after the statement ran: to fit its response to a
byte limit, or to hold back a group of rows equal under its order that one page
does not hold whole. The digest still covers the rows that the statement
returned, which `query.result.digest.rows` counts. For `ravel_query_sql` and
`ravel_search_logs` the state is then `truncated` and `query.result.rows` is
what the response carries. When a call to one of the two fails after its
statement ran, the caller gets no rows, and the record says `truncated` with
`query.result.rows` at `0`. Its `query.outcome` is `refused` for a later page
whose cursor no longer holds, and `error` for a result that JSON has no form
for. A later page of `ravel_describe_data` refused after its catalog read
records the same status, outcome, state and `0` rows, and no digest, because
that tool runs no statement. `ravel_get_trace` submits each of its records as
the statement ends, so its logs record describes the rows before the tool cuts
them. `ravel_query_promql` submits its record as the query ends too: a call that
then drops series or samples, or fails, still has a record that says `ok` and
`complete` with the rows of the query.

Over HTTP the record is submitted before the response is encoded, because the
response reports the time that took. A result that the server then cannot
encode, such as one with a column type that JSON has no form for, has a record
that says `ok` with a digest while the client gets an error. `ravel_get_trace`
submits its records at the same point. `ravel_query_sql` and
`ravel_search_logs` submit theirs once the answer is built, so a result that
they cannot encode has a record that says `error`.

What it does and does not say:

- The same rows give the same digest in any order, and whatever batches or
  Arrow layout they arrived in. **It does not attest row order**: two results
  that differ only in `ORDER BY` have one digest.
- A repeated row counts each time. Column names, column order and column types
  are part of the digest.
- A mismatch on a record with `query.result.unstable` is not evidence of
  tampering. The rules read the whole plan, subqueries included, so a function
  used only in a filter, a cast or a sort counts too. They mark more
  statements than can really differ. The reasons are:
  - `float_aggregate`: an aggregate or window function returns a float, whose
    value can depend on the order partitions merge in. An `avg` over integers
    is marked because its output type is a float.
  - `order_dependent_aggregate`: an aggregate such as `array_agg`,
    `string_agg`, `first_value` or `last_value` has no `ORDER BY` that names
    each of its arguments. No statement that this server accepts has one
    today.
  - `order_dependent_window`: a window function such as `row_number` or `rank`
    runs over an order that can leave ties. The order leaves none only when
    `ORDER BY` and `PARTITION BY` together name every column of the rows that
    the window reads. A `count`, `sum`, `min`, `max` or `avg` over whole
    partitions reads no order and is not marked by this rule.
  - `unordered_limit`: the statement has a `LIMIT`, or met a row cap, with no
    total order. A `LIMIT` is marked whether or not it cut any rows. An order
    is total only when the `ORDER BY` names every column of the rows it sorts.
    A digest that stopped at its own cap is marked too when the result has no
    total order.
- The absence of `query.result.unstable` says that no rule applied, unless
  `query.receipt.unknown` names `result.unstable`. A Flight SQL record names it
  whenever it has a result: the rules did not run. A mismatch
  is still not by itself proof of tampering when the statement calls `now()`,
  `random()` or another function whose value changes between runs. No rule
  looks for those.
- A `UNION` or run-end-encoded Arrow column has no encoding. Such a result has
  its state and row count, and names `result.digest` unknown.

##### The digest of a PromQL result

A PromQL result is digested as a table with one row for each sample and these
four columns, in this order:

| Column | Type | Value |
|---|---|---|
| `labels` | map of string to string | The labels of the series, `__name__` included, sorted by name. NULL for the scalar or string of an instant query. Empty for the one series in which a range query repeats a scalar or string over its steps. |
| `timestamp` | timestamp in nanoseconds, no zone | The time of the sample. |
| `value` | 64-bit float | The value, by its bit pattern. NULL on a histogram sample. The type is string for a query whose result is a string. |
| `histogram` | struct | NULL on a float sample. Otherwise `scale` (32-bit integer), `zero_threshold`, `zero_count`, `count` and `sum` (64-bit floats), `positive_spans` and `negative_spans` (lists of a struct of `offset`, a signed, and `length`, an unsigned 32-bit integer), then `positive_buckets`, `negative_buckets` and `custom_values` (lists of 64-bit floats). |

`sort(up)` and `sort_desc(up)` therefore have one digest. `query.result.unstable`
is `float_aggregate` when any part of the expression folds several samples into
one float: an aggregation operator such as `sum`, a function of a range such as
`rate`, `histogram_quantile` or `histogram_fraction`. Like the SQL rules it
marks more queries than can really differ, `count` among them. A bare selector,
and arithmetic or a function on single samples, is not marked.

##### Recompute a digest

To recompute a digest you need the token key and the result as typed values,
for example the Arrow IPC form of the response:

1. `K = derive_key("ravel audit receipt result digest v1", token key)`, with
   BLAKE3 in derive-key mode. The tenant's key is `T = keyed_hash(K, tenant
   hash)` over the 16 bytes of the tenant hash. `query.result.key_id` is the
   first 4 bytes of `derive_key("ravel audit receipt key id v1", token key)`.
2. The header is the column count, then each column's name behind its byte
   length and its type tag. Counts and lengths here and below are `u32`, and
   every integer is little-endian.
3. A row is its cells in column order. A cell is one byte, `0` for NULL and
   `1` for a value, and then for a value:
   - an integer, decimal, date, time, timestamp, duration or interval: its
     bytes at its own width. An interval's parts are in the order months,
     days, then milliseconds or nanoseconds;
   - a boolean: one byte, `0` or `1`;
   - a float: its bit pattern, so `-0.0` and each NaN payload are distinct;
   - a string or byte string: its byte length, then its bytes;
   - a list: its element count, then each element as a cell;
   - a map: its entry count, then a key cell and a value cell per entry, in
     stored order;
   - a struct: its fields as cells.
4. `S` is the sum of `keyed_hash(T, row)` over all rows, each hash read as a
   256-bit little-endian integer, modulo 2^256.
5. The digest is `keyed_hash(T, "v1" || keyed_hash(T, header) || row count as
   u64 || S)`.

A type tag is one byte and its parameters. A dictionary column has the tag of
its values, and a view or large-offset column the tag of the plain type.

| Tag | Type | Parameters |
|---|---|---|
| 0, 1 | null, boolean | |
| 2 to 5 | signed integers of 8, 16, 32, 64 bits | |
| 6 to 9 | unsigned integers of 8, 16, 32, 64 bits | |
| 10 to 12 | floats of 16, 32, 64 bits | |
| 13 | decimal | width in bytes, precision, scale: one byte each |
| 14, 15 | `Date32`, `Date64` | |
| 16, 17 | `Time32`, `Time64` | unit |
| 18 | timestamp | unit, then `0`, or `1` and the zone behind its length |
| 19 | duration | unit |
| 20 to 22 | interval: year-month, day-time, month-day-nano | |
| 23, 24 | string, byte string | |
| 25 | list | the element's tag |
| 26 | map | the key's tag, the value's tag |
| 27 | struct | the field count, then each field's name behind its length and its tag |

A unit is one byte: `0` second, `1` millisecond, `2` microsecond, `3`
nanosecond.

The object-set digest is unkeyed: BLAKE3 in derive-key mode, with the context
`ravel-sql resolved segment set v1`, over the distinct data-object keys in
byte order, each behind its `u32` byte length.

### `kind = legal_hold`

Ravel writes one record for every hold set and every hold cleared. A hold is
not a mutable flag. A set and a clear each append a new record. Ravel derives
the current hold state for each scope from these records. The record with the
greatest `ts_ns` wins, and a tie resolves to `set`.

Attributes:

- `hold.op`: `set` or `clear`.
- `hold.scope`: one object-key prefix that the hold covers. A whole tenant is
  one prefix. A hold on a single shard takes three records, because the data,
  the commit records, and the compacted objects of a shard are under three
  sibling prefixes.
- `hold.reason`: optional free text on a set.

`ts_ns` is the set-at or cleared-at time. `body` restates the operation and
the scope. `severity_text` is `INFO`.

### `kind = reshard`

Ravel writes one record for every shard-count change applied to a signal of a
tenant. A reshard decides where the future data of that signal lands.

Attributes:

- `reshard.signal`: the signal that was resharded.
- `reshard.from_shard_count` and `reshard.to_shard_count`: the counts before and
  after.
- `reshard.generation`: the provisioning generation the change created.
- `reshard.activation_hour`: the hour from which the new count applies.

`severity_text` is `INFO`, and `body` restates the change in one line.

### `kind = agents_reconcile` and `kind = agents_destroy`

Ravel Agents writes one record for each reconcile decision that changes an
effect and for each destroy that tombstones an agent. A repeat that changes
nothing writes no record. Both are written before the change, in the same
audit pipeline as the other kinds, so in `required` mode a refused write
refuses the call.

Attributes on both:

- `agents.tenant`: the tenant hash of the agent.
- `agents.principal.tenant` and `agents.principal.capabilities`: the caller's
  tenant and its capabilities, comma-separated.
- `agents.principal.subject` and `agents.principal.subject_source`: who the
  caller is, and where that came from (`static_token`, `oidc` or `mtls`).
  Both are omitted when the caller's credential carries no subject. A subject
  comes from a `subject=LABEL` entry on a static token or from the claim named
  by `--oidc-subject-claim`, never from a request header the caller chooses.
  The tenant reads these records through the `audit` table, so a subject is
  written where the tenant can read it.

`agents_reconcile` also carries `agents.effect`, `agents.attempt` and
`agents.decision` (`record_result` or `retry`); its `body` names the decision.
`agents_destroy` also carries `agents.agent_id`, `agents.incarnation`, and the
counts of what the tombstone left behind: `agents.abandoned.inputs`,
`agents.abandoned.active_turn`, `agents.abandoned.effects_in_doubt`,
`agents.abandoned.effects_authorized` and `agents.abandoned.timers_scheduled`.
These counts are the ones the route read before the write; the destroy
response carries the counts of the state it was applied to. `severity_text` is
`INFO` for both.

## Writers and storage

Only Ravel writes audit records. No ingest path accepts one. A record
therefore shows that a Ravel process took the action, and a client cannot
arrange for a record to be absent.

The records are under the audit prefix of the tenant, on two shards with
different retention:

- Legal-hold and reshard records are on the first shard. Nothing deletes it, for
  any role, so a hold record cannot be destroyed and the control-plane trail is
  complete for the life of the tenant.
- Query-audit records are on the second shard, which the maintain process
  compacts and age-sweeps on a 90-day window.

A tenant can therefore read 90 days of query audit, and every legal-hold and
reshard record ever written. The two shards are disjoint key paths. The access
policies behind that split are in
[operations/configuration.md](operations/configuration.md).

An `audit` query always scans both shards, whatever the shard count of the
deployment. A `--shards 1` process therefore still lists the query-audit
shard.

## The `audit` table

`audit` is one of the six signal tables that the SQL surface serves
(`samples`, `logs`, `spans`, `alerts`, `audit`, `exemplars`), on
`POST /api/v1/sql` and on Flight SQL.
`POST /api/v1/sql` and Flight SQL can join `audit` with the other five
tables, each read from its own snapshot. A `min_commit_token` on such a join
is qualified with the table it bounds (`audit:<token>`), and the join's
memory ceiling is best-effort. See the [query guide](query.md) for the terms
of a join.

The table has no kind-specific column. Everything specific to a kind is in the
`attrs` map.

| column          | type              | notes                                        |
|-----------------|-------------------|----------------------------------------------|
| `ts_ns`         | `Timestamp(ns)`   | the event time of the audited action          |
| `severity_text` | `Utf8`            | `INFO`, or `ERROR` on a failed statement      |
| `body`          | `Utf8`            | one-line summary of the record                |
| `attrs`         | `Map(Utf8, Utf8)` | `kind` plus that kind's attributes            |

Read one attribute with a subscript: `attrs['kind']`, `attrs['query.status']`,
`attrs['hold.scope']`.

### Which predicates prune

Only a `ts_ns` range prunes. Always give an `audit` query a time window.

Comparisons of `ts_ns` against a literal timestamp (`>=`, `>`, `<`, `<=`, `=`,
and `BETWEEN`) combine into one window that prunes objects and blocks. The
comparisons must be top-level `AND` conjuncts. An `OR` inside a conjunct
removes that conjunct from pruning.

Every other predicate prunes nothing, and Ravel evaluates it above the scan.
This includes every `attrs['k'] = 'v'` subscript. The attribute predicates
filter the result but do not bound the read. Pruning is widen-only: it decides
how much Ravel reads, and never which rows come back.

### Worked queries

The first two queries read `kind = query` records, which every query surface
writes. The legal-hold query reads records that the maintenance process writes
directly.

Every statement your tenant ran in one hour, newest first. The query leaves
out the `attempted` record of a DDL statement, so each statement appears once,
with its outcome:

```sql
SELECT ts_ns,
       attrs['query.status'] AS status,
       attrs['query.text'] AS statement
FROM audit
WHERE attrs['kind'] = 'query'
  AND attrs['query.status'] <> 'attempted'
  AND ts_ns >= TIMESTAMP '2026-08-19T09:00:00'
  AND ts_ns <  TIMESTAMP '2026-08-19T10:00:00'
ORDER BY ts_ns DESC;
```

Every failed statement in a day:

```sql
SELECT ts_ns, attrs['query.text'] AS statement
FROM audit
WHERE attrs['kind'] = 'query'
  AND attrs['query.status'] = 'error'
  AND ts_ns >= TIMESTAMP '2026-08-19T00:00:00'
  AND ts_ns <  TIMESTAMP '2026-08-20T00:00:00'
ORDER BY ts_ns;
```

`severity_text = 'ERROR'` selects the same rows and does not read the map. Use
it when a query returns many rows.

Every legal-hold change, with the scope it covered:

```sql
SELECT ts_ns,
       attrs['hold.op'] AS op,
       attrs['hold.scope'] AS scope,
       attrs['hold.reason'] AS reason
FROM audit
WHERE attrs['kind'] = 'legal_hold'
  AND ts_ns >= TIMESTAMP '2026-01-01T00:00:00'
ORDER BY ts_ns;
```

Every reshard, oldest first:

```sql
SELECT ts_ns,
       attrs['reshard.signal'] AS signal,
       attrs['reshard.from_shard_count'] AS from_count,
       attrs['reshard.to_shard_count'] AS to_count,
       attrs['reshard.activation_hour'] AS activation_hour
FROM audit
WHERE attrs['kind'] = 'reshard'
  AND ts_ns >= TIMESTAMP '2026-01-01T00:00:00'
ORDER BY ts_ns;
```

## Reading the audit trail is audited

A query over `audit` is a SQL statement, so with the query audit enabled it
submits one more query-audit record. The statement that you ran appears in the next `audit` query that you
run. An investigation that reads the trail repeatedly adds one record per
read. This behavior is intended.

## Tenancy

An `audit` query reads the records of its own tenant and cannot reach the
records of another tenant, because resolution is per tenant hash.
`attrs['query.tenant']` on a record is the hash of the tenant that Ravel
resolved for the audited request. This is the same tenant that reads the
record back.

The write side keeps the same separation. One process serves every tenant
that it authenticates, and one group-commit pipeline writes their query-audit
records. Each record carries its tenant. The tenant is not fixed when the
pipeline starts. A write groups the records by tenant and stores each group
under the audit prefix of that tenant. A deployment with no static tenant
list, which is the usual OIDC and mTLS case, routes the same way.

The pipeline refuses a batch that mixes tenants. It does not store that batch
under one of them.

## Cost

The receipt of a SQL or PromQL record digests the rows the statement returns,
once and up to 1,000,000 of them, before the response is released. It keeps no
row in memory beyond the result itself. The digest is made after the request
deadline stops applying, so the row cap is what bounds its time. The response
includes that time in `stats.timings.auditMs` for SQL and in
`stats.timings.stages.auditMs` for PromQL. Flight SQL instead digests each
batch during the stream, under the ticket's deadline. The receipt resolves and
fetches nothing.

An `audit` query reads through the same fetcher as a `logs` query. The same
RAM tier and disk tier cache its bytes, and the same funnel accounts for
them.

Audit records are not folded into the catalog. A query therefore lists the
audit commit records of the tenant for its window on every call. This is one
bounded listing per shard, on top of whatever the query-audit shard's own
compaction has already merged.

## Background

- The two signals and their record format:
  [ADR-0040](../adrs/0040-alerts-and-audit-signals.md).
- The custody rules that require a query-audit and legal-hold trail:
  [ADR-0042](../adrs/0042-compliance-custody.md) and
  [ADR-0062](../adrs/0062-encryption-posture-and-evidential-audit.md).
- The SQL tables over both signals, and the read-side shard floor that keeps
  an `audit` scan complete:
  [ADR-1101](../adrs/1101-alerts-and-audit-sql-tables.md).
