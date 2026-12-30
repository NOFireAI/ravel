# ADR-1101: Register the `alerts` and `audit` SQL tables

Status: Accepted (2026-09-03)

Amends: none
Amended-by: ADR-2904, ADR-5060

## Context

Every alert state transition and every audited query is written to object
storage as an immutable RLOG record under its own signal prefix (`a` for
`Signal::Alerts`, `u` for `Signal::Audit`, ADR-0040). ADR-0043 decision 7
said those records would be readable through two SQL tables built on the
`logs` table's provider, pushdown, and scan pattern. The tables were built:
`AlertsTableProvider` and `AuditTableProvider` in `crates/ravel-sql`, each
with a schema module, a widen-only pushdown extractor, a scan leaf that
fetches through the accounted, tenant-checked `LogSegmentFetcher` funnel,
erasure filtering, a Flight distributed-plan sibling, and passing provider
tests.

No production path constructs either provider. `SessionTable` has three
variants, `build_session` registers exactly the one table a query targets,
chosen from those three, and the executor's `target_signal` maps a `FROM`
clause onto `samples`, `logs`, or `spans` only.
A query that names `alerts` or `audit` falls into the "no real table"
default, resolves a metrics snapshot, and fails at planning with a
table-not-found error. README.md, docs/README.md, docs/guides/alerting.md,
docs/guides/caching.md, and docs/reference/http-api.md all state the gap out
loud. Issue #128 describes it.

This is the same shape the `spans` table had before commit 7f25d0fb: a
provider, a scan, and a fetcher, all tested in isolation, none reachable.
That commit is the precedent this ADR follows.

A second gap sits under the first. The writers pin their shards by constant:
alerts on shard 0 (`ALERT_SHARD`, `services/ravel-server/src/alerting.rs`),
legal-hold audit records on shard 0 (`AUDIT_HOLD_SHARD`) and query-audit
records on shard 1 (`QUERY_AUDIT_SHARD`, both in `crates/ravel-maintain`).
`Catalog::resolve` derives its scan set from the (tenant, signal)
shard-generation history (ADR-0052 section 4), and for a signal with no
provisioning record that is the implicit generation 0 at the process
`--shards` value. `ravel-cli provision adopt` provisions metrics, logs, and
spans only, so alerts and audit always take that implicit path. On a
`--shards 1` deployment, an `audit` query would list shard 0, find the
legal-hold records, and never list the query-audit shard: an exact-looking,
silently incomplete answer. Registering the table without closing this
would ship a correctness bug behind a feature.

Nothing here touches a frozen format. The RLOG layout, the object key
layout, the `Signal` enum's variants and prefixes, and the commit record are
unchanged. The format-change procedure does not apply.

## Decision

1. **Register `alerts` and `audit` as the fourth and fifth SQL tables**,
   by extending the spans wiring one arm at a time rather than adding a
   mechanism:
   - `crates/ravel-sql/src/session.rs`: `ALERTS_TABLE = "alerts"`,
     `AUDIT_TABLE = "audit"`, `SessionTable::Alerts(Arc<AlertsTableProvider>)`
     and `SessionTable::Audit(Arc<AuditTableProvider>)`. `build_session`
     registers exactly the one table the query targets, as it does today
     (ADR-2904 has it register every table the statement names; see the
     ADR-2904 amendment at the end of this file). Neither table registers a
     scalar UDF: every predicate their pushdown
     extractors accept is a plain column comparison or an `attrs['k']`
     subscript, which the map-field planner already serves.
   - `crates/ravel-sql/src/executor.rs`: `TargetSignal::Alerts` and
     `TargetSignal::Audit`, mapped to `Signal::Alerts` and `Signal::Audit`.
     `target_signal` counts five names; naming two or more of
     {`samples`, `logs`, `spans`, `alerts`, `audit`} is `CrossSignalQuery`,
     rejected before any catalog listing (ADR-2904 replaces this rejection;
     see the ADR-2904 amendment at the end of this file). The "no real table" default stays
     `Metrics`. Both plan arms construct their provider over the resolved
     snapshot with the query's `tenant_hash`, the executor's existing
     `log_fetcher` (the same `LogSegmentFetcher`, cache attached, that the
     `logs` table reads through), and the query's `QueryAccounting`.
     `empty_snapshot_table` gains the same two arms. The postings
     `__name__` filter stays metrics-only. Cost estimation reuses
     `estimate_logs_cost`: the fetch funnel is identical, so the estimate
     is identical, and a renamed copy would only invite drift.
   - Both transports close through the shared `plan_pinned`, so
     `POST /api/v1/sql` and Flight SQL gain the tables from one change.
   - Row contract: `alerts` exposes raw history, one row per state
     transition, never a folded "current state" row. Beside the promoted
     fields, the table carries each record's write identity as three
     non-null columns stamped from the commit record of the object it was
     read from: `writer_id` (Utf8, the evaluator's uuid), `writer_epoch`
     (UInt64), and `writer_seq` (UInt64). The evaluator's own fold orders
     records by `(ts_ns, epoch, seq)` because two evaluators can overlap
     briefly at a lease handover and write the same `alert_id` at the same
     `ts_ns`; the table exposes the same keys plus `writer_id`, so a SQL
     fold has a total order and can never return two "current" rows for
     one alert. Current state is a query over that history: the row that
     sorts first per `alert_id` under `ts_ns DESC, writer_epoch DESC,
     writer_seq DESC, writer_id DESC`, which carries that transition's
     `state`, `generation`, labels, and annotations together:
     `SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY alert_id
     ORDER BY ts_ns DESC, writer_epoch DESC, writer_seq DESC, writer_id
     DESC) AS rn FROM alerts) WHERE rn = 1` (`row_number` is an admitted
     window function). A rule that reads `SELECT * FROM alerts`
     (alerts-on-alerts, ADR-0043) sees every transition, which is what the
     generation guard in ADR-0040 decision 4 counts over. `audit` likewise
     exposes one row per record.
   - `crates/ravel-sql/src/flight/metadata.rs`: `CommandGetTables` lists
     all five registered tables with their public schemas. This is static
     catalog metadata built from the five schema functions
     (`public_schema`, `logs_schema`, `spans_schema`, `alerts_schema`,
     `audit_schema`), independent of the per-query session, which still
     registers exactly one table (every named table since ADR-2904). It
     lists only `samples` today, which
     under-reports `logs` and `spans` as well; the Flight surface should
     discover what it can query.

2. **A read-side shard floor for fixed-shard signals.** `Signal` gains
   `pub const fn fixed_read_shards(self) -> u32`: `Alerts => 1`,
   `Audit => 2`, every other signal `0`. `ravel-catalog`'s three scan-set
   derivations (`resolve_fanout`'s crossover decision,
   `list_window_by_prefix`, and `list_window_bounded`) take the maximum of
   `max_scan_count_over_range(..)` and that floor, through one helper in
   `provisioning.rs` so the three cannot disagree. The writer constants
   pin themselves to the floor with compile-time assertions
   (`const _: () = assert!(QUERY_AUDIT_SHARD < Signal::Audit.fixed_read_shards())`
   and the same for `AUDIT_HOLD_SHARD` and `ALERT_SHARD`), so moving a
   writer to a shard the reader would not scan fails the build rather
   than the query. The floor is a floor, never a cap: a provisioning
   record or `--shards` above it widens the scan exactly as today, so
   spreading a writer across more shards later changes nothing on the
   read side.

3. **Documentation moves in the same change as the code.** README.md
   ("What it does not do", "Who should wait", the support matrix rows, and
   the registered-tables sentences), docs/README.md, docs/guides/alerting.md
   (the bold paragraph becomes a section on querying alert history, with a
   fold-to-current-state example), docs/guides/query.md (five tables, the
   `alerts` and `audit` column lists, and the note that a query over `audit`
   is itself audited), a new docs/guides/audit.md (what is recorded, the
   attribute conventions of the `query` and `legal_hold` kinds, the two
   shards and their retention, worked queries), docs/reference/http-api.md,
   docs/guides/caching.md (alert and audit reads are cached like logs, since
   they share the fetcher), docs/guides/traces.md, docs/query-engine.md,
   docs/explorer/map.js, CHANGELOG.md, and PROGRESS.md. Decision 2 also
   notes the floor in docs/catalog-and-mvcc.md beside the scan-set rule.

### Data flow after this ADR

```mermaid
flowchart LR
    subgraph writers["Writers (unchanged)"]
        AE["AlertEvaluator\nshard 0"] -->|"RLOG + commit record"| A["t/&lt;tenant&gt;/a/..."]
        QA["QueryAuditSink\nshard 1"] -->|"RLOG + commit record"| U["t/&lt;tenant&gt;/u/..."]
        LH["legal hold\nshard 0"] -->|"RLOG + commit record"| U
    end

    subgraph readers["SQL surface"]
        H["POST /api/v1/sql"] --> X["SqlExecutor\ntarget_signal: five names"]
        F["Flight SQL\nGetTables lists five"] --> X
        X -->|"Signal::Alerts / Signal::Audit"| R["Catalog::resolve\nscan set = max(history, fixed_read_shards)"]
        R --> A
        R --> U
        X -->|"log_fetcher, accounting"| P["AlertsTableProvider\nAuditTableProvider"]
        P --> S["AlertsScanExec / AuditScanExec\nfetch_accounted_with_tenant"]
        S --> A
        S --> U
    end
```

## Rejected alternatives

- **A dedicated HTTP endpoint for alert history** (`/api/v1/alerts`).
  Rejected: ADR-0033 chose one SQL endpoint with per-table routing from the
  `FROM` clause so that no new signal needs a new protocol, and ADR-0043
  decision 7 already committed alert history to that surface. A second
  endpoint would duplicate auth, window handling, admission, accounting,
  and audit for one table, and would leave Flight SQL without it. The path
  now serves current alert state, not history (see the #2665 amendment
  below); this rejection of a history endpoint stands.
- **Exposing alert history through PromQL** (an `ALERTS` series in the
  Prometheus style). Rejected: alert records carry a free-text body, an
  arbitrary label map, and annotations, and are fold-to-latest by
  `alert_id`; that is a row shape, not a sample shape. The `alerts` table
  answers "current state per alert" with the fold query in decision 1,
  which PromQL cannot express over a non-numeric record.
- **Capping the audit scan set at the two fixed shards** instead of
  flooring it. Rejected: a cap hides data the moment a writer spreads
  across more shards, and the provider docs already say the provider must
  never bake a shard number in. On a `--shards 1` deployment the floor adds
  one LIST per `audit` query, the LIST that reaches the query-audit shard
  and returns its records; on any wider deployment it adds nothing. It can
  never omit a record.
- **Provisioning the alerts and audit signals** (extend `provision adopt`
  to write records for them at their fixed counts) instead of a floor.
  Rejected: it makes the read side correct only on tenants an operator
  remembered to re-provision, and every existing tenant would be wrong
  until then. The floor is a property of the signal, so it holds for every
  tenant, provisioned or not, with no operator action.
- **Folding alerts and audit into the catalog** in this epic. Rejected for
  now: it is a maintenance-side change with its own interactions (the
  query-audit retention driver already compacts and sweeps shard 1 outside
  the folded path), and the live listing costs one bounded LIST per shard
  per query, which is the recent-hours cost a logs query already pays. A
  follow-up can add it if audit volume makes the LIST the dominant term.

## Consequences

Target behavior once the epic's tasks land; none of it is in a shipped
build while this ADR is Proposed.

- `POST /api/v1/sql` and Flight SQL serve five tables. The
  one-signal-per-query rule extends to five names; naming two is still a
  400 before any listing. ADR-2904 replaces this rule (see the ADR-2904 amendment below).
- A tenant can read its own audit trail, including the `query.text` of
  every retained SQL statement it ran and the `hold.scope` key prefixes of
  its own legal holds. Retention differs by shard: query-audit records are
  compacted and age-swept on a 90-day window by the maintain process, while
  legal-hold records are never deleted (docs/guides/operations/
  configuration.md, "The audit prefix has two shards"). Resolution is per
  tenant hash, so this is a tenant reading its own records, never another
  tenant's. A query over `audit` writes one more query-audit record, like
  any other query; the docs say so.
- Alert and audit reads share the logs fetcher, so they are cached by the
  same RAM and disk tiers and accounted through the same funnel. The
  bounds that hold for a `logs` query hold here unchanged: segment
  admission caps the resolved snapshot (`max_segments`, ADR-0073), every
  emitted batch grows the query's memory reservation so an over-budget
  scan fails with `ResourcesExhausted` at the tenant's pool ceiling, and
  the request deadline bounds wall time. The bytes-scanned budget (#41)
  and the LIMIT fetch-stop hint (#362) are missing on all four RLOG and
  RSPAN scan loops alike; those issues now have two more live callers and
  are unchanged in scope. Exposure is not gated on them: alert volume is
  one record per transition and audit volume is one record per statement,
  both far below the log volume the same scan loop already serves.
- Neither signal is folded or compacted by the maintain loop
  (`FOLD_SIGNALS`, `MAINTAINED_SIGNALS` are unchanged). An `alerts` query
  lists commit records live for its window; alert volume is one object per
  transition, so the listing stays small. The query-audit shard keeps its
  own 90-day compaction and sweep.
- `Signal::fixed_read_shards` is a method on an existing enum, not a new
  variant, prefix, or key: no format version moves, and no dual-reader
  window exists.
- ADR-0043 decision 7 and the "not this ADR's work" line in ADR-0040's
  consequences are now delivered.

## Amendment (2026-10-11, ADR-2904): `alerts` and `audit` may be named beside other tables

<!-- amendment-applies: sections="Decision|Consequences" pointer="ADR-2904" -->
<!-- amendment-supersedes: phrase="one-signal-per-query" pointer="ADR-2904" -->

The Decision extended ADR-0033's one-signal-per-query rule to five names.
ADR-2904 replaces that rule: a statement may name `alerts` or `audit`
together with other signal tables and Parquet tables, with one snapshot
resolved per named signal. Access is unchanged: a tenant reads its own
records, and a join reaches nothing its two sides could not already read
separately. The HTTP SQL endpoint runs one naming `alerts` or `audit`
beside other signal tables since issue #2910, and Flight SQL since issue
#2913, whose version 10 ticket carries one segment group per signal
(ADR-2904 decision 10). Both run one naming either beside a Parquet table
since issue #2914 (ADR-2904 decision 11).

## Amendment (2026-10-17, issue #2665): `/api/v1/alerts` serves current state

<!-- amendment-applies: sections="Rejected alternatives" pointer="#2665 amendment" -->

`GET /api/v1/alerts` and the health and state fields of `GET /api/v1/rules`
are served, in the Prometheus shape, from a snapshot the alert evaluator
publishes in its own process after each tick: the tenant's pending and
firing alerts and each rule's health. A request reads that snapshot for its
own tenant and nothing else. It reads no object, runs no query, and takes no
time window, so it has none of the auth, window, admission, accounting, or
audit machinery the rejected history endpoint would have duplicated. A tenant
with no loaded rules gets 200 and an empty list from every process, decided
from the loaded rule set alone. For a tenant with rules, `/api/v1/alerts`
answers 503 in four cases: the process runs no evaluator, since there is no
cross-process read; its evaluator has not finished a tick for the tenant;
the last tick could not read the tenant's alert history, rather than serving
an earlier tick's list; and the last snapshot is stale, published more than
three evaluation intervals ago, so a stopped evaluator's snapshot is not
served unchanged. Nothing in the snapshot outlives the tick that produced it:
an alert's value is present only when that tick evaluated its rule in this
process.

This does not reopen the rejected alternative. That endpoint was for alert
history, every transition over a window, and history stays on the `alerts`
SQL table. What a Prometheus-compatible client asks `/api/v1/alerts` for is
the set of alerts active now, with the value that met each condition and
each rule's last query error. Neither of those is a field of `AlertRecord`,
so the `alerts` table cannot answer it. Suppressed alerts are left out.

## Amendment (2026-12-25, #5070): query records carry an investigation receipt

<!-- amendment-applies: none reason="adds attributes to the attrs map the audit table already exposes, leaves the two zero window attributes off Flight SQL records, and adds one kind=query record for each alert rule evaluation, which wrote none; the table, its columns and its access rules stand as written" -->

Implements ADR-5060 decision 8 for the `audit` table. Every `kind=query`
record gains receipt attributes under `query.`: the object set the statement
read, the pending erasures, the strategy, the budgets, the cost by phase, the
outcome, and a digest of the result. They are entries of `attrs`, read with
the same subscript as any other. The `audit` schema does not change, the RLOG
format does not change, and an older reader sees more keys and nothing else
(`an_older_shape_record_survives_query_audit_compaction_with_receipt_attrs`
in `crates/ravel-maintain/src/audit_retention.rs`).

1. **The names and values are a contract**, listed in `docs/guides/audit.md`,
   "Receipt attributes", and versioned by `query.receipt.version`. The set of
   key names is closed: a key holds a table or phase name from a fixed list
   and never caller data.
2. **Unknown is written, never implied.** A field the writer could not supply
   is absent and named in `query.receipt.unknown`. A field that does not apply
   is absent and not named: `budgets.enforced` on an ES|QL `ROW` statement and
   on a failed `CREATE` or `DROP`, which run under none of the three query
   budgets. No unknown is written as a zero or an empty digest.
3. **The digests that could be guessed are keyed.** The result digest, the
   statement fingerprint and the erasure digest use subkeys of the audit token
   key (`RAVEL_AUDIT_TOKEN_KEY`, or the key derived from the deployment key),
   each under its own BLAKE3 derive-key context, then keyed by the tenant
   hash. No new secret is configured. A `plaintext` process with no usable
   token key starts and writes `no_key`; it never falls back to an unkeyed
   digest, since a plain hash of one row or one count can be found by
   guessing. The object-set digest is not keyed: it covers object keys the
   tenant's data is stored under, and it has to equal the digest an MCP
   cursor pins (ADR-1374).
4. **The key stops a reader of the bucket, not the tenant.** Someone who reads
   the audit objects without the token key cannot compute the digest of a
   guess. A principal that can run SQL for the tenant and read its own `audit`
   table can: `SELECT 'guess' AS same_name`, with the column name and type of
   the recorded statement, writes a record whose digest is made under the same
   tenant key, and equal digests confirm the guess. The redacted tokens of
   `query.text` already have this property for literals. This is accepted and
   not mitigated. A subject erasure does not rewrite the digests on past audit
   records, so a value that a statement returned and that was erased later
   stays confirmable against the old record for the query-audit retention
   (`--audit-retention`, 90 days by default).
5. **A receipt changes no outcome.** Building one resolves and fetches
   nothing and cannot fail. The submission, the durability wait and the 503
   of a failed `required` flush are the same with one as without. Over HTTP
   the record is submitted before the response is encoded, so a result that
   then fails to encode has a record that says `ok`. `ravel_query_sql` and
   `ravel_search_logs` submit theirs after the answer is built, so there its
   `query.status` and `query.outcome` say `error`.
6. **The digest has a row cap.** It is made after the request deadline stops
   applying, so it covers at most the first 1,000,000 rows in output order.
   Past that, `query.result.state` is `truncated_digest` and
   `query.result.digest.rows` says how many rows it covers.
7. **A statement that names no table read nothing.** Its object set and its
   erasure set are recorded as empty, although the executor resolves a default
   `samples` lane for it. Both counts are 0. The object-set digest, which takes
   no key, is that of the empty set. The erasure digest is the keyed digest of
   the empty set when the process holds receipt keys. With no key it is absent
   and `erasure.digest` is named in `query.receipt.unknown`, as for any other
   statement.

8. **An answer refused after its run says so in `query.outcome`.**
   `query.status` is `error`, the status the caller received (ADR-5479 decision
   7), and the cost keeps its split by phase. This holds for an analytics,
   PromQL, labels or series query refused for `partial_coverage` and for a
   later page of `ravel_query_sql` or `ravel_search_logs` whose cursor no
   longer holds, refused for `cursor_pin`. `row_cap` is the code of an answer
   refused over a row or byte cap. No cap refuses one today: each cuts the
   result.
9. **A Flight SQL receipt comes from the ticket.** The objects, the erasure
   state and the budgets are read from the decoded ticket before the statement
   runs, so a statement that fails or that its client cancels records them too,
   and a distributed statement records the whole pinned set once. The window
   stays in the ticket's resolve: the basis is `pinned` and the record carries
   no window attributes, where it carried `0` and `0`. The result is digested
   batch by batch ahead of the encoder, under the same row cap; unlike item
   6, that hashing runs inside the stream, after each batch's own deadline
   check, so its time counts against the deadline of the batches that follow.
   A stream that ends early records the state `incomplete` over the rows
   emitted so far, with the outcome `canceled` when the client dropped it and
   the failure's own outcome otherwise. The cost, the strategy, the
   report-only budgets and the reasons a repeat may differ are named unknown.
   The record carries no window because the ticket does not carry one;
   recording it would change the ticket encoding, which this amendment does
   not do.
10. **Each table records the catalog HEAD its own resolve read.**
    `query.objects.<table>.head` is the identity the resolve reports for the
    HEAD it decoded: `SnapshotParts::head` on the lanes that take the parts
    for their key-index routes (SQL `logs` and `spans`, and the metrics that a
    PromQL instant or range query reads), and the value that
    `Catalog::resolve_pruned_with_head_timed` returns on every other lane.
    Recording it adds no store request and no charge to the catalog's memory
    budget. A SQL `logs` or `spans` lane whose parts are refused their charge
    resolves again without them, as it did before, and reports the HEAD of
    that second resolve. The value is `none` in each of these cases, which the
    catalog does not tell apart:
    - the signal has no HEAD: `alerts` and `audit` are never folded, and
      another signal has none before its first fold;
    - the HEAD could not be read or decoded, or names another signal;
    - the catalog's HEAD cache holds an earlier `NotFound`, which it does for
      `head_cache_ttl`, so a first fold can go unseen for that long;
    - the window holds no ingest hour, so the resolve read no HEAD.

    A table that one call resolved more than once, from different HEADs, has
    its head unknown. So has every Flight SQL table, since the ticket does not
    carry it.

SQL queries over HTTP, the trace lookup `GET /api/traces/{trace_id}`, which
runs as one, ES|QL statements and the SQL an MCP tool call runs fill the
receipt in. Flight SQL fills in what item 9 lists. Analytics, exemplars,
`ravel_explain_query`, a failed `CREATE` or `DROP`, and a SQL, trace lookup,
ES|QL or MCP SQL statement that failed as it ran record the outcome, the window
basis and the cost, and name unknown each field they cannot supply. The other
DDL records write a receipt that names its fields unknown, until each is wired.

PromQL instant and range queries and the labels, label values and series calls
fill it in as well, from what the engine reports it resolved. A PromQL record
holds the window the engine reads for the query, with basis `read`: the times
on the request, widened or moved by the lookback, range, subquery, `offset` and
`@` of its selectors. The basis `request` keeps its meaning, the start and end
on the request, and `instant` keeps its own, one evaluation time. A PromQL
query with no selector, or one that is not valid, reads no window, so its
record holds the times on the request with one of those two. A metadata call
reads the window on its request as it is, and records `request`. A PromQL
result is digested as one row per sample, of the series' labels, the timestamp
and the value, so the order of the series is not in the digest. A metadata call
records its objects and no result digest. The object and erasure sets are the
local cluster's: a remote cluster does not report its own, so a query that was
sent to one names `objects.remote` unknown. The partial-coverage gate is
decided before the record is written, so a refused answer is recorded as
`error` at these surfaces too (issue #5471).

Alert evaluation writes a record of its own. It ran rules through the engine
and the executor directly and left none. Each rule query the evaluator runs now
submits one `kind=query` record, one per rule per tick, with `query.language`
`alert:promql` or `alert:sql`, `query.id` the rule id and no subject. The
receipt is the one the PromQL and SQL surfaces build. A PromQL rule's window
and basis are those of an instant query. A SQL rule's window is the evaluator's
own lookback, recorded with basis `read`: `request` means the start and end on
a request, and there was no request. Under `required` a record that did not
become durable refuses the rule for that tick, so it writes no transition and
runs again on the next one. The records add at most the number of rules times
the tick rate for each tenant, kept for the query-audit retention.
`docs/guides/audit.md`, "Alert rule evaluations", has the figures.
