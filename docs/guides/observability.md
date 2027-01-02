# Observability

Ravel measures its own work and exports the counts at `GET /metrics`. The
route renders one Prometheus text exposition document. It carries what Ravel
spent and what Ravel refused, per object-store operation, per ingest signal,
per tenant bucket, and per query workload. It never carries a sample value, a
query text, an object key, or a trace id.

A number that summarizes the process is a metric: request counts, byte
counts, cache outcomes, and error kinds. A number that answers a question
about stored telemetry is a query against `/api/v1/query` or `/api/v1/sql`.
`/metrics` carries only the first kind.

## Related guides

| Guide | Use it to |
|---|---|
| [Operations](operations.md) | Decide what to page on and how to respond. |
| [Troubleshooting](operations/troubleshooting.md) | Find the alert rules and the mass-orphan breaker runbook. |
| [Configuration](operations/configuration.md) | Set the admission limits and the durable GC config. |
| [Tracing](tracing.md) | Attribute a slow query to a phase. Metrics answer "how much" in aggregate across the process. The per-request spans answer "where the time went" for one query. |
| [Cost model](cost-model.md) | Turn the request and byte counts into a predicted bill. |

## The route

`ravel-server` serves `GET /metrics` in every mode, next to `/healthz` and
`/readyz`. The route reads counters held in memory only: atomics, and a few
figures behind a short mutex. It makes no object-store call, so a scrape
costs nothing on the store.

The route is unauthenticated, like the two health routes. A scrape has no
tenant to resolve, so no handler can authenticate it. An operator must keep
the listener off untrusted networks.

Every sample carries a `mode` label. One Prometheus job can then scrape a
fleet of `all`, `gateway`, `query`, and `maintain` processes without series
collisions.

## The label allowlist

The renderer can attach only these label keys: `tenant_hash`, `signal`,
`mode`, `op`, `error_kind`, `workload_class`, `level`, `reason`, `shard`,
`cache`, `tier`, `intent`, `kind`, `outcome`, `allocator`, `stat`,
`component`, `class`, `carrier`, `gate`, `site`, `worker`, `family`,
`variant`, `phase`, `source`, `cause`, `stage`, `ack_mode`, `task`, `sent`,
and `put`, thirty-two in all; a build with the `agents` feature adds `list` and
`cap`, which the [Ravel Agents capacity](#ravel-agents-capacity) section names.
Some keys split more than one family:

| Label | What it splits |
|---|---|
| `phase` | The logs ingest histograms `ravel_ingest_flush_phase_seconds` and `ravel_ingest_strict_ack_seconds`, in every build. The [SQL DDL families](#sql-ddl-statements-and-their-store-cost-ravel_sql_ddl_), in a build with the `sql` feature. |
| `kind` | DDL statements by leading keyword. The maintenance merge-memory gauge into its transient and total high-water marks. |
| `outcome` | DDL statements by how they ended. The alert-tick counter by how one evaluation tick ended. The IPCrypt values counter by `encrypted` or `unparsed`. The [PromQL stage histogram](#promql-query-stages-ravel_query_stage_seconds) by how the query ended: `ok`, `error`, `timeout` or `canceled`. |
| `stage` | The [PromQL stage histogram](#promql-query-stages-ravel_query_stage_seconds) only, by stage: `admission`, `resolve`, `fetch`, `fold`, `evaluate`, `audit`, `encode` or `other`. The histogram renders only in `--mode all` and `--mode query` processes. |
| `ack_mode` | `ravel_ingest_acknowledgements_total` only, by the mode the write was acknowledged under: `buffered` or `strict`. The `mode` label on the same sample is the process mode. |
| `source` | `ravel_ingest_acknowledgements_total` by the rule that chose the acknowledgement mode: `header`, `default`, `idempotency_key`, `unknown_value` or `required`. `ravel_auth_subject_dropped_total` by where the subject came from: `static_token`, `oidc` or `mtls`. |
| `variant` | The IPCrypt values counter only, by `deterministic` or `prefix`. |
| `reason` | The admission-rejection counter, the scrub counters, the alert retention-skip counter, the superseded-inputs-held counter, the compaction inputs-skipped counter, the ingest rerouted-flushes counter, the fragment capability reject counter, and the SQL slice capability reject counter. |
| `cache`, `tier` | The read-cache family across its two caches and, when a disk tier is configured, its two tiers. The [caching guide](caching.md) documents both. `cache` alone also splits `ravel_catalog_decoded_cache_reserved_bytes` into its `part` and `postings` decoded-output caches. |
| `class` | The fragment in-flight gauge and admission-wait counter into their `pinned` and `resolve` fragment admission classes. |
| `carrier` | The declared-statistics drop tally across its four carrier labels. |
| `allocator`, `stat` | The process allocator gauges. `ravel_process_allocator_bytes` carries one sample per `stat`: `allocated`, `active`, `resident`, `mapped` and `retained`, the jemalloc byte figures read together at scrape time. |
| `component` | The memory budget's reserved-bytes gauge by which side reserved it. |
| `gate`, `site` | The CPU gate families by gate and by call site, each from a closed set. `site` also splits the memory gate's two refusal counters (`ravel_memory_gate_refusals_total`, refusals while host available memory was below `ravel_memory_gate_available_floor_bytes`, and `ravel_memory_budget_refusals_total`, refusals by the ledger) by check site. |
| `worker` | The tokio runtime's per-worker busy counter, bounded by the runtime's fixed worker count. |
| `level` | The scrub counters by which part of the commit lineage a target came from (`l0`, `l1` or `rewrite`). |
| `cause` | `ravel_ingest_acknowledged_rows_lost_total` by why the rows were lost, eleven values listed under [the acknowledged-loss alert](#the-acknowledged-loss-alert). `ravel_ingest_provisioning_read_failures_total` by `store` or `decode`. |
| `put` | `ravel_ingest_flush_store_requests_total` only, by which of a flush's two store calls sent the request: `data` or `commit`. |
| `shard` | The per-shard ingest skew family only, beside `mode` and `signal` and never beside `tenant_hash`. |
| `family` | The [format-floor families](#format-floors-ravel_format_floor_) only, by format family: `rseg`, `rlog` or `rspan`. |

The allowlist is closed at compile time. A label key is a variant of a closed
enum, so a raw string can never reach the label position. The closed set
bounds two risks:

- **Cardinality.** An unbounded label value multiplies the series count
  without a ceiling. The scrape then grows with traffic that Ravel does not
  control.
- **Tenant-identity disclosure.** A raw tenant name or a raw query text on an
  unauthenticated route leaks one tenant's activity to anyone who can reach
  the port.

Histogram families carry one more reserved key, `le`, on their `_bucket`
series. `le` is the Prometheus-standard bucket bound and is outside the
allowlist. No non-histogram sample renders it.

### The `tenant_hash="other"` fold

By default every tenant folds into the single bucket `tenant_hash="other"`,
which sums the counters of every folded tenant. The scrape then holds one
series per signal or workload class, however many tenants send traffic.

These families can carry a `tenant_hash` label: the admission family, the
per-query cost family, the three SQL DDL families, the ingest PUT
attribution family, and the fleet admission-reconciliation counter.

The `--metrics-tenant-labels` flag turns the fold off. Each configured tenant
then keeps its real `tenant_hash`. That raises cardinality and discloses
tenants on this unauthenticated route, so turn the flag on only where the
scrape network is trusted. A tenant without an explicit admission limit still
folds into `other` with the flag on.

## Metric families by subsystem

The `/metrics` renderer of `ravel-server` emits every name below. This page
covers the `ravel-server` `/metrics` surface only; the Kubernetes operator
exposes its own metrics in the [Kubernetes guide](kubernetes.md). A family
that has no data source in the current mode is omitted, not rendered as zero:

| Families | Where they render |
|---|---|
| Ingest and log postings | Absent in `query` and `maintain` mode. |
| Cache | Absent under `--disable-cache`. |
| Maintenance: discovery, safety, ownership and concurrency, merge memory, and the at-rest scrubber | Only in a process that runs the maintenance loop (compaction, retention, the sweep, and the scrubber): a `maintain` mode process, and an `all` mode process not started with `--disable-maintenance`. A `gateway` or `query` process, and an `all` process started with `--disable-maintenance`, omits them. |
| Alerting | Only when the process built an alert evaluator, which needs `--alert-rules-file` naming at least one rule. That is every `all` or `query` mode process configured with rules, whether or not the process holds a tenant's alert lease. |

The alert rules printed in `yaml` blocks below ship in
[`deploy/prometheus/ravel.rules.yaml`](../../deploy/prometheus/ravel.rules.yaml),
together with the conditions that the
[troubleshooting guide](operations/troubleshooting.md) states. Load that file
from the `rule_files:` key of Prometheus. Do not copy a block from this page,
because nothing updates a copy when the deployment changes.
[`deploy/grafana/dashboards-standalone/ravel.json`](../../deploy/grafana/dashboards-standalone/ravel.json)
ships a dashboard that graphs the same `ravel_` families the rules alert on.
See `deploy/README.md` for where to import it.

### Object store (`ravel_store_*`)

Labels on the per-operation families: `mode` and `op` on all of them; `task`
on every one but the two histograms; `kind` on the attempts counter only;
`error_kind` on the error counter only; `sent` on the request histogram
(`ravel_store_attempt_seconds`) only, which carries `mode`, `op` and `sent`.

| Metric | Meaning |
|---|---|
| `ravel_store_calls_total` | Completed object-store calls, by operation and task. |
| `ravel_store_attempts_total` | Billed HTTP requests, by operation, task and kind. Greater than or equal to `ravel_store_calls_total` when every store shares this metrics handle: retries, multi-part writes, and chunked whole-object reads each issue multiple HTTP requests per logical call. Zero on non-HTTP backends. |
| `ravel_store_ok_total` | Object-store calls that returned Ok, by operation and task. |
| `ravel_store_errors_total` | Object-store call failures, by operation, task and error kind. |
| `ravel_store_bytes_total` | Bytes returned by a successful get or offered by a put, by operation and task. |
| `ravel_store_latency_seconds` | Object-store call latency histogram, by operation, summed over task. |
| `ravel_store_attempt_seconds` | Histogram of the time each HTTP request sent to the store was open, by operation and `sent`: one observation for each request. Every request is timed until its response headers, so reading a GET's body is not in it, and neither is the body of a multipart completion, which is counted under `put`. A response with an error status, a request that failed and a request dropped while open are observed too, the last with the time it was open. `sent` is `first` for the first send of a request in a store call, `retry` for a resend inside that call, and `unknown` for a request that cannot be told either way. The count under `retry`, by operation, is the resends that `ravel_store_retries_total` counts, summed over task. A flush that `ravel-ingest` retries is a new store call, so its first request shows under `first`. |
| `ravel_store_retries_total` | HTTP requests sent because an earlier one of the same request failed, by operation and task. Read retries here, not from attempts minus calls: a chunked read and a multipart write also send more than one request for a call. No series for a store that does not count it. |
| `ravel_store_cancelled_total` | Calls dropped before they completed, by operation and task. Not in `ravel_store_calls_total`: that counter plus this one is the calls issued. No series for a store that does not count it. |
| `ravel_store_wire_bytes_sent_total` | Request-body bytes sent, by operation and task, once per attempt that offered them. Headers are not counted. No series for a store that does not count it. |
| `ravel_store_wire_bytes_received_total` | Response-body bytes read, by operation and task, listing pages and error bodies included. Headers are not counted. No series for a store that does not count it. |

The `op` label carries one value per object-store operation. Each histogram
renders one `_bucket` series per bound with an `le` label, plus a
`_sum` and a `_count` series. The `+Inf` bucket equals the `_count`.

The `task` label names what issued the call: `ingest`, `compaction`,
`maintenance`, `fold`, `resolve`, `plan`, `probe`, `scan`, `harness`, `control`
or `unattributed`. Every task renders from zero, so a query that selects a
family without aggregating over `task` returns one series per task; use
`sum by (mode, op) (...)` for the figure the family gave before the label
existed. The `kind` label on `ravel_store_attempts_total` says what the request
asked for: `whole` or `range` for a get; `whole`, `multipart_create`,
`multipart_part`, `multipart_complete` or `multipart_abort` for a put; `whole`
for the other operations.

These counters are process-global: they sum over tenants and queries. For
per-query attribution, see [Per-query cost](#per-query-cost).

Five more store counters carry `mode` and no `op` label:

| Metric | Meaning |
|---|---|
| `ravel_store_get_unverified_total` | Full-object reads served without verifying the body against a stored checksum. |
| `ravel_store_list_unaddressable_total` | Listed keys and common prefixes skipped because no operation can address them. |
| `ravel_store_control_plane_requests_total` | Bucket-protection control-plane GETs sent, counted before dispatch. |
| `ravel_store_control_plane_calls_total` | Bucket-protection control-plane GETs that got an HTTP response back, whatever its status. |
| `ravel_store_control_plane_response_bytes_total` | Wire bytes of the control-plane response bodies, as received. |

`ravel_store_get_unverified_total` stays at zero on a backend other than S3.
On S3 it moves when a full-object read comes back without a stored checksum
that the store can check the body against:

- An object written with `--s3-upload-integrity off` (or before upload
  checksums were on) or with `sha256`.
- An object larger than the whole-read cap (`--s3-max-whole-read-bytes`,
  64 MiB by default), which is read in several responses.
- An endpoint that does not return stored checksums.
- Every full-object read of a process started with
  `--s3-request-stored-checksum=false`.

See
[Upload and read checksums](operations/configuration.md#upload-and-read-checksums).

The control-plane counters cover only the read-only bucket-configuration GETs
behind the bucket-protection check. Those GETs are not object-store
operations, so they never appear in the per-operation families, which count
data-plane traffic only. The server sends these GETs only from its
`--require-bucket-protection` startup check on `--store s3`: three per start
(`?versioning`, `?lifecycle`, `?object-lock`). With the flag off, or on any
other backend, the three control-plane counters read 0.

### Ingest pipelines (`ravel_ingest_*`)

Labels: `mode` and `signal`. The `signal` label carries `metrics`, `logs`, or
`spans`. `ravel_ingest_rerouted_flushes_total`,
`ravel_ingest_lines_refused_without_waiter_total` and
`ravel_ingest_log_piece_merges_refused_total` also carry `reason`, and
`ravel_ingest_flush_phase_seconds` and `ravel_ingest_strict_ack_seconds` also
carry `phase`; select one phase before summing either, since their `total` and
`request` phases already contain the others. The two
`ravel_ingest_logs_direct_decode_*` families carry no `signal`: they count
OTLP/HTTP log requests process-wide, by `mode`, and the fallbacks family by
`reason` too. `ravel_ingest_acknowledgements_total` also carries `ack_mode`
and `source`. `ravel_ingest_acknowledged_rows_lost_total` also carries `cause`:
an ingest process renders 33 series of it, eleven causes for each of the three
signals, from zero, and 3 of `ravel_ingest_acknowledged_rows_unwritten`.

`ravel_ingest_acknowledgements_total{source="default"}` counts the writes that
got the process default because they sent no `x-ravel-ingest-mode` header and
no idempotency key, and its `ack_mode` is that default. An ingest process also
logs the default once at startup, at `info`, as
`default ingest mode is buffered` (with the warning that a crash or a storage
outage can lose acknowledged data and the `--default-ingest-mode strict` value
that prevents it) or `default ingest mode is strict`. Under
`--required-ingest-mode strict` that line says `strict ingest mode is required`
instead, no write counts as `buffered`, and
`ravel_ingest_acknowledgements_total{source="required"}` counts the writes that
would have been buffered without the requirement: those that named `buffered`,
and, when `--default-ingest-mode` is `buffered`, those that sent no mode header
and no idempotency key. When it is `strict`, the second group was strict already
and counts under `source="default"`. A buffered write never counts on
`ravel_ingest_acks_ok_total`, which counts strict waiters only.

| Metric | Meaning |
|---|---|
| `ravel_ingest_flushes_by_size_total` | Flushes opened because the tenant buffer reached target_bytes. |
| `ravel_ingest_flushes_by_age_total` | Flushes opened because the tenant buffer aged past max_flush_delay. |
| `ravel_ingest_flushes_by_age_floor_total` | Flushes opened because the tenant buffer aged past the sub-floor hold, which a buffer holding fewer object bytes than `--idle-flush-byte-floor` waits for instead of max_flush_delay_idle. Zero unless that flag is set. A rising figure means the floor is holding buffers, which is the point of setting it, and it is also the count of flushes whose rows sat in memory for up to an hour before the flush opened: it is how an operator sizes the buffered-mode loss window they accepted. |
| `ravel_ingest_flushes_by_arrival_total` | Flushes opened by a strict write under the arrival policy (header `strict-arrival`, or `--strict-flush-policy arrival`), in the write handler when the tenant had no flush in flight on the shard, or on the reap of that flush for the writes that coalesced behind it. |
| `ravel_ingest_arrival_coalesced_total` | Strict-arrival writes that found a flush in flight on their shard and were folded into the one flush the reap opens, instead of opening their own. |
| `ravel_ingest_flushes_manual_total` | Flushes opened by an explicit, shutdown, or drop-path drain. |
| `ravel_ingest_data_puts_by_size_total` | Data objects put by flushes opened by a buffer that reached target_bytes. See [data PUTs by flush trigger](#data-puts-by-flush-trigger). |
| `ravel_ingest_data_put_bytes_by_size_total` | Body bytes of the data objects counted by `ravel_ingest_data_puts_by_size_total`: each object's size, once. |
| `ravel_ingest_data_puts_by_age_total` | Data objects put by flushes opened by a buffer that aged past the fixed delay. See [data PUTs by flush trigger](#data-puts-by-flush-trigger). |
| `ravel_ingest_data_put_bytes_by_age_total` | Body bytes of the data objects counted by `ravel_ingest_data_puts_by_age_total`: each object's size, once. |
| `ravel_ingest_data_puts_by_age_adaptive_total` | Data objects put by flushes opened by the adaptive-delay age trigger. See [data PUTs by flush trigger](#data-puts-by-flush-trigger). Zero for logs and spans, which have no adaptive delay. |
| `ravel_ingest_data_put_bytes_by_age_adaptive_total` | Body bytes of the data objects counted by `ravel_ingest_data_puts_by_age_adaptive_total`: each object's size, once. |
| `ravel_ingest_data_puts_by_age_floor_total` | Data objects put by flushes opened by the sub-floor hold (`--idle-flush-byte-floor`). See [data PUTs by flush trigger](#data-puts-by-flush-trigger). |
| `ravel_ingest_data_put_bytes_by_age_floor_total` | Body bytes of the data objects counted by `ravel_ingest_data_puts_by_age_floor_total`: each object's size, once. |
| `ravel_ingest_data_puts_by_arrival_total` | Data objects put by flushes opened by a strict write under the arrival policy. See [data PUTs by flush trigger](#data-puts-by-flush-trigger). |
| `ravel_ingest_data_put_bytes_by_arrival_total` | Body bytes of the data objects counted by `ravel_ingest_data_puts_by_arrival_total`: each object's size, once. |
| `ravel_ingest_data_puts_manual_total` | Data objects put by flushes opened by an explicit, shutdown, or drop-path drain. See [data PUTs by flush trigger](#data-puts-by-flush-trigger). |
| `ravel_ingest_data_put_bytes_manual_total` | Body bytes of the data objects counted by `ravel_ingest_data_puts_manual_total`: each object's size, once. |
| `ravel_ingest_put_retries_total` | Retried PUT attempts on the data-object or commit-record path. |
| `ravel_ingest_flush_store_requests_total` | HTTP requests sent inside the flushes' two store calls, by `put`: `data` is the PUT of the data object, `commit` the publish of the commit record. Both render for every signal, from 0. It counts requests, not calls and not retries: a call the store client sent three times adds 3, where `ravel_ingest_put_retries_total` counts only the calls ingest itself made again. `commit` includes the GET that reads the stored record back when the commit PUT finds its key taken. On S3 and Azure a create that settles a conflict with a HEAD counts that HEAD too, under either `put`, so a second request is not always a retry. Left out are the other requests a flush can cause, such as a read of the provisioning record, and the requests of every other writer. A call is added when it ends, whether it succeeded, failed or was cut off at the flush deadline, so a call still waiting for its answer is not in the figure yet. |
| `ravel_ingest_abandoned_retry_exhausted_total` | Flushes abandoned because a PUT did not land before the flush's deadline, because the store refused it for good, or because the retries `--flush-put-retry-max-attempts` allows ran out. |
| `ravel_ingest_abandoned_queue_deadline_total` | Flushes abandoned before any store call because their lifetime ran out while they were queued for a permit or waiting on the write gate. Their already-acknowledged buffered rows are dropped; see [the acknowledged-loss alert](#the-acknowledged-loss-alert). |
| `ravel_ingest_abandoned_hour_bound_total` | Flushes abandoned at permit grant, before any store call, because the grant came after their pinned ingest hour's end plus `max_flush_lifetime`. The flush is not moved to a later hour, so a buffered flush queued behind a long stall drops its already-acknowledged rows here instead of publishing into an hour the catalog has sealed. Any increase means a shard's permits were held past an hour's bound, normally by a stall on the tenant's own prefix. |
| `ravel_ingest_abandoned_input_rejected_total` | Flushes abandoned because the input could not build a durable object. |
| `ravel_ingest_flush_gate_faults_total` | Flushes whose write-gate encode panicked or was cancelled, failing their writes retryably with nothing stored, by signal. |
| `ravel_ingest_buffered_bytes_total` | Bytes admitted into shard buffers at enqueue time. |
| `ravel_ingest_buffered_items_total` | Samples, records, or spans admitted into shard buffers. |
| `ravel_ingest_acknowledgements_total` | Acknowledged OTLP and OTAP writes: one for each OTLP request answered with success, over HTTP or gRPC, and one for each OTAP batch answered OK. `ack_mode` is the mode the write was acknowledged under, `buffered` or `strict`, the value the response names in `x-ravel-effective-ingest-mode`. `source` is the rule that chose the mode: `header` (a known mode value), `default` (no header and no idempotency key), `idempotency_key` (a key and no header), `unknown_value` (an unknown, empty or unreadable header value, or repeated headers that differ) or `required` (`--required-ingest-mode strict` made strict a write that named `buffered`, or that named nothing under a buffered default). An idempotency replay counts as `strict`, under the `source` of the retry's own header or key, so a retry that names `buffered` counts as `strict` with `source="header"`, or `source="required"` under the requirement. Every combination renders, from 0: ten series per signal, three of which (`buffered` with `idempotency_key`, `unknown_value` or `required`) never move. Remote Write is not counted. |
| `ravel_ingest_acknowledged_rows_lost_total` | Rows (metric points, log records or spans) acknowledged in buffered mode and then dropped before their commit was confirmed, by `cause`. A strict row whose client got an error is not counted, and rows lost in a crash are not either. An upper bound in the cases [the acknowledged-loss alert](#the-acknowledged-loss-alert) lists. Alert on any increase. |
| `ravel_ingest_acknowledged_rows_unwritten` | Rows of buffered writes held in memory, neither in a published commit nor counted as lost (a gauge): the size of the crash window in rows. It rises just before the enqueue that acknowledges the write. It keeps the rows a dead shard actor held until the process exits. |
| `ravel_ingest_unwritten_oldest_seconds` | Age of the oldest row that a shard holds in an open buffer or in a flush that has not ended, for buffered and strict writes (a gauge). `0` when there is none, or when the clock went back behind that row's arrival. [Find a stalled shard](#find-a-stalled-shard) says how far it can be from the true age. |
| `ravel_ingest_acks_ok_total` | Strict-mode waiters acked with a commit token. |
| `ravel_ingest_acks_err_total` | Strict-mode waiters acked with a write error. |
| `ravel_ingest_collisions_total` | Batches rejected for a series or stream identity collision, or because one series had points of two value kinds in one shard buffer (`signal="metrics"` only). The kinds are scalar and native histogram, each cumulative or delta. The second cause is what a producer that migrates a series between a scalar and a native histogram can hit, and is not a hash collision; the counter does not tell the two apart. The error a strict writer gets names the cause (`series id collision` or `series value-kind mismatch`) when that error is the one that answers; when another shard failed retryably, or the acknowledgement timed out, the writer sees that failure and the counter still rises, once for each resend. |
| `ravel_ingest_delta_timestamp_collisions_total` | Delta-temporality points written at a timestamp where the same shard buffer already held a different value for the series (`signal="metrics"` only). Both values are stored and a query serves one of them, so look for two writers that share one series identity when it rises. An identical point, such as a retry, does not count. The counter sees one shard buffer: it cannot see a collision across two flushes, so 0 does not prove there is none. It stays at 0 on a server that [accepts no delta metrics](ingest.md#delta-temporality-metrics). |
| `ravel_ingest_lines_refused_without_waiter_total` | Log lines a shard buffer refused at merge with no waiting request to answer (a buffered-mode write, or records another shard handed back), by `reason`: `stream_collision_within_rows`, `stream_collision_across_shapes` or `conversion_limit`. Those lines are dropped. A strict write refused the same way is answered with the error and not counted here. |
| `ravel_ingest_log_piece_merges_total` | Merges a log shard buffer made of a run of small columnar pieces once the run reached a mark, 4,096 rows or 4 MiB of buffered estimate. Stays at 0 while no run reaches a mark or a rule refuses every run that does. Only runs of submitted pieces are counted: pieces handed back between shards form runs of their own, which merge but are not counted. |
| `ravel_ingest_log_piece_merge_inputs_total` | Columnar pieces folded into those merges. Divided by `ravel_ingest_log_piece_merges_total`, it is pieces per merge. |
| `ravel_ingest_log_piece_merges_refused_total` | Runs of small columnar pieces that reached a mark and were left unmerged, by `reason`: `dictionary` (a piece carries column dictionaries), `two_blobs` (two pieces give one stream id different attribute blobs), `directory_bytes` (the merged batch would hold more column directory and bitmap bytes than the pieces, as with pieces of disjoint columns) or `copy_cost` (the merge would copy more than 64 rows and cells per column instance it removes, as with pieces of few dense columns). Every reason renders, from 0. A run that never reaches a mark is not counted, nor a run refused only for malformed input. Only runs of submitted pieces are counted: pieces handed back between shards form runs of their own, which merge but are not counted. |
| `ravel_ingest_body_json_parse_failures_total` | Log records whose body starts with `{` and is not one valid JSON object nested at most 128 deep, so every [declared body path](operations/configuration.md#declared-log-body-paths) is null for them. Only flushes that extract a declared body path count: the tenant declares one and `rlog` is active at version 6. Counted once per flush, when its object is encoded: a retried store call adds nothing, and a flush abandoned after that stays counted. |
| `ravel_ingest_logs_direct_decode_requests_total` | OTLP/HTTP log requests `--logs-direct-decode` wrote as columnar pieces, counted when the router accepted the pieces, before the write is acknowledged. Stays at 0 under `--logs-direct-decode=false`. |
| `ravel_ingest_logs_direct_decode_fallbacks_total` | OTLP/HTTP log requests `--logs-direct-decode` handed to the row path, by `reason`: the walker's bail reason, `shard_count_mismatch` (the tenant's shard count moved between the walk and the submit) or `piece_filter` (the active-stream cap filter could not rebuild a piece). Every reason renders, from 0. Stays at 0 under `--logs-direct-decode=false`. |
| `ravel_ingest_shard_deaths_total` | Shard-actor deaths observed by the router. What a death means differs by signal (the `signal` label). On `signal="metrics"` the router respawns, so the counter counts every death including each respawned incarnation and can exceed the shard count. A low steady rate there is transient respawn recovery, because the respawn budget decays to zero after a shard runs a whole `max_flush_lifetime` without dying, so deaths spread that far apart never accumulate into a condemnation, and a sustained climb on one shard is a poison-pill input. On `signal="logs"` and `signal="spans"` the routers never respawn, so a death is already a condemnation: it is counted once per shard per live generation, never more, and the matching `ravel_ingest_shards_condemned_total` sample moves on the same death. Any increase on those two signals is permanent shard loss, not recovery. |
| `ravel_ingest_shards_condemned_total` | Shards condemned and no longer accepting writes, counted at most once per shard per live generation and bounded by the live generation count times the shard count, not the shard count: under resharding each generation condemns a shard index independently. The threshold differs by signal (the `signal` label): the metrics pipeline condemns a shard only after it exhausts its respawn budget within one decay window, while the logs and spans pipelines never respawn and so condemn on the first shard-actor death. Any nonzero value means the process reports `/readyz` 503, which sheds traffic but does not replace the process. It stays condemned until someone rolls it. Alert on `> 0`. |
| `ravel_ingest_partial_writes_total` | Multi-shard strict writes the router observed committing on some shards and then failing on a sibling. The client received an error that is retryable when and only when the sibling's failure was, and the durable tokens reach it only where the transport can carry them (the OTLP, remote-write, and OTAP gateways log the durable count instead). A rising figure means retries can be re-ingesting data that already committed (see the consistency model's partial multi-shard commit section). |
| `ravel_ingest_idempotency_lookup_failures_total` | Keyed log and span writes refused with a retryable 503 (gRPC `UNAVAILABLE`) because their idempotency marker lookup failed, before the request's own data was written, so the client may retry. Two refusals count here: a GET of a marker key that failed with a store error other than not-found, and a lookup still running at half of the request's `ack_deadline`, the share the lookup may use so the write keeps the rest of that budget. Each refusal also logs a WARN line naming the GET and either the marker key and the store error, or the lookup's deadline; the client response names none of them. When those WARN lines name the deadline rather than a key, the store is answering marker GETs too slowly for the lookup to finish inside its half of the request's budget. A sustained figure usually means the gateway credential cannot read `t/*/*/idem/*`, or on AWS S3 lacks the list grant on the marker key that turns an absent marker into a 404 (`deploy/iam/README.md`), and every keyed write is failing. |
| `ravel_ingest_idempotency_newer_marker_refusals_total` | Keyed log and span writes refused with the same retryable 503 (gRPC `UNAVAILABLE`) because the newest idempotency marker for their key was written by a newer build, at a marker version above the one this build reads. The request may already have landed under that marker, so it is neither replayed nor ingested again, and none of its data is written. These refusals do not count on `ravel_ingest_idempotency_lookup_failures_total`. A nonzero figure means a newer build is writing this bucket's markers while this one serves the same keys: finish rolling the gateways forward. |
| `ravel_ingest_idempotency_probe_gets_total` | Idempotency marker probe GETs issued by keyed log and span writes' marker lookups, by signal, hits and misses alike. A lookup that hits in its first batch (the hour ahead, the current hour or the hour before) costs 3; any other hit, or a miss, costs one per hour of the dedup window plus 2, 26 at the default 24-hour <!-- pin: const:idempotency.dedup_window --> window. Divided by the keyed write rate it gives the GETs each keyed write costs the store, which the single store request of an unkeyed write does not include. |
| `ravel_ingest_exemplars_written_total` | Exemplars stored on flushed objects. |
| `ravel_ingest_exemplars_dropped_total` | Exemplars discarded by the per-series admission cap. |
| `ravel_ingest_stale_provisioning_flushes_total` | Writes the router refused with the retryable `StaleProvisioningView` (503) before buffering them, because its cached shard-generation view could not be trusted for them (for example, older than the refresh interval and past the bounded grace window), and buffers whose flush stayed closed because that view was too old to trust when the flush opened (counted once per buffer until it clears). A rising figure means the provisioning re-read is failing for longer than the grace window allows. A buffer held closed this way for `max_flush_lifetime` with no successful provisioning read is kept while a background read is requested, and dropped once a read issued after the hold was spent failed, or `max_flush_lifetime` more passed with no read confirming the view, or a teardown drain did not confirm it; the drop is counted on `ravel_ingest_abandoned_stale_provisioning_total`. |
| `ravel_ingest_abandoned_stale_provisioning_total` | Buffers dropped unwritten because their flush was held closed on an untrusted provisioning view for `max_flush_lifetime` with no provisioning read succeeding since the hold began, and then a read issued after the hold was spent failed, or `max_flush_lifetime` more passed with no read confirming the view, or a teardown drain did not confirm it (case nine of the consistency model's acknowledged-loss cases). Their buffered-mode rows were acknowledged and are lost; a strict waiter got the retryable `Abandoned` (503), and the byte budget charge is refunded. Each drop logs an ERROR with the tenant, shard, rows and bytes. Counted once per buffer, by signal. Alert on any increase. |
| `ravel_ingest_grace_extended_stale_flushes_total` | Writes routed on a cached provisioning view older than the refresh interval, inside the bounded grace window, because the provisioning re-read failed, was in its backoff window, or was still running 250 ms after it started. Counted once per write. A rising figure means the store is slow to serve the provisioning re-read, or is not serving it, and this router is running degraded-but-available. |
| `ravel_ingest_provisioning_read_failures_total` | Provisioning-record reads issued by the ingest router that failed, by `signal` and `cause` (`store` when the GET failed, `decode` when the record failed decoding or its checked read). Counts reads rather than refused writes, because a failed read enters a backoff window while refused writes increment `ravel_ingest_stale_provisioning_flushes_total`. |
| `ravel_ingest_metadata_flush_gets_total` | Metric metadata record GETs issued by the flush window (`signal="metrics"` only). |
| `ravel_ingest_metadata_flush_puts_total` | Metric metadata record CAS PUT attempts issued by the flush window (`signal="metrics"` only), counting conflicted retries as separate attempts. |
| `ravel_ingest_metadata_flush_dropped_total` | Flush windows whose metric metadata update was dropped after CAS retries were exhausted or a read/write failed (`signal="metrics"` only). Never fatal to an ingest request. |
| `ravel_ingest_metadata_entries_dropped_total` | Metric family names not stored in a tenant's metadata record because the record was at the per-tenant entry cap (`signal="metrics"` only). The points themselves are still ingested and queryable. |
| `ravel_ingest_rerouted_flushes_total` | Flushes that handed their rows to another shard set instead of writing them, by `reason`. `reason="retired_index"`: after a shard-count decrease, a flush that would have written under a shard index readers no longer scan for the ingest hour it pinned, handed to the tenant's current shard count. `reason="generation_mismatch"`: after a decrease or an increase, a flush that would have written into an ingest hour owned by a shard generation that routes at another count, handed to that generation's shards. Both series render from zero for every signal, and each is its own counter. Every hand-back is counted under exactly one reason. Counted once per flush attempt that delivered rows to at least one target, so a hand-back that delivers part of a buffer and the rest on a later attempt counts twice. The rows are written once, where queries find them; a strict write still waiting on them was answered 503 (outcome unknown). Expected after a reshard when flushes ran late; a sustained figure with no recent reshard is worth a look. |
| `ravel_ingest_hand_back_failures_total` | Hand-backs that kept their rows: one after a shard-count decrease that found a target shard dead, condemned, or closed, and one into an hour another shard generation owns that found a target's mailbox full on a hand-back to a larger shard set. Counted once per buffer until a hand-back from it delivers. Nothing is lost: the rows stay with the shard that held them and a later flush retries. A hand-back into an hour another shard generation owns is retried only until the flush deferral cap, and a drain (`flush_all`, shutdown) does not wait that long; past either, the shard that held the rows writes them in place, where readers find them but a distributed query over that hour can split their series across two slices, and counts the write on `ravel_ingest_generation_mismatch_in_place_writes_total`. It logs a WARN only for the first such write on that shard per tenant, cause (a target not live or, on a drain, still full; or the retry run out) and ingest hour, and may repeat once a shard tracks more than 4096 tenant and cause pairs, so count these writes on the counter, not the WARN. Such a hand-back whose target is dead, condemned, or closed is not counted here and not retried: the flush that finds it writes the rows in place at once, the same way. A dead metrics shard is respawned by the next write routed to it; a condemned logs or spans shard stays down until the process is replaced, so on those signals a rise after a decrease means rows that wait for shutdown, alongside `ravel_ingest_shards_condemned_total`. |
| `ravel_ingest_teardown_unscanned_writes_total` | Flushes a shutdown or channel-close drain wrote in place under a shard index readers do not scan for their ingest hour, because no live shard of the current shard count could take the rows. Those rows are stored but no query returns them; each write also logs an ERROR with the tenant, shard and hour. Alert on any increase. |
| `ravel_ingest_generation_mismatch_in_place_writes_total` | Buffers written under the shard index that held them in an ingest hour another shard generation owns alone, because a hand-back into that hour could not deliver: at once when a target shard was dead, condemned, or closed, and when a target's mailbox stayed full, at the flush deferral cap or during a drain. Counted once per buffer; each write also logs a WARN with the tenant, shard and hour. Readers find the rows, but that hour stays eligible for distributed query pushdown with a series at two shard indices, so a distributed aggregate over it can differ from the single-node answer, and since stored objects are never rewritten the hour stays that way. Renders from zero for every signal. Alert on any increase. |
| `ravel_ingest_flushes_by_age_adaptive_total` | Flushes opened on the adaptive-delay corridor age trigger rather than the fixed max_flush_delay. A rising figure means the adaptive corridor, not the fixed delay, is driving age flushes. |
| `ravel_ingest_in_flight_flushes` | Flush tasks spawned but not yet acked, summed across shards (a gauge). A sustained high value means flushes are not keeping up with the load. |
| `ravel_ingest_flush_permit_wait_seconds_total` | Total seconds every flush has spent waiting for a permit, summed across shards: its tenant's `--max-inflight-flushes-per-tenant` permit, then one of the shard's permits (`ravel_ingest_flush_permits`). It grows when a shard runs more flushes at once than it has permits, and also when one tenant has more flushes than its share while shard permits are free. A rising figure means `max_inflight_flushes` is the binding window. |
| `ravel_ingest_queued_flushes` | Flush tasks spawned and not yet reaped, summed across shards (a gauge): the per-shard queue `--max-queued-flushes` caps. It can exceed the shard count times that cap for three reasons, none of which is a queue that lost its bound: a tenant with no flush in flight on its shard is never refused by the cap (at most one extra window per such tenant), a tenant buffer over its memory backstop spawns whatever the queue depth, and so does one whose object estimate has reached 4x the object-size target. This gauge rising while `ravel_ingest_flush_trigger_deferred_total` stays flat is one of those exemptions. |
| `ravel_ingest_flush_permits` | Flushes that one shard of this signal's router can run at the same time (a gauge): `--max-inflight-flushes-logs` for logs when it is set, otherwise `--max-inflight-flushes`, which is 8 <!-- pin: server:--max-inflight-flushes --> when unset. It is the limit for each shard, not for the signal. |
| `ravel_ingest_flush_trigger_deferred_total` | Size and age flush triggers refused because their shard was already holding `--max-queued-flushes` spawned flush tasks, or because their tenant already held its `--max-inflight-flushes-per-tenant` share of flushes on the shard, summed across shards. A refusal is a deferral, not a shed: the buffer rides back untouched and the next tick re-fires once a flush has been reaped, so a rising figure means flush latency slipped past `--max-flush-delay` while nothing was dropped. Once a shard's oldest deferred flush has waited the flush deferral cap (3,559.8 s at the defaults), the shard also refuses new writes, counted on `ravel_ingest_deferral_cap_refused_total`, while the deferred flush keeps waiting for a slot. |
| `ravel_ingest_head_hold_total` | Ingest requests held at the request head while the node was congested, by `outcome`: `admitted` when the congestion cleared within `--ingest-hold-max-wait`, `refused` when it did not and the request was answered 429 (gRPC `RESOURCE_EXHAUSTED`). On OTLP HTTP, OTLP gRPC and Remote Write the hold runs before the tenant is resolved, once per request; on OTAP it runs once per batch, after the tenant was resolved at stream open, and a refused batch is NACKed and ends the stream. A request that is not held is not counted. Unlike the rest of this table, carries `mode` and `outcome`, never `signal`: the hold is process-wide across every OTLP, OTAP and Remote Write surface and is not split by signal (metrics, logs or traces). A rising `refused` figure means the backlog outlasts the max wait and the node is refusing load to protect itself; see [the ingest design doc](../ingest.md) for the detector and the hold. |
| `ravel_ingest_head_hold_seconds` | Time each held request spent held, one observation per held request (a histogram, `mode` label only), admitted or refused. Observations bunch at `--ingest-hold-max-wait` when held requests are mostly refused. |
| `ravel_ingest_head_congested` | `1` while the node is congested and the hold is on, so new ingest requests are being held; `0` otherwise, and always `0` when `--ingest-hold-max-wait 0` turns the hold off (a gauge, `mode` label only). The detector sets it every 100 ms while any one ingest router's queued flushes exceed that router's bound and at least 1 flush trigger was deferred across all routers over the last full second. Both must hold: `ravel_ingest_queued_flushes` rising while `ravel_ingest_flush_trigger_deferred_total` stays flat is one of the cap exemptions above, not a backlog, and deferrals with every queue at or under its bound are a busy node, not a congested one. A router's bound is its shard count times `--max-queued-flushes` or its `ravel_ingest_flush_permits`, whichever is larger (32 at the defaults of 4 shards <!-- pin: server:--shards --> and 8<!-- pin: server:--max-queued-flushes -->), or `--ingest-hold-queued-flushes` for every router when that is set. `ravel_ingest_queued_flushes` is the sum across routers, so on a node running more than one signal it can sit above any single router's bound without the node being congested. |
| `ravel_ingest_deferral_cap_refused_total` | Writes refused with a retryable 429 (gRPC `RESOURCE_EXHAUSTED`) because the shard had a flush deferred for the whole flush deferral cap: the two-hour flush slack (the flush-timing part of the three-hour read-side scan slack) less the flush lifetime, the slowest flush trigger (the largest of `--max-flush-delay`, `--max-flush-delay-idle` and, with `--adaptive-flush-delay`, the adaptive corridor's widest ceiling) and one flush tick. The router counts one for each write it refuses before enqueue. A write the router let through just before the cap can instead be refused by each shard it reaches, each counting one, so one multi-shard write can count more than once. Both write modes are refused. A strict write already waiting on the capped flush is answered 503 instead, and its rows are still written by the flush that opens past the cap, so a client retry of it stores logs and spans twice. A rising figure means a shard's flushes have been stalled for about an hour. The shard accepts again once they open. The first refusal of each episode is also logged at WARN with the shard and signal. |
| `ravel_ingest_flush_all_residue_tenants_total` | Tenants a teardown drain left with buffered rows still unflushed, summed across shards. In buffered mode those rows were already acknowledged ([Consistency model](../consistency-model.md)), so a nonzero increase is data loss, not backpressure. It counts TENANTS, and a residual buffer can also hold strict-mode rows whose waiters were answered 503 and will retry, so the count is an upper bound on tenants that lost acknowledged data. The same drain also logs an ERROR per residual shard, carrying that shard's tenant count. See [Reachability during shutdown](#reachability-during-shutdown) below for when a scrape can see this change. |
| `ravel_ingest_clock_lag_refused_total` | Flushes refused because the writer's flush-open clock reading lagged the object store's observed clock (the latest response `Date` the store adapter saw) by more than the five-minute clock-skew allowance. Strict waiters get the retryable 503 and the buffer goes back for the next trigger. Nothing is written. A rising figure means this host's clock runs behind the store's and, without the refusal, publishes into an ingest hour the fold can already have sealed: fix the host clock. See [the writer clock-lag alert](#the-writer-clock-lag-alert). |
| `ravel_ingest_clock_lag_unchecked_total` | Flush-open attempts that found no store-clock observation yet, so the lag check did not run and the flush proceeded unchecked. Cumulative and never reset: the attempts a process makes before its first store response stay in the total, so the signal is a figure still growing past the process's first minute, which is a wiring defect against a store that reports a clock. A `MemoryStore`-backed process reports none, so there it grows by design. |
| `ravel_ingest_clock_lag_bypassed_at_shutdown_total` | Flush-open attempts on a `Shutdown` or channel-close drain that found a lagging reading and went on with the lag check bypassed, rather than strand rows buffered mode had already acknowledged. It counts the bypass, not the publication: the monotonic floor still applies on those passes. Those rows can land in an ingest hour the fold has sealed, invisible to token-less reads until a catalog HEAD rebuild. Each bypass also logs at WARN naming the measured lag. A nonzero figure means a writer was shut down with a lagging clock: fix the host clock, and rebuild the HEAD if a token-less read is missing the rows. |
| `ravel_ingest_flush_phase_seconds` | Logs flush latency histogram by `phase`: `permit_wait`, `resolve`, `encode`, `data_put`, `commit_build`, `commit_publish` and `total`. See the ingest guide's [logs latency histograms](../ingest.md#logs-latency-histograms) for what each phase spans. |
| `ravel_ingest_strict_ack_seconds` | Logs strict-write acknowledgement latency histogram by `phase`: `queued`, `request` and `shard_skew`. See the ingest guide's [logs latency histograms](../ingest.md#logs-latency-histograms). |
| `ravel_ingest_concurrency_shed_total` | Ingest requests rejected immediately by the process-wide in-flight concurrency ceiling (`--max-inflight-ingest-requests`), `mode` label only. |
| `ravel_ingest_head_refusal_undrained_total` | HTTP/1 ingest requests shed by the in-flight ceiling and answered without reading their body (`mode` and `reason` labels only: `unauthenticated`, `over_cap`, `busy`, `timeout`). |
| `ravel_ingest_pending_strict_acks` | Gauge. Strict ingest requests holding a pending-ack permit until their durability acknowledgement, process-wide (`mode` label only). |
| `ravel_ingest_pending_ack_shed_total` | Strict ingest writes refused by the process-wide pending strict-acknowledgement ceiling (`--max-pending-strict-acks`), `mode` label only. |
| `ravel_ingest_buffer_bytes` | Gauge. Estimated buffered ingest bytes currently held across all tenants and signals, plus in-flight OTLP HTTP gzip and Remote Write snappy decode state, plus the [declared body-path](operations/configuration.md#declared-log-body-paths) columns of the log flushes being encoded. That last part is never refused, so it can take the gauge past `ravel_ingest_buffer_bytes_limit`; new writes are then shed until the encode ends (`mode` label only). |
| `ravel_ingest_buffer_bytes_peak_1m` | Gauge. The highest value of `ravel_ingest_buffer_bytes` in the last 60 s (`mode` label only). It includes a charge that came and went between two scrapes, which the gauge does not show. Once a second the server takes the highest value since it last did so and keeps the last 60. In the first 60 s of the process this is the highest value since start. |
| `ravel_ingest_buffer_bytes_limit` | Gauge. Configured ingest buffer byte budget ceiling (`--max-ingest-buffer-bytes`), where `0` means unlimited (`mode` label only). |
| `ravel_ingest_buffer_shed_total` | Ingest requests shed before buffering by the process-wide ingest byte budget ceiling (`--max-ingest-buffer-bytes`), `mode` label only. |

Several families carry fewer signals. The missing samples are structurally
absent, not zero:

| Family | Series it carries | Reason |
|---|---|---|
| `ravel_ingest_collisions_total` | No `signal="spans"` series. | Spans derive no identity that can collide. |
| `ravel_ingest_delta_timestamp_collisions_total` | Only `signal="metrics"`. | Logs and spans have no temporality. |
| `ravel_ingest_lines_refused_without_waiter_total` | Only `signal="logs"`, every reason from zero. | Only the log router counts these refusals. |
| The three `ravel_ingest_log_piece_merge*` families | Only `signal="logs"`, every refusal reason from zero. | Only log shard buffers merge columnar pieces. |
| `ravel_ingest_body_json_parse_failures_total` | Only `signal="logs"`, from zero. | Only a log record has a body. |
| `ravel_ingest_idempotency_lookup_failures_total` | Only `signal="logs"` and `signal="spans"`. | Metrics requests take no idempotency key. |
| `ravel_ingest_idempotency_newer_marker_refusals_total` | Only `signal="logs"` and `signal="spans"`. | Metrics requests take no idempotency key. |
| The two exemplar families | Only `signal="metrics"`. | Exemplars ride on metric points. |
| `ravel_ingest_flushes_by_age_adaptive_total` | Only `signal="metrics"`. | The adaptive-delay corridor is a metrics-pipeline feature. |
| `ravel_ingest_flush_phase_seconds`, `ravel_ingest_strict_ack_seconds` | Only `signal="logs"`, every phase from zero. | Only the logs pipeline records the phase histograms. |

These families render for all three signals, so a logs-only or spans-only
process still renders a real (possibly zero) sample for each:

- `ravel_ingest_flushes_by_age_floor_total`
- `ravel_ingest_flushes_by_arrival_total`
- `ravel_ingest_arrival_coalesced_total`
- `ravel_ingest_in_flight_flushes`
- `ravel_ingest_flush_permit_wait_seconds_total`
- `ravel_ingest_queued_flushes`
- `ravel_ingest_flush_permits`
- `ravel_ingest_flush_trigger_deferred_total`
- `ravel_ingest_acknowledged_rows_lost_total`, every cause
- `ravel_ingest_acknowledged_rows_unwritten`
- `ravel_ingest_unwritten_oldest_seconds`
- The twelve `ravel_ingest_data_put*` families, the adaptive one included
- `ravel_ingest_abandoned_hour_bound_total`
- `ravel_ingest_abandoned_stale_provisioning_total`
- `ravel_ingest_grace_extended_stale_flushes_total`
- `ravel_ingest_flush_all_residue_tenants_total`
- The three `ravel_ingest_clock_lag_*` families

#### Data PUTs by flush trigger

The twelve `ravel_ingest_data_put*` families say how many data objects the
flushes put, and how large the objects were, by the trigger that opened the
flush. An ingest process renders 36 series of them, one per family and signal,
from zero. Only the ingest flushes are in them: a compaction, an erasure
rewrite and the query audit writer put data objects too, and none of those is
counted here.

- **When a flush counts.** Once, when the store accepts the PUT of its data
  object. The `ravel_ingest_flushes_*` families count a flush when it opens, so
  a flush abandoned before that PUT, or whose PUT failed, is in those families
  only. A flush whose data object landed and whose commit record then failed is
  in both.
- **What is one PUT.** One data object, not one HTTP request: a retried PUT
  counts once. `ravel_store_attempts_total` counts the requests. When the last
  attempt gets no answer, the flush is abandoned and not counted, although the
  store may hold the object.
- **Which bytes.** The body of the object, once per object. They are not wire
  bytes: retries and request headers are not in them, and neither is the commit
  record. Where the store counts wire bytes,
  `ravel_store_wire_bytes_sent_total{task="ingest",op="put"}` has those of all
  PUTs under that task, without the trigger.
- **Which trigger.** The one the flush was opened by, as in the
  `ravel_ingest_flushes_*` families. A size trigger that was deferred
  (`ravel_ingest_flush_trigger_deferred_total`) and is retried by the age tick
  opens the flush under an age trigger. While that counter rises, the age
  families can hold flushes that a full buffer caused. Two more cases land
  under an age trigger with that counter flat: a buffer left pending behind a
  strict write's flush that the age tick reaches first, and a size trigger put
  back because the clock lagged.

#### Flush log lines

An ingest flush writes two log lines about its two store calls, the PUT of the
data object and the publish of the commit record. Both have the `tracing`
target `ravel_ingest::flush_log`, so
`RUST_LOG=info,ravel_ingest::flush_log=debug` shows both, and the default level
`info` shows the first.

`flush upload slow`, at `INFO`, says that one store call was open for 1 s or
more. Each attempt of ingest's own retry loop is a call of its own.

| Field | Meaning |
|---|---|
| `signal`, `shard`, `tenant_hash`, `writer_seq` | The flush. |
| `put` | `data` or `commit`, as on `ravel_ingest_flush_store_requests_total`. |
| `open_ms` | How long the call was open. |
| `requests` | HTTP requests the call sent, the same count that it added to that counter. |
| `outcome` | `ok`, `error`, or `deadline` when the flush deadline cut the call off. |
| `left_out` | Lines dropped since the last one written. An ingest process writes at most 20 of these lines for each signal in any one second, over all its shards. |

`flush committed`, at `DEBUG`, is written once for each flush whose publish of
the commit record succeeded. An abandoned flush does not write it, not even one
whose commit record landed with the reply lost.

| Field | Meaning |
|---|---|
| `signal`, `shard`, `writer_seq` | The flush. |
| `rows` | The `sample_count` of the commit record. |
| `input_bytes` | The estimated size of the buffer that was flushed. It is not the size of the object. |
| `trigger` | What opened the flush: `size`, `age`, `age_adaptive`, `age_floor`, `arrival` or `manual`. |
| `deferred_ms` | How long before the flush opened it was first refused a slot (`ravel_ingest_flush_trigger_deferred_total`), or 0 when it was not refused. |
| `seal_to_commit_ms` | From the moment the flush took the buffer to the published commit record. It is too short, down to 0, when the clock went back. It includes the wait for a permit, the encode and every retry. |
| `data_requests`, `commit_requests` | HTTP requests of each store call, summed over the attempts of this flush. |

#### Refused writes in the log

When an ingest request does not fit in the ingest buffer
(`--max-ingest-buffer-bytes`), the server refuses it with HTTP 429 (gRPC
`RESOURCE_EXHAUSTED`) and adds 1 to `ravel_ingest_buffer_shed_total`. On OTAP,
where one stream carries many batches, each refused batch adds 1. The log has
one pair of lines for each period of refusals, and not a line for each request.
Both have the `tracing` target `ravel_server::ingest_buffer_watch` and show at
the default level `info`. Neither names a tenant or an object key.

`ingest buffer refusing requests`, at `WARN`, starts a period. A task that
reads the counter once a second writes it when it sees a new refusal and saw
none in the 10 s before.

| Field | Meaning |
|---|---|
| `refused` | Requests refused since the tick before. |
| `buffer_bytes`, `limit_bytes` | `ravel_ingest_buffer_bytes` at this tick, and its limit. |
| `buffer_peak_bytes` | The highest value of `ravel_ingest_buffer_bytes` since the tick before. |
| `metrics_unwritten_rows`, `logs_unwritten_rows`, `spans_unwritten_rows` | `ravel_ingest_acknowledged_rows_unwritten` of that signal. |
| `metrics_open_flushes`, `logs_open_flushes`, `spans_open_flushes` | `ravel_ingest_shard_open_flushes` of that signal, as `shard:flushes` with commas between: `0:1,2:9` is one on shard 0 and nine on shard 2. Shards with none are left out, and `none` says that no shard has one. |
| `metrics_oldest_unwritten_ms`, `logs_oldest_unwritten_ms`, `spans_oldest_unwritten_ms` | `ravel_ingest_unwritten_oldest_seconds` of that signal, in milliseconds. |

`ingest buffer refusals ended`, at `INFO`, ends the period, at the first tick
that comes 10 s or more after the last tick that saw a refusal.

| Field | Meaning |
|---|---|
| `refused` | Requests refused in the whole period. |
| `duration_ms` | From the first tick that saw a refusal to the last one that did. It is 0 when one tick saw them all. |

How to read them:

- The times are those of a tick and not of a refusal. The start of a period and
  `duration_ms` are right to within one tick, 1 s, unless the process itself
  stalls and the tick comes late.
- Refusals less than 10 s apart are one period, so a buffer that fills again
  every few seconds writes one pair.
- The buffer can have drained between the refusal and the tick. Then
  `buffer_bytes` is low and `buffer_peak_bytes` is near `limit_bytes`. When both
  are well under the limit, a request was refused because it is large itself.
- One shard with many more open flushes than the others, and a high age for that
  signal, is a shard whose flushes do not end: see
  [Find a stalled shard](#find-a-stalled-shard).
- A process that stops inside a period does not write the second line.

#### The writer clock-lag alert

A refused flush means that a writer's clock runs behind the object store's
clock by more than the clock-skew allowance. The refusal does not clear until
the host clock converges. Nothing that the flush does moves either clock, so
every retry refuses again.

The refused rows are never dropped. The flush puts them back in the buffer,
in strict and buffered acknowledgement mode alike. The buffer grows until the
process-wide byte budget is full. After that, new writes to that process are
shed with HTTP 429 (gRPC `RESOURCE_EXHAUSTED`).

The rule ships as the `ravel-ingest-clock` group.

```yaml
groups:
  - name: ravel-ingest-clock
    rules:
      - alert: RavelWriterClockLagRefused
        expr: |
          increase(ravel_ingest_clock_lag_refused_total[10m]) > 0
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: >-
            A Ravel writer's clock runs behind the object store's clock, so its
            {{ $labels.signal }} flushes are refused
```

The other two clock-lag counters do not page:

- `ravel_ingest_clock_lag_unchecked_total` counts flushes made before any
  store time was observed. The observation is kept per store instance. The
  server's startup requests and its ingest writes share the default store,
  whose S3 connector records the `Date` of every response. On S3 the expected
  value is therefore 0. A nonzero value there is a wiring defect to file, not
  an incident.
- `ravel_ingest_clock_lag_bypassed_at_shutdown_total` is teardown residue. It
  moves on a process that is already exiting, so an alert on it fires after
  the process that could act on it is gone. Read it after a rollout, beside
  the history of the refusal counter.

#### The acknowledged-loss alert

A buffered write is acknowledged when it is admitted to memory, so a flush
that is dropped unwritten loses rows the client was already told were
accepted, and no client sees an error for them. A strict waiter in the same
flush gets an error and can retry; a buffered row cannot.
`ravel_ingest_acknowledged_rows_lost_total` counts those buffered rows, by
`signal` and `cause`, and each increase comes with an ERROR log line that names
the signal, the cause and the number of rows. Any increase pages: the rows are
gone, and no client reports it.

| `cause` | What happened | What to do |
|---|---|---|
| `retry_exhausted` | The data or commit PUT did not land before the flush's deadline (at most `max_flush_lifetime` after its permit grant), or the store refused it for good. | Fix the store or its credentials. |
| `queue_deadline` | The flush's lifetime ran out while it waited for a permit or for its encode on the write gate. | Find what holds the shard's permits or the write gate. |
| `hour_bound` | The flush got its permit after its ingest hour's bound. | Find the stalled flush that held the permits. |
| `stale_provisioning` | The provisioning view stayed untrusted until the hold was spent, or a shutdown could not confirm it. | Fix the reads of the provisioning record. |
| `input_rejected` | The flush could not be built: an unusable clock reading, or an encode, data-key or commit-record failure. | Check the host clock; otherwise report the ERROR line as a defect. |
| `gate_fault` | The write gate returned no result for the encode: the job panicked, or the runtime cancelled it at shutdown. | Report a panic as a server defect. |
| `shutdown_residue` | A shutdown drain ended with the rows still in a buffer. | Fix the host clock: see [Shutdown lost acknowledged rows](operations/troubleshooting.md#shutdown-lost-acknowledged-rows). |
| `format_floor` | The bucket's format floor rose above the version this build writes. | Upgrade this writer. |
| `compat_refused` | The `sys/compat` activation policy refused the flush. | Read `reason` on `ravel_compat_publish_refused_total`. |
| `shutdown_overrun` | `--shutdown-timeout` ended the drain with the rows not yet written. | Fix the slow store, or raise `--shutdown-timeout` and the termination grace period. |
| `merge_refused` | A buffer or a flush refused to merge the rows after the 2xx: two label sets under one series id or two value kinds in one series, or two attribute blobs under one log stream id, or log rows that cannot be converted. Always 0 for `spans`. | Read the ERROR line, and `ravel_ingest_collisions_total` or `ravel_ingest_lines_refused_without_waiter_total`. |

The number is an upper bound in five cases:

- `retry_exhausted` counts the rows of a commit PUT that landed with its reply
  lost. They are in the store.
- `compat_refused` does the same when the refusal comes between two attempts
  of the commit PUT and an earlier attempt landed with its reply lost.
- A buffered request that spans several shards can fail on one after another
  took its rows. The client got an error, and those rows count if they are
  dropped later.
- A client can leave after its rows were enqueued and before the response.
  Those rows count too if they are dropped.
- `shutdown_overrun` counts every row not yet written when the timeout
  expired. A flush in flight can still commit before the process exits, and
  one that is dropped in that time is counted again under its own cause. A
  request still waiting for its acknowledgement is counted too.

The counter does not show a crash. Nor does it move when a shard actor dies
with rows in its buffers: `ravel_ingest_shard_deaths_total` shows the death,
and the rows stay in `ravel_ingest_acknowledged_rows_unwritten`, where only a
later shutdown overrun counts them. A shutdown that ends in time, but logs
`listener join exceeded its shutdown sub-budget`, can lose writes that it
acknowledged after its last flush, and the counter does not show them. The same
holds for a write acknowledged after an overrun was counted and before the
process exits. The two shutdown causes move while the process is exiting, so
find them through their ERROR lines
([Reachability during shutdown](#reachability-during-shutdown)).

The rule ships as the `ravel-ingest-loss` group. It fires on the first
increase, with no `for:`.

```yaml
groups:
  - name: ravel-ingest-loss
    rules:
      - alert: RavelIngestAcknowledgedRowsDropped
        expr: |
          sum by (signal, cause) (increase(ravel_ingest_acknowledged_rows_lost_total[10m])) > 0
        labels:
          severity: critical
        annotations:
          summary: >-
            Ravel lost {{ $labels.signal }} rows it had acknowledged in
            buffered mode ({{ $labels.cause }})
```

The five `ravel_ingest_abandoned_*_total` counters are not the alert's input.
They count flushes of either mode, so they also move for a flush that held
only strict rows, whose clients got an error, and they stay the signal for a
stuck backend. On a server under `--required-ingest-mode strict` no write is
acknowledged as buffered, so the row counter stays at 0 there. The
[troubleshooting guide](operations/troubleshooting.md#acknowledged-rows-dropped-without-a-crash)
has the procedure.

#### Per-tenant PUT attribution (`ravel_ingest_attribution_puts_total`)

Labels: `mode`, `tenant_hash`, `signal`.

| Metric | Meaning |
|---|---|
| `ravel_ingest_attribution_puts_total` | Object-store PUT requests attributed to completed flushes, by tenant and signal. |

Use this family to find which tenant generates the PUT bill. Each completed
flush charges 2 PUTs (a data object and a commit record) to the flushing
tenant. The ingest router tracks the charge per signal in a bounded top-K
structure that follows at most 1024 tenants.

The `tenant_hash` label is bounded separately, by the
`--metrics-tenant-labels` allowlist and the
[`tenant_hash="other"` fold](#the-tenant_hashother-fold). A tenant outside
the allowlist never gets its own series here, however much it contributes to
the top-K table.

### Per-shard ingest skew (`ravel_ingest_shard_*`)

Labels: `mode`, `signal`, `shard`. No sample combines `shard` with
`tenant_hash`.

| Metric | Meaning |
|---|---|
| `ravel_ingest_shard_messages_enqueued_total` | Write messages the router sent into this shard's channel (`Write` on every signal, plus `WriteColumnar` on logs). |
| `ravel_ingest_shard_messages_processed_total` | Write messages this shard's actor pulled and handled. |
| `ravel_ingest_shard_queue_depth` | Gauge. `messages_enqueued - messages_processed` at read time, saturating at zero: write messages still in the channel. Flush and shutdown requests are not counted. |
| `ravel_ingest_shard_open_flushes` | Gauge. Flushes this shard has spawned that have not ended, waiting for a permit or running. `ravel_ingest_queued_flushes` is the sum over the shards. |
| `ravel_ingest_shard_on_actor_seconds_total` | Merge-and-pin work the single-threaded shard actor genuinely serialises, nanoseconds rendered as seconds. |
| `ravel_ingest_shard_flush_permit_wait_seconds_total` | This shard's flush backpressure: a sum over concurrently waiting tasks, so it can exceed wall time. |
| `ravel_ingest_shard_off_actor_seconds_total` | The whole of this shard's flushes once their permit is granted: encode, the data-object PUT, and the commit-record publish on every signal, plus exemplar admission on the metrics pipeline only. |

How the family renders:

- An idle shard renders at zero, up to the configured `--shards` count. The
  renderer emits a sample for every index from 0 to `--shards - 1`, plus any
  index at or above it that has recorded activity. An idle shard that reads
  zero is a finding, not an absent series.
- The bound is the configured default (each router's `shard_count()`), not
  the live shard count of a tenant. A tenant resharded above the default
  renders its extra shards only after they record something. An idle shard
  above the default does not render.
- The accumulator is keyed by shard index alone. During a reshard, or when
  tenants run different shard counts, one `shard` value sums the actor of
  every generation at that index. `ravel_ingest_shard_open_flushes` is the
  exception: it shows the count of the actor that wrote it last.
- Each gateway or `all` process adds `7 * signals * shards` series to its
  scrape when no tenant's shard count differs from the configured one. Three
  signals and the `--shards` default of 4 <!-- pin: server:--shards --> make 84. The count grows when a
  tenant resharded above the default records activity on a higher index.

See [the per-shard skew section of the ingest
reference](../ingest.md#per-shard-skew) for the meaning of the seven underlying
`ShardSkewStats` fields and the ordering guarantees that a single read does
and does not carry.

A pinned shard shows as one `shard` value that carries the load the others do
not. Compare `rate(ravel_ingest_shard_messages_enqueued_total[5m])` across
`shard` for a fixed `signal`. A collector that sends every stream from one
resource attribute set lands entirely on one series. Raising `--shards` does
not spread that load. See [the ingest
guide](ingest.md#per-pod-resource-attributes-and-shard-spread) for the
collector-side fix.

#### Find a stalled shard

Read three series together, for one `signal`. In a quiet tenant a row waits in
its buffer for up to `--max-flush-delay-idle`, or about an hour when
`--idle-flush-byte-floor` is set. When `ravel_ingest_unwritten_oldest_seconds`
keeps rising past that, a row is overdue. The `shard` whose
`ravel_ingest_shard_open_flushes` stands above the others, close to
`ravel_ingest_flush_permits` or over it, is the one whose flushes do not end.
One tenant alone stops at its `--max-inflight-flushes-per-tenant`, which is one
less than the permits by default, until a buffer passes a backstop. When every
shard stands there, suspect the object store and not one shard:
[Recognising a storage fault from ingest](../ingest.md#recognising-a-storage-fault-from-ingest)
has the readings that confirm it.

The age is taken at the scrape, from an arrival that each shard publishes:

- Unless the clock steps back, it can be too old but not too young. A shard
  looks for its oldest row again at each flush tick (200 ms, or a quarter of
  `--max-flush-delay` when that is shorter, but not under 25 ms), so a row
  written since the last tick can still be the one it names. A shard that is
  busy ticks late. On metrics, a flush that checks an earlier abandoned commit
  after its own counts until that check ends.
- A row that waits in a shard's channel is not in the age yet.
  `ravel_ingest_shard_queue_depth` shows those writes.
- When a flush task panics, its shard actor dies. The age then keeps the oldest
  arrival among the buffers and flushes with buffered-mode rows that the actor
  held, until the process exits, as `ravel_ingest_acknowledged_rows_unwritten`
  keeps their rows. This is the same on all three signals, and
  `ravel_ingest_shard_deaths_total` shows the death. On logs and spans, whose
  dead shards are not started again, `ravel_ingest_shard_open_flushes` keeps the
  shard's last count too.

### Log postings and dynamic columns

Labels: `mode` and `signal`. One series renders per pipeline that builds a
POSTINGS index, so an idle pipeline that is configured still renders its
zero. These families are ingest-side and render where ingest runs.

| Metric | Meaning |
|---|---|
| `ravel_logs_postings_objects_total` | Flushed log objects that carried a POSTINGS section, by signal (the denominator for average section bytes per indexed object). |
| `ravel_logs_postings_bytes_total` | Cumulative encoded POSTINGS section bytes across flushed log objects, by signal. |
| `ravel_logs_postings_indexed_fields_total` | Cumulative count of indexed fields that emitted a posting list, summed over objects, by signal. |
| `ravel_logs_postings_distinct_values_total` | Cumulative distinct-value count across non-capped indexed fields, summed over objects, by signal. |
| `ravel_logs_postings_capped_fields_total` | Indexed fields dropped from POSTINGS for exceeding the per-field distinct-value cap, summed over objects, by signal. |
| `ravel_logs_dynamic_columns_used_total` | Distinct (name, type) attribute pairs that received a real dynamic column, plus one per extracted body path, summed over flushed log objects, by signal. |
| `ravel_logs_dynamic_columns_overflowed_total` | Distinct (name, type) attribute pairs that overflowed the max_dynamic_columns budget and folded into attrs_raw, summed over flushed log objects, by signal. |
| `ravel_logs_dynamic_columns_used_max` | Gauge. Largest per-object dynamic-column count seen so far, by signal: the budget-pressure signal that rises before any object overflows max_dynamic_columns. |

- A climbing `ravel_logs_dynamic_columns_overflowed_total`, or a
  `ravel_logs_dynamic_columns_used_max` gauge near the configured budget,
  means that a tenant's attribute set, with its declared body paths, has
  outgrown its `max_dynamic_columns`.
  Ravel then folds attributes into the raw column.
- A climbing `ravel_logs_postings_capped_fields_total` means that a single
  high-cardinality field hits the per-field distinct-value cap.

### Query-side pruning (`ravel_logs_prune_*`)

Labels: `mode` and `signal="logs"`. These query-side counters cover the logs
scans and render where queries run.

| Metric | Meaning |
|---|---|
| `ravel_logs_prune_blocks_total` | Blocks the logs scans considered before postings pruning, cumulative (the denominator of prune selectivity). |
| `ravel_logs_prune_blocks_survived_total` | Blocks that survived postings pruning and were scanned, cumulative (the numerator of prune selectivity). |
| `ravel_logs_prune_blocks_pruned_by_postings_total` | Blocks dropped by the POSTINGS index before scanning, cumulative. |

Prune selectivity is `survived / total`. A ratio near 1 means that the
POSTINGS index drops almost nothing and the scans read most blocks. Either
the queries use predicates that the index cannot serve, or the index does not
discriminate for this workload.

### Count-index reads (`ravel_logs_count_index_outputs_total`)

Labels: `mode`, `signal="logs"` and `reason`. With `--count-index-reads`
on, the default, each `has_word` count the shortcut answers adds one per output of the
statement (one (shard, ingest hour) group of compacted objects with a
served object the statement's `ts` window does not exclude) under the
reason that output took. An output whose served objects all lie outside
the window is not read and adds nothing.

| Metric | Labels | HELP text |
|---|---|---|
| `ravel_logs_count_index_outputs_total` | `mode`, `signal`, `reason` (`missing`, `corrupt`, `stale`, `overlapping`, `incompatible`, `unindexed`, `erasure_pending`, `covered`, `not_collected`, `reservation_refused`) | Count-index outputs of has_word counts, by outcome: covered answered from the index, erasure_pending verified against bodies, any other reason fell back to the scan. |

A `covered` output reads no body page when none of its objects straddles
the statement's `ts` window. A straddling object's SKIP_IDX is read, as a
whole-object GET when the object is at or below the block-range threshold,
and its edge blocks are read and decoded. `erasure_pending` outputs read
every block inside the window whose count for the word is non-zero, and
drop the rows the pending erasures erase over the merged resource, scope
and record view. Every other reason is a fallback to the scan for that
output. A rising `stale` or `missing` share means the indexes lag
compaction; `reservation_refused` means the statement's memory pool
refused a `.cidx` read. One statement's figures come back in the
response's `stats.countIndex` ([query engine
reference](../query-engine.md)). The test
`q01_zero_body_pages_through_sql_handler` asserts the counter on `/metrics`
and the stats on the response.

### Catalog integrity (`ravel_catalog_*`)

Labels: `mode`.

| Metric | Meaning |
|---|---|
| `ravel_catalog_interlock_violations_total` | Unlisted L0 commit records observed postdating a compaction record in their bucket. |
| `ravel_catalog_compaction_input_set_conflicts_total` | Buckets observed holding two compaction records with different input_set_hash. |
| `ravel_catalog_dominated_compaction_records_total` | Version 1 compaction records a bucket resolution dropped because one live erasure rewrite covers every input they name. Counted once per resolution that drops the record. |
| `ravel_catalog_erasure_overlap_conflicts_total` | Compaction records of either version, not dominated and not named by any rewrite's chain, that a bucket resolution found sharing inputs with a live erasure rewrite that does not cover all of them. Counted once per resolution; the record is not dropped and each pair logs at WARN. |
| `ravel_catalog_isolation_breach_total` | Hard-failed queries, fold ticks and scrub checks from a HEAD, snapshot part or postings tenant_hash mismatch or an out-of-prefix listing result, plus on-demand fold entry comparisons that refused a foreign snapshot part (these fail nothing: the route treats the snapshot as changed). |
| `ravel_catalog_column_stats_decode_refusals_total` | Column-statistics objects the HEAD referenced that the reader refused to decode: an oversized declared body, corruption, or a checksum or header failure. Counted on every load, not once per object. |
| `ravel_catalog_column_stats_budget_skips_total` | Column-statistics part loads the process memory budget refused. The part is left uncovered and the query scans it, with the same answer. Counted on every load: nothing remembers the refusal, so while the budget stays short each query fetches that part's statistics object again and discards it. |
| `ravel_catalog_column_stats_decode_panics_total` | Column-statistics decode jobs that panicked on the read CPU gate. Counted on every load. A job the gate cancelled at shutdown is not counted. |
| `ravel_catalog_column_stats_cache_refusals_total` | Column-statistics cache inserts refused because one part's entry is larger than the whole column-statistics cache byte budget. The entry is served but not cached. Reads 0 both when the cache is disabled and when it is enabled and idle. |
| `ravel_catalog_column_stats_cache_evictions_total` | Column-statistics cache part entries evicted, least recently used first, to stay within the cache byte budget. Reads 0 both when the cache is disabled and when it is enabled and idle. |
| `ravel_catalog_column_stats_cache_held_bytes` | Gauge. Bytes the column-statistics cache holds now: the sum of its live part entries, each weighing its records' encoded length with only the requested dictionaries kept. Reads 0 both when the cache is disabled and when it is enabled and holds nothing. |
| `ravel_catalog_column_stats_decoded_bytes_total` | Decompressed body bytes, not wire bytes, of the column-statistics objects that query loads decoded, counted once per decoded body. A part served from the cache adds nothing, and so does an object the reader refused to decode. |
| `ravel_catalog_decoded_cache_reserved_bytes{cache}` | Gauge, one sample per decoded-output cache: `cache="part"` for decoded snapshot parts, `cache="postings"` for decoded name postings. Bytes the memory reservations of that cache's entries carry, summed across every tenant; each entry weighs its object's declared uncompressed length. An entry leaves this figure when the cache drops it, even while a running query still holds it and its reservation. |
| `ravel_catalog_record_cache_held_bytes{cache}` | Gauge, one sample per record cache: `cache="commit"` for resolved commit records, `cache="compaction"` for L1 compaction records. Bytes the cache's entries are charged, summed across every tenant: the figure each cache evicts on, not its entry count times the 900-byte planning rate. Divided by `ravel_catalog_record_cache_entries` for the same `cache`, it is the measured bytes per entry that sizes `--catalog-record-cache-max-bytes` and `--catalog-record-cache-max-bytes-per-tenant` (see the [caching guide](caching.md)). |
| `ravel_catalog_record_cache_entries{cache}` | Gauge, one sample per record cache, labelled as above. Entries the cache holds, summed across every tenant. A tenant's entries leave both figures when the cache evicts that tenant. |
| `ravel_catalog_record_cache_hits_total{cache}` | Counter, one sample per record cache, labelled as above. Lookups the cache answered, summed across every tenant. |
| `ravel_catalog_record_cache_misses_total{cache}` | Counter, one sample per record cache, labelled as above. Lookups the cache could not answer, summed across every tenant. On the resolve path each commit-record miss is followed by one GET of the record. This is the counter that shows an unfolded tail past the record-cache budget: once warm, a query misses only the commits published since the previous query, so misses per query that stay above that (and climb as the tail grows) mean the caches do not hold the tail and every query re-reads the rest. Raise `--catalog-record-cache-max-bytes`, or `--catalog-record-cache-max-bytes-per-tenant` where it is set (see the [caching guide](caching.md)). |
| `ravel_catalog_record_cache_evictions_total{cache,reason}` | Counter, one sample per record cache and reason. Entries the cache evicted, summed across every tenant: `reason="tenant_ceiling"` to hold one tenant inside its per-tenant bound, `reason="process_budget"` to hold every tenant inside the process-wide `--catalog-record-cache-max-bytes`. Tombstone invalidation and the idle-tenant sweep drop entries without counting here. |
| `ravel_catalog_record_cache_declined_total{cache}` | Counter, one sample per record cache, labelled as above. Admissions declined because the shared memory budget (`ravel_memory_budget_bytes`) had no room for the bytes the entry would hold, summed across every tenant: the resolve used the record uncached and failed nothing. A commit entry's derivation declined the same way counts too. A rising count means the shared budget is full when the caches admit, so the misses that follow are re-read from the store. |
| `ravel_catalog_decode_reserve_retries_total` | Catalog decode reservations retried after the decoded-output caches dropped entries to make room. Moves only when the process memory budget refuses a catalog decode reservation that dropping cached entries could admit. It reads 0 where that budget is unlimited (`gateway` mode, or a host whose memory size is unknown and no `--memory-budget-bytes` is set), and a refusal the host-memory gate makes never moves it. |
| `ravel_catalog_decoded_cache_memory_evictions_total` | Decoded snapshot-part and name-postings cache entries the catalog dropped for a reservation the process memory budget refused, one per entry dropped. Two paths move it: the budget's pressure evictor, for a refusal from any consumer (a SQL scan, a fetcher, a live reader or a catalog decode) by the ledger limit or the host-memory gate, and the catalog's own retry of a decode the ledger limit refused, the retry `ravel_catalog_decode_reserve_retries_total` counts. The pressure evictor drops only entries no query holds and does not count a held entry it skips. It reads 0 where that budget is unlimited (`gateway` mode, or a host whose memory size is unknown and no `--memory-budget-bytes` is set) unless the decoded column-block cache is on there and the host-memory gate refuses a reservation while unheld entries are cached. |
| `ravel_catalog_decoded_cache_byte_bound_evictions_total` | Decoded snapshot-part and name-postings cache entries the catalog dropped, least recently used first across every tenant, to keep the two caches together within their byte bound: 1% of the process memory budget. Not counted in `ravel_catalog_decoded_cache_memory_evictions_total`. Reads 0 where that budget is unlimited (`gateway` mode, or a host whose memory size is unknown and no `--memory-budget-bytes` is set), since no bound is set there. |
| `ravel_catalog_decoded_cache_byte_bound_refusals_total` | Decoded snapshot parts and name-postings objects the catalog did not cache because each alone is larger than that byte bound. The query that decoded one still uses it, and the next query that needs it decodes it again. Reads 0 where the budget is unlimited, as above. |

The first two counters count an anomaly that the query resolves past. Each
`ravel_catalog_isolation_breach_total` increment is a query, a fold tick or a
scrub check that failed with an explicit isolation-fault error, or an
on-demand fold entry comparison that refused a foreign snapshot part and
treated the snapshot as changed instead of failing. The scrub
reads a foreign snapshot part in its covering-postings load and in its
seal-divergence check, so each scrub tick counts it twice until it is fixed,
or once while the HEAD carries no postings reference.
`ravel-cli catalog verify`, `ravel-cli catalog fold --rebuild-key-index` and
`ravel-cli load` fail on the same fault with a non-zero exit instead.
[Troubleshooting](operations/troubleshooting.md) gives its alert rule.

The two column-statistics decode counters fail no query: a query whose statistics
object cannot be decoded reads the data instead, at the cost of scanning what
the statistics would have pruned. A figure that keeps climbing means a folded
HEAD keeps pointing at an object that cannot be decoded, so that tenant runs
with no column statistics for it. A WARN naming the tenant, signal and object
key is logged once per object.

### Catalog fold liveness (`ravel_catalog_fold_*`)

Labels: `mode`, `signal`. Each folded signal (`metrics`, `logs`, `spans`) has
one series. The mode decides which of these families a process renders:

| Mode | Renders | Reason |
|---|---|---|
| `maintain`, `all` | All of them. | These modes run the scheduled fold. |
| `query` | The cycle, failure and dropped-dictionary counters. No gauge, no restart counter and no refold counter. | It folds only on a call to the on-demand `POST /api/v1/admin/fold` route, so the failures of an on-demand fold are visible on `/metrics`. It has no scheduled loop to restart. Nothing makes an on-demand fold recur, so the mode has no liveness gauge. |
| `gateway` | None. | It mounts no fold route. |

`--disable-fold` stops the loop inside a folding mode. Such a process still
renders every family and reports zeros permanently.

The `ravel_catalog_fold_stamped_*` pair shares this prefix and belongs to
[Declared-column statistics](#declared-column-statistics), which states where
the pair renders.

| Metric | Meaning |
|---|---|
| `ravel_catalog_fold_cycles_total` | Catalog folds of this signal that completed successfully, no-op folds included. |
| `ravel_catalog_fold_failures_total` | Catalog folds of this signal that failed. The fold retries on the next tick and never fails a query directly. |
| `ravel_catalog_fold_column_stats_dictionaries_dropped_total` | Column-statistics dictionaries that successful folds of this signal in this process dropped to fit a part's statistics under the reader ceiling, the sum of each fold report's dropped-dictionary figure. A failed fold adds nothing. Covers the scheduled fold and the on-demand fold route. |
| `ravel_catalog_fold_last_success_timestamp_seconds` | Gauge. Unix time of the last successful fold of this signal in this process, `0` if none has succeeded since it started. |
| `ravel_catalog_fold_loop_restarts_total` | This signal's fold loop caught panicking and restarted by its supervisor in this process. Rendered under the same rule as the gauge above: only where the fold runs on a schedule. |
| `ravel_catalog_fold_refold_requests_dropped_total` | Pending re-fold requests evicted from this process's in-memory queue because it already held 256 `(tenant, signal)` pairs, one per evicted pair. Labelled by `mode` only: one queue serves every signal. Two senders queue hours for the scheduled fold of a pair: a maintain sweep that finds an hour held by a named snapshot, and the erasure pass, which queues the hours whose snapshot entries still name an input a pending request's rewrite superseded, and in the same send the hours whose snapshot entries keep a completed request's `.dreq` past its protection horizon. An evicted request is sent again by a later sweep pass that finds the hold, or by the next erasure pass that finds HEAD still naming the input. A pair removed because the process no longer folds it, or because the fold no longer maintains the tenant, is not counted here. Rendered under the same rule as the gauge above, and moves only in a process that runs the maintenance loop (`maintain`, or `all` without `--disable-maintenance`) and whose scheduled fold is enabled: `--disable-fold` there leaves the queue unfed, and an `all` process started with `--disable-maintenance` runs no sweep or erasure pass. |

Read the age of the gauge. The two counters move while the fold runs. When
the fold stops, only the age of the gauge moves. A stopped fold gets worse
with time: the unsealed span grows for as long as nothing seals it. A cold
recent-window query over a wide enough unsealed span then exceeds its
per-query object-store request budget and is refused.

A no-op fold counts as a cycle and advances the gauge. A fold seals an ingest
hour only after `max_flush_lifetime + clock_skew_allowance +
fold_safety_margin` has elapsed past the end of that hour, so on a quiet
tenant almost every cycle publishes nothing.

The fold runs as one independent task per signal, each with its own loop. One
signal's fold can stop while the other two keep running, so each signal has
its own series.

Each loop runs under a supervisor. The supervisor catches a panic in a tick
body, counts it on `ravel_catalog_fold_loop_restarts_total` for that signal,
and logs it at error level. It respawns the loop after a bounded backoff that
doubles from 1 s to 60 s and resets when an attempt completes a tick. A
respawned attempt ticks as soon as its backoff ends, not after a further fold
interval. At the defaults:

| Loop behaviour | Restarts counted |
|---|---|
| A single transient panic | 1. The panic costs one skipped tick. |
| A panic on every other tick | About 3 per 15 minutes, one per fold interval. |
| A panic on every tick | 20 in the first 15 minutes and 15 in every 15 minutes after. The loop restarts at 0, 1, 3, 7, 15, 31, 63 and 123 s after its first panic and every 60 s after that. It folds nothing. |

`RavelCatalogFoldLoopCrashLooping` fires on more than 5 restarts in 15m. A
loop that panics on every tick crosses that threshold 31 s after the first
panic. The other two rows stay under it. The liveness gauge cannot report a
crash loop on one replica: the replica keeps heartbeating and keeps its
pairs, while its peers hold the fleet-wide maximum fresh.

#### The fold-stalled alert

The rules ship as the `ravel-catalog-fold` group.

```yaml
groups:
  - name: ravel-catalog-fold
    # RavelCatalogFoldStalled fires on any deployment where some signal has
    # no fresh fold, which includes a fleet that never folds at all: a fleet
    # running neither --mode maintain nor --mode all (the two modes that fold
    # on a timer, ADR-1693), or one running --disable-fold everywhere. Such a
    # fleet must drop this rule or inhibit it; the state walkthrough below
    # explains why that opt-out is deliberate. A gateway-only or query-only
    # fleet is in that class. Neither mode renders
    # ravel_catalog_fold_last_success_timestamp_seconds, so the `absent()` arm
    # is what fires there. A query process does render
    # ravel_catalog_fold_cycles_total and _failures_total, for the on-demand
    # `POST /api/v1/admin/fold` route it keeps; a gateway process folds by no
    # route and emits no fold series at all.
    rules:
      - alert: RavelCatalogFoldStalled
        expr: |
          (
            time() - max by (signal) (
              ravel_catalog_fold_last_success_timestamp_seconds
            ) > 4800
          )
          or
          absent(ravel_catalog_fold_last_success_timestamp_seconds)
        for: 10m
        labels:
          severity: critical
        annotations:
          summary: >-
            No Ravel process has completed a catalog fold of signal
            {{ $labels.signal }} for longer than the unsealed ingest span the
            configuration allows
          description: >-
            The unsealed span for this signal grows for as long as this holds,
            and a cold recent-window query over a wide enough span is refused
            for exceeding its object-store request budget. Check
            ravel_catalog_fold_failures_total for the same signal for a fold
            that is running and failing, and the fold task's logs for the
            underlying store error.
      - alert: RavelCatalogFoldLoopCrashLooping
        # The shape RavelCatalogFoldStalled cannot catch since the fold became
        # partitioned. A replica whose loop for one signal keeps panicking goes
        # on heartbeating, so it stays in the live set and keeps its pairs,
        # while its peers' fresh gauges hold max by (signal) under the stalled
        # threshold. This counter is the only figure that moves.
        # At the defaults (300 s fold interval, restart backoff 1 s doubling
        # to 60 s) a restarted attempt ticks as soon as its backoff ends, so
        # a loop panicking on every tick restarts at 0, 1, 3, 7, 15, 31, 63
        # and 123 s after its first panic and every 60 s after that: 20
        # restarts in its first 15m and 15 in every 15m after. A single
        # transient panic is 1, and a loop panicking on every other tick is
        # about 3, one per fold interval. More than 5 is crossed 31 s into a
        # crash loop and stays crossed, so the alert fires about 15.5 minutes
        # after the loop starts panicking, plus scrape and evaluation delay.
        # Panics only: a tick hung on a store call that never returns moves
        # no counter here.
        expr: |
          increase(ravel_catalog_fold_loop_restarts_total[15m]) > 5
        for: 15m
        labels:
          severity: warning
        annotations:
          summary: >-
            A Ravel catalog fold loop for {{ $labels.signal }} is panicking and
            restarting repeatedly
          description: >-
            The supervisor is catching a panic and restarting this signal's
            fold loop faster than the loop is making progress, so the pairs
            this replica owns are going unfolded while the rest of the fleet
            looks healthy. Read this process's logs for the panic itself. No
            aggregation, unlike RavelCatalogFoldStalled: the point is the one
            replica, and a peer's health must not average it away.
      - alert: RavelCatalogFoldFailing
        expr: |
          sum by (signal) (rate(ravel_catalog_fold_failures_total[15m])) > 0
        for: 30m
        labels:
          severity: warning
        annotations:
          summary: Ravel catalog folds of {{ $labels.signal }} are failing
          description: >-
            The fold retries each tick, so a transient store fault clears on
            its own. A sustained failure rate does not, and it precedes
            RavelCatalogFoldStalled by however long the threshold there
            allows.
```

A fleet that never folds must opt out of `RavelCatalogFoldStalled`. The rule
fires on a fleet that runs neither `maintain` nor `all`, and on one that runs
`--disable-fold` everywhere. Drop the rule or inhibit it on such a fleet.
With `--disable-fold` set, the rule pages about ten minutes after start, so
silence it when you set the flag. The page is a true report: the unsealed
span grows without a fold to seal it.

How to read the `RavelCatalogFoldStalled` expression:

- **`max by (signal)` aggregates across the fleet.** A replica can correctly
  have a stale gauge. Each `maintain` process owns the tenant/signal pairs
  that the rendezvous hash assigns it. A peer folds a pair that the process
  does not own, and that fold never stamps the gauge of the process. The loop
  also skips its tick when `HEAD` is already fresher than `fold_interval`.
- **The grouping is by `signal`.** Each process has three independent fold
  loops, one per signal. One replica's idle loop is healthy while a peer
  still folds and stamps that signal. An ungrouped `max()` collapses the
  three signals into one number that two healthy loops keep fresh while the
  third is dead fleet-wide. With the grouping, the alert carries the `signal`
  whose history stopped sealing.
- **One process's loop is a single point of failure in two cases.** The
  first is a deployment with one folding replica. The second is a
  signal-specific fault that stops that loop on every replica at once.
- **`or absent(...)` covers a family that is not scraped at all.** Examples
  are a fleet scaled to zero, a fleet that crash-loops fast enough that its
  targets go stale, and a scrape-config edit that drops the job. The
  staleness operand is empty in those cases and stays silent. An alert from
  the `absent()` branch carries no `signal` label. It renders an empty
  `{{ $labels.signal }}` and means that the whole family stopped arriving.
- **The expression has no `mode` filter.** `maintain` runs the scheduled
  fold, so a `mode!="maintain"` filter discards the only fresh sample on a
  maintenance-only fleet. `gateway` and `query` do not fold on a timer and
  render no fold series at all, so they contribute no `0` for a filter to
  exclude.

What the rule does in each state of the fleet:

| What the fleet is doing | Series at the scrape | Staleness operand | `absent()` operand | Alert |
|---|---|---|---|---|
| Nothing scraped at all | none | empty | fires | **fires** |
| Only `gateway` and `query` nodes scraped, intentionally | none | empty | fires | **fires** (opt out) |
| Healthy folding fleet | 3 per `maintain`/`all` process, fresh on every replica that owns pairs | under threshold for all 3 signals | silent | silent |
| Healthy fleet, one `maintain` replica the hash gives no pairs | 3 on that replica, all at `0`, fresh on its peers | under threshold: the fleet-wide max is a peer's fresh sample | silent | silent |
| Folding fleet scraped, every fold loop stalled | 3 per folding process, all stale | over threshold for all 3 signals | silent | **fires** |
| Every `maintain` node dead, `gateway`/`query` nodes alive | none | empty | fires | **fires** |
| One signal's loop crash-looping on every folding replica | 3 per folding process: 2 fresh, 1 stale | over threshold for that one signal | silent | **fires** for that signal |
| One signal's loop crash-looping on one replica of several | 3 per folding process, and the peers' stay fresh | under threshold: the fleet-wide max is a peer's | silent | silent. `RavelCatalogFoldLoopCrashLooping` is what fires |
| `--disable-fold` on every folding process | 3 per folding process, all at `0` | `time() - 0` over threshold for all 3 signals | silent | **fires** (opt out) |
| Fleet whose tenants write only one signal | 3 per folding process, all fresh | under threshold for all 3 signals | silent | silent |

Notes on the rows:

- **One `maintain` replica that the hash gives no pairs.** The replica folds
  nothing for that signal, never stamps that gauge, and reports the `0`
  sentinel for its whole process life. That reading is correct, so
  per-instance staleness is not a usable condition.
- **One signal's loop crash-looping on one replica of several.** The pairs of
  that replica go unsealed while `max by (signal)` reports a peer's fresh
  sample. `RavelCatalogFoldLoopCrashLooping` covers this case and has no
  aggregation for that reason.
- **Tenants that write only one signal.** Every loop folds every discovered
  tenant that it owns for its signal on every tick. A fold over a signal that
  a tenant never writes is a healthy no-op cycle and stamps the gauge. A
  fleet that ingests only logs still has all three gauges fresh on the
  replicas that own pairs.

Two pairs of states produce identical telemetry, and the rule fires on all
four:

- "Only `gateway` and `query` nodes scraped, intentionally" and "every
  `maintain` node dead" both show no fold series at all. The expression
  cannot tell an intended topology from a fleet-wide death.
- "`--disable-fold` everywhere" and "every fold loop crashed before its first
  success" both show every gauge at its `0` sentinel under a full set of
  folding-mode series.

No shipped alert catches a hung loop on one replica of several:

- The supervisor covers panics only. A tick that hangs, for example on a
  store call that never returns, neither panics nor completes. The restart
  counter does not move and `RavelCatalogFoldLoopCrashLooping` stays silent.
- That replica's `ravel_catalog_fold_last_success_timestamp_seconds` and
  `ravel_catalog_fold_cycles_total` for the signal stop, while the same
  series of its peers keep moving.
- `RavelCatalogFoldStalled` reads `max by (signal)`, so a peer's fresh sample
  holds it under its threshold. It fires only when the loop of every folding
  replica for that signal is stalled, which includes a deployment with one
  folding process.
- To detect a hung loop, read that gauge per instance against the replicas
  that you expect to own pairs. A gauge that stands still is also the healthy
  reading of a replica that the hash gives no pairs, and of one that owned
  pairs and lost them to a scale-up. This family exports nothing that
  separates those readings from a hung loop.

The threshold is the unsealed span that the catalog configuration implies, in
seconds:

| Term | Default | Seconds |
|---|---|---|
| `max_flush_lifetime` | 1 hour <!-- pin: const:max_flush_lifetime --> | 3600 |
| `clock_skew_allowance` | 5 minutes <!-- pin: const:clock_skew_allowance --> | 300 |
| `fold_safety_margin` | 15 minutes <!-- pin: const:fold.safety_margin --> | 900 |
| **Sum** | **1 h 20 min** <!-- pin-allow: derived: max_flush_lifetime + clock_skew_allowance + fold_safety_margin --> | **4800** |

A healthy fold never seals the last 3600 + 300 + 900 = 4800 seconds. A fold
that has not succeeded for longer than that leaves history unsealed that the
configuration intends to be sealed. Change the threshold together with those
three settings.

The headroom at the defaults:

- `fold_interval` defaults to 5 minutes <!-- pin: server:--fold-interval-secs --> and the loop adds up to 10% jitter,
  so the sleep between two cycles is at most 330 seconds.
- 4800 is about 14 missed ticks of margin over that sleep ceiling. No single
  slow cycle, restart, or rolling deploy reaches it.
- The widest healthy gauge age is more than 330 s. The loop stamps the gauge
  before each tenant's fold and re-stamps per tenant within a cycle. The
  widest healthy gap runs from the last tenant's stamp in one cycle to the
  first tenant's stamp in the next. That gap is 330 s, plus the
  tenant-discovery LIST that opens the cycle, plus the fold duration of that
  first tenant, which is tens of seconds on a large tenant.
- If you tighten the threshold on a fleet with a shorter `fold_interval`, use
  that fuller form and not the 330.

`for: 10m` covers process start. The gauge reads `0` until the first fold
succeeds, so `time() - 0` exceeds any threshold at once. The first scheduled
fold lands one `fold_interval` plus jitter after start. Ten minutes is a
little under two intervals of grace. Because the series reads `0` and is not
omitted, the one expression covers a fold that stopped and a fold that never
worked.

Two limits apply to this rule:

- The gauge is per signal and not per tenant. A signal's series stays fresh
  when one tenant's fold is stuck behind a permanent fault while every other
  tenant of that signal folds normally. Find a stuck single tenant through
  `ravel_catalog_fold_failures_total` and the per-tenant logs of the fold
  task.
- A deployment that has discovered no tenants folds nothing and trips this
  rule. Scope the group to deployments that serve traffic.

### Declared-column statistics

Three families cover the per-declared-column min/max stamps: one defect
tally on the read side, and one coverage pair at the fold.

| Metric | Labels | Meaning |
|---|---|---|
| `ravel_declared_stats_drops_observed_total` | `mode`, `carrier` | Declared-column statistics entries a reader dropped as defective, by the carrier it was reading. |
| `ravel_catalog_fold_stamped_records_total` | `mode` | Carriers of declared-column statistics that the fold read: L0 commit records and L1 compaction parts. |
| `ravel_catalog_fold_stamped_entries_total` | `mode` | Snapshot entries the fold built carrying declared-column statistics, from either carrier. |

`carrier` is a closed set of four:

| `carrier` | Source |
|---|---|
| `commit-record`, `compaction-part` | The two stamp carriers. |
| `snapshot-entry` | The fold's copy of them. |
| `cstat` | The `ColumnStat` entries of the `.cstat` object, whose reader lives in `ravel-sql`. |

How to read the drop tally:

- **It counts observations, not distinct defects.** One defective record
  read by a thousand queries counts a thousand times. Compare its rate across
  equal windows. Never compare its magnitude across windows of different
  query volume. The [query engine guide](../query-engine.md) states the same
  semantics next to the predicate that the drops come from.
- **A flat `snapshot-entry` series means "not reported separately".** It
  never means "the fold's copies are clean". The series renders in every
  exposition and no shipped code path increments it. The catalog re-validates
  a snapshot entry by converting it to its commit-record twin and reading it
  through the commit-record reader. A drop on the fold's copy is therefore
  observed under `commit-record`, along with the fold's own reads of commit
  records. Do not build a remediation step on `snapshot-entry`.
- **It renders in every mode, including `maintain`.** Compaction, which runs
  only where the maintenance loop runs (`maintain`, and `all` without
  `--disable-maintenance`), observes `compaction-part`.

The two fold families are the coverage pair. They show whether a stamp that
was written reaches the snapshot:

- `ravel_catalog_fold_stamped_records_total` counts the carriers with
  statistics that the fold read. It covers both paths that a fold builds a
  stamped entry from: L0 commit records (field 20) and L1 compaction parts
  (field 12).
- `ravel_catalog_fold_stamped_entries_total` counts the snapshot entries
  with statistics that the fold then built, from either path, as it builds
  each entry.
- Neither side counts rewrite output parts. A rewrite drops rows, so the fold
  never carries a stamp computed before the drop.
- Both are process-wide totals. The fold adds to them when it commits its
  `HEAD`, so a fold attempt that lost its compare-and-swap and retried
  contributes nothing.

In the healthy state the two rise together, one entry per stamped carrier.

The coverage pair renders only where a fold can run in the process, by either
route. Both routes accumulate the totals:

| Route | Where it exists |
|---|---|
| The scheduled fold task | `maintain` and `all`. `--disable-fold` disables it there. |
| The on-demand `POST /api/v1/admin/fold` route | `all` and `query`, whatever `--disable-fold` says. |

A `--mode all --disable-fold` process therefore renders the pair, and a fold
by hand moves the counters. Both series are absent, not zero, where neither
route exists: every `gateway` process, and a `maintain` process run with
`--disable-fold`. A scrape of one of those shows
`ravel_declared_stats_drops_observed_total` and no
`ravel_catalog_fold_stamped_*` series.

#### The stamp-coverage shortfall alert

The rules ship as the `ravel-declared-stats` group.

```yaml
groups:
  - name: ravel-declared-stats
    rules:
      - alert: RavelFoldStampCoverageShortfall
        expr: |
          sum(increase(ravel_catalog_fold_stamped_records_total[1h]))
            >
          sum(increase(ravel_catalog_fold_stamped_entries_total[1h]))
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: >-
            The Ravel fold is reading more stamped carriers than it is writing
            stamped snapshot entries
          description: >-
            Declared-column statistics are being read off commit records or
            compaction parts and not carried onto the snapshot entries the
            query side prunes with, so pruning silently degrades to a full scan
            on the affected segments. A shortfall means every stamp of some
            carrier was dropped as defective, so
            ravel_declared_stats_drops_observed_total names the writer:
            compare its rate on carrier="commit-record" against
            carrier="compaction-part" over the same window as the shortfall.
            Read carrier="commit-record" as the union of two readers, the fold
            reading commit records and the query side re-validating snapshot
            entries, which reports under that same label.
      - alert: RavelFoldStampCoverageMissing
        expr: |
          absent(ravel_catalog_fold_stamped_records_total)
          and
          (
            sum(increase(ravel_ingest_flushes_by_size_total{signal="logs"}[1h]))
            +
            sum(increase(ravel_ingest_flushes_by_age_total{signal="logs"}[1h]))
            +
            sum(increase(ravel_ingest_flushes_manual_total{signal="logs"}[1h]))
          ) > 0
        for: 1h
        labels:
          severity: warning
        annotations:
          summary: >-
            Ravel is flushing log segments but no process reports fold stamp
            coverage
          description: >-
            No process in this deployment renders the stamp-coverage families
            at all, so nothing can say whether the stamps the ingest side
            writes are reaching the snapshot. What it detects is the absence
            of the families, not that folds are old: one `all` or `query`
            process of a new enough build renders both, whether or not it ever
            folds, and this rule goes quiet from then on even if every process
            that actually folds is still on the old shape. Roll the fold
            processes, and read the rest of the rollout off the per-pass
            `ravel-cli catalog fold` figures per folding process. For a
            deployment that deliberately folds nowhere, RavelCatalogFoldStalled
            is the rule that covers it; scope this one out.
```

An old fold cannot emit a counter that it does not have, so the group has two
rules:

- `RavelFoldStampCoverageShortfall` covers a divergence between the two
  counters.
- `RavelFoldStampCoverageMissing` covers an absent fold-side family while the
  ingest side rises. It needs the ingest term. An absent fold family alone is
  also the reading of a `maintain`-only deployment, a deployment that can
  fold by neither route, and an idle deployment.

How to read the shortfall rule:

- **`sum()` on both sides.** The fold loop skips its tick when `HEAD` is
  already fresher than `fold_interval`. A replica whose peers folded
  correctly reads zero on both counters, so a per-instance comparison
  compares two zeros.
- **`increase(...[1h])`, not the raw totals.** Both are monotonic
  process-lifetime counters. A process that had a shortfall once and is
  healthy since keeps the raw gap forever.
- **`for: 5m` holds against one anomalous sample and nothing else.** A fold
  pass adds to both totals as two adjacent increments when it commits its
  `HEAD`, so the totals move together. A scrape can land between the two
  increments and show either total ahead of the other. Such a sample skews
  the windowed increase for one scrape interval, and a few intervals of
  agreement rule it out.
- **A shortfall that survives the hold is live.** Every stamp of some carrier
  was dropped. Work it through the drop tally. It does not clear by waiting.

The rules and the drop tally cannot see these cases:

- **A mixed-version fleet past its first upgraded process.** The families
  render on any `all` or `query` process of a new enough build, whether it
  folds or not. One such process makes `absent()` false. The shortfall rule
  then compares the healthy, equal contribution of that process, while the
  old folders emit nothing. For the rest of a rollout, read the per-pass
  figures in the fold report against each folding process. A fleet-wide sum
  cannot attribute a zero contribution to an old folder.
- **A stamp that was never written.** Both counters live on the fold. An
  ingest pipeline that stops stamping drives both to zero together, which
  reads the same as an idle tenant. The drop tally counts stamps that a
  reader rejected, so a stamp never written moves nothing. A flat
  `carrier="commit-record"` line is not evidence that stamping is healthy.
  For a rollout, alert on an ingest-side rate that moves while both fold
  counters stay at zero. That reading means that the fold reads records that
  carry no stamps.
- **A compactor of an older shape.** The ingest-side comparison covers the
  ingest half of a rollout only. A compactor that seals compaction parts with
  an empty statistics list is invisible to every series in this section. The
  fold counts a carrier only when its list is non-empty. The drop tally
  counts rejected entries, and an empty list has none. The stamped L0 records
  that the compactor consumed also leave the pair: when a compaction record
  wins, the fold excludes its inputs before the tally.

A fleet with upgraded ingest and fold and one old compactor keeps both fold
counters rising in step at the L0 rate, with their ratio at one. Every L1
segment that the compactor seals is uncovered for every declared-column
statistic, and every query over it gives up the shortcut. Two things show
that state, and neither is in the exposition:

- **The fold report.** `ravel-cli catalog fold` prints `stamped_records` and
  `stamped_entries` for the pass it just ran. A fold of one tenant whose
  recent hours were just compacted reports what those parts contributed as
  carriers. A pass that folds compaction output and counts no carriers for it
  is the signal that a fleet-wide sum hides.
- **Rollout order.** Compaction runs only where the maintenance loop runs
  (`maintain`, and `all` without `--disable-maintenance`), a `maintain`
  process renders neither fold counter, and no counter on any process reports
  which shape a compactor writes. Upgrade every process that compacts before
  you read the pair as an answer about the whole fleet.

### Key-index leaf build

Four counters cover the work the fold's key-index leaf build does with
the leaf build on (the default; `--no-fold-key-index-leaves` turns it
off), one per figure of the same name on the fold report. Each is labelled by `mode`, sums every fold in the process that
returned a report, a no-op included (an attempt lost to a HEAD CAS can
build leaves before the retry finds nothing to do), across tenants and
signals, and is rendered under the same gate as
the declared-column statistics pair above: only where a fold can run by
either route. All four stay at zero with the switch off.

| Metric | Labels | Meaning |
|---|---|---|
| `ravel_catalog_fold_key_index_sections_read_total` | `mode` | KEY_IDX sections the build read, one per entry per build pass. An entry carried from a previous part's leaves reads none. |
| `ravel_catalog_fold_key_index_entries_carried_total` | `mode` | Entries whose pairs the build carried from the leaves of the previous parts their part overlaps, matched by data object key, instead of reading their sections. |
| `ravel_catalog_fold_key_index_build_passes_total` | `mode` | Build passes over disjoint key8 ranges: one per re-encoded part whose every field fits its share (`--fold-key-index-build-max-pairs` divided by the fields the build indexes), one per key8 range above it, and the ranges of a field rebuilt after a pass found a new uncovered entry. |
| `ravel_catalog_fold_key_index_leaf_gets_total` | `mode` | GETs of previous parts' leaves issued to carry their pairs, one per (field, slice) a build fetches, and another when a field's rebuild fetches a released slice again. |

On a tenant whose tail advances every fold, sections read should track the
new entries per fold plus the entries that stay uncovered, not the tail's
size; a sections rate that climbs with
the tail while the carried rate stays flat means the carry is falling back
(a warn-level log names the reason). The
[catalog spec](../catalog-and-mvcc.md#per-part-key-index-leaves-adr-2707)
states the rules behind each figure.

### Typed attribute columns (`ravel_typed_attr_columns_stale_fallback_total`)

Labels: `mode`, `signal` (`signal="logs"` only, since typed attribute columns
exist only on the `logs` table). The tenant's
[log body path columns](operations/configuration.md#declared-log-body-paths)
come from the same record and the same read, so the counter covers them too.

| Metric | Meaning |
|---|---|
| `ravel_typed_attr_columns_stale_fallback_total` | Query-time typed attribute column resolutions served from a stale cache entry, a backoff-suppressed read, a failed tenant config read, or a malformed durable declaration (attribute columns or body paths), cumulative. |

### Tenancy adoption (`ravel_tenancy_v1_unkeyed_adoptions_total`)

Labels: `mode`.

| Metric | Meaning |
|---|---|
| `ravel_tenancy_v1_unkeyed_adoptions_total` | Buckets this process pinned to the unkeyed tenant hash when it adopted a bucket that held `t/` data but no `sys/tenancy` marker. |

A nonzero value shows that the one-time migration happened.

### Provisioning

Labels: `mode`.

| Metric | Meaning |
|---|---|
| `ravel_provisioning_shard_count_mismatch_total` | Provisioning checks that failed hard: an unreadable record, a decodable record whose generation history fails structural validation, or pre-ADR data a lower `shard_count` would hide. Alert on any increase. [Troubleshooting](operations/troubleshooting.md) gives its rule. |
| `ravel_provisioning_shard_count_drift_total` | Validations where a decodable record with a structurally valid generation history had a recorded `shard_count` that differed from the live `--shards` default (a record that fails structural validation is counted by the mismatch counter above, never here). The drift is tolerated and routing uses the record's own generation history, so this is informational: a nonzero value is expected after lowering the global default, not a fault. |

### Format floors (`ravel_format_floor_*`)

Labels: `mode`, `family`. Every process renders one sample per format family
for each metric. Ingest writes and flushes, and the compactions and erasure
rewrites of the maintenance loop, count into these samples. `ravel-cli`
compactions, migrations and re-encodes check the floor too, but `ravel-cli`
renders no `/metrics`. The
[maintenance guide](operations/maintenance.md#a-writer-below-a-recorded-format-floor)
says what to do when they move.

| Metric | Meaning |
|---|---|
| `ravel_format_floor_above_writer` | Gauge. (tenant, signal) buckets whose recorded floor for the family is above the newest version this build writes, as found once at startup by an ingest or maintenance process. It covers only the tenants named by `--tenant-token`, `--tenant-token-file` and `--maintain-tenant`. A nonzero value means this build refuses that family's writes into those buckets, unless the process runs with `--write-below-format-floor`, in which case it writes them below the floor. |
| `ravel_format_floor_refused_total` | Publishes refused because the object would be written below the bucket's recorded floor for its family. An ingest write, strict or buffered, is refused at admission, before it is buffered, with a retryable error (HTTP 503). Rows buffered before a refresh raised the floor are refused when their flush opens: they are dropped, and a strict write waiting on them gets the same error. A refused compaction or erasure rewrite builds and publishes nothing. Alert on any increase. |
| `ravel_format_floor_writes_below_total` | Ingest flushes opened, and compactions and erasure rewrites started, below the bucket's recorded floor under `--write-below-format-floor`. Counted when the flush opens or the run passes its floor check, so one that then fails before its PUT still counts. Each one that publishes contradicts the floor, and `ravel-cli maintain audit-versions` reports it `contradicted`. |

### Format write policy (`ravel_compat_*`)

Labels: `mode`, plus `family` and `reason` where shown. Every process reads
`sys/compat`, the store-wide format activation record, once at startup and then every 60 seconds, keyed by the deployment key. The
family renders only in a process started with `--tenant-hash-key-file`: an
unkeyed process cannot authenticate the record, installs no write policy, and
omits the whole family. `family` is one of `rseg`, `rlog`, `rspan`,
`catalog-head`, `csnap`, `npost`, `cstat`, `kidx`, `commit-record`,
`compaction-record`, `rewrite-record`, `retention-tombstone`, `didx`, or
`other` for a family only a newer release knows.

| Metric | Meaning |
|---|---|
| `ravel_compat_publish_refused_total` | Counter, by `family` and `reason`. Publishes a writer refused under the write policy. `reason` is `view_stale` (the last successful read of `sys/compat` is 10 minutes old, or none has succeeded and either the view is not blind, because a record was seen or the latest failed read was not an `AccessDenied`, or the bucket carries an activation fence; see `ravel_compat_view_age_seconds` below; a metrics request that holds delta points is refused also by a blind view), `active_version_not_writable` (the record names a version this build does not write), or `compat_record_missing` (the record is absent although this process has seen an activation). Every known family renders every ingest reason at 0 before the first refusal: those three, `fence_failed` (the bucket fence a write above the baseline needs was not established: CAS retries exhausted, deadline, or store error), `publish_lifetime_above_compat` (the writer's flush or publish lifetime is above the record's `max_publish_lifetime_ns`), `active_version_moved` (ingest only: the active version moved off the one a flush was granted, or a flush holding delta points was granted an `rseg` version below 8) and `no_bucket_view` (reserved; no ingest path raises it). A maintenance run that refuses adds its own reasons once counted: `target_not_active`, `compaction_record_not_active`, `publish_lifetime_expired`, or `other` for a reason this build does not name. On a keyed bucket `ravel-server` installs the policy on every writer: the metrics, log and span ingest routers (refused at admission with a retryable 503, gRPC `UNAVAILABLE`, or at a flush's grant or PUT attempt, which drops acknowledged buffered rows as docs/consistency-model.md describes), the query audit pipeline, the maintenance compactor, the alert evaluator, the catalog fold and a first touch of a new bucket by ingest. Ingest and first-touch refusals count under the data family of their signal (`rseg`, `rlog` or `rspan`). Alert on any increase. |
| `ravel_compat_refresh_failures_total` | Counter. Reads of `sys/compat` that failed. The view keeps its last successful read, so writers keep going until that read is 10 minutes old. Before the first successful read, failures stop no writer while the latest one was refused with `AccessDenied` and no record was seen (a role without the grant on a store that was never activated): each writer then keeps its built-in version on a bucket with no activation fence, and ingest refuses only the metrics requests that hold delta points. While the latest failure before the first successful read is any other error, every writer that follows the policy refuses, until a read succeeds or is refused with `AccessDenied` again. A record written by a newer release fails every read and is logged at error with both format versions. |
| `ravel_compat_view_age_seconds` | Gauge. Seconds since the last successful read started; `+Inf` before the first one. Writers refuse at 600, and at `+Inf` unless the view is blind: no record was seen and the latest failed read, if any, was refused with `AccessDenied`, in which case they still write to a bucket with no activation fence, except that ingest refuses the metrics requests that hold delta points. |
| `ravel_compat_epoch` | Gauge. The highest store-wide `compat_epoch` this process has seen; 0 before any activation. |
| `ravel_compat_active_write_version` | Gauge, by `family`. The active write version this process has seen for each family the record names. |
| `ravel_compat_late_write_watermark_seconds` | Gauge, by `family`; only where the maintenance loop runs (`--mode maintain`, and `--mode all` without `--disable-maintenance`), one series per `rseg`, `rlog` or `rspan` entry that carries a certificate. Unix time in seconds through which the daily late-write pass has found no record below the certified version (`late_writes_verified_through_unix_ns`). The pass runs when the watermark is a day old, checked on an hourly tick, so more than 25 hours behind the clock means passes are not completing. A value at or below the certificate's certified time means no pass that started after certify has completed. See [compat maintenance units](operations/maintenance.md#compat-maintenance-units). |
| `ravel_compat_late_write_watermark_age_seconds` | Gauge, by `family`; only where the maintenance loop runs (`--mode maintain`, and `--mode all` without `--disable-maintenance`), absent for a family without a certificate. Seconds from the late-write watermark to the scrape, computed at scrape time from the watermark this process last read. A completed pass sets the watermark to its own start time and the next pass runs once it is a day old, checked on an hourly tick, so a value above 25 hours means passes are not completing. A failed pass leaves the watermark, and the next tick reruns it from the start. Alert on this rather than on the watermark itself. In other modes the startup gate only logs a warning when the watermark is older than 7 days. |
| `ravel_compat_certificate_contradicted` | Gauge, by `family`; only where the maintenance loop runs (`--mode maintain`, and `--mode all` without `--disable-maintenance`). 1 when a late-write pass found a record below the certified version, so the certificate no longer holds and a release that retired the older reader refuses to start; 0 otherwise. Alert on 1. |
| `ravel_compat_certify_finalization_pending` | Gauge, by `family`; only where the maintenance loop runs (`--mode maintain`, and `--mode all` without `--disable-maintenance`). 1 while an uncontradicted certificate's watermark is not past its certified time, as this process last read `sys/compat`: no late-write pass that started after certify has completed, so the retired-reader startup gate refuses and a `certify` run whose floor raises wait on that pass reports `FinalizationPending`. 0 otherwise. A completed pass clears it. The gauge reads `sys/compat` only, so 0 does not report that certify's floor raises have finished; the maintenance unit logs the finalization (`certify finalization finished the certificate's floor raises`). 1 for longer than a day means passes are not completing. |

A `ravel_compat_view_age_seconds` above 120 means no refresh has succeeded
for two intervals; at 600 every writer that follows the policy refuses. A
value of `+Inf` with `ravel_compat_refresh_failures_total` rising means the
process has never read `sys/compat`: unless its latest failure was an
`AccessDenied`, its writers are already refusing.

### Store reachability

Labels: `mode`. All three samples come from the background store-reachability
probe.

| Metric | Meaning |
|---|---|
| `ravel_store_reachable` | Gauge. 1 when the probe reports the store reachable, 0 after K consecutive failed probes. |
| `ravel_store_probe_failures_total` | Every failed probe cycle, monotonic, incremented even below the readiness threshold. |
| `ravel_store_probe_last_run_timestamp_seconds` | Gauge. Unix time of the probe task's last completed cycle or of its spawn, whichever is later. A cycle stamps it whether it succeeded or failed. A reading of `0` has three causes: see [What `0` means](#what-0-means) below. |

`ravel_store_reachable` and `ravel_store_probe_failures_total` are written
only while the probe task runs. The task has no restart path, and nothing
observes its exit. If the task dies, both freeze at their last values.
`ravel_store_reachable` most often freezes at 1, and `/readyz` then reads
that stale value as healthy.

`ravel_store_probe_last_run_timestamp_seconds` catches a dead probe task.
Read its age, not its value. A failing probe still completes a cycle and
advances this gauge every `--store-probe-interval`.

Alert on `time() - ravel_store_probe_last_run_timestamp_seconds > 132`,
`for: 5m`. One rule covers every case, with no second term and no companion
rule, for the reasons that [What `0` means](#what-0-means) gives.

The threshold:

- `132` is `K * interval * 1.1`. The default probe interval is 30s<!-- pin: server:--store-probe-interval -->, the probe
  sleeps a jittered interval that adds up to 10%, and `K` is 4, so
  `4 * 30 * 1.1 = 132`.
- `132` scales with `--store-probe-interval`. For a non-default interval,
  recompute `132`. Also recompute the margin that `for: 5m` relies on,
  `200 - (K - 1) * interval * 1.1`. A larger interval grows the sleep term
  inside both the threshold and the gap. Recompute both before you tighten
  the threshold or `for:`.

The `for: 5m` window:

- `132` is the sleep-only ceiling between two scheduled probes. It is not the
  ceiling on the gap between two completed cycles. A probe cycle has no
  deadline, so one cycle can run as long as the retry budget of the backend
  allows. For the S3 backend that budget is `retry_timeout + request_timeout`
  ≈ 180s + 20s = 200s.
- The worst-case gap between two live cycle completions is therefore
  `interval * 1.1 + 200s = 33 + 200 = 233s` for the default interval.
- During a store outage the comparison is true for `233 - 132 = 101s` per
  cycle, until the next completed cycle re-stamps the gauge. That is well
  under the 300s `for:` window. A probe that fails and still runs does not
  fire this rule. Only a probe that has stopped completing cycles keeps the
  comparison true past `for: 5m`.
- `RavelStoreUnreachable` pages for the outage. It carries no `for:`, so it
  fires as soon as `ravel_store_reachable` flips to 0, on the `K`th
  consecutive failed cycle (`K` is 4). At the default interval that is about
  `4 * 33 = 132s` <!-- pin-allow: derived: 4 failed cycles x 33 s, the probe interval plus 10% jitter --> after the outage starts. It is at most `4 * 233 = 932s`,
  when every one of those cycles runs its full retry budget before it fails.
- Do not shrink `for:` on the strength of the 33s sleep-only ceiling. A
  `for: 1m` pages on every ordinary store outage, with the wrong cause.

That derivation is complete only without `--store-scheduling`. With that
flag:

- The probe's GET goes through the foreground request class. It waits on the
  global semaphore with no timeout.
- During a store outage every in-flight foreground operation can run for the
  full 200s. The permits stay saturated, and the probe's GET can wait in the
  queue for minutes before its cycle starts.
- The gap between completions then exceeds `132 + 300 = 432s` on the shipped
  thresholds. `RavelStoreProbeStalled` fires, and its description says that
  the task has likely died while the task is alive and queued.
- The queue wait has no bound. A fleet that runs `--store-scheduling` must
  size `for:` against its own measured foreground saturation window.
  Otherwise a long enough outage pages under this alert as well as under
  `RavelStoreUnreachable`.

#### What `0` means

<!-- claim:store-probe-zero:canonical-begin -->
This section is the single source for what a `0` on
`ravel_store_probe_last_run_timestamp_seconds` means. Every other place in this
repository that touches the question points here rather than restating it, and
`scripts/guards/check-claim-single-source.sh` fails the build on a restatement
that is not a pointer. The one deliberate exception is the gauge's own `HELP`
line in `/metrics` output, where the reader has no link to follow, so it
carries a one-line summary of the three causes below.

A reading of `0` has three causes. They do not behave alike, and only the first
two are about the probe task at all.

**Cause 1: no probe task in this process.** `store_probe::spawn` was not called
here, so nothing stamped the gauge. `time() - 0` is roughly the current Unix
time, far over the `132` threshold, so `RavelStoreProbeStalled` goes true
immediately and holds past `for: 5m`. That is the alert firing correctly: a
process exporting this family with no probe behind it has no reachability
signal at all, and the single staleness comparison covers it with no second
term.

**Cause 2: the startup window.** `/metrics` begins serving as soon as the HTTP
task is spawned, and `store_probe::spawn` runs later in the same startup path,
after the listener binds this mode makes (gRPC, and Flight and mTLS when
configured) and after the blocking initial JWKS fetch. A scrape that lands in between reads `0` from a process that is starting
normally. The window ends the moment `store_probe::spawn` stamps the gauge.
Its length is the startup path between the two: the listener binds, which are
local, and, when OIDC refresh is configured, the initial JWKS fetch, the only
step in that path that waits on the network, capped at 10 s by its client
timeout. A fetch that fails refuses the start instead of leaving the gauge at
`0`. That is well inside `for: 5m`, so it does not page.

**Cause 3: a pre-1970 host clock.** `stamp_last_run` stores `clock.now_ns()`
unconditionally, and `SystemClock::now_ns` returns `0` through its
`unwrap_or(0)` when `SystemTime::now().duration_since(UNIX_EPOCH)` fails, which
is what a host clock set earlier than the Unix epoch produces. A probe task
that is alive and completing cycles then re-stamps `0` on every interval. This
one does not clear on its own and it does page, until the host clock is
corrected. It is a true positive about the host and a false one about the
probe: the alert's description points at a dead task, and under this cause the
task is running normally. Check the host clock before going to look for a probe
that is not missing.
<!-- claim:store-probe-zero:canonical-end -->

Causes 1 and 2 are why the rule is a single bare staleness comparison:

- A probe that stops completing cycles (the task died, panicked, or its
  channel was dropped) leaves an ageing timestamp. The timestamp crosses
  `132` and holds past `for: 5m`.
- A task that stopped before its first cycle completed ages out the same way.
  The probe stamps the gauge at spawn, before the first (jittered) sleep of
  the task.
- The spawn stamp ends cause 2 and starts a separate window. The stamp and
  the first completed cycle are at most `interval * 1.1 + 200s = 233s` apart,
  the same worst-case gap as for any two live completions. On a healthy
  start the comparison can therefore be true for at most `233 - 132 = 101s`
  after the stamp, until that first cycle re-stamps the gauge. In that window
  the gauge ages and does not read `0`.

The store-probe family renders unconditionally. A metrics-only monitoring
setup with nothing reading `/readyz` therefore still sees a store outage or a
dead probe task.

#### The store-probe liveness alert

The rule ships in the `ravel-storage-and-auth` group.

```yaml
groups:
  - name: ravel-storage-and-auth
    rules:
      - alert: RavelStoreProbeStalled
        # ravel_store_reachable and ravel_store_probe_failures_total are both
        # written only while the probe task is alive (issue #1728): if
        # tokio::spawn's task dies, they freeze and RavelStoreUnreachable
        # never fires. This gauge's age is the only signal that catches a
        # dead task; a merely failing-but-alive probe already trips
        # RavelStoreUnreachable well inside this window, so this rule is the
        # complement, not a duplicate.
        #
        # One rule covers every dead-probe state: store_probe::spawn stamps
        # the gauge synchronously before the loop's first sleep, so a task
        # that dies, panics, or is never reached by its first cycle leaves an
        # AGEING timestamp that crosses this threshold like any other
        # stoppage, and time() - 0 is roughly the current Unix time, so a
        # zero reading fires here too. What a 0 reading means is documented
        # in one place: the "What 0 means" section of
        # docs/guides/observability.md.
        #
        # 132 = K * interval * 1.1 at the defaults (K = 4, interval = 30s,
        # fold::jittered adds up to 10%). Both terms scale with
        # --store-probe-interval, which is an unbounded flag: recompute this
        # threshold before running a fleet on a non-default interval.
        expr: |
          time() - ravel_store_probe_last_run_timestamp_seconds > 132
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: >-
            A Ravel process's background store probe has not completed a
            cycle in over seven minutes
          description: >-
            The probe task itself has likely died: tokio::spawn has no
            restart path and nothing observes its JoinHandle. Check the
            process logs for a panic in the probe task; a store outage alone
            does not hold this condition true long enough to fire, since
            RavelStoreUnreachable already covers a probe that is failing but
            still running.
```

### Graceful shutdown (`ravel_shutdown_drain_overrun_total`)

Labels: `mode`.

| Metric | Meaning |
|---|---|
| `ravel_shutdown_drain_overrun_total` | Graceful shutdowns this process ran past `--shutdown-timeout`, monotonic. The same overrun also logs an ERROR, `graceful shutdown did not complete cleanly`. See [Reachability during shutdown](#reachability-during-shutdown) below for when a scrape can see this change. |

#### Reachability during shutdown

A scrape that lands before shutdown begins, or one already in flight when the
drain starts, reads the shutdown counters correctly. A scrape that opens its
connection later cannot see any of them change during that shutdown:

- The drain stops the client-facing HTTP listener from accepting new
  connections at its very start, so that Kubernetes drains traffic before
  anything else closes.
- `ravel_ingest_flush_all_residue_tenants_total` can change only later in the
  same drain, at the ingest flush.
- `ravel_ingest_acknowledged_rows_lost_total{cause="shutdown_residue"}` changes
  at the same point.
- `ravel_shutdown_drain_overrun_total` is known only when the whole drain, or
  its `--shutdown-timeout` bound, finishes. So is
  `ravel_ingest_acknowledged_rows_lost_total{cause="shutdown_overrun"}`.

The ERROR log lines are the only channel that can carry such a single event
to an operator. `ravel-ingest` logs one line per residual shard, each naming
the tenant count of that shard, and one line for each dropped buffer that held
acknowledged rows, with `cause="shutdown_residue"` and `rows`. The server logs one line on an
overrun, and one more with `cause="shutdown_overrun"` and `rows` for each
signal that had acknowledged rows not yet written. These
lines go through the [diagnostic log queue](#diagnostic-log-ravel_log_lines_dropped_total),
so they reach stdout only while its reader keeps up.

### Diagnostic log (`ravel_log_lines_dropped_total`)

Labels: `mode`. Every process renders the family.

| Metric | Meaning |
|---|---|
| `ravel_log_lines_dropped_total` | Diagnostic log lines this process did not write to stdout, monotonic. |

`ravel-server` does not write its log on the thread that logs. It puts each
line in a bounded queue in memory, and one thread writes the queue to stdout.
A stalled reader of stdout therefore costs log lines, and not a blocked
ingest or query thread. The queue has two bounds, and neither is a flag:

| Bound | Value | What it caps |
|---|---|---|
| Lines | 16,384 | The bookkeeping of the queue, 256 KiB |
| Bytes of line text | 8 MiB | The text of the queued lines |

Together they cap the queue at about 8.25 MiB, before the allocator rounds up
each line.

The counter increases by one for each line that:

- does not fit in the queue, because either bound is reached;
- stdout refuses with an error, such as a closed pipe;
- is still queued when the process stops waiting for stdout at exit.

What a dropped line can be:

- The queue does not look at the level. A dropped line can be an ERROR line.
- Under `--audit-mode best-effort`, the line that reports a failed audit write
  can be dropped. `ravel_audit_write_failures_total` still counts the failure.
- An audit record is never one of these lines. It is an object-store write,
  and under `--audit-mode required` a query whose record is not durable still
  fails.

Any increase means that the log of that process has a gap. Look at the reader
of its stdout: the container runtime, the log agent, or the disk that they
write to.

When the server exits, it writes out the queue first:

- After a SIGTERM the wait ends when the queue is empty. A shutdown that ends
  early leaves the rest of `--shutdown-timeout` to it. The wait takes no time
  from the ingest drain.
- A shutdown that used all of its time still waits for a slow stdout, so the
  line that reports an overrun can be written. This wait is at most the
  smaller of 1 second and a twenty-fifth of `--shutdown-timeout` (1 second at
  the default), counted from the end of the other shutdown work. The process
  can thus exit that much after `--shutdown-timeout`.
- After a refused startup the wait is at most the same smaller of 1 second and
  a twenty-fifth of `--shutdown-timeout`.
- Lines left when the wait ends are lost. The counter includes them, but no
  scrape can read it by then.
- A SIGKILL, an abort, or a panic of the main thread writes out nothing. The
  lines queued at that moment are lost.
- A SIGTERM that arrives during the startup store checks also writes out
  nothing. The server installs its signal handlers after those checks, so the
  signal takes its default action and ends the process. When the server is
  PID 1, the kernel discards the signal instead.

`ravel-operator` has no queue. It writes its log on the thread that logs.

### Bucket protection (`ravel_bucket_protection_*`)

Labels: `mode`. Every process renders the family. The
`--require-bucket-protection` startup check sets it once. All three read `0`
when the flag is off.

| Metric | Meaning |
|---|---|
| `ravel_bucket_protection_conditions_failed` | Gauge. Bucket-protection conditions the startup check observed failed. A failure outside the refusing set (see [Deployment](operations/deployment.md#bucket-protection-at-startup)) starts the process with a warning and counts here. |
| `ravel_bucket_protection_conditions_unknown` | Gauge. Bucket-protection conditions the startup check could not determine: no API for the call, an access denial, a response it could not parse, or a bucket-configuration read that did not finish within 10 seconds. |
| `ravel_bucket_protection_unknown` | Gauge. `1` whenever `ravel_bucket_protection_conditions_unknown` is nonzero, else `0`. |

The startup check counts the seven conditions it evaluates: `versioning`,
`noncurrent-expiration`, `expired-delete-marker`, `abort-multipart`,
`rule-scope`, `no-foreign-rule` and `object-lock`. It never asks for
`delete-marker-replication` or `object-retention`, which `ravel-cli store
verify-protection` checks, so neither ever counts here.

On `--store s3` the check reads the bucket's configuration with three
read-only GETs, counted in the control-plane counters of the
[object store family](#object-store-ravel_store_). All seven conditions count
as unknown, and `ravel_bucket_protection_unknown` reads `1`, in three cases:

- On every other backend, where the check cannot read the configuration.
- On S3, when the bucket-configuration read has not finished within 10
  seconds.
- On S3, when the process's identity lacks the three read permissions, which
  no shipped IAM template grants (see
  [Deployment](operations/deployment.md#bucket-protection-at-startup)).

Two shipped rules cover the family:

- `RavelBucketProtectionUnknown` alerts on
  `ravel_bucket_protection_unknown == 1`.
- `RavelBucketProtectionConditionsFailed` alerts on
  `ravel_bucket_protection_conditions_failed > 0`, a process that started
  with a failed condition outside the refusing set.

How to read a zero on `ravel_bucket_protection_conditions_failed`:

- It is evidence that the bucket passes the seven conditions only when
  `ravel_bucket_protection_conditions_unknown` is also zero. A rule or
  dashboard that reads `conditions_failed == 0` as healthy must also require
  `conditions_unknown == 0`.
- It says nothing about `delete-marker-replication` or the `NoncurrentDays`
  value, which `ravel-cli store verify-protection` checks, or about
  `object-retention`, which no Ravel command checks yet.
- The values are those of the last startup. They do not move when the
  bucket's configuration changes under a running process.

### Durable auth refresh (`ravel_durable_auth_*`)

Labels: `mode`. The family renders only when the process built a durable
`sys/auth` resolver: `--tenant-hash-key-file` set on `ravel-server` in a
request-serving mode (`all`, `gateway`, `query`). A `maintain` mode process,
or one started without a deployment key, omits the whole family. All three
counters come from the background refresh loop that keeps the cached token
map current.

The file that `--tenant-hash-key-file` names is the deployment key. The
`ravel-cli tenant-token` subcommands take the same key through
`--deployment-key-file`, a separate flag on a separate binary.

| Metric | Meaning |
|---|---|
| `ravel_durable_auth_refresh_failures_total` | Background refreshes that failed to read or decode `sys/auth`. The staleness gate is not advanced on a failure, so a sustained failure eventually fails auth closed. |
| `ravel_durable_auth_on_miss_rereads_total` | Off-horizon on-miss re-reads of `sys/auth` begun after the rate limiter, when the request path saw an unknown token. |
| `ravel_durable_auth_stale_fail_closed_total` | Bearer-token resolutions refused because the cached map was hard-stale (fail-closed). |

`ravel_durable_auth_refresh_failures_total` gives early warning of a
credential break. It climbs as soon as the loop cannot read `sys/auth`, long
before the hard-stale horizon starts to refuse tokens. The operations guide
gives its alert rule.

### Auth subject extraction (`ravel_auth_subject_dropped_total`)

Labels: `mode`, `source`, `reason`. Renders one sample per `(source, reason)`
pair from zero.

| Metric | Meaning |
|---|---|
| `ravel_auth_subject_dropped_total` | Authenticated requests whose subject was left absent because the configured claim was missing, not a string, or outside the subject length bound, by `source` and `reason`. The request still authenticated. |

### Maintenance discovery

Labels: `mode`.

| Metric | Meaning |
|---|---|
| `ravel_maintain_tenants_discovered` | Gauge. Tenant prefixes storage reported under `t/` on the last successful discovery cycle. |
| `ravel_maintain_tenants_maintained` | Gauge. Discovered tenants maintained this cycle, after any flag restriction. |
| `ravel_maintain_tenant_discovery_failures_total` | Maintenance cycles skipped because tenant discovery itself failed. |

### Maintenance safety

Labels: `mode` and `signal`, with twenty-four exceptions. No series carries a
`tenant_hash` label.

| Series | Labels |
|---|---|
| `ravel_maintain_legal_hold_refresh_failures_total` | `mode` only. |
| `ravel_maintain_retention_held_out_of_window_objects_total` | `mode` only. |
| `ravel_maintain_retention_held_by_lease_buckets_total` | `mode` only. |
| `ravel_maintain_retention_unaddressable_held_buckets_total` | `mode` only. |
| `ravel_maintain_buckets_held_out_of_window_total` | `mode` only. |
| `ravel_maintain_buckets_held_unknown_section_total` | `mode` only. |
| `ravel_maintain_compaction_refused_total` | `mode` and `reason`, no `signal`. |
| `ravel_maintain_compaction_deadline_abandoned_total` | `mode` and `reason`, no `signal`. |
| `ravel_maintain_compaction_deadline_widened_total` | `mode` only. |
| `ravel_maintain_compaction_admission_deferred_total` | `mode` and `reason`, no `signal`. |
| `ravel_maintain_compaction_admission_granted_units` | `mode` only. |
| `ravel_maintain_compaction_admission_granted_ceiling_bytes` | `mode` only. |
| `ravel_maintain_compaction_admission_granted_bytes` | `mode` only. |
| `ravel_maintain_objects_deleted_total` | `mode` and `kind`, no `signal`. |
| `ravel_maintain_catalog_objects_deleted_total` | `mode` and `kind`, no `signal`. |
| `ravel_maintain_superseded_inputs_held_total` | `mode`, `signal`, and `reason`. |
| `ravel_maintain_compaction_inputs_skipped_total` | `mode`, `signal`, and `reason`. |
| `ravel_maintain_erasure_unwritable_objects_total` | `mode`, `signal`, and `reason`. |
| `ravel_maintain_count_index_list_refused_total` | `mode`, `signal`, and `site`. |
| `ravel_maintain_scratch_allocated_bytes` | `mode` only. |
| `ravel_maintain_scratch_punch_calls_total` | `mode` only. |
| `ravel_maintain_scratch_peak_bytes` | `mode` only. |
| `ravel_maintain_scratch_reserved_bytes` | `mode` only. |
| `ravel_maintain_unit_cpu_permit_wait_seconds` | `mode` only, plus `le` on its buckets. |

| Metric | Meaning |
|---|---|
| `ravel_maintain_legal_hold_refresh_failures_total` | Legal-hold read failures. A failed read of the hold set at the start of a tick skips that tenant's whole maintenance tick; a failed re-read before a delete batch skips that batch only, and the pass continues with the next batch. |
| `ravel_maintain_retention_held_out_of_window_objects_total` | Data objects the retention sweep declined to delete because their format version is outside this build's reader window, counted once per object per pass and summed over every signal. The whole bucket keeps its tombstone and nothing in it is deleted that pass. The query-audit age sweep adds to it too: an expired audit object outside the window holds its whole ingest hour, and each held object is counted. A rising total means retention is holding data past its window: finish the upgrade, complete `maintain migrate`, or roll back. See [maintenance](operations/maintenance.md#the-format-version-hold). |
| `ravel_maintain_retention_held_by_lease_buckets_total` | Tombstoned buckets the retention sweep declined to touch because a lease or legal hold protects a key it would delete, counted once per bucket per pass and summed over every signal. It rises for as long as a hold stands, so a rise is not by itself a fault. See [maintenance](operations/maintenance.md#retention-under-a-hold). |
| `ravel_maintain_retention_unaddressable_held_buckets_total` | Tombstoned buckets the retention sweep kept because its verifying listing found a key under the bucket's commit or `l1/` prefix that the store cannot address, counted once per bucket per pass and summed over every signal. It must not stay nonzero: inspect the keys under the bucket's prefixes, which the sweep's warning names. |
| `ravel_maintain_count_index_list_refused_total` | Maintenance passes whose LIST of a count-index (`cidx/`) prefix the store refused with access denied, by signal and `site`, counted once per pass for each tenant, signal and shard. Carries `signal="logs"` only, the one signal with count indexes, rendered from zero. `site="retention"` is the retention sweep and `site="sweep"` the unreferenced-part sweep; `site="gc"` issues no LIST of its own and reads 0. The pass deletes everything else; retention keeps the bucket's tombstone and lists again on its next pass, so a count index in that bucket stays until the LIST is allowed. A rise means this process's role lacks the count-index grant. Each count also logs one `WARN` line naming the prefix. See [maintenance](operations/maintenance.md#a-refused-count-index-listing). |
| `ravel_maintain_buckets_held_out_of_window_total` | Buckets compaction left uncompacted because an input object's format version is outside this build's reader window and its bytes match its commit record's content hash, counted once per bucket per pass and summed over every signal. Later hours still compact, the bucket is retried every pass, and the unit is not counted as stalled. An input whose bytes do not match its content hash is corruption and fails the scan instead. The counter resets on restart, so alert on an increase, not on a level: a rising total means an upgrade is unfinished, and rolling back does not clear it. See [maintenance](operations/maintenance.md#an-input-outside-this-builds-reader-window). |
| `ravel_maintain_buckets_held_unknown_section_total` | Buckets compaction left uncompacted because an input object carries a section kind this build does not know, which a rewrite would drop, counted once per bucket per pass and summed over every signal; not counted in `ravel_maintain_buckets_held_out_of_window_total`. Nothing is written for the bucket, later hours still compact, and the bucket is retried every pass. A rising total means a newer release wrote the object: the bucket compacts once a build that knows the section kind runs here. See [maintenance](operations/maintenance.md#an-input-with-section-kinds-this-build-does-not-know). |
| `ravel_maintain_compaction_refused_total` | Bucket compactions refused before the first block GET or merge start, by `reason` (`geometry`, `two_level`, `scratch_headroom`, or `scratch_locked`), summed across signals. Nothing is published, the claim is released, L0 inputs stay live, and the in-memory maintain memo stops retrying the bucket until restart. |
| `ravel_maintain_compaction_deadline_abandoned_total` | Compaction units abandoned after crossing `max_compaction_lifetime` or estimated unable to publish inside it, by checkpoint `reason` (`after_plan`, `estimate_after_plan`, `between_levels`, or `before_part_put`), summed across signals. Nothing is published and the claim is released so the next tick can retry. |
| `ravel_maintain_compaction_deadline_widened_total` | RLOG compaction units planned past `--maintain-cpu-share` for their deadline, summed across signals. A unit whose wall-time estimate fits the admission limit at no grant on the share's cores runs alone with the whole merge budget on the least core count above the share where it fits (or every usable core if it cannot take the scatter route). Does not move in `--mode maintain` or when planned while ingest is idle. |
| `ravel_maintain_compaction_admission_deferred_total` | RLOG compaction units deferred to the next maintain tick by unit admission, by `reason` (`no_slots` when running units hit `--maintain-unit-concurrency` or leave too little budget, `estimate` when the unit needs the whole budget and other units are running), summed across signals. |
| `ravel_maintain_compaction_admission_granted_units` | Gauge. The `k` of the last RLOG compaction unit admission granted, up to `--maintain-unit-concurrency`, or `0` before the first admission. Each admitted unit gets `1/k` of the merge cursor budget and cores. |
| `ravel_maintain_compaction_admission_granted_ceiling_bytes` | Gauge. The resident ceiling, in bytes, of the last RLOG compaction unit admission granted (merge cursor budget divided by `ravel_maintain_compaction_admission_granted_units`), or `0` before the first admission. |
| `ravel_maintain_compaction_admission_granted_bytes` | Gauge. Sum of the resident ceilings, in bytes, held by RLOG compaction units that were admitted and are still running. |
| `ravel_maintain_l0_records_pending` | Gauge. L0 commit records sitting below `min_compaction_inputs` in a sealed bucket, by signal, summed over every tenant and shard this process maintains. A record the late-commit fence left out of the plan is not counted, so a bucket whose every record is late adds 0. |
| `ravel_maintain_objects_deleted_total` | Objects the sweep physically deleted, by `kind`: `superseded_records_deleted`, `superseded_data_deleted`, `unreferenced_parts_deleted`, `quarantine_reaped`. |
| `ravel_maintain_catalog_objects_deleted_total` | Unreferenced catalog objects the catalog sweep physically deleted past the protection horizon, by `kind`: `csnap` (snapshot parts), `npost` (name postings), `cstat` (column statistics), `kidx` (key-index leaves), `other` (any other key under the catalog's `snap/` and `idx/` prefixes, the rollup's `.rday` and `.rroot` objects among them). A pass whose HEAD names a rollup manifest it cannot use deletes nothing and logs a WARN line, `maintenance: unreferenced catalog object sweep pass failed`, with the cause in its `error`. `kidx` also counts the leaves a fold superseded by re-encoding their part, so it rises in normal operation. The fold builds leaves by default; `--no-fold-key-index-leaves` (ravel-server) and `--no-key-index-leaves` (`ravel-cli catalog fold`) turn the build off, and a logs tenant that declares no key-index field gets no leaves either way, so `key_index (field 8): ABSENT` in `ravel-cli catalog inspect` is normal there. A part sealed before the build was on keeps showing `ABSENT` until a fold re-encodes it or `ravel-cli catalog fold --rebuild-key-index` attaches its leaves without re-encoding it, so `ABSENT` alone says nothing. What points at a fold or sweeper that predates key-index leaves is `ABSENT` on a part that a fold with the setting on has re-encoded since, while `kidx` rises; such parts are scanned until a fold re-encodes them again or the rebuild runs. A fold that re-encodes a part with the setting off drops the refs the rebuild attached, so rerun the rebuild after one. See [catalog and MVCC](../catalog-and-mvcc.md#per-part-key-index-leaves-adr-2707). |
| `ravel_maintain_catalog_objects_held_by_legal_hold` | Gauge. Catalog objects under the catalog's `snap/` and `idx/` prefixes that the catalog HEAD does not name, older than the protection horizon, that the catalog sweep kept because of a legal hold, by signal, summed over the (tenant, signal) pairs swept in this process's most recent completed cycle, so sum across maintain replicas. A pair with no catalog HEAD adds 0. A pair whose sweep failed, or whose tick did not reach the sweep (a failed legal-hold refresh), adds nothing that cycle. A hold scoped to catalog keys only pauses neither the erasure rewrite, the refold nor the request's `.done`; a hold that also covers the bucket's commit records, as a whole-tenant scope does, pauses the rewrite and the `.done`. Under either hold the figure stays up for as long as the hold does, and no alert ships for it. [Catalog objects under a hold](operations/maintenance.md#catalog-objects-under-a-hold) in the maintenance guide describes the gauge in full. The sweep's INFO line, `maintenance: unreferenced catalog object sweep pass complete`, gives the figure per tenant as `held_by_legal_hold`. `ravel-cli erase status` gives a per-tenant figure with no age gate, so it can read higher. See [deletion and GC](../deletion-and-gc.md). |
| `ravel_maintain_bytes_reclaimed_total` | Bytes of deleted objects reclaimed by the sweep, by signal. Object sizes, not wire bytes: the quarantine reaper and the unreferenced-part delete at their listed size, and the superseded-input sweep at the `object_size` the commit, compaction or rewrite record naming each object carries, a superseded L1 segment on the pass that deletes that record, so it is charged once. Retention deletions are excluded because they delete by key without a known size, so it undercounts the bytes reclaimed, except that two replicas sweeping one unit during an ownership handoff can each count the same object. Per process. |
| `ravel_maintain_retention_lag_seconds` | Gauge. How far past its retention expiry the oldest still-present expired bucket is, by signal, from this process's most recent completed cycle. 0 when none. A per-cycle maximum over the process's units, so it names the single worst bucket. Three cases. Exact when this process tombstoned the bucket. Otherwise measured from the earlier of the ingest hour's end plus the window and the tombstone time, which can under-read by up to one hour plus `max_ingest_lag` (three hours at the defaults) and over-read by at most the allowed future clock skew, except transiently after a physical sweep that stopped partway (see below). And, for a bucket holding a rewrite record with no parts, from the tombstone time alone, which never over-reads and under-reads by however long after the bucket expired its tombstone was written, with no fixed bound. A unit whose scan failed, or that a failed provisioning read skipped, contributes nothing: read it beside `ravel_maintain_units_scan_failed`. |
| `ravel_maintain_compaction_backlog_buckets` | Gauge. Shard-hour buckets this process's maintenance passes left waiting for compaction, by signal, summed over owned units from each unit's most recent pass (leaves out waiting hours behind a deferred earlier hour). |
| `ravel_maintain_compaction_backlog_oldest_age_seconds` | Gauge. Seconds since the oldest bucket counted by `ravel_maintain_compaction_backlog_buckets` became plannable, by signal (0 when empty; advances between passes at scrape time). |
| `ravel_maintain_units_scan_failed` | Gauge. Units whose retention and compaction scan returned an error in this process's most recent completed cycle, or that a failed provisioning check or shard-generation read skipped unscanned, by signal. While it is nonzero the retention lag does not cover every unit. |
| `ravel_maintain_erasure_oldest_pending_request_age_seconds` | Gauge. Age of the oldest selective erasure request this process's most recent completed cycle left pending, by signal: the maintenance clock, read once after the completion step, less the request's acknowledgement time (`created_unix_ns`), floored at 0. A request whose `.done` that pass wrote or found present is not pending; a held, deferred or catalog-blocked request, or one whose `.done` write failed, is. 0 when none is pending. A per-cycle maximum over the (tenant, signal) pairs whose erasure pass this process ran, which is the process owning shard 0 of the pair, so take the maximum across maintain replicas. A pair whose erasure pass did not run that cycle contributes nothing, so it can read low: while the `WARN` line `pending erasure request listing failed` repeats, while `ravel_maintain_legal_hold_refresh_failures_total` rises (the tenant's whole tick is skipped), and while `ravel_maintain_units_scan_failed` is nonzero for the signal (a failed provisioning check or shard-generation read skips the pair). See [troubleshooting](operations/troubleshooting.md#erasure-request-past-its-deadline). |
| `ravel_maintain_erasure_requests_past_deadline` | Gauge. Pending selective erasure requests older than the fixed 72 h `erasure_rewrite_deadline` in this process's most recent completed cycle, by signal, counted as for the age gauge above and summed over the pairs this process ran, so sum across maintain replicas. A pair whose erasure pass did not run that cycle contributes nothing, as for the age gauge above. Each request it counts also logs one `WARN` line per tick naming its `request_id` and age. The shipped rule `RavelMaintainErasureRequestPastDeadline` fires on any value above 0. |
| `ravel_maintain_erasure_requests_blocked_by_head` | Gauge. Pending selective erasure requests whose `.done` the catalog HEAD check withheld in this process's most recent completed cycle, by signal: in at least one bucket the pass judged, the HEAD the check read still names an object the request's rewrites superseded, or HEAD or a part it names could not be read, or the metrics rollup manifest HEAD names withheld it, which is judged for every pending metrics request, whether or not a rewrite applied it. The last case has a WARN line of its own for each request and cause a pass finds, `erasure completion withheld by the rollup manifest the catalog HEAD names`, with a `cause` of `stale_rollup_day` (the manifest lists a day in the request's scope whose coverage digests are not the ones HEAD's entries give, and `detail` names the day; a fold that drops or rebuilds the day clears it) or `rollup_manifest_unreadable` (its `detail` starts with the reason, such as `not_found` or `newer_version`; it clears when the manifest is readable or HEAD names another). Neither clears when the superseded inputs are deleted. For a metrics request with none of those inputs to check, a HEAD or a needed snapshot part that cannot be read has a WARN line too, `erasure completion withheld by a catalog HEAD that cannot be read`, with the `cause` `catalog_head_unreadable`. For a rollup hold the INFO line `erasure completion withheld; the catalog HEAD still names an object` appears too, with an empty `refold_hours` unless HEAD also names a superseded object in a bucket that holds the request. No code path of this build creates a first manifest. Summed over the pairs this process ran, so sum across maintain replicas. Recorded on every pass that listed pending requests, deferred or not, from the buckets it judged, so a deferred pass can miss a request held in a bucket it did not judge. A failed pending-request listing contributes nothing that cycle. No alert of its own: the deadline gauges above page for these requests past 72 h. |
| `ravel_maintain_erasure_requests_waiting_for_newer_head` | Gauge. Pending selective erasure requests held only for a newer catalog HEAD in this process's most recent completed cycle, by signal: no HEAD read since this process first listed the request's rewrite records is at another version yet, and no judged bucket's served set or HEAD check blocks the request. Exactly the request ids of the `INFO` line `erasure completion held for a newer catalog HEAD`. Summed and recorded as the gauge above; a deferred pass can also count here a request that a bucket it did not judge blocks. |
| `ravel_maintain_erasure_requests_without_refold_route_total` | Counter. One per request per pass, deferred or not, for each request counted on either gauge above by a pass in a process with no scheduled fold (`--disable-fold`), by signal. Most such requests wait for a fold run elsewhere (for a HEAD-blocked hour, `ravel-cli catalog fold` with `--refold-from-hour` and `--refold-to-hour`); one blocked because HEAD or a snapshot part could not be read, because a chain walk was refused, or by the rollup manifest HEAD names, waits for that cause to clear. Moves only in a process with no scheduled fold. A tenant the `--maintain-tenant` or `--tenant-token` restriction leaves out gets no maintenance pass, so no erasure series counts its requests: `ravel_maintain_tenants_maintained` below `ravel_maintain_tenants_discovered` shows it. |
| `ravel_maintain_erasure_first_sights` | Gauge. First sights the erasure pass holds in memory (one catalog HEAD version per live rewrite record heading a chain it gathered), by signal, read after each pair's pass in this process's most recent completed cycle and summed over the pairs, so sum across maintain replicas. A size for diagnosis, with no alert. It reads low for a pair whose tick did not reach its erasure pass (a failed legal-hold refresh, a failed provisioning or shard-generation read), and it does not count the state still held for a tenant that left the maintained set. |
| `ravel_maintain_conservation_aborts_total` | Compaction publishes aborted by the record-count conservation gate, by signal. |
| `ravel_maintain_compaction_inputs_skipped_total` | Input objects compaction left out of its merge instead of failing on them, by signal and `reason`, each object counted once per process. Carries `signal="logs"` and `signal="audit"` (the query-audit shard), the two signals that compact through RLOG, each rendered from zero. `reason="unwritable_stream_attrs"`: a log object carrying a `stream_attrs` blob the RLOG writer refuses, written before the writer checked it. The rest of the bucket is merged when at least `min_compaction_inputs` inputs remain; the skipped object stays in storage, named by no compaction record, and a `WARN` line names its key. The counter resets on restart, so alert on an increase, not on a level. See [maintenance](operations/maintenance.md#a-log-object-compaction-cannot-rewrite) for what to do. |
| `ravel_maintain_erasure_unwritable_objects_total` | Input objects that blocked the selective-erasure rewrite of their bucket, by signal and `reason`, each object counted once per process however many passes it blocks. Carries `signal="logs"` only, rendered from zero. `reason="unwritable_stream_attrs"`: a log object carrying a `stream_attrs` blob the RLOG writer refuses, in a bucket with no compaction record. Nothing in the bucket is rewritten, so every live object in it, healthy ones included, stays live, and every erasure request whose window reaches any of them stays pending; a request whose window reaches no live object of a blocked bucket completes. A `WARN` line names the object's key. The counter resets on restart, so alert on an increase, not on a level. See [maintenance](operations/maintenance.md#a-log-object-an-erasure-rewrite-cannot-rewrite) for what to do. |
| `ravel_maintain_orphan_breaker_tripped_total` | Orphan-GC mass-orphan circuit breaker trips, by signal. Also carries `signal="alerts"` and `signal="audit"` for the alerts shard's orphan sweep and the query-audit shard's input-cleanup sweep, which run outside the maintained signals. The superseded refusal counter and the two superseded hold families below carry those two signals as well, `ravel_maintain_compaction_inputs_skipped_total` carries only logs and audit, and `ravel_maintain_erasure_unwritable_objects_total` carries only logs; every other per-signal series here covers only metrics, logs and spans. |
| `ravel_maintain_orphans_withheld` | Gauge. Orphan candidates withheld by the last completed orphan pass, by signal. |
| `ravel_maintain_orphans_present` | Gauge. Orphan candidates the last completed orphan pass found, by signal, whether or not the breaker tripped. |
| `ravel_maintain_orphans_quarantined_total` | Orphan candidates moved from the live L0 set to the quarantine prefix, by signal. |
| `ravel_maintain_orphans_quarantine_refused_total` | Orphan candidates whose copy to the quarantine prefix failed, by signal. The live object was left in place rather than deleted without a copy. |
| `ravel_maintain_superseded_deletes_refused_total` | Superseded-input deletes the store refused (access denied, a failed precondition, or a permanent error), by signal. The refusing supersession chain keeps its remaining keys for a later pass and the pass still succeeds. Also carries `signal="alerts"` and `signal="audit"`. The alerts sample reads zero today, because nothing compacts or rewrites the alerts shard, so it has no supersession chain. |
| `ravel_maintain_superseded_inputs_held_total` | Superseded objects the superseded-input sweep held instead of deleting, by signal and `reason`, counted once per pass that holds them. Objects a legal hold protects are not counted here. `ravel_maintain_superseded_groups_held_by_legal_hold_total` counts them, in chain groups. `reason="named"`: the live catalog HEAD snapshot still names the object. `reason="unreadable_head"`: HEAD or a covering snapshot part is present and cannot be read, or the object's unnamed-since marker cannot be read, written or deleted. `reason="pinned_window"`: HEAD no longer names the object, but its unnamed-since marker is younger than `max_query_duration + head_cache_ttl + 4 * clock_skew_allowance`. Also carries `signal="alerts"`, which reads zero today for the same reason, and `signal="audit"`. |
| `ravel_maintain_superseded_groups_held_by_legal_hold_total` | Supersession chain groups the superseded-input sweep skipped whole because a legal hold protects a key in them, by signal, counted once per pass that skips them. Also carries `signal="alerts"`, which reads zero today for the same reason, and `signal="audit"`. |
| `ravel_maintain_dreq_held_by_superseded_inputs_total` | Erasure requests (`.dreq`) the erasure-request sweep kept past their protection horizon, by signal, counted once per tick that keeps them. The sweep decides from its own observing pass of the superseded-input sweep, which deletes nothing and covers every hour and every chain whatever its age. It keeps a `.dreq` when that pass held a chain group naming the request, or when it held a chain it could not walk to the end anywhere in the signal, which keeps every `.dreq` past its horizon. When the group is held because the live HEAD names an object in it, the tick queues that group's hour for the scheduled fold of the pair; a process with no scheduled fold logs a WARN naming the hours (its message contains `no refold route`) and does not count the request on `ravel_maintain_erasure_requests_without_refold_route_total`. A fold that re-lists the hour does not release the `.dreq` on its own: it stays counted here at least until a deleting sweep has walked the chain and the pinned-query window has passed. It also keeps a `.dreq` while a commit record the store stamped after its bucket's late-commit cutoff may hold the subject: a bucket holds such a record, with or without a retention tombstone, and the request's window may overlap its event times. |
| `ravel_maintain_quarantine_reaped_total` | Objects physically deleted from the quarantine prefix past the quarantine horizon, by signal. |
| `ravel_maintain_late_commit_records_total` | Commit records that a compaction, migration or raw-L0 erasure rewrite plan left out because the store stamped them at or after their bucket's late-commit cutoff (the hour's end plus `max_flush_lifetime` plus `clock_skew_allowance`), by signal. Each plan that leaves records out counts each once and logs one warn line for the bucket with their count, except a compaction plan of a bucket whose every record is late and that holds fewer than `min_compaction_inputs` of them (the minimum applies to the compaction pass only: a migration or erasure-rewrite plan of such a bucket still logs its warn line); a debug line names each key. A record left out is still served and kept, so it is counted again by every pass that plans its bucket. Nonzero means a commit PUT reached the store after the seal margin, or a bucket's records were rebuilt or re-stamped. See [troubleshooting](operations/troubleshooting.md#late-commit-records). |
| `ravel_maintain_all_inputs_late_buckets_total` | Buckets a maintenance pass did not compact because every commit record in them, at least `min_compaction_inputs` of them, is stamped at or after the bucket's late-commit cutoff (outcome `AllInputsLate`), by signal, counted each time a pass plans such a bucket. The maintain loop remembers the bucket, so an hour outside the newest hours and the retention tail is counted on the first pass and then again once `--maintain-interior-reverify` (6 h by default) has passed, or sooner after a restart or an erasure on it. The records are still served. The shipped alert `RavelMaintainAllInputsLateBuckets` fires on it. See [maintenance](operations/maintenance.md#a-bucket-whose-every-commit-record-is-late). |
| `ravel_maintain_store_clock_unobserved_total` | Compaction, migration and erasure rewrite plans that found no reading of the object store's clock, so they judged the late-commit cutoff on this process's clock alone, by signal. It stays at zero against a store adapter that reports the response `Date`. A rise means the fence relies on this process's clock not running ahead of the store's. |
| `ravel_maintain_hour_publish_lag_seconds` | Histogram. Seconds from the instant an ingest hour bucket became eligible for compaction to the publication of its compaction record, by signal, one observation per bucket whose record this process's compaction pass published. The start is the end of the ingest hour plus `max_flush_lifetime` plus `clock_skew_allowance`; under the late-commit fence that sum is truncated to a whole second and the 60 s settle constant is added. The first plan plays no part. Bounds: 300, 600, 900, 1,800, 2,700, 3,600, 5,400, 7,200, 10,800, 14,400, 21,600 and 43,200 s. |
| `ravel_maintain_scratch_allocated_bytes` | Gauge. Scratch bytes this process's scatter route units hold on disk now: bytes written less bytes punched, truncated and deleted. Frame bytes, not file-system blocks. The two-level merge's scratch is not in it. 0 when no route unit holds scratch. |
| `ravel_maintain_scratch_punch_calls_total` | Hole punches of released scratch that succeeded, one `fallocate` call each, summed over the route's units. |
| `ravel_maintain_scratch_peak_bytes` | Gauge. The peak live scratch bytes of the last unit the route built, each spill worker's peak summed. It equals the bytes the unit spilled. |
| `ravel_maintain_scratch_reserved_bytes` | Gauge. The scratch need that same unit reserved. |
| `ravel_maintain_unit_cpu_permit_wait_seconds` | Histogram. Seconds a CPU step of a compaction unit (merge planning, scatter spill or build) waited for its permit, one observation per permit taken, without the step's own run time. Units on the low-priority pool, the default beside ingest, and units under `--maintain-unit-cpu-budget` take permits; any other unit records nothing. Bounds: 0.0001, 0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30 and 60 s. |

[What a unit did to the node](operations/maintenance.md#what-a-unit-did-to-the-node)
says how to read the last six.

[Troubleshooting](operations/troubleshooting.md) gives the alert rules and the
breaker runbook.

#### Orphans and quarantine

A zero on `ravel_maintain_orphans_withheld` or
`ravel_maintain_orphans_present` does not mean that a prior trip was
resolved. Each gauge is the count of the last completed orphan pass. Only a
sweep that ran the orphan rule refreshes them. That sweep runs on the
full-sweep cadence (`interior_reverify_ns`, default 6 h<!-- pin: server:--maintain-interior-reverify -->), not on the maintain
tick (default 300 s<!-- pin: server:--maintain-interval-secs -->). The ticks in between leave both gauges at the values of
the last completed pass.

The three quarantine series are counters. Each counts what a sweep pass did,
and a later quiet pass does not undo it. Read them together:

- `ravel_maintain_orphans_quarantined_total` climbs while
  `ravel_maintain_quarantine_reaped_total` stays flat: the quarantine prefix
  fills and nothing reclaims it.
- `ravel_maintain_orphans_quarantine_refused_total` increases: quarantine
  cannot make progress, from a store fault or a permissions or capacity
  problem on that prefix. The candidates that it counts are still live. The
  copy is taken before the delete, so a refused copy leaves the object in
  place. Alert on `increase(...) > 0`, the same shape as the breaker-trip
  counter, because the next pass retries the same candidate and is refused
  again.

#### Superseded-input holds

`ravel_maintain_superseded_deletes_refused_total` shows a deny policy on part
of the keyspace. A refused delete stops only the supersession chain that it
belongs to. A pass with at least one successful delete still succeeds, so the
unit's tick is not recorded as failed. Alert on `increase(...[6h]) > 0`, not
over a shorter window. The next pass over that hour retries the chain and is
refused again, but for an interior hour that next pass is the next full
sweep.

The three hold counters count what the sweep kept. Each pass that holds an
object counts it again, so read their growth over a window, not their total.
Use `increase(...[6h])`, or a window at least as long as
`interior_reverify_ns` where that is set longer. Do not read them as a rate.
The standalone dashboard plots them that way.

Which passes count a hold depends on the hour:

| Hour | Swept by | When a hold counts |
|---|---|---|
| Head hour | The zoned sweep, which most maintain ticks run. It lists only head and tail hours. | Never on the default horizons: the chains are younger than the protection horizon, and the sweep skips those before the hold gate. On every tick in a deployment whose head zone (`max_flush_lifetime` plus clock skew plus one hour) outlasts its protection horizon. |
| Tail hour | The zoned sweep. A tail hour exists only under a retention policy, from the hour's retention expiry through the protection horizon past it. | On every tick. |
| Interior hour, where the holds of a lagging fold sit | Only the full sweep (`interior_reverify_ns`, 6 hours by default). | Once per full sweep, so a rate spikes every 6 hours and reads zero between. |
| The query-audit shard | Every maintain tick of the process that owns it, whole. | On every tick. |

What growth on each hold series means:

| Series | Reading |
|---|---|
| `ravel_maintain_superseded_inputs_held_total{reason="named"}` | The ordinary lagging-fold case. A snapshot part that the fold has not reconciled still names superseded inputs. The sweep collects them after the fold reconciles that hour or HEAD is rebuilt. Act only when the series keeps growing across many folds: the hour then lies outside the fold's reconcile window and HEAD needs a rebuild. |
| `ravel_maintain_superseded_inputs_held_total{reason="unreadable_head"}` | Any sustained growth needs an operator. HEAD or a snapshot part is present and cannot be read. The sweep holds every superseded input that it gates, fail-closed, until the catalog object is repaired or HEAD is rebuilt. |
| `ravel_maintain_superseded_inputs_held_total{reason="pinned_window"}` | Expected on every superseded object for at least one pass. The first pass that finds an object past its horizon and unnamed writes its unnamed-since marker and holds it. The object goes on the first pass at least `max_query_duration + head_cache_ttl + 4 * clock_skew_allowance` (1 h 20 min 30 s with defaults) later. Growth that never drains means that the marker cannot age. Check the sweeper's clock and the window terms: `max_query_duration` and `head_cache_ttl` in `sys/gc`, and the sweeper's own `clock_skew_allowance`. |
| `ravel_maintain_superseded_groups_held_by_legal_hold_total` | Expected while a legal hold covers the shard. It stops growing when the hold is lifted. Growth with no hold in force points at a hold that nobody meant to keep. |

#### Held erasure requests

`ravel_maintain_dreq_held_by_superseded_inputs_total` counts erasure requests
whose query-time exclusion filter stays in force past their horizon. The
subject stays hidden from queries meanwhile. The `.dreq`, which carries the
subject identifier, outlives its horizon.

This counter does not trace back to the three hold counters or the refusal
counter. The erasure-request sweep decides from its own observing pass of the
superseded-input sweep. That pass runs on every tick while a `.dreq` is past
its horizon. The three hold counters come from deleting passes. A `.dreq` can
therefore be held while all three stay flat, and a refused delete never holds
one.

Start from the WARN line of the sweep,
`erasure-request sweep: holding a .dreq past its horizon`. The line names the
request and carries how many requests and truncated buckets the observing
pass held.

A late commit record keeps a `.dreq` too, and none of the hold counters
moves for it. Its WARN line reads
`erasure-request sweep: keeping a .dreq past its horizon because a commit
record stamped after its bucket's late-commit cutoff may hold the subject`
and names the request, the bucket's shard and hour, and the bucket's late
record count. The keep ends when the record is deleted, by an operator or
by retention; a retention tombstone alone does not end it. See
[maintenance](operations/maintenance.md#commit-records-that-land-after-the-seal).

#### Pending L0 records

`ravel_maintain_l0_records_pending` is a per-process total. One maintenance
cycle (default 300 s<!-- pin: server:--maintain-interval-secs -->) sums every sealed bucket of every `(tenant, shard)`
that this process owns, and publishes the result when the cycle has covered
all of them. A scrape that lands mid-cycle reads the complete total of the
previous cycle, never a partial sum.

For a deployment-wide figure, sum the gauge across processes. With several
maintain replicas, each owns a disjoint share of the units.

A dip can mean that pending work fell, or that a unit was not reached. A unit
whose pass failed contributes nothing for that cycle.
`ravel_maintain_units_stalled` alone does not separate the two:

- It moves only for a per-unit failure that has repeated past the stall
  threshold (three consecutive ticks on the defaults). A per-unit failure of
  one or two cycles dips this gauge with `ravel_maintain_units_stalled` still
  at zero.
- A tenant whose legal-hold refresh fails is skipped for the entire tick.
  `ravel_maintain_legal_hold_refresh_failures_total` moves and
  `ravel_maintain_units_stalled` does not.
- A tenant skipped by the provisioning or shard-generation check is also
  dropped before any per-unit accounting
  (`ravel_provisioning_shard_count_mismatch_total`).

Before you conclude that compaction caught up, read a dip against those
counters and against the age of
`ravel_maintain_last_cycle_completed_timestamp_seconds`.

This gauge does not follow the full-sweep cadence of the orphan gauges. A
below-threshold bucket in the interior zone is skipped on the ticks between
re-verifies (`interior_reverify_ns`, default 6 h<!-- pin: server:--maintain-interior-reverify -->). The memo carries the
last-known L0 record count of the bucket, and the skipped bucket still
contributes that count. Every cycle therefore publishes the whole pending
population. The count from a skipped bucket is as old as its last re-verify.
A bucket that crossed the threshold since then shows only after its re-verify
or its compaction runs.

#### Bytes reclaimed

`ravel_maintain_bytes_reclaimed_total` counts the bytes that the sweep
physically freed. It counts object sizes, not wire bytes, from the three
deletions whose size the sweep knows without an extra request:

| Deletion | Size charged |
|---|---|
| Quarantine reaper, unreferenced-part delete | The size that their own listing returned. |
| Superseded L0 data object | The `object_size` that its commit record carries. |
| Superseded L1 segment | The `object_size` that its compaction or rewrite record carries, charged on the pass that deletes the record naming the segment. |

The superseded-input sweep frees most of the bytes in steady state. A pass
whose delete of a record is refused leaves the next pass to delete the same
L1 segments again, and the delete of a missing key succeeds. Only the delete
of the record charges them, so each is charged once.

The counter has three limits:

- It undercounts all bytes reclaimed, because it excludes retention
  deletions. Those delete by object key without a known size.
  `ravel_maintain_objects_deleted_total{kind=...}` counts objects on the same
  sweep paths and leaves retention deletions out too. No metric counts
  retention deletions. `ravel_maintain_retention_lag_seconds` shows the
  progress of retention.
- It can count one object twice when two replicas sweep a unit during an
  ownership handoff, because the delete of a missing key succeeds.
- It is a per-process counter. Sum it across maintain replicas for a
  deployment-wide figure.

#### Retention lag

`ravel_maintain_retention_lag_seconds` reports how far the physical sweep of
retention has fallen behind. For the oldest bucket that is expired and still
physically present, it is how far the clock is past the expiry of that
bucket. It is `0` when no expired bucket is still present.

- It is a gauge and a per-cycle maximum over the units that this process
  owns, so it names the single worst bucket. A scrape mid-cycle reads the
  value of the previous completed cycle.
- A healthy sweep holds it near one protection horizon. A value that climbs
  steadily means that expired data is not deleted fast enough. The causes are
  a HEAD-reachability block from a lagging fold, an out-of-window format
  version, a legal hold on the bucket, or, for logs, a refused count-index
  listing.
- A bucket kept on purpose by a legal hold or a format version hold counts as
  lag for as long as the hold stands.
- With several maintain replicas, take the maximum across them, not the sum.
  Each owns a disjoint share of the units, and the lag is a worst-case figure.

How exact the lag is depends on where the expiry comes from:

| Case | Expiry used | Error |
|---|---|---|
| This process tombstoned the bucket. | The bucket's newest event plus the retention window, read from the records that decided the expiry and kept in memory for the bucket's later passes. | Exact. |
| After a restart, or a bucket that another replica tombstoned. The tombstone records no event time. | The earlier of the ingest hour's end plus the window and the tombstone's write time. | Under-reads by up to one hour plus `max_ingest_lag`, three hours at the defaults, because admission accepts an event up to `max_ingest_lag` before its ingest hour. Over-reads by up to the allowed future clock skew, for an event that runs past its ingest hour by that skew. |
| A tombstoned bucket that holds a rewrite record with no parts. | The tombstone's write time alone. | Never over-reads. Under-reads by however long after its expiry the tombstone was written, which has no fixed bound. |

Notes on those cases:

- An erasure that dropped every record in a bucket leaves a rewrite whose
  publish time stands in for the bucket's newest event. The expiry of that
  bucket can sit anywhere up to the tombstone, and the ingest hour's end
  bounds nothing. That is why the third case uses the tombstone alone.
- A rewrite that keeps parts carries their event times. Its bucket keeps the
  second case and its bound.
- To tell a parts-less rewrite apart costs one GET per listed rewrite record,
  up to the first one with no parts. A bucket whose rewrites all keep parts
  costs one GET for each. The process issues the GETs only when it does not
  hold the exact expiry, and only until one pass reads them without error. It
  keeps that answer in memory for the bucket's later passes. A read that
  fails falls back to the tombstone's write time alone and never fails the
  retention pass.
- One state over-reads by more than the second case allows, transiently. A
  physical sweep deletes a bucket's rewrite records before its data objects,
  L1 segments and tombstone. After a sweep that stopped partway, a process
  that holds neither the exact expiry nor an earlier read of those rewrites
  lists none of them, or only some that keep parts. It then uses the second
  case and can over-read by the time between the hour's end and the publish
  time of a deleted parts-less rewrite. The next pass finishes the sweep and
  the bucket stops contributing.

A unit whose retention and compaction scan fails contributes no lag, so a
signal whose sweep is stuck on a failing listing can read `0`.
`ravel_maintain_units_scan_failed` covers that gap. A lag of `0` means that
nothing is behind only while `ravel_maintain_units_scan_failed` is also `0`.

- It counts a failed unit once per cycle, however many ticks the unit has
  failed. `ravel_maintain_units_stalled` shows that the same unit has failed
  several ticks in a row.
- The last measured lag of a failed unit is not carried forward. A unit whose
  scan has failed on every tick since the process started, or since the
  process took the unit over, has no last lag to carry.
- Units that a tick skips before the scan, because their provisioning check
  or shard-generation read failed, count here too. They count once per cycle
  for each unit of that tenant and signal that this process owns below the
  configured `shard_count`. Only the read that failed can name a wider
  shard.
- A store error on either of those reads increments no other counter. Only a
  hard provisioning failure also moves
  `ravel_provisioning_shard_count_mismatch_total`.
- A failed legal-hold refresh, which skips the tenant's whole tick, is not
  counted here. `ravel_maintain_legal_hold_refresh_failures_total` covers it.

### Alert retention skips (`ravel_alert_retention_skipped_total`)

Labels: `mode` and `reason`. The counter is summed over every tenant that this
process maintains, with no `tenant_hash` dimension. It shows that some tenant
is in one of these states, never which one. The maintenance tick records it,
so it renders with the maintenance-safety families.

The maintenance tick sweeps alert transitions older than `--alert-retention`.
It first reads the tenant's alert state memo to learn which record is the
current state of each alert identity. Without a memo that it can trust, it
does not sweep that tenant on that tick, and counts the reason here. Under
`--alert-retention 0` it reads no memo and counts nothing here. The orphan
sweep of the alerts shard still runs.

| `reason` | Meaning |
|---|---|
| `absent` | The tenant has alert records but no memo. A tenant that has never written an alert transition has no memo either and is not counted: it has nothing to sweep. |
| `undecodable` | The memo object does not decode. |
| `unsupported_version` | The memo decodes but carries a format version this build does not read. |
| `watermark_below_floor` | The memo's watermark hour, clamped to the maintaining process's own clock hour, is below the hour of the window's expiry floor: the memo is complete only up to an hour older than that floor, so it does not name every identity's current state across the range the sweep would delete from. |
| `store_error` | Reading the memo, or the one listing that tells an unused alert keyspace from a lost one, failed against object storage. |

Each count is a skip for one tenant on one tick, and the next tick retries.
On a deployment that runs alert rules, a rate that stays at zero is the
healthy state. The evaluator rewrites each tenant's memo on every tick that
it runs, so a memo is at most one tick old.

| Sustained rate on | Points at | Read next |
|---|---|---|
| `absent`, `undecodable`, `unsupported_version` or `watermark_below_floor` | An evaluator that does not run or cannot write its memo. The remedy is at the evaluator, not at the sweep. | `ravel_alert_ticks_total{outcome=...}` and the age of `ravel_alert_last_tick_completed_timestamp_seconds`. |
| `store_error` | Object storage. | `ravel_store_probe_failures_total`. |

In both cases the alert history is not trimmed while the rate lasts. That
shows later as a growing prefix and a slower cold-start fold, not as a failed
query.

A steady `watermark_below_floor` rate immediately after a configuration
change can mean a window that is too short for the evaluation interval of the
deployment, and not a broken evaluator. The server refuses the worst case at
startup. A window only a little above the floor leaves little room for an
evaluator that misses ticks.

### Maintenance ownership and concurrency

Labels: `mode`. Every series is process-wide, with no `tenant_hash`
dimension.

| Metric | Meaning |
|---|---|
| `ravel_maintain_workers_live` | Gauge. In-process maintenance workers this supervisor currently sees as live. |
| `ravel_maintain_heartbeat_write_failures_total` | Counter. Heartbeat ticks whose write of this process's `sys/maintain/workers/` record returned an error. One increment is one failed tick, not one object-store request. Rendered from zero together with `ravel_maintain_workers_live`. |
| `ravel_maintain_heartbeat_write_age_seconds` | Gauge. Whole seconds from the heartbeat tick of this process's last successful write of its `sys/maintain/workers/` record to the scrape. Before the first successful write it counts from the start of the heartbeat task. A failed write does not reset it. It is computed at each scrape, so it grows while a write is in flight. Rendered together with `ravel_maintain_workers_live`. |
| `ravel_maintain_registry_read_failures_total` | Counter. Heartbeat ticks whose read of the `sys/maintain/workers/` registry returned an error, after which the process keeps its last live set and `ravel_maintain_workers_live` does not move. One increment is one failed tick, not one object-store request. Rendered from zero together with `ravel_maintain_workers_live`. The scrubber's own read of the registry is not counted. |
| `ravel_maintain_worker_record_rejects_total{reason}` | Counter. Sibling `sys/maintain/workers/` records this process's live-set reads rejected; a rejected record is skipped, never admitted to the live set. Counted on every read by both readers, the heartbeat task and scrub, into one series set. Rendered from zero by every process that runs the maintenance loop: `--mode maintain`, and `--mode all` unless `--disable-maintenance` is set. The checks run in a fixed order and a record counts under the first one it fails. `reason="oversize"`: the object is longer than 4096 bytes and was not decoded. `reason="malformed"`: the object is empty, does not decode as a record, or names a process id other than its key's. `reason="missing_mac"`: the record's `format_version` is not 2 or it carries no MAC, which is what a maintain process from a release before record MACs writes. `reason="bad_mac"`: the MAC is not 32 bytes or verifies under none of this process's `--maintain-key-file` keys, which is the reason a sibling minting under a key this process does not hold produces. `reason="stale_stamp"`: the MAC verifies and the object's modification time is inside the liveness window, but its stamp is outside it: a replayed older heartbeat or a clock skewed past the window. Not counted: this process's own key, a key that is not a UUID, a key whose LIST modification time is outside the liveness window (skipped before the GET), and a verified record carrying the drained stamp, which a maintaining process writes when it stops on purpose. A release that does not know the stamp counts such a record as `stale_stamp` on each read until the key is older than the window, for about three heartbeats. A sustained nonzero `oversize`, `malformed` or `missing_mac` rate outside a rollout or key rotation means something other than a current maintaining process is writing under the prefix. A sustained `bad_mac` rate means the same when every maintaining process of the bucket holds the same `--maintain-key-file`; it is the expected steady state where two maintaining processes do not share a key: each started with a different key file, or two `--mode all` processes started without the flag, each signing under its own generated key ([two maintaining processes without a shared key](operations/maintenance.md#two-maintaining-processes-without-a-shared-key)). A sustained `stale_stamp` rate has two maintain-process causes as well: a running sibling whose clock is skewed past the liveness window, whose record is read and rejected on every read while its LIST modification time stays fresh, and, on a backend that reports no usable LIST modification time (`<= 0`), a dead maintain process, whose record is never skipped before the GET and never reaped, so it counts on every read for as long as its key exists. |
| `ravel_maintain_units_owned` | Gauge. Owned (tenant, signal, shard) units this process is currently maintaining. |
| `ravel_maintain_compactions_in_flight` | Gauge. Bucket merges this process has started and not yet finished. Merges run concurrently and back to back, so a sustained value at or above 1 is normal during a backlog; a stuck merge shows in the log, as described below the table. |
| `ravel_maintain_units_stalled` | Gauge. Owned units with consecutive failing ticks past the configured threshold. A pair's shard 0 unit also fails a tick when this process's sweep of another shard of the pair fails, since the owner of shard 0 sweeps every shard of the pair. Alert on a sustained nonzero value, not on any single scrape. |
| `ravel_maintain_memo_warm_start_units_total` | Units seeded from a durable memo snapshot on handoff or startup, instead of rescanning cold. |
| `ravel_maintain_full_sweep_passes_total` | Full (unscoped) sweep passes run, as opposed to a zone-scoped sweep. |
| `ravel_maintain_claims_acquired_total` | Bucket claims acquired for a compaction or erasure rewrite, by `signal`, fresh or taken over from an expired claim (counted from completed shard passes). |
| `ravel_maintain_claims_stolen_total` | Subset of `ravel_maintain_claims_acquired_total` taken over from an expired claim rather than created fresh, by `signal`. |
| `ravel_maintain_claims_lost_total` | Claims held and lost before publishing because another process took over an expired lease or the claim object was deleted, by `signal`. |
| `ravel_maintain_claim_renew_failures_total` | Compaction claim renewals that failed with an object-store error rather than losing the claim, by `signal`. |
| `ravel_maintain_claims_skipped_total` | Bucket evaluations skipped because this process could not take the bucket's claim (`held_by_another`, `steal_lost`, `unreadable_claim`, `version_protected_claim`, or `vanished_twice`), by `signal`. |

Five shipped rules read the worker figures. The heartbeat interval is 60 s and
no flag changes it; the thresholds assume that value.

| Alert | Condition | Severity | Runbook |
|---|---|---|---|
| `RavelMaintainWorkersNotLive` | `ravel_maintain_workers_live == 0` for `5m`: the maintenance loop of the process has not started. | warning | [No live maintain worker](operations/troubleshooting.md#no-live-maintain-worker) |
| `RavelMaintainHeartbeatWritesFailing` | `increase(ravel_maintain_heartbeat_write_failures_total[5m]) >= 3`: after three failures in a row, the 180 s liveness window, other processes drop this one and take over its units. | critical | [Heartbeat writes fail](operations/troubleshooting.md#heartbeat-writes-fail) |
| `RavelMaintainHeartbeatStale` | `ravel_maintain_heartbeat_write_age_seconds > 180` for `1m`: the last successful heartbeat write is older than the 180 s liveness window, also while a write hangs and no tick fails. | critical | [Heartbeat is stale](operations/troubleshooting.md#heartbeat-is-stale) |
| `RavelMaintainRegistryReadsFailing` | `increase(ravel_maintain_registry_read_failures_total[5m]) >= 3`: the process works from its last known live set. | warning | [Registry reads fail](operations/troubleshooting.md#registry-reads-fail) |
| `RavelMaintainWorkersDisagree` | `max(ravel_maintain_workers_live) != min(ravel_maintain_workers_live)` for `10m`: the processes do not have the same live set. Every label is aggregated away, `mode` included. | warning | [Live worker counts differ](operations/troubleshooting.md#live-worker-counts-differ) |

These series count workers, units and claims, and name none of them. For the
names, start the process with `--admin-listener <addr>` and request
[`GET /api/v1/admin/cluster`](../reference/http-api.md#cluster-status-route)
on that address. The answer is that one process's view, in six sections:

| Section | Answers |
|---|---|
| `responder` | Which process answered: its ids, mode, version, start time and `--advertise-address`. |
| `maintain_workers` | Which maintain workers are live, drained or stale, the version, mode, address and start time each one reports, which records this process rejects, and why. |
| `query_workers` | The same for query workers, with each fragment endpoint and without the address. Needs `--distributed-query`. |
| `gateways` | Which gateway processes are live, drained or stale, with the version, mode, address and start time each one reports. No server answers it: the section is `unavailable` with the reason `admin_role_only`, and `ravel-cli cluster status` fills it. |
| `ownership` | How many units each live worker owns, and with `?tenant_hash=` who owns each unit of one tenant. |
| `claims` | Which compaction claims this process holds now. |

Every section carries a `status`. `ok` means that the latest read succeeded.
`degraded` means that the latest read failed and the content is from an earlier
one, whose time is `read_unix_ns`. The `ownership` section is also `degraded`
when the latest discovery cycle panicked, with the reason `cycle_panicked`.
`unavailable` means that there is no content, and `reason` says why. Read the status before you read an empty list
as "none".

The route issues no object-store request.
[Limits of the cluster view](operations/maintenance.md#limits-of-the-cluster-view)
says what it leaves out. To read the same records from the bucket with no
server running, use `ravel-cli cluster status`; see
[who maintains a bucket](operations/maintenance.md#who-maintains-a-bucket).

A merge counted by `ravel_maintain_compactions_in_flight` starts once the
bucket has passed its gates and, for a run that takes a claim, its claim is
held, before the first input catalog or block read. It ends when it publishes
its compaction record, fails, is abandoned, or its task is dropped. A bucket
refused by its format floor, below the minimum input count, or skipped for
another holder's claim never starts one. A bucket held for an input outside
the reader window does, because that input's read is what finds it, and the
merge then ends. Erasure rewrites are not counted.

The start logs `compaction merge started` with `bucket=` set to the bucket's
commit prefix, the prefix of the key its `compaction record published` line
names. The end logs `compaction merge ended` with the same `bucket=` and an
`outcome=`:

- `published`, `converged`, `abandoned` or `failed`;
- `skipped`: the pre-publish re-list or the writable-input count turned it
  away;
- `held`: an input outside the reader window;
- `cancelled`: its claim was cancelled;
- `dry-run`;
- `dropped`: its task was dropped or panicked.

A merge that is not finishing shows as a `compaction merge started` line with
no `compaction merge ended` line for that bucket after it.

### Maintenance loop liveness

Labels: `mode`. Both series are process-wide, with no `tenant_hash` dimension.

| Metric | Meaning |
|---|---|
| `ravel_maintain_last_cycle_completed_timestamp_seconds` | Gauge. Unix time the maintenance loop last completed a cycle in this process, `0` if none has completed since it started. Its age is the maintain-liveness signal. |
| `ravel_maintain_loop_panics_total` | Panics caught in the loop body and restarted by the supervisor. An `increase()` here is the loop crash-looping. |

Read the age of the gauge. Only its age moves when the loop stops, the same
as the [catalog fold liveness
gauge](#catalog-fold-liveness-ravel_catalog_fold_).

Every other maintenance figure is written at the end of a cycle that
completed. Examples are `ravel_maintain_tenants_maintained`,
`ravel_maintain_units_stalled`, and the safety gauges. If the single spawned
supervisor task dies (a panic anywhere in the discovery or sweep call graph),
they all freeze at their last healthy values:

- `ravel_maintain_tenants_maintained` still equals
  `ravel_maintain_tenants_discovered`.
- `ravel_maintain_units_stalled` still reads `0`.
- The pod stays Running and Ready.

Retention deletes nothing, compaction stops, and the sweeper reclaims
nothing. No other series on `/metrics` moves until a recent-window query is
refused days later.

The loop runs under a supervisor. The supervisor catches a panicking cycle,
counts it on `ravel_maintain_loop_panics_total`, and restarts the loop after
a bounded backoff. After a single transient panic, the next completed cycle
re-stamps the gauge. A rising panic counter with a stalling gauge is a loop
that cannot make progress between crashes.

The panic counter has its own rule, because a crash loop does not always
stall the gauge. An attempt that completes a cycle and then panics re-stamps
the gauge on that cycle. The supervisor resets the backoff to its initial
value whenever the dead attempt completed at least one cycle. A loop that
crashes on every attempt after one cycle therefore keeps the gauge fresh. It
also keeps the full-sweep counter moving when the panic lands after the
sweep. `RavelMaintenanceLoopStalled` and `RavelMaintenanceNoFullSweeps` then
stay silent, and the panic counter is the only signal that moves.

#### The maintenance-stalled alert

The rules ship as the `ravel-maintain-liveness` group.

```yaml
groups:
  - name: ravel-maintain-liveness
    # These rules assume at least one process that runs the maintenance loop
    # is scraped: --mode maintain, or --mode all without --disable-maintenance.
    # A deployment with no such process (retention, compaction, and GC
    # disabled by design) has no maintenance loop to be alive, and must drop
    # or inhibit this group; the family is absent there and the absent() branch
    # would otherwise fire permanently.
    rules:
      - alert: RavelMaintenanceLoopStalled
        # No max()/min() aggregation: unlike the fold, the maintenance loop is
        # NOT covered by peers. Ownership of units is partitioned across
        # replicas (ADR-0065), so a single dead loop strands its own units
        # while healthy peers keep their gauges fresh. The rule must fire on
        # ANY instance going stale, so it is left per-series. The operator
        # default is one maintain replica anyway.
        #
        # The gauge reads 0 from process start until the first cycle
        # completes, so this expression is true on a fresh process and the
        # `for:` below is what suppresses it until the first cycle lands.
        # Keep `for:` comfortably above the configured maintenance interval:
        # a deployment that raises the interval past 10m, or that has a slow
        # cold first scan, pages on every restart otherwise.
        expr: |
          (
            time() - ravel_maintain_last_cycle_completed_timestamp_seconds > 1800
          )
          or
          absent(ravel_maintain_last_cycle_completed_timestamp_seconds)
        for: 10m
        labels:
          severity: critical
        annotations:
          summary: >-
            A Ravel maintenance loop has not completed a cycle for longer than
            several maintain intervals
          description: >-
            Retention, compaction, and GC have stopped for the units this
            process owns, and the pod still reads Running and Ready. Check
            ravel_maintain_loop_panics_total for a crash-looping loop and the
            maintain process logs for the panic. The threshold is set well
            above the default 5m maintain interval so a slow cycle does not
            page; a stall this long is the loop being down, not busy.
      - alert: RavelMaintenanceNoFullSweeps
        # A healthy loop runs an unscoped full sweep on each owned unit's
        # interior re-verify cadence (default 1h) and on the cold first tick,
        # so this counter advances at least hourly on a process that owns at
        # least one unit. A window of several hours with zero increase
        # corroborates the stall gauge for the class of hang where the loop is
        # alive enough to scrape but is no longer sweeping.
        #
        # The counter advances per swept unit, so a process that owns none
        # never moves it while completing cycles normally: an empty cluster,
        # or a replica whose peers hold every unit under the ADR-0065 split.
        # Since ADR-1693's sweep-ownership amendment, only the owner of a
        # pair's shard 0 sweeps it, so a replica can own units for retention
        # and compaction yet run no sweep pass; a per-process check would then
        # false-fire on that replica forever. This rule therefore aggregates
        # over the cluster: it fires only when no process advanced the counter
        # while the cluster still owns units, the true "nobody is sweeping"
        # condition.
        expr: |
          sum(increase(ravel_maintain_full_sweep_passes_total[3h])) == 0
          and
          sum(ravel_maintain_units_owned) > 0
        for: 30m
        labels:
          severity: warning
        annotations:
          summary: >-
            No Ravel maintenance full sweep has run in the last several hours
          description: >-
            The GC sweeper reclaims nothing while this holds. It precedes the
            operator-visible symptom (a refused recent-window query) and
            corroborates RavelMaintenanceLoopStalled.
      - alert: RavelMaintenanceLoopCrashLooping
        # The shape neither rule above catches. A supervised attempt that
        # completes a cycle and then panics re-stamps the liveness gauge on
        # that cycle, and the supervisor resets its backoff to the initial
        # value because the dead attempt completed at least one cycle. The
        # gauge stays fresh, the full-sweep counter keeps moving when the
        # panic lands after the sweep, and the panic counter is the only
        # signal that moves. A single transient panic self-heals by design,
        # so the threshold is a repeat rate rather than any panic at all.
        expr: |
          increase(ravel_maintain_loop_panics_total[1h]) > 3
        for: 15m
        labels:
          severity: warning
        annotations:
          summary: >-
            The Ravel maintenance loop is panicking and restarting repeatedly
          description: >-
            The supervisor is catching a panic and restarting the loop faster
            than the loop is making progress. Read the maintain process logs
            for the panic itself. This fires while the liveness gauge is still
            fresh, so it is the only signal for a crash loop that completes a
            cycle between panics.
```

The staleness threshold is `1800s`: 30 minutes, or six default 5m <!-- pin: server:--maintain-interval-secs --> maintain
intervals. It is lower than the fold rule's `4800s`, which is sized to the
unsealed-span budget. Here any lapse of a few cycles means that retention and
GC have stopped.

The `or absent(...)` branch covers the total-outage cases that the staleness
comparison cannot see, because `time() - <empty>` is empty. Those cases are a
maintain mode scaled to zero, one that crash-loops fast enough to go stale,
and one dropped from the scrape config.

### Merge memory (`ravel_maintain_rlog_merge_peak_bytes`)

Labels: `mode` and `kind`. The family carries no `tenant_hash`, because one
process-wide tracker covers the merges of every tenant.

| Metric | Meaning |
|---|---|
| `ravel_maintain_rlog_merge_peak_bytes` | Gauge. High-water mark of RLOG k-way merge memory, by kind. |

| `kind` | Meaning |
|---|---|
| `transient` | In-flight fetched-minus-released block bytes at any instant during a merge. |
| `total` | Transient plus the writer's buffered output bytes. |

Watch this gauge when a maintain process is under memory pressure during
compaction merges.

### Alert evaluation (`ravel_alert_*`)

Labels: `mode`, plus `outcome` on the tick counter. Every series is
process-wide, with no `tenant_hash` dimension. One process runs one evaluator
per tenant that has rules, and each figure is the sum across them.

The whole family is absent unless this process built at least one alert
evaluator: `--alert-rules-file` was given and the file named at least one
rule. A deployment with no alerting configured exports none of these series,
which keeps the alert rules below quiet there.

| Metric | Meaning |
|---|---|
| `ravel_alert_rules_evaluated_total` | Alert rules whose query ran and whose condition was decided. |
| `ravel_alert_rules_failed_total` | Alert rules skipped because the query, the condition, or the write failed, because a series the rule reads has no value where cumulative and delta samples meet (`lastError` names it, see [A series that switches temporality](alerting.md#a-series-that-switches-temporality)), or, under `--audit-mode required`, because the audit record of the rule's query could not be written. For the audit record `lastError` on `/api/v1/rules` is `alert rule refused: the audit record of its query could not be written`, and the cause is the audit plane and not the rule (see [Alert rule evaluations](audit.md#alert-rule-evaluations)). Every one is logged. The rule is retried next tick. |
| `ravel_alert_records_written_total` | Alert transition records durably written. |
| `ravel_alert_repeats_queued_total` | Repeat notifications queued for a still-firing alert. A repeat writes no new record, so it advances this and then the delivery counter, never `ravel_alert_records_written_total`. |
| `ravel_alert_notifications_delivered_total` | Notifications delivered to every configured sink, including ones carried over from an earlier tick's failure. |
| `ravel_alert_notifications_failed_total` | Notifications attempted but not accepted by every configured sink, counted once per tick per notification, so one stuck notification keeps advancing it while it is retried. |
| `ravel_alert_notifications_deferred_total` | Notifications not attempted in a tick because the per-tick delivery deadline (half the evaluation interval) elapsed first, counted once per notification per tick: a notification deferred again on the next tick is counted again. They keep their place at the front of the queue. A rising value has two causes: a sink too slow to drain the queue within a tick, or a tick whose work before delivery (history fold, rule evaluation, memo write) already ran past the deadline, in which case every notification after the first is deferred even when every sink answers at once. |
| `ravel_alert_undelivered_notifications` | Gauge. Notifications not yet accepted by every configured sink, summed over this process's evaluators, at most one per alert identity. While a sink keeps failing it grows by one for every identity that transitions, without bound. |
| `ravel_alert_ticks_total` | Evaluation ticks by `outcome`. |
| `ravel_alert_history_records_skipped_total` | Alert history objects skipped instead of aborting the history fold, by `reason`. `reason="unsupported_version"` is an RLOG object whose format version is older than this build reads. Only an object whose bytes match its commit record's content hash is skipped; one that does not match is corruption and fails the tick. An object newer than this build reads is not skipped: it refuses the tick and counts on `ravel_alert_history_newer_version_refusals_total`. Counted once per fold that reads the object, so it rises every tick until the state memo's watermark passes the object's hour, and again on any tick whose memo is missing, corrupt, or at a version this build cannot read, since that tick folds the whole history. Rendered at 0 before any skip. A warn log line names the tenant and object key. |
| `ravel_alert_history_newer_version_refusals_total` | Ticks the history fold refused because an alert history object carries an RLOG format version newer than this build reads and its bytes match its commit record's content hash. Counted once per refused fold. The refused tick reports `outcome="history_unavailable"`, keeps the previous state and writes no transition and no memo, so the object stays in every later fold and this rises on every tick that folds that history until the evaluator runs a build whose RLOG reader window includes that version (roll forward). An object that reads as an out-of-window version but does not match that hash is corrupt and fails the tick without moving this counter. Rendered at 0 before any refusal. A warn log line names the tenant and object key. |
| `ravel_alert_last_tick_completed_timestamp_seconds` | Gauge. Unix time the alert loop last completed a tick in this process, `0` if none has completed since it started. Its age is the alert-loop liveness signal. |

The `outcome` label carries one of four values, one per tick:

| `outcome` | Meaning |
|---|---|
| `evaluated` | This replica held the tenant's alert lease and evaluated every rule. |
| `lease_not_held` | A peer replica held the lease, so this one skipped evaluation. Healthy, and the steady state of every replica that is not the holder. |
| `lease_unavailable` | The lease read or write failed against object storage, or the `sys/compat` write policy refused alert history writes (counted in `ravel_compat_publish_refused_total{family="rlog"}`). Evaluation was skipped and is retried next tick. |
| `history_unavailable` | The tenant's alert history could not be read, so nothing was evaluated. The evaluator never acts on a partial history, because a partial history re-fires an alert that is already firing. An object whose bytes match its commit record's content hash but whose RLOG version is newer than this build reads refuses the tick the same way and is additionally counted on `ravel_alert_history_newer_version_refusals_total`. One whose version is older than this build reads is skipped and counted on `ravel_alert_history_records_skipped_total`, and the tick evaluates unless another object in the same fold is corrupt, unreachable or newer, in which case the tick counts here and the skip stays counted. An object that reads as an out-of-window version but does not match that hash is corrupt and counts here only. |

Do not sum `lease_not_held` with the two failure outcomes. In a multi-replica
deployment every replica but one reports it on every tick, so a rule that
includes it pages on the expected steady state.

Read the age of the liveness gauge. Every counter is cumulative, so an
evaluator that dies leaves them all frozen. A frozen
`ravel_alert_rules_failed_total` looks the same as a healthy pipeline whose
rules never fail. Only the age of the gauge moves when the loop stops. A tick
that ended in `lease_not_held` stamps the gauge, because a standby replica is
alive.

#### The alerting-pipeline alerts

The rules ship as the `ravel-alerting-pipeline` group.

```yaml
groups:
  - name: ravel-alerting-pipeline
    # None of these rules carries an `absent()` branch, unlike the maintenance
    # group above, and that is deliberate. A deployment with no alert rules
    # configured builds no evaluator and therefore exports none of this family,
    # which is a legitimate steady state, not an outage. With no series to
    # match, every expression below is the empty vector and no rule fires. The
    # cost is that this group cannot tell "alerting was never configured" from
    # "the whole process is gone"; the latter belongs to a scrape-level `up`
    # rule, which covers every subsystem at once rather than this one.
    rules:
      - alert: RavelAlertLoopStalled
        # Per-series, no aggregation: a replica that is not the lease holder
        # still ticks and still stamps this gauge, so a healthy peer does not
        # cover a dead one and the rule must fire on any instance going stale.
        #
        # The gauge reads 0 from process start until the first tick completes,
        # so this expression is true on a fresh process and the `for:` below is
        # what suppresses it until that first tick lands. Keep `for:` well above
        # `--alert-eval-interval-secs` (default 60s).
        expr: |
          time() - ravel_alert_last_tick_completed_timestamp_seconds > 600
        for: 15m
        labels:
          severity: critical
        annotations:
          summary: >-
            A Ravel alert evaluation loop has not completed a tick for ten
            evaluation intervals
          description: >-
            No rule is being evaluated and no transition is being written or
            notified on this process, while the pod still reads Running and
            Ready. The first operator-visible symptom would otherwise be an
            alert that never arrived. Check the process logs for a panic in an
            evaluator task. This gauge is process-wide liveness and not
            per-tenant: the evaluator runs one task per tenant and every task
            stamps the same gauge, so one tenant's dead evaluator stays hidden
            while any other tenant on the process keeps ticking. Per-tenant
            liveness cannot be a label on this route under ADR-0044, so a
            deployment that needs it runs one tenant per process or watches
            the alert output itself.
      - alert: RavelAlertNotificationsAllFailing
        # Delivery failure is retried every tick, so a genuinely broken sink
        # advances the failure counter continuously while the delivered counter
        # stays flat. The last term is what keeps a partial failure (one
        # notification stuck behind a bad URL while the rest get through) out of
        # this critical rule; it belongs to RavelAlertRuleEvaluationFailing's
        # quieter class.
        #
        # No term on ravel_alert_notifications_deferred_total: every pass
        # attempts its first notification before the deadline check applies,
        # and each attempt counts as delivered or failed in the same tick, so
        # a window with deferrals and no deliveries already has failures.
        #
        # Quiet on a healthy deployment with no rules configured: the family is
        # absent, so both terms are empty. Quiet on one whose rules simply never
        # fire: nothing is ever queued, so the failure counter never increases.
        expr: |
          increase(ravel_alert_notifications_failed_total[15m]) > 0
          and
          increase(ravel_alert_notifications_delivered_total[15m]) == 0
        for: 15m
        labels:
          severity: critical
        annotations:
          summary: >-
            Every Ravel alert notification is failing to reach its sinks
          description: >-
            Transitions are still being written durably, so no alert history is
            lost, but nothing is reaching Alertmanager or the configured
            webhooks: the sinks are refusing every attempt. Check the sink
            URLs and credentials, and the evaluator logs for the per-sink
            delivery error.
      - alert: RavelAlertRuleEvaluationFailing
        # A rule whose query, condition, or write fails is retried next tick, so
        # a persistently broken rule (a PromQL expression that no longer parses
        # against the data, a SQL statement naming a dropped column) advances
        # this every tick and never self-heals. Under --audit-mode required a
        # rule whose audit record cannot be written advances it too, and that
        # clears when the audit plane recovers.
        #
        # Quiet with no rules configured, for the same reason as above: no
        # series to match. Quiet on a deployment whose rules all evaluate
        # cleanly: the counter never moves.
        expr: |
          increase(ravel_alert_rules_failed_total[30m]) > 0
        for: 15m
        labels:
          severity: warning
        annotations:
          summary: >-
            A Ravel alert rule has been failing to evaluate for half an hour
          description: >-
            The rule is skipped and retried every tick, so the condition it
            watches is unguarded for as long as this holds. The evaluator logs
            name the rule_id and the error. With --audit-mode required the
            cause can be the audit plane and not the rule: the error is then
            "alert rule refused: the audit record of its query could not be
            written", and it clears when audit records can be written again.
      - alert: RavelAlertPipelineBlocked
        # The two store-failure outcomes, and ONLY those two. `lease_not_held`
        # is excluded on purpose: it is the steady state of every replica that
        # is not the lease holder, so including it would page on a normal
        # two-replica deployment forever.
        expr: |
          increase(ravel_alert_ticks_total{outcome=~"history_unavailable|lease_unavailable"}[30m]) > 0
        for: 15m
        labels:
          severity: warning
        annotations:
          summary: >-
            Ravel alert evaluation is blocked on object storage
          description: >-
            The evaluator can neither read a tenant's alert history nor hold
            its lease, so none of that tenant's rules is evaluated on these
            ticks. The liveness gauge is process-wide and advances on any
            tenant's completed tick, so RavelAlertLoopStalled trips only when
            every tenant in the process is blocked; for a single blocked
            tenant this rule is the only one that fires. An alert history
            object whose bytes match its commit record's content hash and
            whose RLOG version is older than this build reads is skipped and
            counted instead. One whose version is newer refuses every tick
            and is counted on the alert history newer-version refusal
            counter (see the runbook); the remedy for that is to run a build
            that reads its version.
            Otherwise check the store reachability family and the evaluator's
            warn logs, which name the tenant.
```

The `600s` staleness threshold is ten default 60s <!-- pin: server:--alert-eval-interval-secs --> evaluation intervals. It is
tighter than the maintenance group's `1800s` because the alert loop's interval
is five times shorter (60s against the 300s maintain default).

### At-rest scrubber (`ravel_scrub_*`)

Labels: `mode` and `signal`, plus `level` on the checksum-mismatch and
unreadable counters and `reason` on the seal-divergence and unreadable
counters. These carry no `tenant_hash` label.

| Metric | Meaning |
|---|---|
| `ravel_scrub_checksum_mismatch_total` | Data objects that failed at-rest integrity re-verification (a whole-object blake3 mismatch or a footer or section crc failure), by signal and level. Only bytes that were read and did not match count here. |
| `ravel_scrub_unreadable_total` | Objects and records the scrub could not read, and so could not verify, by signal, level, and reason. `reason="access_denied"` is a GET the store refused as access denied (a bucket or key policy, or a credential fault). `reason="permanent"` is any other GET error retrying cannot clear, or a record whose bytes do not decode. `reason="retry_exhausted"` is a GET that still failed with a retryable error after its unit had held the marker for the maximum number of ticks, so the scrub moved past it. An object counts once at its own level. A record counts once at its own level (`l0` a commit record, `l1` a compaction record, `rewrite` a rewrite record) however many objects it names. An object or record deleted after it was listed is not counted. |
| `ravel_scrub_postings_disagreement_total` | Objects whose covering name-postings object omitted a `__name__` the object really carries (a false negative), by signal. |
| `ravel_scrub_seal_divergence_total` | Divergences between the folded snapshot and the re-listed sealed commit history, by signal and reason. |
| `ravel_scrub_cursor_position` | Gauge. Fraction of the current scrub rotation's commit shard listing entries the content-tier cursor has consumed so far, by signal, in [0,1]. The unit is listing entries (commit, compaction, and rewrite records and tombstones), not data objects: one compaction record can name several parts. |
| `ravel_scrub_behind_total` | Shard ticks whose content-tier rotation cannot finish inside its window (`--scrub-period`, capped at half the tenant's retention window), by signal: the entries the tick needed to reach the end of the listing by the deadline exceeded four times the rotation's sustained rate. Causes are a sustained commit rate above four times the measured sustained rate, or scrub cycles slower than a tick. A marker held on a unit whose GETs keep failing retryably increments it only once the lost ticks push the needed rate past the ceiling, so it is not the signal for a held marker. `ravel_scrub_marker_held_ticks` is. A nonzero increase means some objects can expire before they are verified. The log line beside it names the entries per tick needed and allowed, the window, and the period. |
| `ravel_scrub_marker_held_ticks` | Gauge. Consecutive ticks the worst shard of the signal has held its content-tier marker on one unit because a GET of it failed with a retryable error (throttled, timeout, transient), as of the last scrub cycle. 0 when no shard is held. After 6 held ticks, six hours of tick cadence at the default one-hour tick, the next tick moves past the unit and counts each of its records and objects that still fail on `ravel_scrub_unreadable_total{reason="retry_exhausted"}`. |

#### Checksum mismatches

Alert on any increase of `ravel_scrub_checksum_mismatch_total`. Ravel keeps
no redundant copy to repair a corrupt object from, so a nonzero increase is
corruption that an operator must investigate, with one `level="l0"` caveat
(see [L0 mismatches](#l0-mismatches)). The `level` label names the part of
the commit lineage that the corrupt object came from:

| `level` | Object |
|---|---|
| `l0` | An original ingested segment. |
| `l1` | A compaction output part. |
| `rewrite` | A selective-erasure rewrite output part. |

The scrub corpus covers all three. A compaction or rewrite output part that a
record still lists as live joins the same rotation as an L0 segment.

#### Unreadable objects

Alert on any increase of `ravel_scrub_unreadable_total`. It is not
corruption, because the bytes were never read. What it counts stays
unverified until a later rotation reads it. An access denial recurs every
rotation until it is fixed. Its source is a key policy, a bucket policy, or
credentials that the maintain process lost.

A `reason="retry_exhausted"` count follows a `ravel_scrub_marker_held_ticks`
that climbed to 6. The store failed the reads of that unit on six ticks in a
row and again on the seventh. The scrub then moved past the unit, so that the
rest of the shard does not stay unverified.

#### Excluded output parts

The lineage filter applies to compaction and rewrite output parts only. It
leaves out three shapes:

- A compaction or rewrite record that a later rewrite record names in
  `superseded_record_key`. Its parts survive until a sweep retires them, and
  no query reads them.
- A compaction or rewrite record in a bucket that a retention tombstone has
  retired. Its parts also survive until a sweep retires them, and no query
  reads them.
- A compaction record that loses its bucket's overlap component to another
  compaction record. Two compactors that race leave two records in one bucket
  whose input sets share an L0 input. The catalog keeps one authoritative
  record per overlap component and serves none of the parts of the other.

The third exclusion has a caveat. No node that has adopted the overlap rule
reads the loser's parts, but a node that has not adopted it can still serve
them. The loser is also not horizon-bounded the way a superseded generation
is. The losing record keeps its parts referenced for as long as it exists, so
the sweep reclaims none of them.

#### L0 mismatches

L0 commit records are scrubbed whatever their lineage. That path has no
supersession or tombstone check, so an L0 segment that a live compaction has
already folded into a compaction output part stays in the rotation.

A `level="l0"` mismatch on an already-compacted hour can therefore name a
redundant copy, and not data that a query can still reach. The catalog puts
the input identities of a live compaction record into its query-time excluded
set. Before you treat an `l0` mismatch as unrecoverable, check whether the
hour is compacted.

#### Seal divergence and the cursor

The `reason` label on `ravel_scrub_seal_divergence_total` carries one of two
values:

| `reason` | Meaning |
|---|---|
| `missing` | A sealed commit record absent from the snapshot, an under-count. |
| `mismatched` | A snapshot entry whose content hash disagrees with the sealed record. |

An orphaned entry, a snapshot entry with no surviving commit record, is the
expected retention-after-fold shape and is never counted.

A `ravel_scrub_cursor_position` stuck near 0 means that scrubbing does not
keep pace with the configured `--scrub-period`. The gauge drops to 0 once
when a rotation rolls over. It also drops once after an upgrade from a build
that kept an object-based cursor: that cursor's position is discarded and the
first tick starts a fresh rotation.

### Read cache (`ravel_cache_*`)

Labels: `mode`, `cache`, and `tier`, plus `intent` on the two per-intent
counters. The whole family is absent under `--disable-cache`.

| Label | Values |
|---|---|
| `cache` | `fetch` (the query fetchers' RAM cache) or `catalog` (the catalog's content-addressed byte cache). Both caches share one family. |
| `intent` | On `ravel_cache_intent_hits_total` and `ravel_cache_intent_bytes_served_total` only: `interactive`, `bulk_scan` or `maintenance`, the access intent of the read. |
| `tier` | Present only when a family has a local-disk tier configured with `--cache-dir`. Its RAM sample then carries `tier="ram"` and its disk sample `tier="disk"`. With no disk tier, a family renders one sample with no `tier` label. |

| Metric | Meaning |
|---|---|
| `ravel_cache_hits_total` | Read-cache lookups served from the cache. |
| `ravel_cache_misses_total` | Read-cache lookups not found in the cache. |
| `ravel_cache_bytes_served_total` | Bytes served from the cache on a hit. |
| `ravel_cache_bytes_admitted_total` | Bytes admitted into the cache after a miss. |
| `ravel_cache_evictions_total` | Entries evicted from the read cache by its S3-FIFO policy. |
| `ravel_cache_disk_errors_degraded_to_misses_total` | Disk-tier reads that found an entry but discarded it as unhealthy rather than a clean miss. |
| `ravel_cache_disk_entries_expired_max_age_total` | Disk-tier entries dropped for aging past the per-entry max-age, across the hit check, the startup scan, and the periodic background sweep. An age-based expiry, separate from the capacity-driven eviction counter above. |
| `ravel_cache_resident_entries` | Gauge. Entries currently held in this cache tier, live rather than cumulative. Rendered for both `cache="fetch"` and `cache="catalog"`. |
| `ravel_cache_resident_bytes` | Gauge. Payload bytes currently held in this cache tier, live rather than cumulative. Rendered for both `cache="fetch"` and `cache="catalog"`. |
| `ravel_cache_max_bytes` | Gauge. The resolved startup byte ceiling for this cache, for comparing held-vs-budgeted. Rendered for both `cache="fetch"` and `cache="catalog"`, with no `tier` label even when a disk tier exists. |
| `ravel_cache_intent_hits_total` | Fetcher-cache RAM-tier hits, by the access intent of the read. Carries `mode`, `cache="fetch"` and an `intent` label of `interactive`, `bulk_scan` or `maintenance`, and never a `tier` label. |
| `ravel_cache_intent_bytes_served_total` | Bytes served by those hits, with the same labels as `ravel_cache_intent_hits_total`. |

The renderer leaves the ratios for PromQL to compute, per `cache` and per
`tier`:

| Ratio | Expression |
|---|---|
| Request hit rate | `hits / (hits + misses)` |
| Byte hit rate | `bytes_served / (bytes_served + bytes_admitted)` |
| Held-vs-budgeted | `ravel_cache_resident_bytes / on(mode, cache) group_left ravel_cache_max_bytes` |

Use the `on(mode, cache) group_left` form for the held-vs-budgeted ratio.
With a disk tier, the residency series carry a `tier` label and the ceiling
does not, so a plain division matches nothing.

Both caches bound each tier to the configured byte figure independently. The
RAM and disk tiers of the fetch cache are built from the same
`--cache-max-bytes` limits, and those of the catalog cache from the same
catalog limits. A tiered cache of either kind can therefore hold up to twice
its configured bytes in total. Read its held-vs-budgeted ratio per tier, not
summed across tiers.

### Decoded column-block cache (`ravel_decoded_cache_*`)

Labels: `mode` only. Present when the decoded column-block cache is configured
on a query-capable process (`all` or `query`).

| Metric | Type | Meaning |
|---|---|---|
| `ravel_decoded_cache_resident_bytes` | gauge | Bytes of decoded columns currently held in the decoded column-block cache. |
| `ravel_decoded_cache_max_bytes` | gauge | Configured byte ceiling (`--decoded-cache-max-bytes`) of the decoded column-block cache. |
| `ravel_decoded_cache_entries` | gauge | Decoded columns currently held in the cache index. |
| `ravel_decoded_cache_hits_total` | counter | Decoded columns served from the cache. |
| `ravel_decoded_cache_misses_total` | counter | Decoded-column lookups not found in the cache. |
| `ravel_decoded_cache_admissions_total` | counter | Decoded columns admitted to the cache. |
| `ravel_decoded_cache_evictions_total` | counter | Entries evicted by the CLOCK policy to make room for an admission. |
| `ravel_decoded_cache_ghost_hits_total` | counter | Second touches by a bulk scan that found the column on the ghost list and admitted it. |
| `ravel_decoded_cache_margin_skips_total` | counter | Admissions skipped because reserving the entry would leave less than the admission margin unreserved. |
| `ravel_decoded_cache_pressure_evictions_total` | counter | Entries dropped by the process memory budget's evictor to satisfy a refused reservation. |
| `ravel_decoded_cache_expired_drops_total` | counter | Entries dropped for exceeding the age bound, at access or by the periodic sweep. |

### Admission

Labels: `mode`, `tenant_hash`, `signal`, plus `reason` on the rejection
counter. This family folds tenants as
[The `tenant_hash="other"` fold](#the-tenant_hashother-fold) describes. The
[admission limits guide](admission-limits.md) covers this family in
operational depth.

| Metric | Meaning |
|---|---|
| `ravel_admission_active_series` | Gauge. Active series (metrics) or streams (logs) tracked for the active cap, by tenant and signal. |
| `ravel_admission_admitted_total` | Requests admitted past the ingest byte-rate layer, by tenant and signal. |
| `ravel_admission_admitted_bytes_total` | Charged (decompressed) bytes admitted past the ingest byte-rate layer, by tenant and signal. For a gzip OTLP request this is the decompressed size. For an uncompressed request it equals the wire size. |
| `ravel_ingest_wire_bytes_total` | Wire (on-the-wire, compressed when the client compressed) OTLP request-body bytes admitted, by tenant and signal. |
| `ravel_admission_rejected_total` | Admission rejections, by tenant, signal, and reason. |
| `ravel_ingest_body_conversions_total` | Log records whose structured (array or map) body was converted to canonical JSON text at normalization, by tenant and signal. Not a rejection, and not a count of stored records: see "Neither rule alerts on" below. |
| `ravel_ingest_resource_attrs_dropped_total` | Metric resource attributes outside the configured allowlist, dropped rather than turned into labels, by tenant, for the metrics signal only. Not a rejection: counted before the series cap and the write, so not a count of stored points. Covers OTLP HTTP, OTLP gRPC and OTAP ingest. OTAP counts no drops for a resource whose only points are exponential histograms, which it rejects as unsupported; OTLP counts them. See "Resource attributes outside the allowlist" below. |
| `ravel_admission_reconciliation_failures_total` | Fleet-admission reconciliation cycles whose sibling-snapshot read (LIST or GET) failed, by tenant and signal. The last-known soft threshold stays in force. |

Four more series report the reconciliation cycle. They carry `mode` alone,
with no `tenant_hash` or `signal`, because one cycle reconciles every tenant
that the process tracks and that is not idle on it.

| Metric | Meaning |
|---|---|
| `ravel_admission_reconciliation_cycle_duration_seconds` | Gauge. Duration of the last completed reconciliation cycle. |
| `ravel_admission_reconciliation_siblings_observed` | Gauge. Distinct non-stale sibling processes the last cycle saw on the tenants that this process reconciled. A sibling that is idle on all of those tenants is not counted. |
| `ravel_admission_reconciliation_stale_keys_skipped` | Gauge. Snapshot keys the last cycle skipped reading because the listing already showed them past the staleness window. |
| `ravel_admission_reconciliation_keys_reaped_total` | Snapshot keys past the reap horizon deleted by reconciliation cycles since process start. |

These four series move first when reconciliation degrades. None of them
shows as a failure, because the listings and reads all succeed.

- **Cycle duration.** A cycle whose duration approaches twice the
  reconciliation interval ages every sibling snapshot past the staleness
  window before it is read. Each process then reads the fleet as empty and
  starts to enforce the whole tenant cap alone. Alert on the duration against
  your configured interval.
- **Siblings observed.** Do not alert on
  `ravel_admission_reconciliation_siblings_observed` at zero alone. It reads 0
  on a healthy fleet when every tenant is idle, and when each tenant's traffic
  stays on one process. Alert on
  `ravel_admission_reconciliation_cycle_duration_seconds` approaching twice the
  reconciliation interval, and on a sustained nonzero
  `rate(ravel_admission_reconciliation_failures_total[5m])`. Use the siblings
  gauge to diagnose either alert.
- **Failed snapshot writes.** Neither alert covers them. When a process cannot
  write its snapshots but can still list and read, no failure is counted and
  the duration stays normal, and the processes that do not see it enforce a
  larger share than they should. Look for the log line `admission
  reconciliation: snapshot write failed`.
- **Alert scope.** Scope both alerts to `mode="all"` and `mode="gateway"`.
  The series render on every replica, but only those two modes run the
  reconciliation loop. On a `query` or `maintain` replica they stay at zero for
  its whole life.
- **Stale keys.** Growth in
  `ravel_admission_reconciliation_stale_keys_skipped` while the siblings
  gauge is flat means that the control-plane prefix fills with the keys of
  dead processes. If
  `rate(ravel_admission_reconciliation_keys_reaped_total[1h])` is at zero at
  the same time, the prefix fills faster than it is cleared.

A sustained nonzero `ravel_admission_reconciliation_failures_total` rate
means that a process cannot read its siblings' snapshots and falls back to
its last-computed soft threshold. Admission never fails closed on it. It
signals that fleet-wide accuracy degrades, not that ingest is down.

The active-streams count for logs renders under
`ravel_admission_active_series` with `signal="logs"`, not under a separate
metric name.

#### Reading the `reason` label

The `reason` label carries one of seven values. Each reason counts a different
unit, so a rate summed across reasons means nothing. Read them separately.

| `reason` | Counts | What it means |
|---|---|---|
| `byte_rate` | Requests | The tenant sent more charged bytes per second than its ingest byte-rate limit allows. |
| `clock` | Requests | The receiving replica's own clock was implausible, so the request was refused before any data was read. The fault is the replica's. |
| `series_rate` | Series | New series or log streams appeared faster than the creation-rate limit allows. |
| `series_cap` | Series | The tenant is at its active series or stream cap, so points for series past the cap were dropped. |
| `skew` | Points, records, or spans | The event timestamp sat too far ahead of, or behind, ingest time. A sender clock problem, or a backfill wider than the accepted lag. |
| `structural` | Points, records, or spans | The data itself cannot be stored: a delta metric while `rseg` 8 is not active, an over-long label, a body kind with no stored form. Retrying the same payload fails the same way, except a delta metric after [the activation](ingest.md#delta-temporality-metrics). |
| `resolved_label_bytes` | Points, records, or spans | The whole request was rejected because the labels normalization would build for it exceeded `max_resolved_label_bytes_per_request` (256 MiB): many histogram buckets, summary quantiles, log records or spans each copying large attributes. Every unit in the request is counted. Splitting the batch clears it; retrying it unchanged does not. |

`skew`, `structural` and `resolved_label_bytes` count individual points, log
records, or spans. They
match the count that the sender receives in the OTLP partial-success
response, so a client that reads `rejected_data_points` and an operator who
reads this counter see the same number. The OTLP Arrow (OTAP) surface has no
partial-success field, so on that surface this counter is the only place
where the drop appears.

The two reasons need different alerts:

- `skew` is usually a fleet-wide clock or backfill problem. It clears when
  the sender is fixed.
- `structural` does not clear by itself. Page a human on any sustained rate. For
  delta metrics the change is an activation or a conversion: see
  [the ingest guide's temporality section](ingest.md#delta-temporality-metrics).
  For the other causes it is in what the sender emits.

`resolved_label_bytes` gets no shipped alert. Only the three OTLP surfaces
(HTTP and gRPC for metrics, logs and spans) count it, and a real exporter does
not reach the bound, so any increase names a sender worth reading the
partial-success message of; see
[Resolved-label bytes](admission-limits.md#resolved-label-bytes).

Both alerts ship as the `ravel-ingest-rejections` group.

```yaml
groups:
  - name: ravel-ingest-rejections
    rules:
      - alert: RavelStructuralRejections
        expr: |
          sum by (tenant_hash, signal) (
            rate(ravel_admission_rejected_total{reason="structural"}[5m])
          ) > 0
        for: 15m
        labels:
          severity: warning
        annotations:
          summary: >-
            Tenant {{ $labels.tenant_hash }} is sending {{ $labels.signal }}
            data Ravel cannot represent
          description: >-
            Structural rejections do not clear on retry. Check the OTLP
            partial-success message the sender receives for the reason, then
            fix the exporter or add a collector processor for it.
      - alert: RavelEventTimeSkew
        expr: |
          sum by (tenant_hash, signal) (
            rate(ravel_admission_rejected_total{reason="skew"}[5m])
          ) > 1
        for: 30m
        labels:
          severity: warning
        annotations:
          summary: >-
            Tenant {{ $labels.tenant_hash }} is dropping {{ $labels.signal }}
            data outside the accepted event-time window
          description: >-
            This is an absolute rate of rejected points, records, or spans per
            second, not a fraction of the tenant's traffic. Check sender clock
            sync first, then whether a backfill is running outside the tenant's
            accepted ingest lag. Raise the threshold for a tenant that runs a
            steady expected backfill.
```

How to read the two rules:

- Both are absolute rates of rejected units per second, by tenant and signal.
  No per-tenant admitted-points series exists to divide by.
  `ravel_admission_rejected_total{reason="skew"}` counts individual points,
  records, or spans, and `ravel_admission_admitted_total` counts requests. A
  ratio of the two is inflated by the mean points per request, which is three
  orders of magnitude at typical batching.
- An absolute rate shows how much data a tenant loses to the event-time
  window. It does not show what fraction of the tenant's traffic that is. A
  large tenant with a steady backfill and a small tenant with a broken clock
  can trip the same threshold. Tune the threshold per tenant, and use the
  alert as a prompt to check clock sync and backfill status.
- The skew rule uses a nonzero threshold because a few late points are
  normal.
- The structural rule keeps `> 0`. One sender that emits a metric type that
  Ravel cannot store drops every point of that metric forever.

Neither rule alerts on `ravel_ingest_body_conversions_total`. A sustained
rate means that a sender emits structured log bodies, which is supported and
is not a fault. The counter explains a query that returns JSON text where a
reader expected a plain message.

The ingest guide, the admission-limits reference, and the `HELP` text of
`ravel_ingest_body_conversions_total` point here for its normative
description:

- It counts conversions at normalization, not stored records. The logs ingest
  handler increments it as soon as normalization returns. That is before the
  layer-4 active-stream cap drops the records whose stream is over the cap,
  and before the shard write runs.
- A converted record can therefore be counted and then not stored: dropped by
  the stream cap, or lost with every other record in a request whose write
  fails.
- Read it as a conversion rate: how much of this tenant's log traffic arrives
  with a structured body. Never read it as a count of rows in storage.
- It is not a rejection counter, so it is its own family and not a `reason`
  on `ravel_admission_rejected_total`. Normalization admitted each record
  that it counts, and an alert on rejection reasons must see nothing from it.

#### Resource attributes outside the allowlist

`job` and `instance` come from `service.name`/`service.namespace` and
`service.instance.id`. Every other resource attribute becomes a label only if
it is in the `resource_attribute_allowlist`, which is fixed at build time.
An attribute outside both sets is dropped. Two resources that differ only in
such an attribute flatten to the same label set and merge into one series.

`ravel_ingest_resource_attrs_dropped_total` makes that drop visible:

- It counts attributes, not points. One resource with five out-of-allowlist
  attributes adds 5, however many points that resource carried.
- It is informational, like `ravel_ingest_body_conversions_total`, and is not
  a `reason` on `ravel_admission_rejected_total`. It is counted before the
  series cap and the write, so it is not a count of stored points. An alert
  on rejection reasons must see nothing from it.
- It covers OTLP HTTP, OTLP gRPC and OTAP ingest, for the metrics signal
  only. OTAP builds resource labels with the same builder as OTLP. Logs and
  traces never build them.
- OTAP counts nothing for a resource whose only points are exponential
  histograms: OTAP rejects those points as an unsupported type and never
  admits their resource, where OTLP admits it and counts its drops.
- The key names of the dropped attributes are not reported anywhere, on this
  counter or in the OTLP partial-success `error_message`. A resource
  attribute's key is caller-supplied and unbounded. A label or a per-key
  series built from it gives a sender control over the cardinality of this
  process.
- A sustained nonzero rate means that resources carry attributes that the
  allowlist does not cover. To find which ones, inspect the sender's resource
  attributes directly.
- The count is a lower bound when a resource repeats a job/instance-source
  or allowlisted key, or gives one an empty value. Only the first occurrence
  of a repeated key is consulted: the first in request order on OTLP, the
  first row in table order on OTAP. An empty-value label is dropped after this
  count already excluded that attribute by key. Neither case is added back as
  dropped.

The counter does not change what gets dropped.

#### Wire bytes and compression

`ravel_ingest_wire_bytes_total` carries the `ravel_ingest_` prefix because
the ingest byte-metrics tracker emits it, not the admission snapshot. It
folds tenants by the same allowlist. Read it with the admission counters.

The ratio
`ravel_admission_admitted_bytes_total / ravel_ingest_wire_bytes_total` is the
tenant's effective compression factor. Read the ratio, not either counter
alone:

| Reading | Meaning |
|---|---|
| The ratio holds roughly steady while admitted bytes rise. | The tenant grew its telemetry. |
| The ratio falls toward 1: admitted bytes stay flat and wire bytes jump. | The tenant turned client-side compression off. |

#### IPCrypt values (`ravel_ingest_ipcrypt_values_total`)

`ravel_ingest_ipcrypt_values_total{mode, signal, variant, outcome}` counts
the values an `--ipcrypt-config` rule applied to, one per ruled value
stored. [Pseudonymization (IPCrypt)](../ingest.md#pseudonymization-ipcrypt)
describes the policy.

- `signal` is `metrics`, `logs` or `spans`. `variant` is `deterministic` or
  `prefix`. `outcome` is `encrypted`, or `unparsed` for a value that did not
  parse as an address and was stored as sent.
- Every combination renders from process start, zeros included.
- It carries no `tenant_hash`. The counter is process-wide.
- It is counted after the write is acknowledged. A batch refused after
  normalization counts nothing: a series-creation-rate or stream-creation-rate
  refusal, a failed write, and a batch the active-series or active-stream cap
  admitted only in part. Exemplars that Remote Write and OTAP discard are not
  counted.
- One gap remains: an OTLP metrics exemplar that the ingest shard's
  per-series exemplar cap drops at flush, after the acknowledgement, still
  counts.
- Alert on a nonzero `outcome="unparsed"` rate. It means a ruled key carries
  values that are not the addresses its rule assumed. The counter does not
  say which key; `signal` and `variant` narrow the search.

### Per-query cost

Labels: `mode`, `tenant_hash`, `workload_class`. The `workload_class` label
carries `interactive` or `background`. Only `interactive` occurs.

Every read surface folds its per-query cost into the `ravel_query_*` family:

- `POST /api/v1/sql` and `POST /api/v1/analytics`
- The Prometheus-shaped `GET /api/v1/query`, `GET /api/v1/query_range`,
  `GET /api/v1/labels`, and `GET /api/v1/series`
- Every Flight SQL request

[What a read costs](cost-read-path.md#per-query-cost-accounting) explains the
accounting behind these numbers.

| Metric | Meaning |
|---|---|
| `ravel_query_queries_total` | Completed queries that reported cost accounting. This is the denominator for a per-query average. |
| `ravel_query_s3_requests_total` | Actual object-store requests issued by accounted queries. |
| `ravel_query_s3_bytes_total` | Actual object-store bytes transferred by accounted queries. |
| `ravel_query_cache_hits_total` | In-process read-cache hits attributed to accounted queries. |
| `ravel_query_cache_misses_total` | In-process read-cache misses attributed to accounted queries. |
| `ravel_query_decompressed_bytes_total` | Actual decompressed sample bytes decoded by accounted queries. |
| `ravel_query_estimated_requests_total` | Pre-execution upper-envelope estimate of object-store requests. |
| `ravel_query_estimated_store_bytes_total` | Pre-execution upper-envelope estimate of object-store bytes. |
| `ravel_query_estimated_decompressed_bytes_total` | Pre-execution upper-envelope estimate of decompressed sample bytes. |

The SQL query endpoint also records the final outcome of each query: success,
error, timeout, or cancelled. A timeout or a cancelled outcome (the client
disconnected while the query was still running) carries the cost that the
query incurred up to that point, not zeros:

- An object-store request is counted when it is issued. The query reports
  every request that it issued before it stopped, including a fetch still
  outstanding when the deadline trips or the caller goes away.
- The transferred bytes of a fetch are counted when the fetch returns,
  because their length is not known before then. The query reports the bytes
  of the fetches that had completed by then.
- Fetches that the query did not issue before it stopped are not counted.

### PromQL query stages (`ravel_query_stage_seconds`)

One histogram family gives the fleet-level view of where PromQL queries spend
their time. It is fed by the
[diagnostic record](#promql-query-diagnostics) of every `/api/v1/query` and
`/api/v1/query_range` request that passes admission, on both PromQL listeners.
The MCP surface and the internal query service run PromQL without a record,
so they do not feed it. The family counts every record, also when
`--query-diagnostics-max-bytes` is `0` and the ring keeps none. A process in
`--mode all` or `--mode query` renders every (stage, outcome) pair on every
scrape, zeros included; a `gateway` or `maintain` process, which serves no
PromQL query, renders none of the family.

Labels: `mode`, `stage` and `outcome`, plus `le` on the buckets. `stage` is
one of the seven stages of the record's `timings.stages` (`admission`,
`resolve`, `fetch`, `fold`, `evaluate`, `audit` and `encode`) or `other`, its
`timings.otherMs`, the request time outside those seven, so the eight `_sum`
series of one outcome add up to the wall time of those queries. `outcome` is
the record's status: `ok`, `error`, `timeout` or `canceled`. There is no
`tenant_hash` label: the family is already 8 stages by 4 outcomes by 15
series, 480 sample lines in each process that renders it, and a tenant label
would multiply that by the tenant count. Read one tenant's queries through the
diagnostics endpoint instead.

The bucket upper bounds, in seconds and inclusive, are 0.005, 0.025, 0.1,
0.25, 0.5, 1, 2.5, 5, 10, 30, 60 and 120, then `+Inf`. 120 s is the deadline
the MetricsBench harness runs with. The server's default deadline is
660 s <!-- pin: server:--gc-max-query-duration --> (11 minutes, `--gc-max-query-duration` unset), so at the default a
stage longer than 120 s<!-- pin: const:query.stage_seconds_top_bucket -->, such as the stage in flight when a query runs into
that deadline, counts only in `+Inf`; `_sum` still carries its time.

Every query observes all eight stages once, a stage it did not reach
observing 0, so once each record is fully applied `_count` is the same for
every stage of one outcome and equals the number of queries that ended that
way. Each stage's bucket and sum are separate relaxed atomic adds, so a
scrape taken while one record is being applied may see it part-way. A stage
a query did not reach is an observation of 0 in its first bucket, so
`le="0.005"` and the low quantiles of a stage count the queries that never
reached it as well as the runs under 5 ms.

The 99th percentile of the fetch stage of queries that timed out:

```promql
histogram_quantile(0.99, sum by (le) (rate(ravel_query_stage_seconds_bucket{stage="fetch",outcome="timeout"}[5m])))
```

At the default deadline this reads at most 120 s<!-- pin: const:query.stage_seconds_top_bucket -->, because a fetch that ran into
the deadline counts only in `+Inf`.

| Metric | Labels | HELP text |
|---|---|---|
| `ravel_query_stage_seconds` | `mode`, `stage`, `outcome` | Wall time of each stage of a PromQL query on /api/v1/query or /api/v1/query_range that passed admission, from its diagnostic record, by stage and by how the query ended. Every such query observes all eight stages once; a stage it did not reach observes 0. stage other is the request time outside the seven named stages. |

### Key-index routing (`ravel_query_key_index_*`)

Two counters cover the tier-2 key-index router, which answers an exact-key
lookup (a spans `trace_id =`, a logs scan's one declared-key equality, or one
positive equality value of a PromQL selector) from the per-part key-index
leaves. Every mode renders both on every scrape, for `signal="spans"`,
`signal="logs"` and `signal="metrics"` and every `outcome`, zeros included, so
a rate over `outcome="covered"` exists before the first lookup. Neither carries
`tenant_hash` or `workload_class`. The logs samples move for a statement
over SQL on `POST /api/v1/sql`, ES|QL on `POST /api/v1/esql`, and the MCP
tools that run SQL, `search_logs` among them. Flight SQL, pinned and
distributed alike, and `EXPLAIN` do not route logs: their scans take the
per-object probe and leave the logs samples unmoved. A logs
leaf at `format_version` 1 counts under `outcome="rejected"`. A logs leaf
range the fetch memory budget refuses counts under
`outcome="reservation_refused"`; a spans leaf range it refuses counts under
`outcome="rejected"`. The metrics samples move for a PromQL evaluation whose
selector carries a positive equality matcher, one routing pass per distinct
value of the statement. A selector with none adds no pass of its own, so a
statement whose selectors all lack one leaves them unmoved, as does a
statement over a tenant with a pending erasure or over a snapshot whose
parts carry no metrics leaf. A metrics leaf range the fetch memory budget
refuses counts under `outcome="reservation_refused"`.

| Metric | Labels | HELP text |
|---|---|---|
| `ravel_query_key_index_parts_total` | `mode`, `signal`, `outcome` (`covered`, `uncovered`, `over_tier_one`, `beyond_ceiling`, `rejected`, `reservation_refused`, `skipped_by_budget`) | Catalog parts the key-index router settled for an exact-key lookup or a PromQL equality value, by signal and outcome: covered parts answered from their leaves; every other outcome sends the part's segments to the per-object probe. |
| `ravel_query_key_index_leaf_gets_total` | `mode`, `signal` | Key-index leaf GETs the router issued for exact-key lookups and PromQL equality values, by signal, including those of a routing pass dropped before it finished. |

A single lookup's figures come back in the response's `stats.keyIndex`
([query engine reference](../query-engine.md)). The test
`the_metrics_page_renders_both_key_index_route_families_after_a_lookup` pins
both HELP lines byte for byte, the label sets, and each sample's value
against the process totals.

### Ravel Agents settings (`ravel_agents_*`)

Labels: `mode` on every sample. A process built with the `agents` feature
renders all ten gauges on every scrape, with or without `--agents`; a build
without the feature omits them. One sample per family.

Only the first gauge describes behaviour. The next eight repeat the
`--agents-*` settings as parsed. Five are enforced: the two concurrency
limits refuse past their lane with 503, and `max_mailbox`, `max_receipts`
and `max_timers` refuse past their cap with a typed error counted in
`ravel_agents_budget_refusals_total{cap}`. `memory_budget_bytes`,
`max_agents` and `max_state_bytes` are reported only; nothing enforces them.

| Metric | Meaning |
|---|---|
| `ravel_agents_enabled` | 1 when this process mounted the Ravel Agents routes, which needs `--agents` under `--mode all` or `--mode query`; 0 otherwise, including a build with the feature started without the flag. |
| `ravel_agents_activation_concurrency_limit` | The `--agents-activation-concurrency` setting: most agent turns this process would activate at once. |
| `ravel_agents_poll_concurrency_limit` | The `--agents-poll-concurrency` setting: most worker long-polls this process would hold open at once. |
| `ravel_agents_memory_budget_bytes` | The `--agents-memory-budget` setting in bytes. No reservation is taken from the process memory budget in this release. |
| `ravel_agents_max_agents` | The `--agents-max-agents` setting: most live agents one tenant may hold. |
| `ravel_agents_max_mailbox` | The `--agents-max-mailbox` setting: most accepted inputs one agent's mailbox may hold. |
| `ravel_agents_max_state_bytes` | The `--agents-max-state-bytes` setting: most bytes of objects one agent's root may reference. |
| `ravel_agents_max_receipts` | The `--agents-max-receipts` setting: most idempotency receipts one agent retains. |
| `ravel_agents_max_timers` | The `--agents-max-timers` setting: most pending timers one agent may hold. |
| `ravel_agents_sweep_interval_ms` | The `agents.sweep_interval_ms` setting: milliseconds between the interval sweeps of each tenant this process has served, 0 for none. It has no command-line flag in this release; the server sets 5000. |

The runtime coordinator and worker counters below carry `mode` only and report
in-memory agent turns, long-poll waits, and outcome resolution on this process:

| Metric | Type | Meaning |
|---|---|---|
| `ravel_agents_loaded` | gauge | Agents whose root a coordinator in this process holds loaded in memory. |
| `ravel_agents_turns_active` | gauge | Loaded agents whose root records an active turn. |
| `ravel_agents_turns_committed_total` | counter | Turn completions this process published, including a lost acknowledgement confirmed by re-reading HEAD. |
| `ravel_agents_turns_failed_total` | counter | `FailTurn` publications this process made, retryable or final. |
| `ravel_agents_turns_dead_lettered_total` | counter | Inputs this process dead-lettered after their last attempt. |
| `ravel_agents_takeovers_total` | counter | Takeover commands this process published. |
| `ravel_agents_ownership_lost_refusals_total` | counter | Commits, failures, heartbeats and activations refused `ownership_lost` because caller ownership moved on. |
| `ravel_agents_incompatible_handler_refusals_total` | counter | Polls and commands refused `incompatible_handler` for a handler pin mismatch. |
| `ravel_agents_outcome_unknown_resolved_total` | counter | `outcome_unknown` errors the coordinator settled into the caller's answer once the settle succeeded. |
| `ravel_agents_polls_waited_total` | counter | Worker polls that found no work at first and waited. |
| `ravel_agents_result_waits_total` | counter | Result and call long polls that found their operation not yet terminal and waited. |
| `ravel_agents_result_wakes_total` | counter | Waiting result and call long polls woken by a commit or cancel through this process rather than by their periodic HEAD re-read. |
| `ravel_agents_result_wait_expiries_total` | counter | Result and call long polls that reached their wait deadline with the operation not terminal. |

The sweep counters below sum every tenant this process has served. Each is a
counter with the `mode` label; `ravel_agents_sweep_list_pages_total` adds
`phase`. `ravel_agents_sweep_last_directory_cycle_ms` is a gauge with the
`mode` label, the largest over those tenants.

| Metric | Meaning |
|---|---|
| `ravel_agents_sweep_passes_total` | Sweep passes run, failed ones included: the interval sweep, worker polls and `POST /api/v1/agents/sweep` alike. |
| `ravel_agents_sweep_list_pages_total{phase}` | LISTs the passes issued: `phase="wake"` over the `_wake/` hints, `phase="dir"` over the `_dir/` agent directory. |
| `ravel_agents_sweep_head_gets_total` | HEAD reads the passes issued themselves. |
| `ravel_agents_sweep_hints_read_total` | `_wake` hints in a due bucket the passes acted on. |
| `ravel_agents_sweep_hints_deleted_total` | Hints deleted after HEAD showed their timer settled. |
| `ravel_agents_sweep_timers_fired_total` | `TimerFired` replies published by the passes' `FireTimer` CASes. |
| `ravel_agents_sweep_agents_loaded_total` | Agents with work a pass added to the dispatch set. |
| `ravel_agents_sweep_dir_entries_repaired_total` | Missing `_dir` entries the passes wrote back. |
| `ravel_agents_sweep_directory_cycles_total` | Directory cycles the passes completed. One cycle is the directory half walking `_dir/` from its first entry to the end of the listing, which reads every agent's HEAD once; a tenant larger than one pass's directory GETs takes several passes per cycle. |
| `ravel_agents_sweep_last_directory_cycle_ms` | How long the last full directory cycle took on the coordinator's clock, from the pass that started it to the pass that reached the end of the listing; 0 before the first. It bounds how late a pass reaches an agent given work through another server process (`docs/agents.md`, "Clocks"). |

One more counter with the `mode` label reports the effect evidence index of
each tenant this process has served (`docs/agents.md`, "Wire"):

| Metric | Meaning |
|---|---|
| `ravel_agents_evidence_dropped_total` | Late effect results the evidence index could not list, because every slot held an effect still in doubt or the effect already listed 16. The result object is still stored; `GET /api/v1/agents/effects/{effect}` does not name it. |

The agents store counters below carry `mode` and `phase` (`resolve`, `build`,
`store`, or `publish`), counting object-store operations and body bytes issued
by the agents store:

| Metric | Meaning |
|---|---|
| `ravel_agents_store_gets_total` | Object-store GETs and head probes the agents store issued, by publication `phase`. |
| `ravel_agents_store_puts_total` | Create-if-absent and advisory object-store PUTs the agents store issued, by publication `phase` (`HEAD` creation counts under `publish`). |
| `ravel_agents_store_cas_total` | Compare-and-swap HEAD writes the agents store issued, by publication `phase`, refused ones included. |
| `ravel_agents_store_lists_total` | Object-store LIST calls the agents store issued, by publication `phase`. |
| `ravel_agents_store_conflicts_total` | Conditional writes the object store refused, by publication `phase`: a moved HEAD under `publish`, an already-written dependency under `store`. |
| `ravel_agents_store_bytes_in_total` | GET body bytes the agents store received, by publication `phase`, retries included, excluding wire overhead. |
| `ravel_agents_store_bytes_out_total` | PUT and CAS body bytes the agents store sent, by publication `phase`, retries included, excluding wire overhead. |

The projection family reports how far the projection of committed agent
history into logs and traces (`docs/agents.md`, "Projection") trails the
agent store, over every tenant this process has served. Each sample carries
the `mode` label; the figures are those of the `projection` block of
`GET /api/v1/agents/health`.

| Metric | Type | Meaning |
|---|---|---|
| `ravel_agents_projection_lag_max` | gauge | Committed events not yet projected, the largest over the agents this process projects. |
| `ravel_agents_projection_backlog` | gauge | Records read and not yet delivered, summed over tenants. |
| `ravel_agents_projection_backlog_bound` | gauge | The `--agents-projection-backlog` setting, which bounds each tenant's backlog; not a sum over tenants. |
| `ravel_agents_projection_events_projected_total` | counter | Events delivered as log records, a retried batch counted once. |
| `ravel_agents_projection_spans_projected_total` | counter | Turn spans delivered. |
| `ravel_agents_projection_sink_failures_total` | counter | Deliveries that failed and are retried under the same ids. |
| `ravel_agents_projection_backlog_full_total` | counter | Passes that left committed events unread because the backlog was at its bound. |
| `ravel_agents_projection_read_failures_total` | counter | Agent store reads by the projector that failed; the events are read on a later pass. |
| `ravel_agents_projection_records_rejected_total` | counter | Records ingest rejected for good, for example older than the ingest lag, which the projector skipped. |

A rising `lag_max` with a rising `sink_failures_total` is an outage of the
receiving ingest path; a rising `records_rejected_total` is data that will
never be projected and needs no retry.

### Ravel Agents capacity

How close agents are to the lifetime caps that make them refuse work
(`docs/agents.md`, "Wire", Fill). At the agent kernel's default limits an agent refuses its 1,025th <!-- pin-allow: derived: --agents-max-receipts + 1 -->
message of an incarnation, because receipts never expire; its results,
events and timers lists stop at 512 sealed pages of 64 entries; and its
HEAD stops at 256 KiB. Each of these refusals is `budget_exceeded` with
retry `never`.

The fill families come from the sweep: each directory cycle reads every
agent's HEAD once, and the fill is measured from that read with no further
request. They change only when a cycle completes, so they are as old as
`ravel_agents_sweep_last_directory_cycle_ms` plus the sweep interval, and
read 0 until a tenant's first cycle. Labels: `mode` on every sample, `list`
on two families, `cap` on the counter. There is no per-tenant or per-agent
label.

| Metric | Meaning |
|---|---|
| `ravel_agents_index_fill_max_ratio{list}` | The highest fill of any agent in the last completed cycle, the largest over tenants. `list="receipts"` is receipts over `--agents-max-receipts`; `results`, `events` and `timers` are a list's sealed pages over the page cap (512). Inline entries are not counted. Receipts refuse a new send with `budget_exceeded` at 1. A page list refuses a page past its cap, but a guarded publish (a send, a completed turn or a scheduled timer, among others) is refused earlier, once the list's sealed pages plus the pages kept in reserve would pass the cap: for `results` the pages its inline results and one result per queued input may still seal, for `events` its inline events and one audit event per pending effect. `timers` keep no reserve. ravel-agents-core's `kernel::tests::pages::a_guarded_publish_keeps_the_index_page_reserve` pins this. |
| `ravel_agents_head_bytes_max_ratio` | The largest encoded HEAD of any agent in the last completed cycle over the HEAD byte cap, the largest over tenants. A guarded publish such as a send is refused with `budget_exceeded` once the new HEAD plus the reserve kept under the cap would pass it: a fixed 1296 bytes, 512 bytes per queued input, 132 bytes per pending effect, and room for the index pages in reserve. At the default `--agents-max-mailbox` of 256<!-- pin: server:--agents-max-mailbox -->, an agent with a full mailbox is refused near 0.5. ravel-agents-core's `kernel::tests::terminal_commands_keep_a_path_through_the_byte_cap` and `kernel::tests::the_reserves_cover_the_growth_they_stand_for` pin the guard. |
| `ravel_agents_agents_near_cap{list}` | Agents at or above 75% of a list's cap in the last completed cycle, summed over tenants. An agent counts once per list it is near. |
| `ravel_agents_budget_refusals_total{cap}` | Commands the agent kernel refused for a lifetime cap, by `cap`: `receipts`, `index_pages`, `head_bytes`, `mailbox` (a `mailbox_full` refusal) or `timers`. A refusal of a per-command bound, such as an over-long request id, is not counted. |

Alert on `ravel_agents_agents_near_cap{list="receipts"} > 0` to find agents
that should be destroyed and recreated before they refuse sends; the state
route's `usage` names the counts for one agent.

### SQL DDL statements and their store cost (`ravel_sql_ddl_*`)

Labels: `mode` and `tenant_hash` on every sample, folded the same way as in
the per-query cost family. The statement counter adds `kind` and `outcome`.
The request counter adds `phase` and `op`. The byte counter adds `phase`.

A process built with the `sql` feature renders the three headers on every
scrape. A build without it omits the families. The samples of a tenant bucket
appear after the tenant sends its first DDL statement. From then on every
(`phase`, `op`) pair and every `phase` renders, zeros included.

A `CREATE EXTERNAL TABLE` or `DROP TABLE` over `POST /api/v1/sql` is not a
query. Its cost never enters the `ravel_query_*` family, the usage record, or
any query budget. These three counters report it.

| Metric | Meaning |
|---|---|
| `ravel_sql_ddl_statements_total{kind, outcome}` | DDL statements handled, by leading keyword (`kind="create"` or `"drop"`) and by how each ended (`outcome="created"`, `"dropped"`, `"noop"` or `"error"`). Every statement past the `timeout` check counts once. A statement refused for the `ddl` capability, by a failed `attempted` audit submission, or by admission counts as `error` with zero cost. An executed statement counts its own outcome, or `error` when it failed. A statement whose execution task panics is not counted. A request with a malformed `timeout` is not counted, the same as one whose body is not valid JSON. |
| `ravel_sql_ddl_store_requests_total{phase, op}` | Object-store requests the statement issued, one per call at the object-store trait, counted when issued whether it succeeds, fails, or is still outstanding when the statement deadline trips. Retries below the trait are not counted. |
| `ravel_sql_ddl_store_bytes_total{phase}` | Response-body bytes of completed GET requests as returned across the object-store trait, undecoded (a ranged read counts the range returned). Request bodies, failed GETs, HEAD, LIST, PUT and DELETE count zero, and retries below the trait are not counted. |

Each request that a statement issues is counted in one phase:

- `grant`: the read of the tenant's location grants record.
- `probe`: the listing or HEAD that finds an object under the `LOCATION`, and
  the qualification probes on the external store and on Ravel's own store,
  including the scratch object the bucket probe writes and deletes.
- `snapshot`: the listing of the `LOCATION` and the Parquet footer reads.
- `write`: the manifest resolve and write, including the existence check a
  plain `CREATE` makes first. A `DROP` touches only this phase.

A statement that fails reports the requests and bytes that it accrued before
it failed. That includes a statement cut off by its deadline. A statement
refused by validation issued no request.

### Metric metadata cache (`query_metadata_cache_*`)

Labels: `mode` only. This per-process cache holds each tenant's metric
metadata record. It serves `/api/v1/metadata` at one GET per (tenant, refresh
horizon, process). The family renders only in a request-serving mode that
built the cache (`all` or `query`). A gateway-only or maintain-only process
omits the family. All four are cumulative counters.

| Metric | Meaning |
|---|---|
| `query_metadata_cache_hits_total` | Metadata requests served from an already-cached tenant record, fresh or stale. |
| `query_metadata_cache_misses_total` | Metadata requests that found no cached record and did an inline fill GET. |
| `query_metadata_cache_refreshes_total` | Background refreshes started by a past-horizon request that won the single-flight (includes refreshes that later errored). |
| `query_metadata_cache_refresh_errors_total` | Background refreshes that failed their GET or decode. The stale record keeps being served and the client never sees the error. A climbing value means the record is becoming unreadable. |

The request hit rate is `hits / (hits + misses)`. A refresh-error rate that
rises toward the refresh rate means that the metadata record is unreadable
while stale data is still served. The operations guide pages on that state.

### Query audit (`ravel_audit_write_failures_total`)

Labels: `mode` only. The family carries no `tenant_hash` label, because that
label discloses which tenant's writes failed on this unauthenticated route. The family renders only in a mode that installed the query-audit
pipeline (`all` or `query`), and only when the query audit is enabled. The
audit is off by default (`--audit-mode off`), and a process with it off
omits both `ravel_audit_*` families. A gateway-only or maintain-only
process omits them too.

A flush writes one object per tenant. Within one flush, the failure counter
increments once per tenant group whose write fails.

| Metric | Meaning |
|---|---|
| `ravel_audit_write_failures_total` | Query-audit writes that failed and were released anyway under `--audit-mode best-effort`. Each one is a query that was served with no durable audit record. |
| `ravel_audit_put_retries_total` | audit PUT attempts retried after a transient object-store error. |

How the two counters read:

- A transient object-store error (a timeout or a throttle response) is
  retried up to two additional times with a short jittered backoff. All
  attempts fit in a 30-second budget per tenant group, which covers both of
  its PUTs. A flush writes its tenant groups one after another, each under
  its own budget.
- `ravel_audit_put_retries_total` counts each retried attempt.
  `ravel_audit_write_failures_total` counts the writes that kept failing
  until the budget ran out, not a single slow request. A climbing retry
  counter with a flat failure counter means that the store is degraded and
  the retries still absorb it.
- Under `--audit-mode required` a failed audit write fails the query with a
  503 and is not counted here. The failure counter is therefore
  always zero on a fail-closed deployment.
- Under `--audit-mode best-effort`, any increase means that the audit trail
  is incomplete while queries keep succeeding. Alert on the increase, not on
  a threshold. The log line that reports the failure can be
  [dropped](#diagnostic-log-ravel_log_lines_dropped_total); this counter is
  not affected.

### Distributed read fan-out (`ravel_distrib_*`)

Labels: `mode` only, with these additions:

- `le` on the histogram buckets.
- `class` (`pinned`|`resolve`) on the fragment in-flight gauge, the
  admission-wait counter and the deadline-stop counter.
- `reason` on the fragment capability reject counter and on the
  query-worker record reject counter.

The family carries no per-shard, per-worker, or per-tenant label, so a
fan-out that spans many workers and tenants adds no series. It renders only
when the process runs with `--distributed-query`. A local-only process omits
the family.

| Metric | Meaning |
|---|---|
| `ravel_distrib_fragment_requests_total` | Inbound fragment (`SeriesFetch`) requests served after passing capability auth and fragment admission. Worker side. |
| `ravel_distrib_fragment_auth_failures_total` | Inbound `Resolve`-scope (cross-cluster federation) fragment requests whose presented credential did not resolve to a tenant. Worker side. It does not count `Pinned` capability rejections: those are `ravel_distrib_fragment_capability_rejects_total`. |
| `ravel_distrib_fragment_capability_rejects_total{reason}` | Counter. Inbound `Pinned` (intra-cluster) fragment requests refused at fragment capability verification: `Unauthenticated` for every reason except `expired`, which is answered in-band with a zero-spend `TIMEOUT` (an expiry found on arrival or after admission counts here alike). Worker side. One series per reason, each rendered from zero. The checks run in a fixed order and a refusal counts under the first one it fails, so a capability that is both expired and minted for another tenant counts as `expired`. `reason="missing"`: the request carried no capability at all. `reason="bad_mac"`: the capability is malformed (it does not decode as a capability) or its MAC verifies under none of this node's fragment keys, which is the reason a coordinator minting under a key this worker does not hold produces. `reason="expired"`: the capability's expiry is at or before this worker's clock. `reason="tenant_mismatch"`: the request names a tenant other than the one the capability was minted for. `reason="query_mismatch"`: the request's query id or signal differs from the capability's. A `Pinned` fetch on the public listener while `--fragment-listener` is set is refused `PermissionDenied` before verification and is counted under no reason. The coordinator whose capability was refused counts no reason: for an `Unauthenticated` refusal its `warn` log line carries the worker's refusal message and its re-dispatch and fallback counters move. An `expired` refusal ends the query with `DeadlineExceeded` and moves neither once the coordinator's own monotonic deadline has passed, and before it is re-dispatched like an `Unauthenticated` one, with a `warn` line saying the worker's clock runs ahead and no quarantine mark. An `Unauthenticated` refusal from a worker that predates the in-band `TIMEOUT`, for a slice whose deadline has passed on the coordinator's clock, is an expired capability too and marks no quarantine. So this counter, on the worker, is the per-reason count. |
| `ravel_query_worker_record_rejects_total{reason}` | Counter. Sibling `sys/query/workers/` records this process's live-set reads rejected; a rejected record is skipped, never admitted to the live set. Reader side, counted on every read. One series per reason, each rendered from zero. The checks run in a fixed order and a record counts under the first one it fails. `reason="oversize"`: the object is longer than 4096 bytes and was not decoded. `reason="malformed"`: the object is empty, does not decode as a record, or names a process id other than its key's. `reason="missing_mac"`: the record carries no MAC, which is what a node from a release before record MACs writes. `reason="bad_mac"`: the MAC does not parse or verifies under none of this node's record keys, which is the reason a sibling minting under a key this node does not hold produces. `reason="stale_stamp"`: the MAC verifies and the object's modification time is inside the liveness window, but its stamp is outside it: a replayed older heartbeat or a clock skewed past the window. Not counted: a key that is not a UUID, a key whose LIST modification time is outside the liveness window (skipped before the GET), and a verified record carrying the drained stamp (a graceful shutdown, or a replay of one). |
| `ravel_query_worker_heartbeat_write_failures_total` | Counter. Iterations of this process's query-worker heartbeat loop whose write of its `sys/query/workers/` record returned an error. One increment is one failed iteration, not one object-store request. Rendered from zero. The drain write at shutdown is not counted when it fails. While writes fail, the last stamp in the record ages, and once it is outside the liveness window a sibling's next successful registry read drops this process from that sibling's live set, so the sibling routes no slices to it. This process still counts itself in its own live set. |
| `ravel_query_worker_registry_read_failures_total` | Counter. Iterations of the same loop whose read of the `sys/query/workers/` registry returned an error, after which the process keeps its last known membership. One increment is one failed iteration, not one object-store request. Rendered from zero. While reads fail, this process routes slices from the old set: it does not see a worker that joined, it can still dial one that left, and it does not readmit a quarantined worker, which takes a newer stamp. A PromQL slice whose dial fails goes to at most one other worker and then runs locally. If no read has succeeded since the process started, the set is empty and every slice runs locally. |
| `ravel_distrib_fragment_inflight{class}` | Gauge. Fragment requests currently holding a fragment-admission permit, by admission class: `class="pinned"` for intra-cluster requests (admits against `--max-inflight-fragments`), `class="resolve"` for cross-cluster federation requests (admits against `--max-inflight-federated-resolves`). The two classes never share a permit pool, so a peer cluster saturating `resolve` cannot starve this cluster's own `pinned` slices. |
| `ravel_distrib_fragment_admission_waits_total{class}` | Counter. Inbound fragment requests, by admission class, that found their class's semaphore saturated at acquire time and had to queue. |
| `ravel_distrib_fragment_deadline_stops_total{class}` | Counter. Admitted fragment slices this worker stopped mid-run because their query's deadline passed while they read, by admission class: `class="pinned"` for a slice whose capability expired, `class="resolve"` for a federated request whose carried deadline passed. Worker side. Both classes render from zero. Each stop ends in-band with `TIMEOUT`, which fails its query with `DeadlineExceeded` on the coordinator once the coordinator's own monotonic deadline has passed. One that reaches the coordinator before it is re-dispatched without a quarantine mark. A request refused at its deadline before it ran is not counted here: a `Pinned` one counts under `ravel_distrib_fragment_capability_rejects_total{reason="expired"}` (on arrival or after admission), and a `Resolve` one counts nowhere. Read the two `pinned` counters together: rejects mean the deadline had already passed when the slice arrived or was admitted, stops mean it passed while the slice read. Either one rising while client queries still fit their timeouts points at this worker's clock running ahead of the coordinator's, since the deadline is a coordinator wall-clock instant compared on the worker's clock. |
| `ravel_distrib_fragment_record_get_requests_total` | Counter. Object-store GETs this worker's pinned resolves issued to read each pinned segment's own durable record: one per pinned L0 segment, one per pinned L1 segment, and two for an L1 segment that only an erasure rewrite record describes. Worker side. These GETs are charged to no query's accounting and the slice summary cannot carry them, so this counter is the only report of the resolve phase's request cost: expect it to track `ravel_distrib_fragment_requests_total` times the mean pinned segments per slice, and read a rise against that ratio as rewrite-record fallbacks. |
| `ravel_distrib_fragment_record_get_bytes_total` | Counter. Bytes those record GETs transferred, as the store served them (wire bytes, not decompressed, and a GET that missed transferred none, so a rewrite-only L1 segment adds two requests and one record's bytes). Divide by the request counter for the mean record size. |
| `ravel_distrib_slices_local_total` | Slices this coordinator executed locally because it owns them (self-mapped, no network hop). |
| `ravel_distrib_slices_remote_total` | Slices this coordinator dispatched to a remote worker and read back over the wire (counts the attempt that produced the usable result, whether the primary or the re-dispatch). |
| `ravel_distrib_slices_redispatched_total` | Slices whose rendezvous-primary worker was lost at transport, returned `Unavailable`, or refused the slice for its deadline before the coordinator's own deadline passed, so the coordinator re-dispatched the slice once to the next rendezvous worker. |
| `ravel_distrib_slices_fallback_total` | Slices that fell back to coordinator-local execution after the primary and its one re-dispatch both failed re-dispatchably (transport loss, `Unavailable`, or a deadline refusal before the coordinator's own deadline), rather than failing the query. |
| `ravel_distrib_slice_fetch_seconds` | Per-slice fetch latency histogram, covering both locally-run and remote slices. |
| `ravel_distrib_quarantine_marks_total` | Dead fragment endpoints marked into the coordinator's quarantine map after a re-dispatchable dispatch failure (transport loss or an `Unavailable` summary), cumulative. A deadline refusal (`TIMEOUT`, or an older worker's `Unauthenticated` for a capability already expired on the coordinator's clock) marks nothing. |
| `ravel_distrib_quarantine_readmits_total` | Quarantined endpoints readmitted by a strictly newer worker heartbeat stamp (the half-open probe), cumulative. |
| `ravel_distrib_quarantine_current` | Gauge. Fragment endpoints currently held in the coordinator's quarantine map. |

No shipped alert reads `ravel_query_worker_heartbeat_write_failures_total` or
`ravel_query_worker_registry_read_failures_total`. Like the maintain failure
counters, they do not move while a call hangs: an iteration is counted only
when its call returns an error.

Fragment admission is a workload class distinct from client-query admission
(`--max-inflight-fragments`, separate from the query concurrency limit). A
burst of inbound fragments cannot starve the coordinator's own client
queries, and client queries cannot starve fragments.

| Reading | Meaning |
|---|---|
| `ravel_distrib_slices_redispatched_total` rises. | A rendezvous-primary worker is lost or returns `Unavailable`, and slices retry on their next owner. |
| `ravel_distrib_slices_fallback_total` also rises. | The primary and its failover are both unreachable, and the fan-out degrades to local execution. |

In both cases the query still returns correct results, because the
coordinator can read any slice itself. Latency climbs.

A worker-reported `CORRUPT` status is never re-dispatched or masked by
fallback. It fails the query with a typed error, so the corruption stays
visible.

### SQL slice capability rejects (`ravel_sql_slice_rejects_total`)

Labels: `mode` and `reason`. The family renders on every process that built
the Flight SQL service, with or without `--distributed-query`, and every
reason renders from zero. A process that serves no Flight SQL omits the
family: a `gateway` or `maintain` mode process, or a build without the
`flight-sql` feature.

| Metric | Meaning |
|---|---|
| `ravel_sql_slice_rejects_total{reason}` | Inbound SQL slice `DoGet` requests refused at slice capability verification. Worker side. `reason="missing"`: a `DoGet` on the dedicated fragment listener that carries no slice capability, which is either a `TicketStatementQuery` whose handle is empty or ends before a complete ticket, or a ticket that decodes as a protobuf `Any` but names no Flight SQL command. A handle long enough to hold a ticket that then fails verification is `bad_mac`, not `missing`. Two refusals on that listener are not counted under any reason: a `DoGet` carrying another Flight SQL command, refused `permission_denied` before slice verification, and a ticket that is not a valid protobuf `Any` (or names a Flight SQL command whose body does not decode), refused by the Flight SQL dispatcher before the service sees it. `reason="bad_mac"`: the ticket verifies under neither this node's slice keys nor its client keys. `reason="expired"`: the ticket's deadline has passed. `reason="wrong_surface"`: a client ticket presented as a slice, a slice-key ticket that is not a servable slice, a slice ticket of a version this server does not read, or a slice ticket on the public listener. A rise during a rolling upgrade is expected when the releases use different ticket versions: the coordinator then reads those slices itself. |

Only the dedicated fragment listener counts `missing` and `bad_mac`. The public
listener recognises a slice ticket only when its MAC verifies under this
node's slice keys. A forged ticket, or one minted under a key that this node
does not hold, is not recognised as a slice ticket and is not counted. It
takes the client path and is refused there.

### SQL slice TLS dials (`ravel_sql_slice_tls_dials_total`)

Label: `mode`. The counter renders on every process that built the Flight SQL
service, from zero. It is coordinator side: one increment per SQL slice
`DoGet` this process dials to a worker with its client TLS configuration
attached. The server builds every slice location as `https://`, so each
count is a TLS dial to the worker's dedicated fragment listener; the counter
records that the configuration was attached, not the handshake itself. A
PromQL fan-out does not move it.

| Metric | Meaning |
|---|---|
| `ravel_sql_slice_tls_dials_total` | Outbound SQL slice `DoGet` fetches this coordinator dialed with its client TLS configuration. A distributed SQL statement adds one per slice fetch it sends to a worker, a re-dispatch included; a statement that runs whole-set on the coordinator, and a slice read coordinator-local, add none. |

### CPU gates and runtime

Labels: `mode` and `gate` (`read`|`write`) on every CPU gate sample, plus
`site` on the per-site families. The runtime gauges and the heartbeat age
carry `mode` only, and the per-worker busy counter adds `worker`. The
families render in every mode.

A CPU gate runs codec work on the tokio blocking pool behind a fixed number
of permits. A job waits for a permit, runs, and releases the permit when it
returns.

| Gate | Serves | Sized by |
|---|---|---|
| Read | Query, catalog and maintenance decode. | `--cpu-gate-read-permits` (default 2 on a server with 2 usable cores, otherwise `max(1, cores - 1)`<!-- pin-allow: derived: 2 on a server with 2 usable cores, otherwise max(1, cores - 1) -->) |
| Write | Flush encode and ingest payload decode. | `--cpu-gate-write-permits` (default `max(1, cores / 2)`<!-- pin-allow: derived: max(1, cores / 2) -->) |

Without the flag, the read gate of a server with 2 usable cores runs up to
two decodes at once. Measured against one permit, queries over compacted
metrics are faster, and a buffered write acknowledgement can take a few ms
longer at the p99. `--cpu-gate-read-permits 1` restores the earlier behaviour.

A job below the gate's inline floor runs on the calling thread and takes no
permit. On the write gate the floor is 1 MiB: an ingest payload decode sized
under 1 MiB (its uncompressed size, or an upper bound on it for gzip and OTAP
bodies) runs inline on the request's worker, and a flush encode under 1 MiB
on whichever worker polls the flush.
`--cpu-gate-write-inline-floor-bytes` moves it. On the read gate the floor is
256 KiB of uncompressed bytes, or 100,000 samples for a PromQL evaluation,
and has no flag.

Every site except one has a production call site. On the read gate those are
`catalog_part`, `catalog_postings`, `catalog_column_stats`, `metrics_meta`,
`segment_section`, `segment_sparse_catalog`, `log_block`, `log_postings`,
`log_section`, `span_block`, `promql_eval`, `compaction`, `fold`, `scrub` and
`reachability`; on the write gate, all six: `metrics_flush`, `log_flush`,
`span_flush`, `otap_decode`, `otlp_http_gzip` and `remote_write_snappy`. The
read gate's `span_section` site has no call site yet, so its figures stay at
0. The part encodes and read-backs of a compaction unit on the low-priority
pool, the default beside ingest, run off the gate, so `compaction` does not
count them
([the low-priority pool](operations/maintenance.md#one-pass-scatter-route-on-by-default-in-ravel-server)).
With `--sql-scan-decode-inline` the SQL `logs` and `spans` scans decode
inline on the polling worker, so for SQL statements every site their
fetchers use, `log_block`, `log_postings`, `log_section` and `span_block`,
stays at 0. PromQL and LogQL reads of the same objects still count there.

| Metric | Meaning |
|---|---|
| `ravel_cpu_gate_permits{gate}` | Gauge. Jobs the gate can run at once. |
| `ravel_cpu_gate_running{gate}` | Gauge. Jobs holding a permit right now, including a job whose caller stopped waiting. |
| `ravel_cpu_gate_queued{gate}` | Gauge. Callers waiting for a permit right now. |
| `ravel_cpu_gate_wait_seconds_sum{gate}`, `ravel_cpu_gate_wait_seconds_count{gate}` | Summary with no quantiles. Time callers waited for a permit, and the number of waits, counting only waits that got a permit. |
| `ravel_cpu_gate_run_seconds_sum{gate}`, `ravel_cpu_gate_run_seconds_count{gate}` | Summary with no quantiles. Time jobs ran on the blocking pool, and the number of jobs. |
| `ravel_cpu_gate_abandoned_total{gate}` | Counter. Jobs that ran to completion after their caller stopped waiting, so their result was discarded. A started decode cannot be interrupted, so a cancelled query can leave one such job per permit it held. |
| `ravel_cpu_gate_jobs_total{gate,site}` | Counter. Jobs a call site ran through a permit. |
| `ravel_cpu_gate_inline_total{gate,site}` | Counter. Jobs a call site ran inline, below the inline floor. |
| `ravel_cpu_gate_handoff_seconds_sum{gate,site}`, `ravel_cpu_gate_handoff_seconds_count{gate,site}` | Summary with no quantiles. Time from handing a job that holds a permit to the blocking pool to the job's first instruction there, and the number of jobs that started. A mean that grows while the wait stays flat means jobs are slow to start once they hold a permit: either the blocking pool is slow to pick them up, or the host is oversubscribed, with more runnable threads than cores, so the blocking thread waits for a core. |
| `ravel_cpu_gate_return_seconds_sum{gate,site}`, `ravel_cpu_gate_return_seconds_count{gate,site}` | Summary with no quantiles. Time from a job's last instruction to its caller resuming, and the number of jobs that returned to a waiting caller. The window also covers dropping the job's guard on the blocking thread, which releases the permit and wakes the next waiter, so a growing mean points at that release or at the async runtime being slow to reschedule the caller; a panicked or abandoned job is not counted, and inline jobs add to neither family. |
| `ravel_runtime_workers` | Gauge. Worker threads of the tokio runtime serving the process. |
| `ravel_runtime_alive_tasks` | Gauge. Tasks alive on the runtime. |
| `ravel_runtime_global_queue_depth` | Gauge. Tasks waiting in the runtime's global queue. |
| `ravel_runtime_worker_busy_seconds_total{worker}` | Counter. Time each worker spent busy. Rendered only on targets with 64-bit atomics, which covers every target Ravel builds for. |
| `ravel_health_heartbeat_age_seconds` | Gauge. Seconds since the heartbeat task on the main runtime last ran. It beats every second, so an idle node reads under 2. A value that keeps growing means the main runtime is not scheduling the task. Rendered in every mode, with or without `--listen-health`, whose `/readyz` fails above 30 and `/healthz` above 60 on this same heartbeat. |

The `site` label takes one value per wrapped call site, from a closed set per
gate. Every site renders a sample even at 0.

| Gate | Sites |
|---|---|
| Read | `catalog_part`, `catalog_postings`, `catalog_column_stats`, `metrics_meta`, `segment_section`, `segment_sparse_catalog`, `log_block`, `log_postings`, `log_section`, `span_block`, `span_section`, `promql_eval`, `compaction`, `fold`, `scrub`, and `reachability` |
| Write | `metrics_flush`, `log_flush`, `span_flush`, `otap_decode`, `otlp_http_gzip`, and `remote_write_snappy` |

A node that is CPU-bound on decode shows a rising mean wait while the gate is
full. The mean wait is:

```promql
rate(ravel_cpu_gate_wait_seconds_sum[5m])
  / rate(ravel_cpu_gate_wait_seconds_count[5m])
```

The gate is full when `ravel_cpu_gate_running` equals
`ravel_cpu_gate_permits` for the same `gate`.

| Reading | Meaning |
|---|---|
| A rising mean wait and a full gate. | The node needs more replicas or more permits. On a node shared with other CPU-heavy work, lower the read gate's permits instead. |
| A per-worker busy rate near 1 on every worker, from `rate(ravel_runtime_worker_busy_seconds_total[5m])`. | The runtime workers are saturated, which the gates do not cover. |

### Memory gate (`ravel_memory_gate_*`, `ravel_memory_budget_refusals_total`)

Labels: `mode` on every family below; the two refusal counters also carry
`site` (its row is in the label table above) and the purge histogram carries
`le`. The `ravel-memory-gate` sampler reads the host's
available memory every `--memory-gate-interval-ms` and closes the memory gate
once `--memory-gate-close-after-samples` consecutive readings are below
`ravel_memory_gate_available_floor_bytes`; one reading at or above the floor
reopens it. The last reading is `ravel_memory_gate_available_bytes`, written
on every sample, so it shows a dip below the floor while the gate is still
open. While the reading is below `ravel_memory_gate_purge_floor_bytes` the
sampler forces a jemalloc purge, at most one per
`--memory-gate-purge-min-interval-ms`. A query whose fetch, catalog decode or
SQL memory reservation a closed gate refuses answers HTTP 422. A refused
fetch or catalog decode carries "memory exhausted: host available memory A
bytes is below the F byte floor (requested N)" in its message.

The families render in every mode. The gate is off in `gateway` mode, with a
fallback-sized memory budget, in a build whose allocator is not jemalloc,
when `MemAvailable` or `MemTotal` cannot be read, and under
`--disable-memory-gate`; the four gauges then read 0. The startup line
`memory gate resolved` carries `enabled`, `host_memory_bytes`, the two floors,
the purge spacing, the sampling interval, `close_after_samples`, `wait_ms`,
`memory_budget_bytes`, `available_source` and `source` (who set the floors,
or why the gate is off).

| Metric | Meaning |
|---|---|
| `ravel_memory_gate_available_bytes` | Gauge. Host available memory as the sampler last read it, after the forced purge when one ran: `MemAvailable`, or under a finite cgroup memory limit the smaller of `MemAvailable` and the smallest headroom (limit minus usage plus inactive file cache) over the limited cgroups from the process's own up to the cgroup mount point. 0 when the gate is off or before its first sample. |
| `ravel_memory_gate_available_floor_bytes` | Gauge. The close floor, `--memory-gate-min-available-bytes`. 0 when the gate is off or before its first sample. |
| `ravel_memory_gate_purge_floor_bytes` | Gauge. The purge floor, `--memory-gate-purge-available-bytes`. 0 when the gate is off. |
| `ravel_memory_gate_resident_bytes` | Gauge. jemalloc `stats.resident` as the sampler last read it, after the forced purge when one ran. Reported only; the gate decides on available memory. 0 when the gate is off or before its first reading. |
| `ravel_memory_gate_purges_total` | Counter. Forced jemalloc purges the sampler ran. |
| `ravel_memory_gate_purge_seconds` | Histogram, buckets from 0.0001 to 1 s. Wall time of each forced purge, on the sampler thread. |
| `ravel_memory_gate_samples_total` | Counter. Samples that read host available memory. |
| `ravel_memory_gate_epoch_refresh_seconds_total` | Counter. Wall time the sampler spent reading host available memory, refreshing the jemalloc stats epoch and reading `stats.resident`, the post-purge re-read included. The purge itself is not counted here. |
| `ravel_memory_gate_refusals_total{site}` | Counter. Memory reservations refused because the gate was closed, by check site: `admission`, `reserve` or `grow`. Only `reserve` counts today; the `admission` and `grow` checks are a later change, so those two sites read 0 until then. |
| `ravel_memory_budget_refusals_total{site}` | Counter. Memory reservations refused because the process memory budget's ledger was full, by check site: `reserve` or `grow`. `grow` reads 0. A rise here with a flat `ravel_memory_gate_refusals_total` means the budget, not the host, is the limit. |
| `ravel_memory_gate_samples_below_floor_total` | Counter. Samples whose available reading was below the close floor, whether or not the sample closed the gate. Rising while the gate stays open (`ravel_memory_gate_available_floor_bytes` above `ravel_memory_gate_available_bytes` only briefly, no `ravel_memory_gate_refusals_total` movement) means dips too short to close the gate; raise `--memory-gate-close-after-samples` only if the refusals that do come are from dips you would rather ride out. |

### Process memory budget and allocator (`ravel_memory_*`, `ravel_process_allocator_*`)

Labels: `mode`, plus `component` (`sql` or `fetch`) on `ravel_memory_reserved_bytes`,
and `allocator` (and `stat` on `ravel_process_allocator_bytes`) on the process
allocator gauges.

| Metric | Meaning |
|---|---|
| `ravel_memory_budget_bytes` | Gauge. Ceiling of the shared SQL/fetch process memory budget (after carving out the three cache ceilings), where `u64::MAX` means unlimited. |
| `ravel_memory_reserved_bytes{component}` | Gauge. Bytes currently reserved against the shared process memory budget, split between disjoint `component="sql"` and `component="fetch"` reservations. |
| `ravel_memory_handoff_overlap_bytes` | Gauge. Bytes of live fetch reservations marked handed off to the read cache (`0` when no read cache is configured), bounding the overlap counted in both `component="fetch"` and the read cache cap. |
| `ravel_process_allocator_bytes{allocator,stat}` | Gauge. jemalloc byte figures (`allocated`, `active`, `resident`, `mapped`, `retained`) read together at scrape time. |
| `ravel_process_allocator_background_thread{allocator}` | Gauge. `1` when jemalloc's background purge thread is enabled, `0` when it is off or failed to start. |
| `ravel_process_allocator_info{allocator}` | Gauge. `1`-valued info series naming the process allocator when the build is not using jemalloc. |

## Flight SQL statement figures

A client Flight SQL `DoGet` that carries the metadata key `x-ravel-query-id`
logs one `INFO` line on the `tracing` target `ravel_sql::flight::figures`,
with the message `flight sql statement figures`. The value must be exactly 32
lowercase hex characters (16 bytes). Any other value, or the key given twice,
refuses the `DoGet` with `INVALID_ARGUMENT` and a fixed message, and no line
is logged. A `DoGet` without the key logs no line, and a worker's slice
`DoGet` never logs one.

The line is written once: when the statement's result stream ends, when it
yields an error, or when the client drops it. It is also written when the
statement fails before its first batch once the server has decoded the
ticket, matched it to the tenant and admitted it (for example an expired
ticket or a planning error), and then `operators` is empty. A `DoGet` refused
before that point (a ticket that does not decode, a ticket for another tenant,
the concurrency ceiling) logs no line.

| Field | Meaning |
|---|---|
| `query_id` | The client's id. |
| `outcome` | `ok`: the stream reached its end. `error`: the stream yielded an error, or the statement failed, or the `DoGet` ended, before its first batch. `dropped`: the client dropped the stream before its end. |
| `wall_ms` | Milliseconds on the server's injected clock from the point the ticket was decoded, matched to the tenant and admitted, to the line. |
| `slices` | A compact JSON array, one entry per slice of a samples fan-out (`DistributedScanExec`): `{slice, rows, decoded_bytes, attempts, outcome}`. `rows` is the slice's rows before the coordinator's dedup. `decoded_bytes` is the in-memory size of the slice's batches, the figure the coordinator folds into its byte accounting for a worker's batches. `attempts` is 1 to 3. `outcome` is `served_assigned`, `served_redispatched`, `served_coordinator` or `failed`. A figure is `null` when the slice never recorded it: its partition never executed, or, for `outcome`, its fallback sequence never finished. Empty when the statement did not fan out. Only a statement that reads `samples` alone fans out, so a statement over any other table always has an empty array. |
| `operators` | A compact JSON array of the executed plan's operators in pre-order: `{position, name, output_rows, compute_ns}`. `name` is the operator's type name, such as `RsegDedupExec`. A figure the operator does not report is `null`, never 0: `RsegScanExec` reports no `output_rows`, and `CompactSlicesExec` and `LogsScanExec` register no compute timer, so their `compute_ns` is `null`. An operator that registers a compute timer counts 1 ns for each partition whose timer never ran. For `RsegScanExec` and `DistributedScanExec`, `compute_ns` is the time spent inside the scan's stream polls, on a monotonic clock, summed over partitions. It leaves out every wait the scan awaits: store GETs, read-gate permits, a worker's next frame. It also leaves out the segment catalog decodes that the read gate runs on its blocking pool: those whose decode memory reservation is 256 KiB or more, the read gate's inline floor (the server always attaches the gate). It includes page decode, the merge and batch building. For `DistributedScanExec` it includes decoding a worker's frames and the coordinator's own read of a slice that fell back to it. A worker's own scan time is in no figure, because a worker logs no line. It is not operating-system CPU time, and each poll adds at least 1 ns. A rule that divides by the plan's compute time sums the `compute_ns` values that are not `null`. Empty when the statement failed before its first batch. |

The line never carries the statement text, the plan's display text (which
holds the statement's literals), a label value or the tenant.

These nodes report into `EXPLAIN ANALYZE` too. `RsegDedupExec` reports
`output_rows`, `elapsed_compute` (its own work, not the wait on its input) and
`input_rows`, the merged rows before the dedup. `DistributedScanExec` reports,
per slice, `output_rows`, `decoded_bytes`, `attempts` and the four outcome
counters, which the rendered plan sums over the slices. `RsegScanExec` and
`DistributedScanExec` report `elapsed_compute`, the scan's own time inside its
stream polls as the `compute_ns` entry above describes it.
`ravel-cli sql explain --analyze` runs the statement in process and never
distributes it, so it shows the dedup's figures and `RsegScanExec`'s
`elapsed_compute` and never the distributed scan's figures; those reach a
reader through the line above.

## PromQL query diagnostics

Every `/api/v1/query` and `/api/v1/query_range` request that passes admission
leaves one diagnostic record: its query id, the tenant hash, the endpoint,
how it ended (`ok`, `error`, `timeout` or `canceled`), the error type, the
stage in flight when it failed and for how long, its `stats.timings` block
and its per-phase spend. A request refused before admission leaves none, and
so do the metadata routes and the PromQL the MCP surface and the internal
query service run. A record holds no query text, label, tenant name or error
message, and is at most 16 KiB.

The process that ran the query keeps the record in a bounded ring in its
memory. The ring has one slot per 16 KiB of `--query-diagnostics-max-bytes`,
rounded down: the default, 8 MiB<!-- pin: server:--query-diagnostics-max-bytes -->, holds 512 records, and `0` keeps none.
When the ring is full, the oldest record of the tenant holding the most
records is evicted, ties going to the tenant whose oldest record is older. A
single tenant therefore sees oldest-first eviction. With several, a tenant
loses a record only while it holds the most, a tie included, so with `k`
tenants active each keeps about 512 / `k` of its newest records at the
default size. That bound is derived from the rule, not guaranteed: a tie can
leave a tenant one record below its share. A new record under an id the same
tenant already used replaces the old one. The ring is per process and not
durable: it is lost when the process restarts, and a replica holds only the
records of the queries it ran. In a fan-out deployment that is the
coordinator that answered the request; the workers that served its slices
keep no record of it. Memory is taken as records arrive, up to the bound plus
the maps that index the records, and nothing is allocated at start. None of
it is charged to the process memory budget or to any tenant's query budget.

`GET /api/v1/query_diagnostics/{query_id}` returns one record to the tenant
whose query left it, and the same 404 for every other case, including an id
another tenant used. The [HTTP API reference](../reference/http-api.md#apiv1query_diagnosticsquery_id)
has the status codes and the response shape.

A record whose status is `error`, `timeout` or `canceled`, and an `ok` record
whose `timings.wallMs` is at or above `--query-diagnostics-slow-threshold`
(default `10s`<!-- pin: server:--query-diagnostics-slow-threshold -->; `0s` logs every `ok` query), is logged at `INFO` on the
`tracing` target `ravel_server::query_diagnostics`, with the message
`promql query diagnostic`. A value the record holds as JSON `null` is
written as the word `null`.

| Field | Meaning |
|---|---|
| `query_id` | The query id, 32 lowercase hex digits. |
| `tenant` | The tenant hash in hex, never the tenant name. |
| `endpoint` | `query` or `query_range`. |
| `status` | `ok`, `error`, `timeout` or `canceled`. |
| `error_type` | The response's `errorType`; `null` on `ok` and `canceled`. |
| `in_flight_stage` | The stage open when the query failed, such as `admission` or `fetch`; `null` on `ok` and when no stage was open. |
| `in_flight_ms` | How long that stage had run; `null` when `in_flight_stage` is. |
| `wall_ms` | `timings.wallMs`, the request's wall time in milliseconds. |
| `suppressed` | Lines the rate limit kept out of the log since the last line written; 0 otherwise. |
| `record` | The whole record as compact JSON, the body the route above serves under `data`. |

At most 10 lines are written per fixed one-second window, a limit that is not
configurable. A line over it is counted and not written, and the next line
written reports the count in `suppressed`. A record kept out of the log is
still kept in the ring.

## Reading estimate against actual

The estimate is an upper envelope, not a prediction. The planner takes the
worst case wherever it cannot bound a quantity, so a correct estimate lands
at or above the actual. The estimate and the actual render under separate
names, so PromQL can compute their ratio.

Divide an actual by its matching estimate. The requests ratio is
`ravel_query_s3_requests_total / ravel_query_estimated_requests_total`.

| Ratio | Meaning |
|---|---|
| At or below 1 | The actual stayed inside its upper envelope. This is the healthy state. |
| Above 1 | The actual exceeded the envelope. Either the cost model has a gap, where the estimate omits a real source of spend, or a runaway query pattern occurred that the model did not anticipate. |

Either cause of a ratio above 1 needs an operator's attention, because a
later admission decision can reject queries on this envelope. Nothing rejects
a query on it at present. It is measurement only.

## Worked examples

Run the PromQL in each example against Ravel's own `/metrics`. Read the named
number, and act on what it rules in or out.

### A slow query

1. Compute average requests per query. Run `rate(ravel_query_s3_requests_total[5m]) / rate(ravel_query_queries_total[5m])`.
2. Read the result. It is object-store requests per query over the window.
3. If the value is high, the query fans out over many objects.
4. Compute store latency. Run `histogram_quantile(0.99, rate(ravel_store_latency_seconds_bucket[5m]))`.
5. If requests per query is high, a wide fan-out rules in as the cause.
6. If requests per query is low and latency is high, a slow store rules in and fan-out rules out.

### One heavy tenant

1. Confirm the flag. Per-tenant bytes need `--metrics-tenant-labels` on.
2. Rank tenants by byte rate. Run `sum by (tenant_hash) (rate(ravel_query_s3_bytes_total[1h]))`.
3. Read the top `tenant_hash`. It is the tenant whose queries cost the most object-store bytes.
4. If one `tenant_hash` dominates the rest, a single heavy tenant rules in.
5. If every series folds into `tenant_hash="other"`, the flag is off.
6. If the flag is off, turn on `--metrics-tenant-labels` on a trusted scrape network, then repeat step 2.

### A low cache hit rate

1. Compute the request hit rate. Run `rate(ravel_cache_hits_total[5m]) / (rate(ravel_cache_hits_total[5m]) + rate(ravel_cache_misses_total[5m]))`.
2. Read the result. A value near 1 means the cache serves most reads.
3. If the hit rate is low, the cache is not helping.
4. Compute the eviction rate. Run `rate(ravel_cache_evictions_total[5m])`.
5. If evictions are high alongside the misses, an undersized cache rules in. Raise the ceiling for the `cache` label that is evicting: `--cache-max-bytes` for `cache="fetch"`, `--catalog-cache-max-bytes` for `cache="catalog"`.
6. If evictions are near zero alongside the misses, cold or unique reads rule in and undersizing rules out.

## Known gaps

Three gaps limit what the per-query cost family can show:

- A failed, timed-out, or cancelled query folds the cost that it incurred,
  but the exported counters do not yet split by outcome. That spend is
  indistinguishable from the spend of a successful query.
- A Flight SQL statement records two folds for one logical query.
- An abandoned Flight fetch still records its partial cost.

[What a read costs](cost-read-path.md#per-query-cost-accounting) sets out each
gap in full.

## Background

The `/metrics` route, the label allowlist, and per-query cost accounting:
ADR-0044. The `reason` label and the admission usage family: ADR-0051. The
read caches and their disk tier: ADR-0046, ADR-0064. Maintenance safety,
ownership, merge memory, and the at-rest scrubber: ADR-0048, ADR-0058,
ADR-0059, ADR-0065. Log POSTINGS and dynamic columns: ADR-0049, ADR-0100.
Distributed read fan-out: ADR-0071. Wire-byte accounting: ADR-0084. The metric
metadata cache: ADR-0085. Alert evaluation and its at-least-once notification
contract: ADR-0043. Per-shard ingest skew metrics and the `shard` label:
ADR-1692. The retiring-generation shard set that family also renders:
ADR-0052. The sub-floor hold counter and the flag that turns it on:
ADR-1737. The CPU gates and the tokio runtime families: ADR-1702. The
flush-backlog hold at the ingest head and its hold families: ADR-3718.
The Flight SQL statement figures line: ADR-4802.
The PromQL diagnostic records, their ring, route and log line: ADR-4802
decision 1. The PromQL stage histogram, by stage and outcome: ADR-4802
decision 1.
