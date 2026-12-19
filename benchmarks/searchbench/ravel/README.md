# Ravel adapter for searchbench

This directory is a searchbench engine adapter for Ravel
(https://github.com/quickwit-oss/searchbench, pinned at commit
`1c980fe76da9`). Copy it unchanged into a searchbench checkout as `ravel/` and
run the shared driver from there:

```sh
cp -r benchmarks/searchbench/ravel <searchbench-checkout>/ravel
cd <searchbench-checkout>/ravel
SEARCHBENCH_DATA_DIR=/data ./benchmark.sh --index     # load, then query
SEARCHBENCH_DATA_DIR=/data ./benchmark.sh             # query only
```

The driver is upstream's `lib/benchmark.sh`. It calls each verb below from
this directory. Ravel runs as `ravel-server` (built with the `sql` feature)
and `ravel-cli`, against an S3 bucket.

## Configuration

Every setting comes from the environment. A verb that needs a variable that is
unset exits non-zero and names it (`sb_require` in `lib.sh`).

| Variable | Required | Meaning |
|---|---|---|
| `RAVEL_SB_SERVER_BIN` | yes | Path of a `ravel-server` built with `--features sql` |
| `RAVEL_SB_CLI_BIN` | yes | Path of `ravel-cli` |
| `RAVEL_SB_BUCKET` | yes | The bucket that holds the tenant |
| `RAVEL_SB_REGION` | yes | The bucket's region |
| `RAVEL_SB_S3_ENDPOINT` | no | An S3-compatible endpoint, for a loopback store. Unset, both binaries take credentials from the instance role (`RAVEL_S3_AUTH=instance-role`) |
| `RAVEL_SB_S3_ACCESS_KEY`, `RAVEL_SB_S3_SECRET_KEY` | with an endpoint only | Static keys for `RAVEL_SB_S3_ENDPOINT`. Set without an endpoint, they are refused |
| `RAVEL_SB_TENANT` | yes | The tenant the corpus is loaded into and queried from |
| `RAVEL_SB_SHARDS` | yes | `--shards` for the server, the load, the compaction and the fold |
| `RAVEL_SB_HTTP_PORT` | yes | Port of the server's HTTP listener, bound on 127.0.0.1 |
| `RAVEL_SB_STATE_DIR` | yes | Local directory for the adapter's state and evidence (below) |
| `RAVEL_SB_SERVER_EXTRA_FLAGS` | no | Extra `ravel-server` flags, split on whitespace, appended after the adapter's own and recorded in `stamps.log`. It must not carry a `--mode` other than `query`, a second `--mode`, `--disable-maintenance`, `--audit-mode`, `--alert-rules-file` or a newline: `start` refuses them. `start` also refuses a `RAVEL_AUDIT_MODE` other than `off` |
| `RAVEL_SB_START_TIMEOUT` | no | Seconds `start` waits for `check` to pass (default 180) |
| `RAVEL_SB_SCRATCH_DIR` | no | Local directory for the two-level RLOG merge's level-1 runs (`--scratch-dir`). Without it, compaction refuses a bucket whose merge would decode too many rows per input record, which fails the load. Put it on a local volume with about 1.3 times the largest bucket's input bytes free. With `RAVEL_SB_COMPACT_BUCKET_CONCURRENCY` at N, every bucket in flight uses this one directory, so size it for about 1.3 times the sum of the N largest buckets' input bytes |
| `RAVEL_SB_SEAL_WAIT` | no | Seconds `load` may spend waiting between compaction passes while buckets are unsealed (default 5400). The passes themselves do not count against it |
| `RAVEL_SB_SEAL_POLL` | no | Seconds between those compaction passes (default 60) |
| `RAVEL_SB_COMPACT_BUCKET_CONCURRENCY` | no | Whole number above 0, passed as `--bucket-concurrency` to `maintain compact-tenant`. Each pass must print the same `bucket_concurrency`, or the load fails. Recorded in `load.json` as `compaction.bucket_concurrency` (null when unset) |
| `RAVEL_SB_COMPACT_CURSOR_BUDGET_BYTES` | no | Whole number above 0, passed as `--merge-cursor-budget-bytes` (per bucket). Needs a `ravel-cli` that has the flag. Each pass must print the same first word of `merge_cursor_budget_bytes`, or the load fails. Recorded in `load.json` as `compaction.cursor_budget_bytes` (null when unset) |
| `RAVEL_SB_DECLARE_WAIT` | no | Seconds `load` waits for the declared columns to become queryable (default 240) |
| `RAVEL_SB_CURL_MAX_TIME` | no | Per-request ceiling for `query` and `load`, in seconds (default 3600). The driver's own cap kills `query` sooner |

The verbs also need `curl`, `jq`, `python3` and, for `data-size`, `install`
and `load`, the `aws` CLI. `install` checks all of them.

## Verbs

- `install` checks the binaries, the tools and the settings, then measures the
  tenant's objects with `data-size` and refuses a tenant that already holds
  any. It does this before it stops or clears anything. Then it stops a
  server this state directory runs, clears the state directory (it keeps
  `stamps.log`) and runs `ravel-cli store qualify`, because `ravel-server`
  refuses a bucket that is not qualified. It skips that step when the bucket
  already carries `sys/qualification`: each run leaves its probe objects
  under `sys/qualify/`.
- `start` launches `ravel-server --store s3 --tenant-hash-unkeyed --shards N
  --tenant-token-file <state>/tenant-tokens --listen-http 127.0.0.1:PORT
  --cache-max-bytes 1073741824 --cache-admit tail --decoded-cache-max-bytes 0
  --mode query`, then `RAVEL_SB_SERVER_EXTRA_FLAGS`. Every server runs in
  `--mode query`, which runs no maintenance loop and no scheduled fold (any other
  mode can write to the tenant). With the refusals below, a server `start`
  launches also runs no audit writer and no alert evaluator; the admin fold route
  (`POST /api/v1/admin/fold`) stays mounted in query mode and the adapter never
  calls it. `--mode query` is added unless the extra flags
  already carry it, once, as `--mode query` or `--mode=query`. `start` exits 1,
  before it writes the token, `server.count` or `stamps.log` or launches
  anything, when the extra flags carry another mode (`--mode all`,
  `--mode=maintain`, a trailing `--mode`), more than one mode word, or
  `--disable-maintenance` (mode all with it still runs the scheduled fold),
  `--audit-mode` or `--alert-rules-file` in either spelling (`--flag value`,
  `--flag=value`), a newline in the extra flags, or a `RAVEL_AUDIT_MODE` in the
  environment that is set and is neither empty nor `off`. Each message names the flag or
  variable. It
  prints one line on stderr at each launch naming the mode. It passes no `--cache-dir`, and it leaves
  the catalog cache at its default. The 1 GiB read cache admits only the tail
  sections of log data objects (trailer, footer, FIELD_DIR, PAGE_DIR,
  SKIP_IDX, STREAM_DIR, BLOOM, POSTINGS and KEY_IDX), never a BLOCKS byte or
  a whole-object read, and no decoded block is cached, so a hot try is served
  metadata, not row data, from memory (ADR-5087; ADR-4991 decision 3 as
  amended). An object whose tail is shorter than the server's suffix probe
  (128 to 256 KiB, sized per object) gets no tail caching (#5115). The server
  runs with the state directory as its working
  directory. `start` returns once `check` passes. It fails if the server exits
  first or `RAVEL_SB_START_TIMEOUT` passes. A server this state directory
  already runs is left alone when its start record in `stamps.log` (the line
  for the `server.count` start) shows `mode=query` or `--mode query` in its
  `extra=` field; otherwise, or when `server.count` or that line is missing,
  `start` exits 1 and says to run `./stop` first. The bearer token is random, made on the first
  start and kept in `<state>/token`.
- `stop` sends SIGTERM, waits up to 60 s, then sends SIGKILL. With no server
  running it exits 0.
- `check` exits 0 when `SELECT 1` on `/api/v1/sql` answers HTTP 200 with
  `"status": "success"`.
- `load` refuses a tenant that already holds objects (`data-size` not 0, or
  not measurable), as `install` does, before it restarts the server or runs
  any `ravel-cli` command that writes: a second copy of every part would be
  counted twice, and the count check would report it only after the whole
  load.
- `load` runs these steps in order, each one to completion:
  1. Sum the row counts that the footers of `$SEARCHBENCH_DATA_DIR/part_*.parquet`
     declare (`parquet_rows.py`, standard library only).
  2. Run `typed-attr-column set --from-mapping otel_logs.mapping.toml
     --key-index service.name --readers-rolled-out`, before any data is
     written. On a fresh tenant this creates the tenant config record. The
     declaration comes first because the flush writes each object's KEY_IDX
     section from the declaration in force when it runs, and the fold builds
     its `.kidx` leaf from those sections. With the index, a pure
     `"service.name"` equality plans from KEY_IDX instead of reading every
     object whole (ADR-5086 decision 2). A tenant
     loaded without the declaration cannot gain the index without a reload.
     A failed declaration fails the load. Its time is `phases.declare` in
     `load.json`.
  3. Run `ravel-cli load --parquet <part> --signal logs --mapping
     otel_logs.mapping.toml` for each file, and require the `rows_written`
     total to equal the footer total.
  4. Run `maintain compact-tenant --max-flush-lifetime 0s --late-commit-fence
     off` (with `--scratch-dir` when `RAVEL_SB_SCRATCH_DIR` is set, and with
     `--bucket-concurrency` and `--merge-cursor-budget-bytes` when their
     variables are), and repeat it every `RAVEL_SB_SEAL_POLL` seconds until it reports
     `not_sealed: 0`. A bucket seals only after its hour ends plus the
     clock-skew allowance, and `compact-tenant` reports an unsealed bucket as
     `not_sealed` and exits 0, so one pass right after the load can leave
     most of the data uncompacted. A 0 s flush lifetime is safe here because
     the tenant has no writer once `ravel-cli load` exits. Any pass that
     reports a bucket failed, refused for its geometry, claim-skipped or held
     fails the load, and so does a walk that compacted no bucket. The time
     spent waiting for the seal between passes is in `load.json` as
     `phases.seal_wait`, apart from the passes themselves
     (`phases.compact`); both fall inside the driver's load time.
  5. Run `catalog fold --writers-stopped`.
  6. Restart the server, then wait until a statement that names
     `"service.name"`, `"scope.name"` and `"k8s.pod.name"` is accepted. The
     restart makes a freshly started process resolve the folded catalog and
     the declaration from the store; the count check runs against it.
     Before the restart, the retiring server's CPU is added to
     `server-cpu-carry` in the state directory, and `load-cpu-usage` reports
     the live server's CPU plus that carry.
  7. Run `SELECT count(*) FROM logs` over the query window, and require it to
     equal the footer total.

  Step 6 falls inside the driver's load time, and `load.json` reports it
  apart from the other steps.
- `load-cpu-usage` prints the cumulative user and system CPU seconds of the
  running server, from `/proc/<pid>/stat`. With `SEARCHBENCH_CPU=on`, the
  driver adds this figure's change across `./load` to the CPU of `./load`'s
  own process tree. That tree already includes every `ravel-cli` step, so this
  verb covers the one Ravel process outside it: the server, which answers the
  load's verification statements.
- `query` reads one statement on stdin and POSTs it to `/api/v1/sql` with the
  `start` and `end` from `window.json`. It prints each row as tab-separated
  cells (`NULL` for a null; a tab, newline, carriage return or backslash
  inside a cell is escaped). On stderr it prints `SEARCHBENCH_ROWS=<hits>`
  and then, as the last line, curl's `%{time_total}`. Hits depend on the
  statement's task tag:
  - `count` and `join`: the count the statement returns.
  - `group_by`: the sum of its `cnt` column.
  - Any other task: the rows it returns.

  A non-200 status, or a body whose `status` is not `success`, exits non-zero
  with the server's message on stderr. A statement that starts
  `UNSUPPORTED:` sends nothing. Its reason goes to stderr with no timing
  line, and it exits 0, which the driver records as a null timing.
- `data-size` resolves the tenant's prefix with `ravel-cli tenancy resolve`.
  It then sums the sizes of every object under that prefix (data objects,
  commit records and catalog objects) with `aws s3api list-objects-v2`.
- `version` prints the server's `/api/v1/status/buildinfo` version and the
  first 12 hex digits of the server binary's sha256.

## The query window

Ravel buckets rows that `ravel-cli load` writes by load time, not by their own
`Timestamp`. `load` writes `window.json` with these bounds:

- `start`: 2025-09-23T00:00:00Z, the corpus's first day, or the load's start
  if that is earlier.
- `end`: one hour after the load's end.

Every `query` and the load's own count send that window.

## State directory

| File | Written by | Contents |
|---|---|---|
| `stamps.log` | every verb that changes state | One line per install, start (binary, sha256, `mode=query`, every flag, then the extra flags last), ready, load start and load end |
| `server-<n>.log` | `start` | The server's own log for its n-th start |
| `settings-<n>.txt` | `start` | The `resolved` lines of that log: every performance default and cache size the server settled on, and where each came from |
| `qualify.out` | `install` | `ravel-cli store qualify` output, or the `head-object` answer for `sys/qualification` when the step was skipped |
| `load-*.out` | `load` | Each step's output |
| `load.json` | `load` | Load start and end, footer rows, `rows_written`, the counted rows, the window, the CPU seconds of the processes `load` ran, and the seconds of each step |
| `window.json` | `load` | The query window |
| `stats.jsonl` | `query` | One line per call that reaches the server |
| `rows.jsonl` | `query` | One line per call the server answers: the rows it returned |

A `stats.jsonl` line carries these fields:

- `tag` and `task`: from the statement's tag in `queries.sql`.
- `call`: a counter of calls, kept in `query.calls`. The driver exposes no
  try index.
- `elapsed`: the timing line.
- `http_status` and `ok`.
- `rows` (rows returned) and `hits`.
- The sums over `stats.phases[]` of `s3GetRequests`, `s3GetWireBytes` and
  `s3ListRequests`. `s3GetRequests` counts store GET calls.
- `s3GetHttpRequests`: the sum over `stats.phases[]` of `s3GetHttpRequests`,
  the store GET calls plus the HTTP requests the server counted beyond one
  per call (ADR-5171 decision 5). The key is written only when every phase
  entry of the response carries the figure. A response without it, such as
  one from a server that predates the field, gets no key, not a 0.
- `resolveS3GetWireBytes`: the `resolve` phase's `s3GetWireBytes`, which the
  sum above also includes. Those are the catalog's commit-record reads, which a
  cold try after a restart pays and a hot try is served from the catalog
  cache, so a cache-leak check subtracts them.
- `planTailSectionWireBytes`: the `plan` phase's `tailSectionWireBytes`, or
  0 where the response has none. The sum above also includes these bytes.
  The kit's judge leaves them out of the leak check and compares the hot and
  cold sums of them (ADR-5087 decision 4).
- `probeTailSectionWireBytes`: the `probe` phase's `tailSectionWireBytes`,
  or 0 where the response has none. The sum above also includes these bytes
  (the server counts them in the `scan` phase's `s3GetWireBytes`). The judge
  treats them as it treats the plan's (issue #5121).
- `keyIndexS3GetWireBytes`: the `keyIndex` phase's `s3GetWireBytes`, or 0
  where the response has none. The sum above also includes these bytes. The
  phase reads KEY_IDX, a tail section, and catalog key-index leaf ranges;
  neither holds a row, so the judge leaves them out of the leak check and
  judges their hot over cold ratio on its own (ADR-5087 decision 4 as
  amended, issue #5132).
- `segmentsPruned`, summed over `stats.signals[]`, or null where the
  response has none.
- The figures of the threshold route (ADR-5173 decision 6). Each key is
  written only when the response carries that figure as a number. A response
  without one, such as one from a server that predates it, gets no key, not
  a 0: a 0 would read as a statement that skipped no unit or fetched none.
  - From `stats.pruning`, under the server's names:
    `segmentsSkippedByThreshold`, `blocksSkippedByThreshold`,
    `blocksSkippedBeforeFetch`, `thresholdUnitsFetched`,
    `thresholdUnitsDecoded` and `unplannedSegmentsOpened`.
  - From the `scan` entry of `stats.phases`: `scanS3GetWireBytes` (the
    entry's `s3GetWireBytes`, wire bytes as transferred, which the sum above
    also includes and which holds the probe phase's tail-section bytes), and
    the split of them by kind of open, `thresholdUnitWireBytes` with
    `thresholdUnitGetRequests` and `unplannedWireBytes` with
    `unplannedGetRequests`.
  - From the `plan` entry: `planWholeObjectWireBytes`, its
    `wholeObjectWireBytes`.

A `rows.jsonl` line carries `tag`, `call` (the same counter as the stats line
of that call), `columns` (the column names) and `rows` (the rows as the
response carried them, a JSON null for a null). `query` appends one for every
call the server answers and none for a failed call. The kit's `compare-rows`
reads them (ADR-5173 decision 3).

## Mapping

`otel_logs.mapping.toml` maps the corpus columns to the `logs` signal:

| Corpus column | Ravel |
|---|---|
| `Timestamp` | `ts` |
| `Body` | `body` |
| `SeverityNumber` | `severity_num` |
| `SeverityText` | `severity_text` |
| `TraceId`, `SpanId` | `trace_id`, `span_id`. An empty string stores no id, so it reads as NULL |
| `ServiceName` | Resource attribute `service.name`, declared as a typed column |
| `ResourceAttributes` key `k8s.pod.name` | Resource attribute `k8s.pod.name` (read with `map_key`), declared as a typed column |
| `ScopeName` | Record attribute `scope.name`, declared as a typed column |

The resource attributes `service.name` and `k8s.pod.name` together form a
log stream's identity, which picks its shard. With `service.name` alone the
corpus has 17 identities and its dominant service sits in one shard; the pod
splits each service into per-pod streams that spread across the shards
(ADR-5008 decision 4). A row whose map has no `k8s.pod.name` keeps the
service-only identity: 443,040 of 16,015,360 rows sampled (every 64th row
group, measured 2026-12-11), about 2.8%.

No other key of `ResourceAttributes` is loaded. The `ScopeAttributes` and
`LogAttributes` map columns, the schema-URL columns, `ScopeVersion`,
`TimestampTime` and `TraceFlags` are not loaded. No statement reads them.

## Statements

`queries.sql` holds upstream's 92 statements in upstream order, each under
upstream's own `-- QNN task=...` tag line. They are translated as follows:

| Upstream construct | Ravel SQL |
|---|---|
| Single-token, all-token and any-token matches | `has_word(body, '<token>')` terms joined by `AND`, `OR` and `NOT` |
| A phrase | One multi-token `has_word` literal. `has_word` matches a contiguous, in-order run of tokens |
| Token-level regexp, prefix, suffix and substring matches (Q16-Q21, Q25-Q27, Q58, Q74, Q82, Q87, Q92) | `regexp_like(body, '<pattern>', 'i')`, anchored to the token boundaries of the RLOG tokenizer (below) |
| `toStartOfMinute(Timestamp)` | `date_trunc('minute', ts)` |
| `ServiceName`, `ScopeName` | `"service.name"`, `"scope.name"` |
| `SeverityText`, `SeverityNumber` | `severity_text`, `severity_num` |
| `TraceId != ''` | `trace_id IS NOT NULL` |
| `count()` | `count(*)`. `count(DISTINCT ...)` is unchanged |

The RLOG tokenizer splits text on every character that is not a Unicode
alphanumeric (see docs/log-segment-format.md, "Tokenizer"). The `regexp_like`
patterns therefore never use `\b` or `\w`: both treat `_` as part of a word,
and the tokenizer splits on it. They use the explicit class
`[\p{Alphabetic}\p{N}]`. A token starts at the start of the text or after a
character outside that class, and ends at the end of the text or before one. The substring statement, Q27, needs no anchor, because a
match made only of letters cannot cross a token boundary.

Each supported statement starts with a `/* QNN */` comment that names its
own tag. Three groups of upstream statements translate to the same text:
Q16 and Q21, Q18, Q20 and Q25, and Q87 and Q92. `query` reads the tag from
the comment.

26 statements are `UNSUPPORTED: <reason>`, and none is approximated:

- Q33-Q53 (21): BM25 top-k. Ravel's SQL has no relevance ranking.
- Q22, Q23, Q24 and Q59: fuzzy matching. A per-token edit distance needs a
  function that splits the body into tokens, and the SQL surface has none.
- Q13: proximity. The SQL surface has no word-distance predicate.

`../searchbench.test.sh` pins the 92 tags against upstream's, the 26
`UNSUPPORTED` statements by number, and the absence of upstream-only
constructs from the 66 supported statements.
