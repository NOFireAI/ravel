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
| `RAVEL_SB_TENANT_HASH_KEY_FILE` | for the S3 verbs (`compat-setup`, `load-paced`, `start-maintain` and `stamps`, the verbs of the S3 section below) | The tenant-hash key file. Set, every `ravel-cli` and `ravel-server` invocation of every verb passes `--tenant-hash-key-file` with it (as an absolute path) instead of `--tenant-hash-unkeyed`; a file that is not readable fails the verb. Unset, every invocation passes `--tenant-hash-unkeyed`. A store's tenancy is fixed at its first write, and `compat init` refuses an unkeyed store, so the S3 sequence below needs it from `install` on |
| `RAVEL_SB_SLICES` | for `load-paced` | Directory of pre-split `part_*.parquet` slices, loaded in name order |
| `RAVEL_SB_SLICE_MARGIN_SECS` | no | Seconds past the hour boundary `load-paced` waits before the next slice (default 120, below 3600) |
| `RAVEL_SB_MAINTAIN_KEY_FILE` | no | For `start-maintain`: the maintain key file (ADR-3130) the maintain server signs its registry record with. Unset, `start-maintain` writes a fresh key to `maintain.key` in the state directory. Setting it and also passing `--maintain-key-file` in `RAVEL_SB_SERVER_EXTRA_FLAGS` is refused |
| `RAVEL_SB_MAINTAIN_WAIT` | no | Seconds `start-maintain` waits for every bucket to be sealed and compacted (default 21600) |
| `RAVEL_SB_MIN_INDEXED_OUTPUTS` | no | The fewest compaction outputs that must publish a count index for `start-maintain` to pass (default 1). Set it to the pre-registered output count, so a run whose outputs built no index fails |
| `RAVEL_SB_TEST_CLOCK` | no | Test hook: a file holding epoch seconds that `load-paced` and `start-maintain` read as the clock and add to instead of sleeping, and whose presence `stamps` records as `test_clock`. Never set it in a run |
| `RAVEL_SB_SERVER_EXTRA_FLAGS` | no | Extra `ravel-server` flags, split on whitespace, appended after the adapter's own and recorded in `stamps.log`. It must not carry a `--mode` other than `query`, a second `--mode`, `--disable-maintenance`, `--audit-mode`, `--alert-rules-file`, `--cache-max-bytes`, `--cache-admit`, `--decoded-cache-max-bytes`, `--disable-cache` or a newline: `start` refuses them. `start` also refuses a `RAVEL_AUDIT_MODE` other than `off`. `start-maintain` has its own rules for the mode and starts two servers; its step in the S3 section below says which flags each gets |
| `RAVEL_SB_CACHE_MODE` | no | The cache flags `start` passes. `tail` (the default): `--cache-max-bytes 1073741824 --cache-admit tail --decoded-cache-max-bytes 0`, the cache ADR-5087 decision 2 sets for the ordinary driver's runs. `warm`: none, so the server runs at its own cache defaults. `cold`: `--cache-max-bytes 0 --decoded-cache-max-bytes 0`. Any other value is refused. The ordinary driver sets no mode and so gets `tail`; `rounds` sets `cold` or `warm` for each start |
| `RAVEL_SB_COUNT_INDEX_READS` | no | `true` makes `start` pass `--count-index-reads`; `false` or unset passes `--count-index-reads=false`, because the server reads the index by default. Any other value is refused. `start` also refuses `--count-index-reads` in `RAVEL_SB_SERVER_EXTRA_FLAGS` and a non-empty `RAVEL_COUNT_INDEX_READS`, which the server would read itself |
| `RAVEL_SB_ROUNDS` | no | Rounds that `rounds` runs (default 5) |
| `RAVEL_SB_DROP_CACHES` | no | `off` makes `rounds` skip the page-cache drop, for tests; each cold try's stamp then reads `drop_caches=off`. Default `on`. Never turn it off in a run |
| `RAVEL_SB_START_TIMEOUT` | no | Seconds `start` waits for `check` to pass (default 180) |
| `RAVEL_SB_SCRATCH_DIR` | no | Local directory for the two-level RLOG merge's level-1 runs (`--scratch-dir`). Without it, compaction refuses a bucket whose merge would decode too many rows per input record, which fails the load. Put it on a local volume with about 1.3 times the largest bucket's input bytes free. With `RAVEL_SB_COMPACT_BUCKET_CONCURRENCY` at N, every bucket in flight uses this one directory, so size it for about 1.3 times the sum of the N largest buckets' input bytes |
| `RAVEL_SB_SEAL_WAIT` | no | Seconds `load` may spend waiting between compaction passes while buckets are unsealed (default 5400). The passes themselves do not count against it |
| `RAVEL_SB_SEAL_POLL` | no | Seconds between those compaction passes, and between `start-maintain`'s backlog polls (default 60) |
| `RAVEL_SB_COMPACT_BUCKET_CONCURRENCY` | no | Whole number above 0, passed as `--bucket-concurrency` to `maintain compact-tenant`. Each pass must print the same `bucket_concurrency`, or the load fails. Recorded in `load.json` as `compaction.bucket_concurrency` (null when unset) |
| `RAVEL_SB_COMPACT_CURSOR_BUDGET_BYTES` | no | Whole number above 0, passed as `--merge-cursor-budget-bytes` (per bucket). Needs a `ravel-cli` that has the flag. Each pass must print the same first word of `merge_cursor_budget_bytes`, or the load fails. Recorded in `load.json` as `compaction.cursor_budget_bytes` (null when unset) |
| `RAVEL_SB_DECLARE_WAIT` | no | Seconds `load` waits for the declared columns to become queryable (default 240) |
| `RAVEL_SB_CURL_MAX_TIME` | no | Per-request ceiling for `query` and `load`, in seconds (default 3600). The driver's own cap kills `query` sooner |

The verbs also need `curl`, `jq`, `python3` and, for `data-size`, `install`
and `load`, the `aws` CLI. `install` checks all of them.

## Verbs

- `install` checks the binaries, the tools and the settings, then measures the
  tenant's objects with `data-size` and refuses a tenant that already holds
  any. On a fresh keyed bucket, which has no `sys/tenancy` marker yet, it
  checks that nothing is stored under `t/` instead, and after qualifying
  starts and stops the server once to pin the keyed tenancy (see the S3
  section). It does this before it stops or clears anything. Then it stops a
  server this state directory runs, clears the state directory (it keeps
  `stamps.log`) and runs `ravel-cli store qualify`, because `ravel-server`
  refuses a bucket that is not qualified. It skips that step when the bucket
  already carries `sys/qualification`: each run leaves its probe objects
  under `sys/qualify/`.
- `start` launches `ravel-server --store s3 --tenant-hash-unkeyed --shards N
  --tenant-token-file <state>/tenant-tokens --listen-http 127.0.0.1:PORT
  --mode query`, then `RAVEL_SB_SERVER_EXTRA_FLAGS`
  (`RAVEL_SB_CACHE_MODE` adds the cache flags in the table above, for `tail`,
  the default, and `cold`;
  `RAVEL_SB_COUNT_INDEX_READS=true` adds `--count-index-reads`, and `false`
  or unset adds `--count-index-reads=false`; with
  `RAVEL_SB_TENANT_HASH_KEY_FILE` set, `--tenant-hash-key-file <file>` in
  place of `--tenant-hash-unkeyed`). Every server runs in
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
  `--flag=value`), a cache flag the mode decides (`--cache-max-bytes`,
  `--cache-admit`, `--decoded-cache-max-bytes` or `--disable-cache`, in any
  cache mode: `RAVEL_SB_CACHE_MODE` picks them), a newline in the extra flags, or a `RAVEL_AUDIT_MODE` in the
  environment that is set and is neither empty nor `off`. Each message names the flag or
  variable. It
  prints one line on stderr at each launch naming the mode. It passes no `--cache-dir`, and it leaves
  the catalog cache at its default. `RAVEL_SB_CACHE_MODE` has three values:
  - `tail`, the default, is what the ordinary SearchBench driver runs with,
    because it calls `start` with no mode. ADR-5087 decision 2 sets these flags:
    a 1 GiB read cache that admits log objects' tail sections and no row data,
    and no decoded cache. The kit's judge counts row data served to a hot try as
    a leak, so a driver run needs this mode.
  - `warm` is the warm try of S3's `rounds` (ADR-5255 decision 11). It passes no
    `--cache-max-bytes`, `--cache-admit` or `--decoded-cache-max-bytes`, so the
    server's defaults apply: a read cache sized from the host's memory that
    admits row data as well as metadata, and no decoded cache.
  - `cold` is the cold try of S3's `rounds`: both caches at 0. The catalog's
    byte, column-statistics and record caches keep their default sizes; they
    start empty only because every cold try runs in a fresh server process,
    and within one statement they can still reuse what that statement read.

  `settings-<n>.txt` records the resolved sizes. In `tail` mode an object whose
  tail is shorter than the server's suffix probe
  (128 to 256 KiB, sized per object) gets no tail caching (#5115). The server
  runs with the state directory as its working
  directory. `start` returns once `check` passes. It fails if the server exits
  first or `RAVEL_SB_START_TIMEOUT` passes. A server this state directory
  already runs is left alone when its start record in `stamps.log` (the line
  for the `server.count` start) shows `mode=query` or `--mode query` in its
  `extra=` field, and the cache mode and reads flag asked for (a line without
  those two fields counts as tail with reads off), and, for warm, no
  `--cache-max-bytes` before `extra=` (an earlier adapter's warm mode passed
  one); otherwise, or when
  `server.count` or that line is missing,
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
- `rounds OUT` runs every statement cold and then warm, `RAVEL_SB_ROUNDS`
  times, for experiment S3 (below).
- `data-size` resolves the tenant's prefix with `ravel-cli tenancy resolve`.
  It then sums the sizes of every object under that prefix (data objects,
  commit records and catalog objects) with `aws s3api list-objects-v2`.
- `version` prints the server's `/api/v1/status/buildinfo` version and the
  first 12 hex digits of the server binary's sha256.

## S3: a server-compacted tenant with the count index

Experiment S3 of ADR-5255 (decision 11, and its writer-scope amendment)
measures a tenant that the server compacts at its default settings with
`didx` active and `count_index_build` on, then folds. The driver's `--index`
flow (`load`) compacts with `ravel-cli` instead, so S3 runs these verbs by
hand, with `RAVEL_SB_TENANT_HASH_KEY_FILE` set for every one of them, on a
fresh bucket:

1. `install`, as for any run (keyed, so the store's tenancy is keyed from
   its first write). ravel-cli refuses a tenant-hash key on a bucket with no
   `sys/tenancy` marker, and only a server start writes it, so on a fresh
   keyed bucket `install` checks that nothing is stored under `t/`, runs
   `store qualify`, then starts and stops the server once to pin the keyed
   tenancy, and fails unless `sys/tenancy` then exists. A bucket with data
   under `t/` and no marker is unkeyed and is refused.
2. `compat-setup` runs `compat init` and then `compat activate` for
   `compaction-record` 2 (only when init left it at 1), `compaction-record`
   3, `rewrite-record` 2 and `didx` 1, in that order, each with
   `--pre-baseline-processes-terminated --writer-roles-can-read-compat`
   (docs/guides/operations/maintenance.md). It refuses, before it writes
   anything, an unset key file and a store whose `sys/compat` exists. It
   prints `compat status` at the end, and fails on the first step that
   fails, or when that status does not show `compaction-record` at 3,
   `rewrite-record` at 2 and `didx` at 1. Activation cannot be lowered, and
   from `compaction-record` 3 on a build older than the release that added
   the count index refuses to publish to this store (ADR-5255 decision 6).
3. `load-paced` loads `$RAVEL_SB_SLICES/part_*.parquet` one slice per
   wall-clock hour: each slice after the first starts at the hour boundary
   after the previous slice ended, plus `RAVEL_SB_SLICE_MARGIN_SECS`, so no
   two slices share an ingest hour. It refuses a tenant that holds objects,
   declares the columns as `load` does, runs no compaction and no fold, and
   fails when a slice's load ends in a later hour than it started in (after
   recording that slice in `stamps.log`) and unless the `rows_written` total
   equals the footers' rows. It writes
   `window.json` (start as for `load`, end an hour past the last slice) and
   `load-paced.json`.
4. `start-maintain` starts `ravel-server --store s3 --tenant-hash-key-file
   <file> --shards N --listen-http 127.0.0.1:PORT --count-index-build --mode
   maintain --maintain-key-file <state>/maintain.key`, then
   `RAVEL_SB_SERVER_EXTRA_FLAGS`. `--mode maintain` requires a maintain key
   file (ADR-3130). `RAVEL_SB_MAINTAIN_KEY_FILE` names one; without it, a
   one-process run shares the key with nobody, so `start-maintain` writes a
   fresh 64-hex-character key to `maintain.key`. The extra flags may carry
   `--mode maintain` or `--mode all`; `start-maintain` refuses any other
   mode and `--disable-maintenance`. It prints the server's startup
   `performance default resolved` line for `rlog_l1_part_memory_target_bytes` and fails
   unless that line shows `count_index_build=true`. It polls `maintain
   backlog --json` every `RAVEL_SB_SEAL_POLL` seconds until every (shard,
   hour) bucket is sealed and has a winning compaction record with no
   eligible, unsealed or stranded rows, and stops the server. It then takes
   `outputs_total`, the sum of the last backlog report's
   `winning_compaction_records`, records it in `stamps.log`, and fails unless
   it is above 0 and equals the server log's `count index published` lines.
   Every compaction route, the scatter route included, builds and publishes
   the index, so an output with no such line built none (its share was too
   small or its tokenizer check failed, neither of which logs a line) or
   did not publish it. It runs `catalog fold --writers-stopped`, fails if `rlog
   footprint` still resolves an L0 object, starts a query server with
   `start`, and requires `SELECT count(*) FROM logs` to equal the rows
   `load-paced` wrote. It stops the server and fails as soon as the server
   log cannot be read or carries any of these lines, which ravel-maintain
   writes: `count index not published` (any reason), `count index
   abandoned`, `count index named by the ... and not confirmed present`,
   `abandoning without publish` (a run past `max_compaction_lifetime`) or
   `compaction admitted a unit whose estimate passes the admission limit` (a
   forced grant). It also fails at the first poll whose backlog report holds
   no bucket, or any `late_rows`: late commits are counted apart from the
   eligible, unsealed and stranded rows, and no compactor takes them, so
   their rows would stay in L0.

   Which extra flags reach which server: the maintain server gets
   `RAVEL_SB_SERVER_EXTRA_FLAGS` whole. The query server for the count check
   gets it without `--mode`, `--count-index-build` and `--maintain-key-file`,
   each with its value, written `--flag value` or `--flag=value`; `start` adds
   `--mode query`. Every other extra flag reaches both servers. One of those
   three in the extra flags replaces the one `start-maintain` would pass,
   because `ravel-server` refuses a repeated flag; a second copy is refused, as
   is a `--maintain-key-file` that is not an absolute path of a readable file.
   `start`'s other refusals (the cache flags `RAVEL_SB_CACHE_MODE` picks,
   `--count-index-reads`, `--audit-mode`, `--alert-rules-file`) still apply to
   the count check, which runs after the compaction, so leave those flags out.
   Leave out, too, every other maintenance flag that `ravel-server` refuses in
   `--mode query`, such as the `--maintain-scratch-*`, `--maintain-rlog-scatter`,
   `--maintain-unit-cpu-*` and `--background-migrate` flags: they reach the
   query server unchanged, and it refuses them at startup.
5. `stamps before`, then the rounds twice on the same tenant, with the count
   index's reads on and then off, then `stamps after`, and `compare-all`
   between the two runs. The run with reads off is the reference:

   ```sh
   ./stamps before
   RAVEL_SB_COUNT_INDEX_READS=true  ./rounds /data/s3/reads-on
   RAVEL_SB_COUNT_INDEX_READS=false ./rounds /data/s3/reads-off
   ./stamps after
   # from a Ravel checkout:
   benchmarks/searchbench/kit/compare-all /data/s3/reads-off/cold /data/s3/reads-on/cold
   benchmarks/searchbench/kit/compare-all /data/s3/reads-off/warm /data/s3/reads-on/warm
   ```

   Run on one arm, then the other, drift over hours (other tenants on the
   host, the object store's own load) lands on one arm only and moves the
   comparison of cold walls. For a pre-registered result, split the rounds:
   run `RAVEL_SB_ROUNDS=1` per call and alternate the arms round by round
   (on then off, then off then on), each into its own output directory, and
   record each call's start and end time.

   `stamps` prints one `key=value` line per key, each key once, and
   appends them to `stamps.log`: `stamp_phase`, `objects` (every object
   under the tenant's prefix), `l0_objects`, `live_objects` and `live_bytes`
   (the logs data objects the catalog resolves, from `rlog footprint`),
   `cidx_objects` (keys under `t/<hash>/l/cidx/`), `pending_erasure`
   (`t/<hash>/l/del/*.dreq` with no `.done`), where `l` is the logs signal's
   key segment, read from the keys `rlog footprint` lists (and `l`, the
   server's `Signal::Logs` key prefix, when it lists none),
   `fold_watermark` (the logs HEAD's `watermark_hour`), `outputs_total` (the
   sum of `winning_compaction_records` over `maintain backlog --json`),
   `server_log` (the
   maintain server's log), `outputs_route_scatter`, `outputs_index_published`,
   `outputs_index_not_published`, `outputs_index_abandoned`,
   `outputs_not_published_by_reason` (each a count of that server log's
   lines, the last as `reason:count` pairs or `none`), `compat_status` (`family:version` pairs, or `absent`) and
   `test_clock` (`set` when `RAVEL_SB_TEST_CLOCK` is set, else `unset`). The
   server logs no per-output line for an output that built no index
   (`signal_not_logs`, `share_too_small`, `tokenizer`), so there is no
   not-built count; `start-maintain` fails on such an output.
   `outputs_route_scatter` counts the outputs the scatter route built, each
   of which also counts under `outputs_index_published` when its index
   published.

### `rounds`

`rounds OUT` takes a directory that is absent or empty and needs the state
directory's `window.json`. In each round it takes the statements in file order,
and for each one:

1. Cold try: `stop`, then the page-cache drop, `sync && sudo -n sh -c 'echo 3
   >/proc/sys/vm/drop_caches'`, then `start` with `RAVEL_SB_CACHE_MODE=cold`,
   then the statement once. The server is a new process with its read and
   decoded caches at 0.
2. Warm try: `stop`, `start` with `RAVEL_SB_CACHE_MODE=warm` (the server's own
   cache defaults), then the same statement twice on that server. The first is
   the priming run, which fills the caches with whatever the server's defaults
   admit: its output is discarded, and
   neither `OUT/warm` nor the state directory's `stats.jsonl`, `rows.jsonl`
   and `query.calls` get anything from it. The second is the recorded try.

Each warm try therefore costs one extra run of its statement: three requests
per supported statement and round, two of them recorded.

The S3 host needs passwordless `sudo` for the user that runs `rounds`: the
page-cache drop uses `sudo -n`, which fails rather than prompt, and a failed
drop stops the run.

`rounds` refuses `RAVEL_SB_SERVER_EXTRA_FLAGS` when a flag in it names a cache
(`--cache-max-bytes`, `--disable-cache`, `--catalog-cache-max-bytes` and so
on), because the tries would then not run at the settings above.

An `UNSUPPORTED` statement goes through the same restarts and sends nothing.
`rounds` stops the server when it ends.

| Path under `OUT` | Contents |
|---|---|
| `cold/round-N.results.log`, `warm/round-N.results.log` | Per statement: `===== Qn (rows: R) =====`, its text, `----- result -----` and its output. `R` is the rows returned, or `timeout` when curl's `--max-time` fired, or `err` for any other failure and for an `UNSUPPORTED` statement |
| `cold/round-N.rows.jsonl`, `warm/round-N.rows.jsonl` | The try's `rows.jsonl` lines |
| `cold/round-N.stats.jsonl`, `warm/round-N.stats.jsonl` | The try's `stats.jsonl` lines |
| `stamps.log` | The `rounds` and `try` lines, which the state directory's `stamps.log` also gets |

`OUT/cold` and `OUT/warm` are each a run as the kit's `compare-all` reads one.
A `try` line carries `round`, `tag`, `cache_mode`, `count_index_reads`,
`restarts` (the restarts made for a cold try so far, so it goes up by one at
each cold try), `drop_caches` (`on` or `off`, `-` for a warm try), `primed` (`1` for a
warm try whose priming run succeeded, `0` when it failed, `-` for a cold try;
an `UNSUPPORTED` statement's priming run succeeds and sends nothing), `server_n`
(the `n` of the start line), `call` (the counter in `stats.jsonl`, `-` when
nothing was sent) and `outcome` (`answered`, `refused`, `err` or `timeout`).

A try that fails or times out is logged and the run goes on; `rounds`
then exits 1 at the end with the number of failed tries. A failed priming run
does the same: it is reported on stderr, `stamps.log` gets a `prime failed`
line with its `round`, `tag`, `server_n` and `outcome`, the recorded try still
runs with `primed=0`, and the `rounds end` line counts it in `primes_failed`. The run stops at once,
with exit 1, when the page-cache drop fails (the message names its exit
status, and `stamps.log` gets `rounds failed drop_caches=failed exit=N`), when
`start` fails or launches no new server, or when a try did not add the
`stats.jsonl` and `rows.jsonl` lines its outcome calls for.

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
| `stamps.log` | every verb that changes state | One line per install, start (binary, sha256, `mode=query`, every flag, `cache_mode`, `count_index_reads`, then the extra flags last), ready, load start and load end; per `compat-setup` step; per `load-paced` slice (its start, end, hours, wait and rows); per `start-maintain` start (binary, sha256, flags, extra flags), ready, compaction (buckets, polls, `outputs_total` and the published and scatter counts) and count; per `stamps` call (every key); and per `rounds` run and try |
| `server-<n>.log` | `start` | The server's own log for its n-th start |
| `settings-<n>.txt` | `start` | The `resolved` lines of that log: every performance default and cache size the server settled on, and where each came from |
| `qualify.out` | `install` | `ravel-cli store qualify` output, or the `head-object` answer for `sys/qualification` when the step was skipped |
| `pin-tenancy.out` | `install` | On a fresh keyed bucket only: the output of the `start` that pins the keyed tenancy. That start's `server-<n>.log` and `settings-<n>.txt` are the first of the run, and `stamps.log` gets a `tenancy pinned keyed` line |
| `load-*.out` | `load` | Each step's output |
| `load.json` | `load` | Load start and end, footer rows, `rows_written`, the counted rows, the window, the CPU seconds of the processes `load` ran, and the seconds of each step |
| `window.json` | `load`, `load-paced` | The query window |
| `stats.jsonl` | `query` | One line per call that reaches the server |
| `rows.jsonl` | `query` | One line per call the server answers: the rows it returned |
| `compat-setup-*` | `compat-setup` | Each step's output, and the `compat status --json` documents before, after init and at the end |
| `load-paced-*.out`, `load-paced.json` | `load-paced` | Each step's output; the footer rows, `rows_written`, and each slice's start, end and wait in epoch seconds |
| `maintain.count` | `start-maintain` | The `n` of the maintain server's `server-<n>.log`, which `stamps` reads |
| `maintain-backlog-<k>.json`, `maintain-backlog-cache.json` | `start-maintain` | The k-th `maintain backlog --json` report, and its record cache |
| `maintain-fold.out`, `maintain-footprint.json`, `maintain-restart.out` | `start-maintain` | The fold's output, the `rlog footprint --json` report after it, and the query server start for the count check |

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
    `thresholdUnitsDecoded` and `unplannedSegmentsOpened`; and the plan
    route counters of a logs scan, `subBoundSegments`, `subBoundNeeded`,
    `subBoundPlansSkipped`, `subBoundPlansKept`, `scansWithFetch`,
    `scansWithLimitHint`, `thresholdRouteScans` and `fastPathScans`; and the
    figures of its speculative budget, `speculativeOpens`,
    `speculativeOpenBytes`, `speculativeWaits` and `speculativeBudgetLifted`.
  - From the `scan` entry of `stats.phases`: `scanS3GetWireBytes` (the
    entry's `s3GetWireBytes`, wire bytes as transferred, which the sum above
    also includes and which holds the probe phase's tail-section bytes), and
    the split of them by kind of open, `thresholdUnitWireBytes` with
    `thresholdUnitGetRequests` and `unplannedWireBytes` with
    `unplannedGetRequests`.
  - From the `plan` entry: `planWholeObjectWireBytes`, its
    `wholeObjectWireBytes`.
- The figures of the wanted-bytes rule (ADR-2677, issue #5466), under the same
  rule: a key only where the response carries a number, so a server that
  measured no first byte leaves the two measured keys out.
  - From `stats.pruning`, under the server's names: `probesDeclined`,
    `wantedFraction`, `measuredFirstByteMicros` and
    `measuredThroughputBytesPerSecond`; and from its `wantedBytesSegments`,
    `wantedSegmentsRanged` (`ranged`) and `wantedSegmentsWhole` (`whole`).
  - From the `scan` entry, under the server's names: `wantedProbeWireBytes`
    with `wantedProbeGetRequests`, `wantedRangeWireBytes` with
    `wantedRangeGetRequests`, and `wantedBridgedWireBytes`. The unplanned
    figures above also include the probes and ranges.
- The store GET calls of each phase (issue #5405). Each key is written only
  when the response has an entry for that phase and the entry carries the
  figure as a number; otherwise there is no key, not a 0.
  - Each entry's `s3GetRequests`: `resolveS3GetRequests`, `planS3GetRequests`,
    `probeS3GetRequests`, `keyIndexS3GetRequests`, `scanS3GetRequests` and
    `fetchS3GetRequests`. When every entry carries the figure, they sum to
    `s3GetRequests` above.
  - From the `plan` entry: `planTailSectionGetRequests`, its
    `tailSectionGetRequests`, and `planWholeObjectGetRequests`, its
    `wholeObjectGetRequests`.
  - From the `probe` entry: `probeTailSectionGetRequests`, its
    `tailSectionGetRequests`. On the SQL logs scan the server counts these
    GETs in the `scan` entry's `s3GetRequests`, so this key can be above
    `probeS3GetRequests`.
- `blocksScanned`: the response's `stats.pruning.blocksScanned`, the body
  blocks the scan decoded, when the response carries it as a number. A count
  the count index fully covers leaves it at 0; S3 reads its body-page figure
  from it (ADR-5255 decision 11).
- `partitions`: the response's `stats.partitions` object, unchanged: `planned`,
  the SQL partition count the statement planned at, and `outcome`, the
  aggregate partition rule's verdict (`aggregate`, `held` or `unclassified`,
  ADR-1195). The key is absent when the response has no such object.
- `countIndex`: the response's `stats.countIndex` object, unchanged. The key is
  absent when the response has no such object, which is how the server answers
  a statement that planned no count-index read. S3 reads these from it
  (docs/query-engine.md):
  - `outputs`, the compaction outputs per outcome, and `coveredRows`, the rows
    counted from the index.
  - `reads.probe.getRequests` and `reads.plan.getRequests`: the GETs of the
    index objects, and of the block index of objects that straddle the window.
  - `verifyBlocksDecoded` and `edgeBlocksDecoded`: the body blocks decoded for
    outputs with a pending erasure, and at the window's edges.
  - `scanSegments`: the segments handed whole to the scan.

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
