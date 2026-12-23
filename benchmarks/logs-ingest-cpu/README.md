# Logs ingest CPU per line, in process

`logs_ingest_cpu` (crates/ravel-bench/benches/logs_ingest_cpu.rs, issue
#4956, part of #3853) measures the process CPU the logs ingest path spends
per line, and splits it by stage as far as the existing instrumentation
allows. It changes no production behaviour. The harness, fixture and checks
live in crates/ravel-bench/benches/common/logs_ingest_cpu.rs; the test
target crates/ravel-bench/tests/logs_ingest_cpu.rs runs the same harness at
a small size under the gate.

A prototype that walks request bodies straight into per-shard columnar
batches, `logs_direct_decode` (issue #4978), and its measurement against
the row path are in [direct-decode-2026-12-07.md](direct-decode-2026-12-07.md).
Its rerun on x86_64, with gzip request bodies inflated as the server does,
is in [direct-decode-x86-2026-12-07.md](direct-decode-x86-2026-12-07.md).
Its re-measurement on main, with ordered direct arms and UTF-8 cost by
caller, is in
[direct-decode-main-2026-12-15.md](direct-decode-main-2026-12-15.md).
The shipped `--logs-direct-decode` path, paired against the row path in
this bench (issue #5224), is in
[direct-decode-paired-2026-12-17.md](direct-decode-paired-2026-12-17.md).
The per-shape CPU bands' measurement is in
[band-2026-12-16.md](band-2026-12-16.md). The split of process CPU by task,
with the `cpu_tasks` remainder band's measurement, is in
[cpu-partition.md](cpu-partition.md). The BLAKE3 cost of the bloom key, stream
id and tenant hashes (issue #5364) is in
[blake3-callers.md](blake3-callers.md).

## Running it

```sh
# Headline CPU per line, cluster request shape (stage-clock rows report n/a)
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --bench logs_ingest_cpu

# The first round's grouped shape
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --bench logs_ingest_cpu -- --shape grouped

# With the ingest crate's stage clocks compiled in
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --features stage-timing \
  --bench logs_ingest_cpu

# Stage 0 of issue #5200: byte budget bounded at 512 MiB, then the 16 MiB
# target with a band stated for it (cluster; repeat with --shape grouped and
# a band derived from the grouped run's rows per object)
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --bench logs_ingest_cpu -- \
  --shape cluster --max-ingest-buffer-bytes 536870912
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --bench logs_ingest_cpu -- \
  --shape cluster --max-ingest-buffer-bytes 536870912 \
  --target-bytes 16777216 --rows-per-object-band 17000,22000

# Compaction profile inputs of Stage 0, cluster shape
CARGO_BUILD_JOBS=4 cargo run --release -p ravel-bench --bin rlog_compaction_profile -- \
  --shape cluster --streams 1221 --min-streams-per-object 1100 \
  --max-streams-per-object 1221 --inputs 80 --median-records 11237
CARGO_BUILD_JOBS=4 cargo run --release -p ravel-bench --bin rlog_compaction_profile -- \
  --shape cluster --streams 1221 --min-streams-per-object 1100 \
  --max-streams-per-object 1221 --inputs 44 --median-records 20330 \
  --min-records 9000 --max-records 52000
```

`cargo bench` builds with the release-derived `bench` profile. Flags go after
`--`, for example `-- --reps 5 --gzip`:

| Flag | Default | Meaning |
|---|---|---|
| `--shape cluster\|grouped` | cluster | request shape, see Workload |
| `--lines N` | 2,000,000 | lines sent, rounded up to whole 2,000-line requests |
| `--clients N` | 32 | concurrent client tasks sending requests |
| `--reps N` | 3 | repetitions, each against a fresh store and server state |
| `--seed N` | 0x4956 | fixture seed |
| `--gzip` | off | gzip request bodies and send `content-encoding: gzip` |
| `--declare-typed-columns` | off | configure typed attribute columns: `duration_ms` and `response_bytes` (I64) for cluster, `http.status_code` (I64) and `k8s.pod.ready` (Bool) for grouped |
| `--flush-delay-ms N` | server default (2,000) | `max_flush_delay`; every other flush setting stays at the server default |
| `--mode strict\|buffered` | strict | strict sends `x-ravel-ingest-mode: strict` on every request; buffered sends `buffered` and flushes at the end |
| `--rows-per-object-band LO,HI` | per shape: 5000,20000 cluster, 2000,10000 grouped | band for the rows-per-object check |
| `--target-bytes N` | server default (8 MiB) | `IngestConfig::target_bytes` of the log router; refused (exit 2) unless `--rows-per-object-band` is also given, because the default bands are stated against 8 MiB |
| `--max-ingest-buffer-bytes N` | unlimited | ceiling of the ingest byte budget shared by the three routers and the gateway state; 0 leaves it unlimited. It also sets each shard's buffer memory backstop, `max(min(N / 8, 64 MiB), target bytes)` (`buffer_memory_backstop_bytes`, `crates/ravel-ingest/src/config.rs`), so a value under 512 MiB lowers the backstop below 64 MiB and buffers seal on memory before the object estimate. Unlimited resolves to the 64 MiB cap, not to no backstop. The resolved value is reported as `backstop_bytes` |
| `--replay-requests N` | 200 | requests the request-side replay times |
| `--cpu-remainder-band LO,HI` | per shape: 0,0.5 cluster, 0,0.5 grouped (µs per line) | band for `cpu_tasks_remainder_in_band`; LO above HI is refused (exit 2). The shape bands were measured on an AMD EPYC 7R13 Processor; on another model, or an unreadable one, a stage-timing run prints a note saying so |
| `--enforce-cpu-band` | off | fail the run when CPU per line is outside the shape's band: 15.5 to 20.5 µs cluster, 6.5 to 9 µs grouped. The bands are stated for the default flags on an AMD EPYC 9R14; with `--gzip`, `--declare-typed-columns`, the stage-timing feature or another or unreadable CPU model the bench prints a note saying so, and a healthy run may fail |
| `--direct-decode` | off | build the gateway state with the server's `--logs-direct-decode` on: `NormalizeRejectMetrics::with_logs_direct_decode(DirectDecode::On)`, as `ravel_server::start` builds it, so `POST /v1/logs` walks each request straight into columnar pieces (ADR-5213). The server decodes OTLP/HTTP logs direct by default, so the bench's default arm, without this flag, measures the row path and not the server's default |
| `--paired` | off | run the direct-decode comparison instead of `--reps` repetitions, see Paired direct-decode comparison; refused with `--direct-decode` or `--reps` |
| `--rounds N` | 5 | paired rounds; at least 5 |
| `--expect FIGURE=LO,HI` | none | a band for one paired figure, repeatable; a figure name the paired mode does not report is refused (exit 2) |

The bench prints the fixture's measured shape, then a text table per
repetition and a summary on stderr, and one JSON object on stdout. It exits 1
when any check fails in any repetition, and 2 on a bad argument.

Each repetition reports the direct-decode counters, in the text table's
`direct decode` line and in the JSON (`direct_decode`, `direct_requests`,
`direct_fallbacks` by reason): `ravel_ingest_logs_direct_decode_requests_total`
and `ravel_ingest_logs_direct_decode_fallbacks_total{reason}`. They are read
after the timed window from the same `LogsDirectDecode` the `/metrics`
renderer reads (`render_logs_direct_decode_families`, through the gateway
state's one `NormalizeRejectMetrics`), every reason in render order, zeros
included; the bench does not parse the rendered text. The replay rows
(`request_decode` to `stream_admission`) replay the row path in both arms;
with `--direct-decode` they do not describe the path the requests took.

## Workload

Built once, before any timer starts, from the seed alone. Both shapes send
OTLP/HTTP protobuf `POST /v1/logs` with 2,000 records per request, over 5,000
streams and 4 shards, with event timestamps increasing across the run and
inside each stream over a 20-minute span that ends 10 minutes before the
fixture is built. Bodies are words drawn from a 3,000-word vocabulary. A
stream is one resource and scope.

### Cluster shape (default)

The cluster benchmark's load generator, which the cluster's figure of about
34 µs per line was measured with:

- A fleet of 125 hosts and 40 apps; a stream is one (host, app) pair, so
  5,000 streams. Each host has a name such as `web07` and fixed `zone`,
  `instance_type` and `os_image` values. Each app has a name such as
  `checkout3` and draws 22 to 32 fields from a 60-field pool: 48 fields
  constant for the app (47 short strings and the `replicas` integer, each
  value picked from 2 to 10 choices), 6 enum fields that take one of 3 to 5
  values per line, and 6 high-cardinality fields with a fresh value per line
  (`request_id` and `trace_id` as 32 hex digits, `path`, `user_id`, and the
  integers `duration_ms` and `response_bytes`). An app with n fields has
  (n + 5) / 10 enum fields, as many high-cardinality fields, and the rest
  constant.
- Each line draws its (host, app) uniformly over all 5,000 streams, so a
  request holds about 1,650 distinct streams. The request carries one
  `ResourceLogs` per stream present, in order of first appearance, with
  exactly two resource attributes, `host.name` and `service.name`, and one
  `ScopeLogs` with no scope.
- Each record carries the host's 3 fields, then the app's constant fields,
  then its per-line fields: 25 to 35 record attributes. Severity is debug,
  info, warning or error at weights 10, 80, 7 and 3. Bodies are 100 to 200
  bytes. No observed time is set.
- Streams route with `shard_for_log` and are not balanced by hand: 1,241,
  1,173, 1,295 and 1,291 per shard for the default seed.

### Grouped shape (`--shape grouped`)

The first round's workload:

- 50 streams per request, 40 records each, so a stream recurs every 100
  requests. The fixture computes each stream's id with the server's own
  normalization and `shard_for_log`, and picks identities until every shard
  holds exactly 1,250.
- 38 attributes per line: 27 resource attributes (26 strings and the
  `k8s.pod.ready` bool), 3 scope attributes, and 8 record attributes (6
  strings that take one of 3 values per stream, plus `http.status_code` and
  `duration_ms` as integers).
- Bodies of 150 to 250 bytes, severity text from 5 values.

### Measured fixture statistics

The bench measures these on the encoded requests and prints them before the
first repetition (default seed, 2,000,000 lines):

| | cluster | grouped |
|---|---|---|
| distinct streams per request, min / median / max | 1,602 / 1,648 / 1,698 | 50 / 50 / 50 |
| streams present across the fixture | 5,000 | 5,000 |
| mean records per `ResourceLogs` | 1.213 | 40.000 |
| record attributes per record, min / median / max | 25 / 30 / 35 | 8 / 8 / 8 |
| resource attributes per `ResourceLogs` | 2 | 27 |
| scope attributes | 0 | 3 |
| wire bytes per line (protobuf, uncompressed) | 1,052 | 545 |

### Server state

The server state uses the server defaults for logs:
`IngestConfig::default()` (4 shards, 8 MiB target, 2 s maximum flush delay,
200 ms flush tick), the host's write gate, `StrictFlushPolicy::Aged`, no
indexed fields, no IPCrypt rules, and no admission limit. The byte budget is
unlimited unless `--max-ingest-buffer-bytes` sets it. The
object store is a `MemoryStore`.

## What a run reports

The timed window starts after the fixture and the server state exist and
ends when every client has its response and `flush_all` has returned. Inside
it the bench reads the process CPU clock (user plus system, all threads)
and wall time. After it, the bench reads the commit records back: lines
stored are the sum of their `sample_count`, objects written are their count,
and streams are the distinct stream ids in the STREAM_DIR of every committed
data object, per shard and in total.

Each stage row names its source and clock. There are 43 rows, in this order:

| Stage | Source | Clock |
|---|---|---|
| `request_decode` | bench replay: gzip inflate when on, then `ExportLogsServiceRequest::decode` | thread CPU |
| `projection` | bench replay: `project_log_resolved_label_bytes` | thread CPU |
| `normalize` | bench replay: `normalize_logs_projected` | thread CPU |
| `stream_admission` | bench replay: `check_stream_creation_rate` and `admit_streams` | thread CPU |
| `handler_poll_cpu` | bench poll clock: thread CPU read before and after every poll of each request future (`app.oneshot`), summed over all client tasks; samples are polls; needs no feature | thread CPU |
| `admit` | stage clock `LogStage::Admit` | wall |
| `route` | stage clock `LogStage::Route`, channel-send wait included | wall |
| `buffer_merge` | stage clock `LogStage::Merge`; the typed attribute column statistics fold is not inside it | wall |
| `buffer_merge_cpu` | in-place CPU clock `LogCpuStage::Merge`, nested in `shard_actor_cpu` | thread CPU |
| `declared_stats_fold` | stage clock `LogStage::DeclaredStatFold`; zero samples without typed attribute columns | wall |
| `declared_stats_fold_cpu` | in-place CPU clock `LogCpuStage::DeclaredStatFold`, nested in `encode_job_cpu`; zero samples without typed attribute columns | thread CPU |
| `flush_permit_wait` | flush-phase histogram `PermitWait` | wall |
| `flush_resolve` | flush-phase histogram `Resolve` | wall |
| `encode` | stage clock `LogStage::Encode`: batch build and RLOG writer, content hash and declared-stats fold excluded | wall |
| `encode_bloom` | stage clock `LogStage::Bloom`, nested inside `encode` | wall |
| `flush_encode_phase` | flush-phase histogram `Encode`: write-gate wait, encode and content hash | wall |
| `content_hash` | bench replay: blake3 over each stored data object | thread CPU |
| `content_hash_cpu` | in-place CPU clock `LogCpuStage::ContentHash`, nested in `encode_job_cpu` | thread CPU |
| `blake3_bloom_keys` | bench replay: the bloom key hash over synthetic tokens of the recorded mean length, scaled to the keys the flushes' block blooms hashed (`LogCpuSnapshot::bloom_keys`, needs `stage-timing`); samples are calls; work inside `enc_bloom_cpu` | thread CPU |
| `blake3_stream_id` | bench replay: `log_stream_id_from_preimage` over the replayed requests' own preimages, scaled to one call per `ScopeLogs` sent; samples are calls; work inside `normalize` | thread CPU |
| `blake3_tenant_hash` | bench replay: `TenantId::hash` on the bench tenant, scaled to three calls per row-path request and two per direct-path one; samples are calls | thread CPU |
| `put` | flush-phase histogram `DataPut` | wall |
| `put_cpu` | in-place CPU clock `LogCpuStage::Put`, nested in `flush_task_cpu` | thread CPU |
| `commit_build` | flush-phase histogram `CommitBuild` | wall |
| `commit_build_cpu` | in-place CPU clock `LogCpuStage::CommitBuild`, nested in `flush_task_cpu` | thread CPU |
| `commit_publish` | flush-phase histogram `CommitPublish` | wall |
| `commit_publish_cpu` | in-place CPU clock `LogCpuStage::CommitPublish`, nested in `flush_task_cpu` | thread CPU |
| `flush_total` | flush-phase histogram `Total`, the envelope of every flush phase | wall |
| `shard_actor_cpu` | in-place CPU clock `LogCpuStage::ShardActor`: every poll of the shard actor | thread CPU |
| `flush_task_cpu` | in-place CPU clock `LogCpuStage::FlushTask`: every poll of a flush task, the encode job carved out | thread CPU |
| `encode_job_cpu` | in-place CPU clock `LogCpuStage::EncodeJob`: the encode job closure, content hash included | thread CPU |
| `page_tasks_cpu` | in-place CPU clock `LogCpuStage::PageTasks`: page encode jobs that ran off the encode job's thread; samples are jobs; zero samples when fewer than two write permits exist, when no flush input reaches the write gate's inline floor, or when no page task wins a job from the flush thread | thread CPU |
| `encode_row_sort_cpu` | in-place CPU clock `LogCpuStage::RowSort`, nested in `encode_job_cpu` | thread CPU |
| `encode_pivot_cpu` | in-place CPU clock `LogCpuStage::Pivot`, nested in `encode_job_cpu`, row sort excluded | thread CPU |
| `enc_sort_group_cpu`, `enc_column_build_cpu`, `enc_page_encode_cpu`, `enc_group_layout_cpu`, `enc_section_zstd_cpu`, `enc_bloom_cpu`, `enc_postings_cpu`, `enc_skip_key_idx_cpu`, `enc_framing_cpu` | in-place CPU clock, the writer thread's nine sections (`LogCpuStage::EncSortGroup` to `EncFraming`), each nested in `encode_job_cpu`; one row each | thread CPU |

The rows `flush_batch_build` and `encode_writer_sections`, which read not
available before, are gone: the in-place rows measure what they could not.

`in-place CPU clock (stage-timing)` rows come from
`LogIngestRouter::stage_timings().cpu_snapshot()` and need `--features
stage-timing`; they read n/a without it, and so does the wall stage clock
(`admit`, `route`, `buffer_merge`, `declared_stats_fold`, `encode`,
`encode_bloom`). `handler_poll_cpu` and the replay rows need no feature,
except `blake3_bloom_keys`: its call count comes from the writer under
`stage-timing`, and without the feature the row is reported missing.
Replay rows run after the timed window on one thread, over the first
`--replay-requests` requests (`request_decode` to `stream_admission`) or over
every stored object (`content_hash`), and divide by the lines they covered.
The three `blake3_*` rows are the exception: each is the run's call count times
the CPU per call the replay measured, divided by lines sent, and also reports
`input_bytes`, the bytes those calls hash. They are parts of other rows, so no
account sums them. Every other row divides by lines sent. Wall-clock rows sum durations across
concurrent tasks, so they count waiting as well as work; `flush_encode_phase`
and `encode` overlap, `encode_bloom` sits inside `encode`, and `flush_total`
contains every flush row, so the rows do not add up to the CPU total. The
thread-CPU rows are different: the five task rows partition process CPU (see
the `cpu_tasks` account), and every other in-place CPU row is a breakdown of
one of them.

The caller of `run` can pass `RunConfig::probe`, a `WindowProbe`, whose
`start` runs just before the first process CPU read of the timed window and
whose `end` runs just after the last, so a profiler started and stopped there
covers the same span as process CPU. `RunConfig::write_permits` and
`write_inline_floor_bytes` override the write gate the run builds; the tests
use them to make page tasks possible at a small size; a run can still see
none, because a page task gets a job only if it wins one from the flush
thread.

### Accounts

After the stage rows, each repetition prints five accounts, and the JSON
carries them under `accounts`. Each sums a fixed list of rows that share one
clock and compares the sum with a total on a comparable clock. Rows are
rounded to whole ns per line before they are summed, so the printed figures
add up exactly; the remainder is the total minus the sum.

| Account | Rows summed | Row clock | Compared with |
|---|---|---|---|
| `cpu` | `request_decode`, `projection`, `normalize`, `stream_admission`, `content_hash` | thread CPU | process CPU per line |
| `flush_wall` | `flush_permit_wait`, `flush_resolve`, `flush_encode_phase`, `put`, `commit_build`, `commit_publish` | wall | `flush_total` |
| `cpu_tasks` | `handler_poll_cpu`, `shard_actor_cpu`, `flush_task_cpu`, `encode_job_cpu`, `page_tasks_cpu` | thread CPU | process CPU per line |
| `encode_job` | `encode_row_sort_cpu`, `encode_pivot_cpu`, `declared_stats_fold_cpu`, the nine `enc_*_cpu` section rows, `content_hash_cpu` | thread CPU | `encode_job_cpu` |
| `handler` | `request_decode`, `projection`, `normalize`, `stream_admission` | thread CPU | `handler_poll_cpu` |

No wall-clock row enters a thread-CPU account. The stage-clock wall rows
(`admit`, `route`, `buffer_merge`, `declared_stats_fold`, `encode`,
`encode_bloom`) are in no account: they are wall time, so they cannot be
subtracted from a CPU total. `encode` and `encode_bloom` run inside
`flush_encode_phase`, which the `flush_wall` account covers.

The `cpu_tasks` remainder is process CPU that no task row reads. The
`encode_job` remainder is the encode job's own code outside its nested rows
(writer construction and the push of each batch). The `handler` remainder is
handler CPU the replay does not repeat. The `cpu_tasks` and `encode_job`
accounts read the in-place CPU clock: in a build without stage-timing they are
printed, with their rows read as missing, marked `not evaluated`, and carry
no reconciliation problem. [cpu-partition.md](cpu-partition.md) has the
measured figures.

The check `stage_accounts_reconcile` fails when a named row is missing or has no
figure, when a row's clock differs from its account's, or when the printed
sum differs from the sum of the rows.

### Target size and byte budget

Each run reports five figures, in the text table's `target_bytes` line
and in the JSON, once each: `target_bytes` (the log router's
`IngestConfig::target_bytes`), `budget_limit_bytes` (the ceiling, `null` when
unlimited), `backstop_bytes` (the resolved per-buffer memory backstop),
`budget_peak_bytes` (the shared budget's highest in-flight estimate) and
`budget_sheds` (requests it shed). Two checks use them:
`budget_sheds_zero` fails when `budget_sheds` is above 0, and
`budget_peak_positive` fails when lines were stored and the peak is 0. A shed
request is a 429, so it also fails `http_failures_zero`.

`--target-bytes` applies to the log router only; the metrics and span routers
in the same server state keep `IngestConfig::default()`.

### Hooks the ingest path does not have

These rows are replayed rather than measured in place, or are not a clock
reading at all, because the code exposes no clock for them:

- Request decode, gzip inflate, projection, normalize and stream admission
  run in ravel-server's handler with no stage clock; the bench replays them.
  The handler's own CPU is read in place, by the bench's poll clock
  (`handler_poll_cpu`), and the `handler` account shows how much of it the
  replay rows cover.
- The content hash has an in-place CPU row, `content_hash_cpu`, inside
  `encode_job_cpu`; the replay row `content_hash` stays beside it.
- The bloom key, stream id and tenant hashes have no in-place clock: a clock
  read costs about as much as one of these hashes. The writer counts the bloom
  keys instead, and the replay times each hash over many calls between two
  clock reads. The per-flush tenant hash in the shard actor is not counted.
  Counting the bloom keys walks each block's staged keys inside the bloom
  section, so in a stage-timing build `enc_bloom_cpu`, `encode_bloom`,
  `encode_job_cpu` and process CPU include that walk. Its cost was not
  measured apart.
- The poll clock reads only the polling thread. Work a request future hands
  to another task or thread is read by that task's own row, or by none: the
  `cpu_tasks` remainder is what no row reads.
- With a write gate, the encode job runs on a blocking-pool thread, and its
  page jobs run on others; `page_tasks_cpu` reads only the page jobs that ran
  off the encode job's thread, and only their time inside the job.
- The in-place CPU rows are thread CPU. The wall stage-clock rows (`admit`
  to `encode_bloom`) are wall time.

## Checks

A repetition fails, and the bench exits 1, when any of these does not hold:

- every request got a success status;
- lines stored equal lines sent;
- distinct streams stored equal the streams the fixture's requests carry
  (5,000 for both shapes at the default size);
- the router has 4 shards and all 4 hold committed data;
- no fixture was built inside the timed window;
- every stage row above appears exactly once, and every row that has a
  source has samples. `declared_stats_fold` and `declared_stats_fold_cpu`
  may read zero samples without `--declare-typed-columns`, and
  `page_tasks_cpu` may read zero samples (the `cpu_tasks` check below reports
  it as not evaluated). With `--direct-decode`, `encode_row_sort_cpu` and
  `encode_pivot_cpu` may also read zero samples, because the encode job
  receives columnar pieces and runs no row pivot;
- rows per object are within the band. Each shape's default band is stated
  for the default flush settings from the size trigger's own estimate,
  which counts the record's stream attribute blob once per record plus body
  and attributes: about 850 estimated object bytes per row for cluster, so
  about 9,800 rows per size-triggered 8 MiB object, band 5,000 to 20,000;
  about 1.5 KB per row for grouped, so about 5,600 rows, band 2,000 to
  10,000. A run with `--flush-delay-ms` should pass its own band;
- distinct streams in every request are within the shape's band: 1,500 to
  1,800 for cluster, exactly 50 for grouped;
- every request carries exactly one `ResourceLogs` per distinct stream;
- mean records per `ResourceLogs` over the fixture are within the shape's
  band: at least 1 and below 2 for cluster, 40 for grouped;
- every `ResourceLogs` carries exactly the shape's resource attribute count:
  2 for cluster, 27 for grouped;
- the stage accounts reconcile (see Accounts);
- `direct_requests_match_mode`: with `--direct-decode`, direct-path requests
  equal requests sent; without it, they are 0;
- `direct_fallbacks_zero`: fallbacks are 0 under every reason, with or
  without `--direct-decode`. The bench's fixtures carry nothing the walker
  bails on; the test `a_forced_fallback_is_counted_under_structured_value_and_fails_the_check`
  sends one request with an array attribute value and pins that it counts
  under `structured_value` and fails this check.
- `cpu_tasks_remainder_in_band`: the five rows of the `cpu_tasks` account are
  all present, the four besides `page_tasks_cpu` with samples, their sum does not exceed process CPU, and the
  remainder is inside the shape's band, 0 to 0.5 µs per line for both shapes
  (source: [cpu-partition.md](cpu-partition.md), three repetitions per
  shape on an AMD EPYC 7R13 Processor, min times 0.88 rounded down and max
  times 1.12 rounded up to a 0.5 µs step). The bands were measured with
  strict mode, 32 clients, 2,000,000 lines, seed `0x4956`, no `--gzip`, no
  `--declare-typed-columns`, no `--direct-decode`, and no flush or write gate
  override (`--flush-delay-ms`, `--target-bytes`, `--max-ingest-buffer-bytes`,
  write permits, write inline floor); repetitions are not part of it. The
  server decodes OTLP/HTTP logs direct by default (`--logs-direct-decode`, on
  unless set to `false`), while the bench's default arm, which these bands
  are stated for, measures the row path. A run that differs in any of these
  skips only the band comparison, because the remainder is runtime and
  scheduler CPU that no task row reads and it moves with them. The other
  checks still run: a missing row (see below for `page_tasks_cpu`), a row not
  available, a task row without samples (`page_tasks_cpu` excepted), a missing
  `cpu_tasks` account, and a sum above process CPU or a remainder below zero
  fail the check. When none of them does, the check reports `not evaluated`
  and the detail names every setting that differs.
  `--cpu-remainder-band LO,HI` replaces the band and is evaluated whatever
  else the run changed, except on a run that could not have produced a page
  task. The check reports `not evaluated` and does not fail when the build
  lacks stage-timing, or when the shape has no band and no flag gave one. A
  run that could not have produced a page task has one of these reasons: fewer
  than two write permits (`max(1, cores / 2)` by default, so a 2 or 3 core host), a
  buffer memory backstop below the write gate's inline floor (a small
  `--max-ingest-buffer-bytes`), a `--target-bytes` below the floor (size
  triggered flushes all encode inline), or a set `--flush-delay-ms` (an
  age-sealed flush may stay under the floor). In this check, such a run is
  excused the `page_tasks_cpu` samples, the `page_tasks_cpu` row's presence
  and the band comparison, including a `--cpu-remainder-band` one;
  `stage_figures_once` still fails a report with no `page_tasks_cpu` row. The check still fails on
  another task row that is missing or has no samples, a row not available, a
  missing `cpu_tasks` account, or a sum above process CPU. When none of those
  holds, it reports `not evaluated` and the detail names the reason, followed
  by the differing settings when the run is also off the measured
  configuration.
  A page task takes a job only if it wins one from the flush thread, which
  drains the same queue, so a healthy run can leave `page_tasks_cpu` empty.
  The bench reads no count of split flushes or page jobs, so on a run that
  could have produced a page task, a present `page_tasks_cpu` row with no
  samples, and no other gap, is also `not evaluated`, with the detail
  `page_tasks_cpu has no samples: no page task won a job from the flush
  thread`, followed by the differing settings when the run is also off the
  measured configuration. On a run that could have produced a page task, a
  row missing from the report, another task row without samples or a sum
  above process CPU fails the check, and so does a remainder outside the band
  when the run is in the measured configuration or `--cpu-remainder-band`
  gave the band;
- `encode_job_rows_within_parent`: the 13 rows of the `encode_job` account are
  present and their sum does not exceed `encode_job_cpu`. It reports `not
  evaluated`, and does not fail, in a build without stage-timing;
- `blake3_callers_in_band`: `blake3_bloom_keys`, `blake3_stream_id` and
  `blake3_tenant_hash` are each present exactly once with a figure, and inside
  the bands registered on issue #5364 (comment 7999913319): 0.5 to 12 bloom
  calls per line, 1,500,000 to 1,800,000 stream id calls and 3,000 to 3,010
  tenant hash calls per repetition, 0.05 to 0.50 µs per line for the stream id
  hash, under 0.001 of process CPU for the tenant hash, and 0.25 to 1.0 µs per
  line for the three together. The bands hold for the cluster shape at the
  configuration `cpu_tasks_remainder_in_band` names. A run that differs from it
  still fails on a row missing, repeated or empty; otherwise the check reports
  `not evaluated` and names every setting that differs. In a build without
  stage-timing it is `not evaluated`.

A check that was not evaluated prints `n/e` in the text table and
`"evaluated": false` in the JSON, with the reason in its detail.

Process CPU per line has an expected band per shape, stated for the default
flags: 15.5 to 20.5 µs for cluster and 6.5 to 9 µs for grouped. Their source
is [band-2026-12-16.md](band-2026-12-16.md): nine repetitions per shape on
one x86_64 16 vCPU host at `28cbb01da` (CPU model AMD EPYC 9R14, inferred:
the run recorded none, see the report), measuring 17.81 to 17.95 for cluster
and 7.63 to 7.82 for grouped. Each band is the measured min times 0.88
rounded down and the measured max times 1.12 rounded up, to a 0.5 µs step,
so it leaves at least 12% on either side of its measured range; the test
`cpu_bands_follow_their_measured_ranges` checks the constants against that
rule. The bands cover the default flags on that CPU model only: `--gzip`,
`--declare-typed-columns` and `stage-timing` runs were not measured against
them, and the same code measured 23% to 24% less CPU per line on the 9R14 than on
an AMD EPYC 7R13, so a healthy tree can fail `--enforce-cpu-band` on
another model. The bench reads the model from `/proc/cpuinfo` and, under
`--enforce-cpu-band` on any other model or one it cannot read, prints one
note naming both; the check still runs. The summary names the shape and its band and says whether every
repetition fell inside it; `--enforce-cpu-band` makes that a check.

The bands this one replaced were 27 to 40 µs cluster and 11 to 16 µs grouped,
from the runs of 2026-12-07 on an x86_64 16 vCPU host: seven cluster runs
measured 33.17 to 35.66 and seven grouped runs 13.18 to 14.09, on a tree cut
before the three changes [results-2026-12-07.md](results-2026-12-07.md)
measures. With them, main at `8ae6b038f` measured 28.54 to 29.87 over nine
clean cluster runs on an AMD EPYC 7R13 host. On 2026-12-16, on an AMD EPYC
9R14 host, `8ae6b038f` measured 21.88 to 22.16 cluster and 8.34 to 8.70
grouped; most of the gap between the two days is the host, not the code. The
Cause section of [band-2026-12-16.md](band-2026-12-16.md) has the figures.

## Paired direct-decode comparison (`--paired`)

```sh
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --bench logs_ingest_cpu -- \
  --paired --rounds 7 --shape cluster [--gzip] [--expect FIGURE=LO,HI ...]
```

Issue #5224 (T6 of epic #5213). The fixture is built once. Each round first
reads the one-minute load average and waits, at most 10 minutes, while it is
above half of `nproc`, the load check of
[direct-decode-main-2026-12-15.md](direct-decode-main-2026-12-15.md); a round
that still starts above it fails the run. Then it runs both arms from that
fixture, each against a fresh store and gateway state, with every other flag
as given: off first in even rounds, on first in odd ones. Every repetition
check applies to every arm. It prints, per round, the load line, each arm's
process CPU per line, direct-path requests and fallbacks, and off minus on;
then the medians of each arm and the paired median and spread (min to max)
of off minus on, and the median of off minus on as a share of that round's
off.

After the rounds, a byte comparison: the same fixture rebuilt with each
record's observed time set to its event time, sent by one client in buffered
mode with the age flush at 600 s, once per arm, with the log router on a
clock pinned at one reading and a writer id source seeded with `0x5224`
(the `PinnedWriter` both arms share, as ravel-server's direct-decode
differential test builds its routers). The cluster records carry no observed
time otherwise, so the server stores each request's wall-clock ingest time
as its observed time and the two arms' objects differ. The writer ids, drawn
from OS entropy by default, reach the object bytes too (`ObjectIdentity`):
two off runs of the grouped shape with no pinned writer stored different
bytes. The blake3 hash of every stored data object is compared per shard.

Figures, each reported once on stderr (`figure` lines) and in the JSON's
`figures`:

| Figure | Meaning |
|---|---|
| `off_cpu_us_per_line`, `on_cpu_us_per_line` | median process CPU per line of each arm over the rounds |
| `saving_us_per_line` | median over the rounds of off minus on |
| `saving_min_us_per_line`, `saving_max_us_per_line` | the spread of off minus on |
| `saving_pct` | median over the rounds of off minus on as a percentage of that round's off |
| `object_hash_mismatches` | object hashes the byte comparison found in one arm only |
| `objects_compared` | objects the off arm stored in the byte comparison |

`object_hash_mismatches` is checked against 0 and `objects_compared` against
at least 1 on every run. Each `--expect` band is checked against the figure
of its name: present exactly once and inside the band, ends included. A
figure with no band prints `no band given`. The run exits 1 when any
repetition check, the load check or any band fails.

The tests in crates/ravel-bench/tests/logs_ingest_cpu.rs run the direct arm
small: `direct_decode_run_passes_every_check` (every check passes, lines and
streams equal the off run's, direct-path requests equal requests sent, no
fallbacks, object hashes equal to the off run's with one client for both
shapes), `the_off_arm_reports_no_direct_requests_and_no_fallbacks`, and the
forced fallback above.

## Per-change runs of 2026-12-07

[results-2026-12-07.md](results-2026-12-07.md) measures the cluster shape
with each of three landed encoder and merge changes reverted in turn (issue
#4975).
[identity-decode-2026-12-07.md](identity-decode-2026-12-07.md) measures the
cluster shape with and without the identity-body decode from the contiguous
slice (issue #4958); every run with that change fell below the cluster band's
27 µs floor of that day. The band was moved on 2026-12-16, see
[band-2026-12-16.md](band-2026-12-16.md).
[writer-order-flush-2026-12-11.md](writer-order-flush-2026-12-11.md)
measures the cluster shape with and without a row flush handing the writer
its rows already in the writer's order (issue #3853).

## Runs of 2026-12-07, both shapes

x86_64, 16 vCPU, 30 GB, `cargo bench` profile, 2,000,000 lines, strict mode,
32 clients, default seed. The two shapes ran interleaved from one binary, one
repetition per invocation, grouped first. The host is shared; the one-minute
load average before each run's timed window is given.

Expectation, written before the first cluster-shape run: 22 to 32 µs per line
for cluster against 13.5 for grouped, below the cluster's 34, with encode
still the largest stage at 14 to 20 µs, `encode_bloom` 5 to 8,
`request_decode` 2.5 to 3.5, `normalize` 1.5 to 2.5, `buffer_merge` 1.5 to
2.5, `projection` about 0.3, `stream_admission` 0.5 to 1.0, `put` 1.5 to 2.5,
and fewer rows per object than grouped.

The first set ran with the first published version of the bench. The re-run
ran with the version that prints the accounts, built with `--features
stage-timing`:

| Set | Run | Shape | CPU µs/line | Wall | Objects (rows/object) | Load average |
|---|---|---|---|---|---|---|
| first | 1 | grouped | 13.18 | 5.08 s | 344 (5,814) | 2.84 |
| first | 1 | cluster | 33.18 | 14.22 s | 198 (10,101) | 3.59 |
| first | 2 | grouped | 13.21 | 5.29 s | 343 (5,831) | 3.17 |
| first | 2 | cluster | 33.23 | 14.30 s | 198 (10,101) | 2.91 |
| first | 3 | grouped | 13.26 | 5.27 s | 344 (5,814) | 3.36 |
| first | 3 | cluster | 33.42 | 14.32 s | 198 (10,101) | 4.72 |
| first | `stage-timing` | grouped | 13.43 | 5.26 s | 344 (5,814) | 9.55 |
| first | `stage-timing` | cluster | 33.17 | 14.36 s | 198 (10,101) | 9.73 |
| re-run | 1 | grouped | 14.09 | 5.45 s | 345 (5,797) | 8.33 |
| re-run | 1 | cluster | 35.66 | 16.51 s | 197 (10,152) | 9.15 |
| re-run | 2 | grouped | 13.43 | 5.28 s | 344 (5,814) | 7.77 |
| re-run | 2 | cluster | 33.62 | 14.71 s | 198 (10,101) | 8.37 |
| re-run | 3 | grouped | 13.46 | 5.30 s | 343 (5,831) | 7.22 |
| re-run | 3 | cluster | 33.28 | 14.42 s | 198 (10,101) | 6.94 |

Every check passed in every run, and every run stored 2,000,000 lines over
5,000 streams. The re-run's medians, 13.46 for grouped and 33.62 for cluster,
are 1.9% and 1.2% above the medians of the first set's runs 1 to 3 (13.21 and
33.23). Its first pair ran at a load average
of 8 to 9 and is the slowest of either set: cluster at 35.66 is 7% above the
first set's median, grouped at 14.09 also 7%.

Stage figures, µs per line, copied from the re-run's median repetition of
each shape by process CPU (grouped run 3, cluster run 2). `encode` without
`encode_bloom` is the difference of the two rows above it:

| Stage | Clock | grouped | cluster | Difference | Ratio |
|---|---|---|---|---|---|
| `request_decode` | thread CPU | 0.941 | 3.611 | +2.670 | 3.8 |
| `projection` | thread CPU | 0.057 | 0.214 | +0.157 | 3.8 |
| `normalize` | thread CPU | 0.540 | 2.313 | +1.773 | 4.3 |
| `stream_admission` | thread CPU | 0.032 | 0.138 | +0.106 | 4.3 |
| `admit` | wall | 0.050 | 0.269 | +0.219 | 5.4 |
| `route` | wall | 0.093 | 0.087 | -0.006 | 0.9 |
| `buffer_merge` | wall | 0.683 | 1.571 | +0.888 | 2.3 |
| `flush_permit_wait` | wall | 0.000 | 0.000 | 0 | |
| `flush_resolve` | wall | 0.000 | 0.000 | 0 | |
| `encode` | wall | 8.533 | 18.080 | +9.547 | 2.1 |
| `encode_bloom` (inside `encode`) | wall | 3.409 | 5.258 | +1.849 | 1.5 |
| `encode` without `encode_bloom` | wall | 5.124 | 12.822 | +7.698 | 2.5 |
| `flush_encode_phase` | wall | 8.640 | 18.111 | +9.471 | 2.1 |
| `content_hash` | thread CPU | 0.020 | 0.021 | +0.001 | 1.1 |
| `put` | wall | 1.151 | 1.074 | -0.077 | 0.9 |
| `commit_build` | wall | 0.001 | 0.000 | -0.001 | |
| `commit_publish` | wall | 0.371 | 0.200 | -0.171 | 0.5 |
| `flush_total` | wall | 10.468 | 19.784 | +9.316 | 1.9 |
| process CPU | process CPU | 13.46 | 33.62 | +20.16 | 2.5 |

Against the first publication's stage table, every row moved by less than 4%
except these, all in rows below 1.2 µs per line: grouped `admit` +11% (0.045
to 0.050), grouped `route` +7% (0.087 to 0.093), grouped `put` +6% (1.087 to
1.151), grouped `content_hash` +5% (0.019 to 0.020), and `commit_publish`,
+25% for grouped (0.296 to 0.371) and -15% for cluster (0.236 to 0.200).

The accounts of the same two repetitions, as printed:

| `cpu` account | Clock | grouped | cluster |
|---|---|---|---|
| `request_decode` | thread CPU | 0.941 | 3.611 |
| `projection` | thread CPU | 0.057 | 0.214 |
| `normalize` | thread CPU | 0.540 | 2.313 |
| `stream_admission` | thread CPU | 0.032 | 0.138 |
| `content_hash` | thread CPU | 0.020 | 0.021 |
| sum | thread CPU | 1.590 | 6.297 |
| process CPU | process CPU | 13.459 | 33.616 |
| remainder | | 11.869 | 27.319 |

| `flush_wall` account | Clock | grouped | cluster |
|---|---|---|---|
| `flush_permit_wait` | wall | 0.000 | 0.000 |
| `flush_resolve` | wall | 0.000 | 0.000 |
| `flush_encode_phase` | wall | 8.640 | 18.111 |
| `put` | wall | 1.151 | 1.074 |
| `commit_build` | wall | 0.001 | 0.000 |
| `commit_publish` | wall | 0.371 | 0.200 |
| sum | wall | 10.163 | 19.385 |
| `flush_total` | wall | 10.468 | 19.784 |
| remainder | | 0.305 | 0.399 |

What remains unattributed under each account:

- `cpu`: 11.869 µs per line for grouped and 27.319 for cluster, 88% and 81%
  of process CPU. It is the CPU of everything that has no CPU clock: admit,
  route, the buffer merge, encode, the PUT and commit work, the HTTP handler
  around the replayed calls, freeing the decoded requests, the allocator and
  the runtime. The in-place hooks that cover part of it are wall clocks,
  which also count time spent waiting or descheduled, so subtracting them
  from a CPU total would mix clocks; the handler, freeing, allocator and
  runtime have no hook at all. The replay rows run on one thread after the
  timed window, so they estimate the in-place CPU of those calls rather than
  measure it, and the remainder carries that error too.
- `flush_wall`: 0.305 µs per line for grouped and 0.399 for cluster, 2.9% and
  2.0% of `flush_total`. It is flush wall time inside the envelope that falls
  in no phase: from the task's spawn to its first permit request, the floor
  check, the gaps between phases, and the acknowledgement fan-out. The flush
  path records no histogram for those intervals.

### Where the difference goes

Encode is the largest stage in both shapes, and its wall time grows by 9.5 µs
per line, of which `encode_bloom` is +1.8 and the rest of the writer and
batch build +7.7. Request decode (+2.7, thread CPU), normalize (+1.8, thread
CPU) and the buffer merge (+0.9, wall) follow. Routing, the content hash, the
PUT and the commit each change by less than 0.2 µs per line, because they run
per request or per object, not per attribute. Encode's figure is wall time on
the flush task; it is not subtracted from the CPU difference of 20.16.

The cluster shape changes more than records per stream, so this bench does
not isolate that one variable. Against grouped, it also carries 25 to 35
record attributes instead of 8, 2 resource attributes instead of 27, and
twice the wire bytes per line. Reading the rows by what each stage iterates
over:

- The stages that run once per `ResourceLogs` or per stream group grow when
  records per stream fall from 40 to about 1.2: `projection` (3.8x),
  `stream_admission` (4.3x) and `admit` (5.4x). There are 33 times more
  groups per request. Together they add about 0.48 µs per line. Their growth
  per line is well below 33x because the cost per group fell: in the grouped
  shape each group projects 27 resource attributes, in the cluster shape 2.
- `normalize` grows 4.3x. It computes a stream id per `ResourceLogs`, so part
  of its growth is the same per-group cost. Most of it follows the record
  attributes it copies: about 30 per record instead of 8.
- `request_decode` grows 3.8x and follows the wire bytes and key-values per
  record, not the grouping.
- `buffer_merge` grows 2.3x. It merges each request's records per stream
  into the shard's buffer, so it pays for both more groups and wider records.
- `encode` grows 2.1x, and both effects reach it. Rows per stream inside an
  object fall from about 40 (a grouped object spans about 12 requests, each
  bringing about 12 streams of 40 records to a shard) to about 8 (10,101
  rows over about 1,250 streams), so per-stream writer work is spread over
  fewer rows. But the grouped shape's per-stream work is the larger: its 27
  resource attributes sit in the stream blob, written once per stream per
  object. Meanwhile the record attributes written per row grow from 8 to 25
  to 35. This run cannot say which of the two dominates. `encode_bloom`
  grows less (1.5x) than the rest of the writer (2.5x).

A fixture with the cluster shape's attributes and the grouped shape's 40
records per stream would separate the two effects; this bench does not
build one.

### The expectation, against the run

Cluster ran at 33.17 to 33.42 µs per line in the first set and 33.28 to
35.66 in the re-run: above the pre-stated 22 to 32, and within 5% of the
cluster's 34 on either side, so the expectation that it would stay below 34
by a clear margin did not hold. Per stage, from the re-run's median
repetition:

- held: encode largest at 18.1 (14 to 20), `encode_bloom` 5.26 (5 to 8),
  `normalize` 2.31 (1.5 to 2.5), `buffer_merge` 1.57 (1.5 to 2.5);
- about right: `request_decode` 3.61, just above 2.5 to 3.5; `projection`
  0.21 against about 0.3;
- wrong: `stream_admission` 0.14, not 0.5 to 1.0; `put` stayed at 1.1, not
  1.5 to 2.5; rows per object rose from about 5,800 to 10,101 instead of
  falling, because the size trigger's estimate counts the stream attribute
  blob per row, and the grouped shape's 27 resource attributes outweigh the
  cluster shape's wider records. The grouped wire size was guessed at about
  420 bytes per line and measured 545.

### What the bench cannot see

Cluster's figure here sits close to the cluster's 34 µs, but that is not
evidence that the in-process run reproduces the cluster's costs. The fixture
was not tuned toward the number. This run leaves out costs that a deployed
server pays on every line:

- the network: socket reads, HTTP framing on a real connection, TLS, and the
  client side of the load generator;
- a long-running allocator: each repetition starts from a fresh process
  state, with no hours of fragmentation or arena growth behind it;
- real object-store PUTs: the store is a `MemoryStore`, with no HTTP client,
  request signing, retries or upload bodies;
- thread counts: 32 client tasks on 16 vCPU here, against the cluster's own
  worker and core counts and its concurrent background work (folds,
  compaction, other tenants).

Inside the process, the `cpu` account's remainder is the CPU the bench cannot
place in a stage: its only CPU clocks are the replays, and the in-place stage
hooks measure wall time.

## Run-form flush input (`logs_flush_runs`)

`logs_flush_runs` (crates/ravel-bench/benches/logs_flush_runs.rs, arms and
classification in crates/ravel-bench/benches/common/flush_runs.rs, issue
#3853) asks whether the L0 flush should hand the RLOG writer run-form input
(`RlogWriter::push_runs` with a `RunLogBatch`) instead of cells. It is a
bench-only prototype: no production code builds a run batch at ingest.

```sh
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --bench logs_flush_runs
# With the writer's section split (sort_group, column_build, bloom, ...)
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --features stage-timing \
  --bench logs_flush_runs
```

| Flag | Default | Meaning |
|---|---|---|
| `--flushes N` | 12 | cluster-shape flushes measured |
| `--bypass-flushes N` | 6 | flushes of each bypass shape, derived from the first N cluster flushes |
| `--rows-per-flush N` | 11,000 | a flush closes on the first whole request that takes the buffer to N rows |
| `--rounds N` | 12 | interleaved rounds; each arm runs on every flush once per round, in an order that rotates by round and flush |
| `--seed N` | 0x4956 | fixture seed |
| `--fuzz-seeds N` | 500 | random flushes byte-checked before the rounds |

The cluster fixture's requests are replayed in their original order through
the server's projection and normalization, and the records that route to
shard 0 of 4 are appended to one buffer, unsorted, as the shard actor
appends them. Each flush is encoded by five arms with the flush's writer
configuration (`IngestConfig::default()`, no indexed or key index field, no
clustering key), timed on the thread CPU clock:

- R: today's flush, `ColumnarLogBatch::try_from_rows` over the rows in
  arrival order, `RunLogBatch::from_cells` and `push_runs` (the body of
  `push_columnar`), finish.
- R-SORTED: R with the rows put in writer order first (stream id, then
  timestamp, ties in arrival order). A control: it separates what ordering
  changes from what run form changes.
- RUN-A: the cell batch built in writer order, then classified on its
  columns: in each stream's rows, at least 4 of them, every column present
  on all rows with one value moves into the run's constant set.
- RUN-B: the rows classified in writer order before any cell is built, so a
  run-form cell is never copied into the cell tier.
- RUN-B-CAP: RUN-B with ADR-3853 R6's starting set cap (256 distinct sets
  per 8,192 rows). A run whose set content is already held shares that set;
  a run whose content would be a new set past the cap stays cell-form.

The run arms intern set contents and each run column's values, as
`plan_runs` in ravel-logseg does: runs with the same constant columns and
values share one set, and the per-arm table reports both runs formed and
distinct sets per flush. A `set sharing` line reports, per cluster flush,
how many contents more than one run carries, the run columns, their
distinct values, and how many columns hold one value over every run.

Two bypass shapes test the case where nothing qualifies: `bypass-sparse`
splits each stream's rows into new streams of 2 rows, and `bypass-churn`
changes every attribute value per row (a boolean alternates over its
stream's rows instead, since it has only two values).

The bench stops with exit 1 before the rounds when the fixture cuts fewer
cluster flushes than `--bypass-flushes`. It exits 1 when an arm's object
differs from `push_columnar`'s on any flush, edge fixture or random flush;
when a flush's rows fall outside the target plus 1,000; when the cell-only
arms report runs, the run arms form none on the cluster shape or any on a
bypass shape, or RUN-A and RUN-B classify differently; when RUN-B-CAP holds
more distinct sets than its cap or forms fewer runs than sets; and when
RUN-B's runs and sets differ from the set sharing count. The test target
crates/ravel-bench/tests/logs_flush_runs.rs runs the byte checks small. The
verdict line applies the kill thresholds of
[run-form-flush-2026-12-11.md](run-form-flush-2026-12-11.md), which holds the
run of 2026-12-11.

## Run of 2026-12-07, first round (grouped shape only)

x86_64, 16 vCPU, 30 GB, `cargo bench` profile, three repetitions per row,
2,000,000 lines, strict mode, 32 clients, the grouped shape before it had a
name. Each repetition's one-minute load average before it started is given.

| Build and flags | CPU µs/line min / median / max | Load average |
|---|---|---|
| default | 13.48 / 13.55 / 13.62 | 12.26, 11.36, 11.65 |
| `--gzip` | 14.79 / 14.91 / 15.93 | 10.84, 10.30, 9.63 |
| `--declare-typed-columns` | 13.59 / 13.68 / 13.71 | 8.83, 8.20, 7.61 |
| `--features stage-timing` | 13.42 / 13.52 / 13.98 | 7.80, 7.42, 6.91 |

Every check passed in every repetition: 2,000,000 lines stored, 5,000
streams at 1,250 per shard, 343 to 346 objects at 5,780 to 5,831 rows each,
5.1 to 5.7 s of wall time per repetition. Encode was the largest stage, as
expected, but the total was below the 20 to 45 µs band stated then for both
shapes, which the band per shape under Checks replaces. That run also summed
stage rows across clocks and compared the sum with process CPU; the accounts
under What a run reports replace that comparison.
