# Logs ingest CPU per line, in process

`logs_ingest_cpu` (crates/ravel-bench/benches/logs_ingest_cpu.rs, issue
#4956, part of #3853) measures the process CPU the logs ingest path spends
per line, and splits it by stage as far as the existing instrumentation
allows. It changes no production behaviour. The harness, fixture and checks
live in crates/ravel-bench/benches/common/logs_ingest_cpu.rs; the test
target crates/ravel-bench/tests/logs_ingest_cpu.rs runs the same harness at
a small size under the gate.

## Running it

```sh
# Headline CPU per line, cluster request shape (stage-clock rows report n/a)
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --bench logs_ingest_cpu

# The first round's grouped shape
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --bench logs_ingest_cpu -- --shape grouped

# With the ingest crate's stage clocks compiled in
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --features stage-timing \
  --bench logs_ingest_cpu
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
| `--mode strict\|buffered` | strict | strict sends no ingest-mode header, the server default; buffered sends `buffered` and flushes at the end |
| `--rows-per-object-band LO,HI` | per shape: 5000,20000 cluster, 2000,10000 grouped | band for the rows-per-object check |
| `--replay-requests N` | 200 | requests the request-side replay times |
| `--enforce-cpu-band` | off | fail the run when CPU per line is outside 20 to 45 µs |

The bench prints the fixture's measured shape, then a text table per
repetition and a summary on stderr, and one JSON object on stdout. It exits 1
when any check fails in any repetition, and 2 on a bad argument.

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
indexed fields, no IPCrypt rules, and no admission or byte-budget limit. The
object store is a `MemoryStore`.

## What a run reports

The timed window starts after the fixture and the server state exist and
ends when every client has its response and `flush_all` has returned. Inside
it the bench reads the process CPU clock (user plus system, all threads)
and wall time. After it, the bench reads the commit records back: lines
stored are the sum of their `sample_count`, objects written are their count,
and streams are the distinct stream ids in the STREAM_DIR of every committed
data object, per shard and in total.

Each stage row names its source and clock:

| Stage | Source | Clock |
|---|---|---|
| `request_decode` | bench replay: gzip inflate when on, then `ExportLogsServiceRequest::decode` | thread CPU |
| `projection` | bench replay: `project_log_resolved_label_bytes` | thread CPU |
| `normalize` | bench replay: `normalize_logs_projected` | thread CPU |
| `stream_admission` | bench replay: `check_stream_creation_rate` and `admit_streams` | thread CPU |
| `admit` | stage clock `LogStage::Admit` | wall |
| `route` | stage clock `LogStage::Route`, channel-send wait included | wall |
| `buffer_merge` | stage clock `LogStage::Merge`, typed attribute column statistics fold included | wall |
| `declared_stats_fold` | not available | |
| `flush_permit_wait` | flush-phase histogram `PermitWait` | wall |
| `flush_resolve` | flush-phase histogram `Resolve` | wall |
| `flush_batch_build` | not available | |
| `encode` | stage clock `LogStage::Encode`: batch build and RLOG writer, content hash excluded | wall |
| `encode_bloom` | stage clock `LogStage::Bloom`, nested inside `encode` | wall |
| `encode_writer_sections` | not available | |
| `flush_encode_phase` | flush-phase histogram `Encode`: write-gate wait, encode and content hash | wall |
| `content_hash` | bench replay: blake3 over each stored data object | thread CPU |
| `put` | flush-phase histogram `DataPut` | wall |
| `commit_build` | flush-phase histogram `CommitBuild` | wall |
| `commit_publish` | flush-phase histogram `CommitPublish` | wall |
| `flush_total` | flush-phase histogram `Total`, the envelope of every flush phase | wall |

Stage-clock rows need `--features stage-timing` and read n/a without it.
Replay rows run after the timed window on one thread, over the first
`--replay-requests` requests (`request_decode` to `stream_admission`) or over
every stored object (`content_hash`), and divide by the lines they covered.
Every other row divides by lines sent. Wall-clock rows sum durations across
concurrent tasks, so they count waiting as well as work; `flush_encode_phase`
and `encode` overlap, `encode_bloom` sits inside `encode`, and `flush_total`
contains every flush row, so the rows do not add up to the CPU total.

### Hooks the ingest path does not have

These rows read n/a, or are replayed rather than measured in place, because
the code exposes no clock for them:

- Request decode, gzip inflate, projection, normalize and stream admission
  run in ravel-server's handler with no stage clock; the bench replays them.
- The typed attribute column statistics fold runs inside `LogStage::Merge`
  with no clock of its own, so `buffer_merge` cannot be split; compare runs
  with and without `--declare-typed-columns` instead.
- The flush batch build runs inside `LogStage::Encode` with no clock of its
  own.
- The ingest path finishes the writer with `finish_with_stats`, which returns
  no per-section encode split; only the compaction path's
  `finish_compacted_with_sections` does.
- The content hash runs inside the flush-phase `Encode` future and outside
  `LogStage::Encode`, with no clock of its own; the bench replays it.
- Every in-place clock is wall time, not CPU time.

## Checks

A repetition fails, and the bench exits 1, when any of these does not hold:

- every request got a success status;
- lines stored equal lines sent;
- distinct streams stored equal the streams the fixture's requests carry
  (5,000 for both shapes at the default size);
- the router has 4 shards and all 4 hold committed data;
- no fixture was built inside the timed window;
- every stage row above appears exactly once, and every row that has a
  source has samples;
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
  2 for cluster, 27 for grouped.

The pre-stated expectation for process CPU is 20 to 45 µs per line with the
encode stage largest. The summary says whether every repetition fell inside
it; `--enforce-cpu-band` makes that a check.

## Run of 2026-12-07, both shapes

x86_64, 16 vCPU, 30 GB, `cargo bench` profile, 2,000,000 lines, strict mode,
32 clients, default seed. The two shapes ran interleaved from one binary, one
repetition per invocation, grouped first. The host is shared; the one-minute
load average before each run is given.

Expectation, written before the first cluster-shape run: 22 to 32 µs per line
for cluster against 13.5 for grouped, below the cluster's 34, with encode
still the largest stage at 14 to 20 µs, `encode_bloom` 5 to 8,
`request_decode` 2.5 to 3.5, `normalize` 1.5 to 2.5, `buffer_merge` 1.5 to
2.5, `projection` about 0.3, `stream_admission` 0.5 to 1.0, `put` 1.5 to 2.5,
and fewer rows per object than grouped.

| Run | Shape | CPU µs/line | Wall | Objects (rows/object) | Load average |
|---|---|---|---|---|---|
| 1 | grouped | 13.18 | 5.08 s | 344 (5,814) | 2.84 |
| 1 | cluster | 33.18 | 14.22 s | 198 (10,101) | 3.59 |
| 2 | grouped | 13.21 | 5.29 s | 343 (5,831) | 3.17 |
| 2 | cluster | 33.23 | 14.30 s | 198 (10,101) | 2.91 |
| 3 | grouped | 13.26 | 5.27 s | 344 (5,814) | 3.36 |
| 3 | cluster | 33.42 | 14.32 s | 198 (10,101) | 4.72 |
| `stage-timing` | grouped | 13.43 | 5.26 s | 344 (5,814) | 9.55 |
| `stage-timing` | cluster | 33.17 | 14.36 s | 198 (10,101) | 9.73 |

Every check passed in every run, and every run stored 2,000,000 lines over
5,000 streams.

Stage figures, µs per line. The plain columns are the median of runs 1 to 3;
stage-clock rows come from the `stage-timing` pair:

| Stage | grouped | cluster | Difference | Ratio |
|---|---|---|---|---|
| `request_decode` | 0.961 | 3.551 | +2.590 | 3.7 |
| `projection` | 0.056 | 0.208 | +0.152 | 3.7 |
| `normalize` | 0.540 | 2.270 | +1.730 | 4.2 |
| `stream_admission` | 0.033 | 0.134 | +0.101 | 4.1 |
| `admit` (stage-timing) | 0.045 | 0.259 | +0.214 | 5.8 |
| `route` (stage-timing) | 0.087 | 0.087 | 0 | 1.0 |
| `buffer_merge` (stage-timing) | 0.661 | 1.607 | +0.946 | 2.4 |
| `encode` (stage-timing) | 8.488 | 17.789 | +9.301 | 2.1 |
| `encode_bloom` (stage-timing, inside `encode`) | 3.504 | 5.277 | +1.773 | 1.5 |
| `encode` without `encode_bloom` (stage-timing) | 4.984 | 12.512 | +7.528 | 2.5 |
| `flush_encode_phase` | 8.469 | 17.855 | +9.386 | 2.1 |
| `content_hash` | 0.019 | 0.021 | +0.002 | 1.1 |
| `put` | 1.087 | 1.097 | +0.010 | 1.0 |
| `commit_build` | 0.001 | 0.000 | -0.001 | |
| `commit_publish` | 0.296 | 0.236 | -0.060 | 0.8 |
| `flush_total` | 10.166 | 19.491 | +9.325 | 1.9 |
| process CPU | 13.21 | 33.23 | +20.02 | 2.5 |

The non-overlapping rows of the `stage-timing` pair (every row except
`encode_bloom`, `flush_encode_phase` and `flush_total`) sum to 12.25 µs per
line for grouped against 13.43 of process CPU, and to 27.38 for cluster
against 33.17. About 15.1 of the 19.7 µs difference lands in a stage row;
the other 4.6 has no row (see below).

### Where the difference goes

Encode is the largest stage in both shapes and takes nearly half the
difference: +9.3 µs per line, of which `encode_bloom` is +1.8 and the rest of
the writer and batch build +7.5. Request decode (+2.6), normalize (+1.7) and
the buffer merge (+0.9) follow. Routing, the content hash, the PUT and the
commit stay flat, because they run per request or per object, not per
attribute.

The cluster shape changes more than records per stream, so this bench does
not isolate that one variable. Against grouped, it also carries 25 to 35
record attributes instead of 8, 2 resource attributes instead of 27, and
twice the wire bytes per line. Reading the rows by what each stage iterates
over:

- The stages that run once per `ResourceLogs` or per stream group grow when
  records per stream fall from 40 to about 1.2: `projection` (3.7x),
  `stream_admission` (4.1x) and `admit` (5.8x). There are 33 times more
  groups per request. Together they add about 0.47 µs per line. Their growth
  per line is well below 33x because the cost per group fell: in the grouped
  shape each group projects 27 resource attributes, in the cluster shape 2.
- `normalize` grows 4.2x. It computes a stream id per `ResourceLogs`, so part
  of its growth is the same per-group cost. Most of it follows the record
  attributes it copies: about 30 per record instead of 8.
- `request_decode` grows 3.7x and follows the wire bytes and key-values per
  record, not the grouping.
- `buffer_merge` grows 2.4x. It merges each request's records per stream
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

Cluster ran at 33.2 µs per line, above the pre-stated 22 to 32 and within 3%
of the cluster's 34, so the expectation that it would stay below 34 by a
clear margin did not hold. Per stage:

- held: encode largest at 17.8 (14 to 20), `encode_bloom` 5.3 (5 to 8),
  `normalize` 2.27 (1.5 to 2.5), `buffer_merge` 1.61 (1.5 to 2.5);
- about right: `request_decode` 3.55, just above 2.5 to 3.5; `projection`
  0.21 against about 0.3;
- wrong: `stream_admission` 0.13, not 0.5 to 1.0; `put` stayed at 1.1, not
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

The 4.6 µs per line of cluster-shape CPU that lands in no stage row (1.2 for
grouped) is also unattributed: it sits outside every stage clock and replay
here, in the HTTP handler around the replayed calls, freeing the decoded
requests, allocator contention across threads, and runtime scheduling. The
bench cannot split it further.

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
expected, but the total was below the pre-stated 20 to 45 µs band, and the
non-overlapping stage rows summed to 12.3 to 12.8 µs per line against 13.4 to
14.0 µs of process CPU.
