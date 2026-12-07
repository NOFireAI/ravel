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
# Headline CPU per line (stage-clock rows report n/a)
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --bench logs_ingest_cpu

# With the ingest crate's stage clocks compiled in
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --features stage-timing \
  --bench logs_ingest_cpu
```

`cargo bench` builds with the release-derived `bench` profile. Flags go after
`--`, for example `-- --reps 5 --gzip`:

| Flag | Default | Meaning |
|---|---|---|
| `--lines N` | 2,000,000 | lines sent, rounded up to whole 2,000-line requests |
| `--clients N` | 32 | concurrent client tasks sending requests |
| `--reps N` | 3 | repetitions, each against a fresh store and server state |
| `--seed N` | 0x4956 | fixture seed |
| `--gzip` | off | gzip request bodies and send `content-encoding: gzip` |
| `--declare-typed-columns` | off | declare `http.status_code` (I64) and `k8s.pod.ready` (Bool) |
| `--flush-delay-ms N` | server default (2,000) | `max_flush_delay`; every other flush setting stays at the server default |
| `--mode strict\|buffered` | strict | strict sends no ingest-mode header, the server default; buffered sends `buffered` and flushes at the end |
| `--rows-per-object-band LO,HI` | 2000,10000 | band for the rows-per-object check |
| `--replay-requests N` | 200 | requests the request-side replay times |
| `--enforce-cpu-band` | off | fail the run when CPU per line is outside 20 to 45 µs |

The bench prints a text table per repetition and a summary on stderr, and one
JSON object on stdout. It exits 1 when any check fails in any repetition, and
2 on a bad argument.

## Workload

Built once, before any timer starts, from the seed alone:

- OTLP/HTTP protobuf `POST /v1/logs`, 2,000 records per request.
- 5,000 streams, 1,250 routed to each of the 4 shards. A stream is one
  resource and scope; the fixture computes each stream's id with the
  server's own normalization and `shard_for_log`, and picks identities until
  every shard holds exactly its share.
- 50 streams per request, 40 records each, so a stream recurs every 100
  requests.
- 38 attributes per line: 27 resource attributes (26 strings and the
  `k8s.pod.ready` bool), 3 scope attributes, and 8 record attributes (6
  strings that take one of 3 values per stream, plus `http.status_code` and
  `duration_ms` as integers).
- Bodies of 150 to 250 bytes of words drawn from a 3,000-word vocabulary,
  severity text from 5 values, event timestamps increasing across the run
  and inside each stream, ending 10 minutes before the fixture is built.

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
| `buffer_merge` | stage clock `LogStage::Merge`, declared-stats fold included | wall |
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
- The declared-stats fold runs inside `LogStage::Merge` with no clock of its
  own, so `buffer_merge` cannot be split; compare runs with and without
  `--declare-typed-columns` instead.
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
- distinct streams stored equal the 5,000 configured;
- the router has 4 shards and all 4 hold committed data;
- no fixture was built inside the timed window;
- every stage row above appears exactly once, and every row that has a
  source has samples;
- rows per object are within the band. The default band, 2,000 to 10,000,
  is stated for the default flush settings: an 8 MiB target over about 1.7
  KB of estimated object bytes per row is about 4,900 rows per
  size-triggered object. A run with `--flush-delay-ms` should pass its own
  band.

The pre-stated expectation for process CPU is 20 to 45 µs per line with the
encode stage largest. The summary says whether every repetition fell inside
it; `--enforce-cpu-band` makes that a check.

## Run of 2026-12-07

x86_64, 16 vCPU, 30 GB, `cargo bench` profile, three repetitions per row,
2,000,000 lines, strict mode, 32 clients. The host is shared; each
repetition's one-minute load average before it started is given.

| Build and flags | CPU µs/line min / median / max | Load average |
|---|---|---|
| default | 13.48 / 13.55 / 13.62 | 12.26, 11.36, 11.65 |
| `--gzip` | 14.79 / 14.91 / 15.93 | 10.84, 10.30, 9.63 |
| `--declare-typed-columns` | 13.59 / 13.68 / 13.71 | 8.83, 8.20, 7.61 |
| `--features stage-timing` | 13.42 / 13.52 / 13.98 | 7.80, 7.42, 6.91 |

Every check passed in every repetition: 2,000,000 lines stored, 5,000
streams at 1,250 per shard, 343 to 346 objects at 5,780 to 5,831 rows each,
5.1 to 5.7 s of wall time per repetition.

Median stage figures of the `stage-timing` run, µs per line:

| Stage | µs/line | Stage | µs/line |
|---|---|---|---|
| `request_decode` | 0.985 | `encode` | 8.645 |
| `projection` | 0.057 | `encode_bloom` (inside `encode`) | 3.585 |
| `normalize` | 0.547 | `flush_encode_phase` | 8.718 |
| `stream_admission` | 0.034 | `content_hash` | 0.019 |
| `admit` | 0.050 | `put` | 1.040 |
| `route` | 0.095 | `commit_build` | 0.001 |
| `buffer_merge` | 0.687 | `commit_publish` | 0.211 |
| `flush_permit_wait` | 0.000 | `flush_total` | 10.133 |
| `flush_resolve` | 0.000 | | |

Encode is the largest stage, as expected, but the total is below the
pre-stated 20 to 45 µs band. The shape checks held, and the
non-overlapping rows (every row except `encode_bloom`,
`flush_encode_phase` and `flush_total`) summed to 12.3 to 12.8 µs per line
against 13.4 to 14.0 µs of process CPU, so the timed window is not missing a
large cost. The band is the issue's estimate; what this in-process run
leaves out against a deployed server (HTTP framing and TLS on a socket, an
object-store client and network PUTs) is not measured here.
