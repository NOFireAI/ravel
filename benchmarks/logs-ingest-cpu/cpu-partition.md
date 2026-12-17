# Process CPU by task, logs ingest (issue #5195)

This run measures where the process CPU of the logs ingest bench goes, task
by task, with the in-place thread-CPU rows of `LogIngestRouter::stage_timing`
(`LogCpuStage`, landed in #5227) and a bench-side poll clock around each
request future. The question: do the five task rows (`handler_poll_cpu`,
`shard_actor_cpu`, `flush_task_cpu`, `encode_job_cpu`, `page_tasks_cpu`) add
up to process CPU, and what is left over?

## Host and command

| | |
|---|---|
| host | `ip-172-31-18-6`, Linux 7.0.0-1011-aws, x86_64, 16 vCPU, 32 GB |
| CPU model | AMD EPYC 7R13 Processor (`/proc/cpuinfo`, not the 9R14 of the CPU bands) |
| tree | `39cc405be230f1192f4181efc7cd2685d8fbf561`: the harness of this change with `ShapeBands::cpu_remainder_us_per_line` still `None`. The commit that sets the two bands changes no measured path |
| flags | default: strict mode, 32 clients, 2,000,000 lines, seed `0x4956`, 3 repetitions, no `--gzip`, no `--declare-typed-columns`, default flush settings |
| load average | 2.70 3.49 4.11 on the box before the first run; the one-minute load average at the start of each repetition was 6.25 to 19.56, which is largely this bench's own 32 clients on 16 vCPU; the box was not idle before the first run and other sessions on the host were not controlled |
| profile | `cargo bench` (release-like bench profile) |

Commands, in this order, all from the repository root:

```sh
cargo bench -p ravel-bench --features stage-timing --bench logs_ingest_cpu
cargo bench -p ravel-bench --features stage-timing --bench logs_ingest_cpu -- --shape grouped
cargo bench -p ravel-bench --bench logs_ingest_cpu
```

The raw JSON and tables stayed in the executor's `.gate-logs/` and are not
committed; the figures below are copied from them.

## Pre-registered figures

The pre-registration comment on #5195 was not readable from the executor (no
`gh` and no network route to the forge), so the only pre-registered figures
this file can name are the ones the task text carries:

| Figure | Pre-registered | Measured (min, median, max over 3) | Result |
|---|---|---|---|
| cluster `cpu_tasks` remainder, µs/line | not below 0, not above 2.7 (above 2.7 or below 0 is a miss) | 0.140, 0.169, 0.178 | held |
| grouped `cpu_tasks` remainder, µs/line | none available to this executor | 0.065, 0.069, 0.073 | no pre-registration to compare |
| `encode_job` rows within `encode_job_cpu` | rows sum at most the parent | remainders cluster 0.289 to 0.301, grouped 0.087 to 0.094, all positive | held |
| every task row has samples, `page_tasks_cpu` included | yes | all five rows, 3 of 3 repetitions, both shapes | held |

The process CPU bands of `band-2026-12-16.md` (cluster 15.5 to 20.5, grouped
6.5 to 9.0 µs/line) are stated for an AMD EPYC 9R14. This host is a 7R13, on
which the same code measures more: cluster 23.58 to 23.67 and grouped 10.79 to
10.85 µs/line with `stage-timing`, so the bench's summary prints OUTSIDE for
both. That is the host difference the band's own note describes, not a result
of this change, and `CLUSTER_EXPECTED_CPU_US_PER_LINE` is not touched here
(issue #4988 owns it): 17.97 is outside it too, as the task asked to be
reported.

## Median repetition, cluster shape

Repetition 2 of 3 (process CPU 23.67 µs/line, 1,000 requests, 198 objects,
10,101 rows/object, 2,000,000 lines stored, all checks ok). Figures are
µs per line sent unless the source is a replay, which divides by the lines it
covered (see the README).

| Row | µs/line | Samples | Source |
|---|---|---|---|
| `handler_poll_cpu` | 11.228 | 3,739 | bench poll clock |
| `shard_actor_cpu` | 0.460 | 3,477 | in-place CPU |
| `flush_task_cpu` | 1.006 | 396 | in-place CPU |
| `encode_job_cpu` | 10.597 | 198 | in-place CPU |
| `page_tasks_cpu` | 0.210 | 1,642 | in-place CPU |
| `buffer_merge_cpu` | 0.447 | 4,000 | in-place CPU |
| `encode_row_sort_cpu` | 0.065 | 198 | in-place CPU |
| `encode_pivot_cpu` | 3.151 | 198 | in-place CPU |
| `declared_stats_fold_cpu` | 0.000 | 0 | in-place CPU (no typed columns declared) |
| `content_hash_cpu` | 0.023 | 198 | in-place CPU |
| `put_cpu` | 0.954 | 198 | in-place CPU |
| `commit_build_cpu` | 0.000 | 198 | in-place CPU |
| `commit_publish_cpu` | 0.003 | 198 | in-place CPU |
| `enc_sort_group_cpu` | 0.036 | 198 | in-place CPU |
| `enc_column_build_cpu` | 1.336 | 198 | in-place CPU |
| `enc_page_encode_cpu` | 2.810 | 198 | in-place CPU |
| `enc_group_layout_cpu` | 0.267 | 198 | in-place CPU |
| `enc_section_zstd_cpu` | 0.036 | 198 | in-place CPU |
| `enc_bloom_cpu` | 2.500 | 198 | in-place CPU |
| `enc_postings_cpu` | 0.003 | 198 | in-place CPU |
| `enc_skip_key_idx_cpu` | 0.001 | 198 | in-place CPU |
| `enc_framing_cpu` | 0.071 | 198 | in-place CPU |
| `request_decode` | 3.651 | 400,000 | replay |
| `projection` | 0.215 | 400,000 | replay |
| `normalize` | 2.310 | 400,000 | replay |
| `stream_admission` | 0.135 | 400,000 | replay |
| `content_hash` | 0.023 | 198 | replay |

The wall rows of that repetition (`admit` 0.283, `route` 0.088,
`buffer_merge` 0.448, `declared_stats_fold` 0 with 0 samples, `encode`
10.585, `encode_bloom` 2.499, `flush_encode_phase` 10.616, `put` 1.151,
`commit_build` 0.000, `commit_publish` 0.281, `flush_total` 12.102) are in
the same table and are not CPU.

### Accounts, cluster median repetition

| Account | Sum of its rows | Total | Remainder |
|---|---|---|---|
| `cpu` (replay rows against process CPU) | 6.334 | 23.670 | 17.336 |
| `flush_wall` | 12.048 | 12.102 | 0.054 |
| `cpu_tasks` (the five task rows against process CPU) | 23.501 | 23.670 | **0.169** |
| `encode_job` (13 nested rows against `encode_job_cpu`) | 10.299 | 10.597 | 0.298 |
| `handler` (the four replay rows against `handler_poll_cpu`) | 6.311 | 11.228 | 4.917 |

`cpu_tasks` remainder over the three cluster repetitions: 0.140, 0.169 and
0.178 µs/line, 0.6% to 0.8% of process CPU.

## Grouped shape, three repetitions

Process CPU 10.837, 10.850 and 10.792 µs/line; median repetition 1 (10.837).

| Account | Sum of its rows | Total | Remainder |
|---|---|---|---|
| `cpu_tasks` | 10.768 | 10.837 | 0.069 |
| `encode_job` | 6.826 | 6.916 | 0.090 |
| `handler` | 1.593 | 2.723 | 1.130 |

`cpu_tasks` remainders of the three repetitions: 0.069, 0.065, 0.073.
`page_tasks_cpu` read 0.079 µs/line over 433 samples in repetition 1.

## Bands set

`cpu_tasks_remainder_in_band` has a band per shape in `ShapeBands`
(`cpu_remainder_us_per_line`), overridden by `--cpu-remainder-band LO,HI`.
Both were set from the measurements above by the rule of the process CPU
bands: measured min times 0.88 rounded down and measured max times 1.12
rounded up, to a 0.5 µs step.

| Shape | Measured (min, max) | Rule | Band | Source of the measured range |
|---|---|---|---|---|
| cluster | 0.140, 0.178 | 0.1232 down to 0.0; 0.1994 up to 0.5 | 0.0 to 0.5 | cluster table above, three repetitions, AMD EPYC 7R13 Processor |
| grouped | 0.065, 0.073 | 0.0572 down to 0.0; 0.0818 up to 0.5 | 0.0 to 0.5 | grouped table above, three repetitions, AMD EPYC 7R13 Processor |

Three repetitions per shape is fewer than the nine of the process CPU bands,
and one host. The bands name their CPU model
(`CPU_REMAINDER_BAND_MODEL`); the bench prints a note when it checks the
remainder against a shape band on another model. A lower bound of 0.0 also
rejects a negative remainder. The test
`cpu_remainder_bands_follow_their_measured_ranges` checks the constants
against the rule.

## What remains unowned

- The `cpu_tasks` remainder, 0.169 µs/line cluster and 0.069 grouped: process
  CPU the five task rows do not read. By the design recorded in ADR-0104's
  thread-CPU amendment it holds the runtime's own threads and scheduler code
  outside any task poll, the allocator's background thread, the bench's main
  thread, the write gate's code around each encode job and page job, and the
  clock reads that sit outside the windows they open. This run does not
  split it further.
- Inside `handler_poll_cpu`, the part the four replay rows do not cover:
  4.917 µs/line cluster and 1.130 grouped. It is the handler and router work
  that the replay does not repeat (the axum request path, the router write
  and ack-wait setup, response building). It is the largest unexplained row
  of the partition; the `cpu_tasks` account does not need it split, because
  `handler_poll_cpu` is itself a term of that account.
- Inside `encode_job_cpu`: 0.298 µs/line cluster and 0.090 grouped, the
  writer's construction and the push of each batch, which sit in no nested
  stage by the amendment.
- `flush_task_cpu` and `shard_actor_cpu` have nested rows (`put_cpu`,
  `commit_build_cpu`, `commit_publish_cpu`, `buffer_merge_cpu`), which are
  not summed against them by any account; `put_cpu` is 0.954 of the
  cluster's 1.006 µs/line `flush_task_cpu`.
- CPU on a blocking-pool thread outside the encode job's two clock reads, a
  refused or abandoned encode, and the page tasks' own code around each job
  are in no stage (ADR-0104 amendment, "CPU in no stage"). A strict run with
  no failures has no refused or abandoned encode; the other two are inside
  the remainder above.

## stage-timing against the default build

The cluster shape, three repetitions each, same host, same fixture, the
default build run after the stage-timing one:

| Build | Process CPU µs/line, min, median, max |
|---|---|
| `--features stage-timing` | 23.58, 23.67, 23.67 |
| default | 23.82, 23.86, 23.93 |

The stage-timing build measured 0.8% less at the median (23.67 against
23.86). The runs were sequential, not interleaved, and the three
repetitions of each build span 0.09 and 0.11 µs/line, so this figure shows no
overhead from the clock reads larger than the spread between the runs; it
does not show the overhead is zero. The `cpu_tasks` account of the default
build is not evaluated (the in-place rows read not available there) and
`handler_poll_cpu` is measured in both builds: 11.228 µs/line in the
stage-timing median repetition and 11.310 to 11.377 in the three default
runs, whose `handler` remainders are 4.892 to 5.021.

## Checks of this run

All repetitions of both shapes passed every check. In the stage-timing runs
`encode_job_rows_within_parent` was evaluated and held;
`cpu_tasks_remainder_in_band` reported not evaluated because no band existed
yet (it does now). The default build reported both new checks not evaluated,
with the reason `build with --features stage-timing`.
