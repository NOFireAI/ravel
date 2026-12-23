# BLAKE3 cost of the bloom key, stream id and tenant hashes (issue #5364)

[unattributed-sources.md](../profiling/unattributed-sources.md) found BLAKE3
leaves at 0.027 to 0.036 of process CPU on the logs ingest path, ruled out the
content hash of whole objects, and left three small-input callers: the bloom
key hash, the stream id hash and the tenant hash. A profile cannot split them,
because it keeps no caller for a BLAKE3 leaf. This run measures each one. It
changes no hash, no hash input and no stored byte.

## Stamp

| | |
|---|---|
| host | `ravel-fleet-amd64-4`, x86_64, 16 vCPU, MemTotal 32132556 kB, Linux 7.0.0-1014-aws |
| CPU model | AMD EPYC 9R14 (`/proc/cpuinfo`) |
| tree | the harness of this change as built for the run. The final commit differs from it in documentation, tests, the `blake3_tenant_hash` row's note, and that row's call count under `--direct-decode`, which this run did not use |
| base | `a0ce462c17f9e20a0d0ef1207d8398de38c1eb80` |
| toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09), `cargo bench` profile, `--features stage-timing` |
| flags | none: cluster shape, strict mode, 32 clients, 2,000,000 lines, seed `0x4956`, 3 repetitions, row path (`--direct-decode` off) |
| state | a fresh `MemoryStore` and server state per repetition; every repetition stored 2,000,000 lines in 198 objects and passed every check |
| date | 2026-12-23 |

```sh
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --features stage-timing --bench logs_ingest_cpu
```

The run started once the one-minute load average was below 1.0, with no other
build or test running in this checkout.

| Repetition | Load average before | Load average after | Process CPU, µs/line |
|---|---|---|---|
| 1 | 0.89 6.87 6.66 | 1.44 6.79 6.64 | 18.139 |
| 2 | 1.44 6.79 6.64 | 1.76 6.68 6.60 | 18.159 |
| 3 | 1.70 6.59 6.57 | 1.66 6.42 6.52 | 18.181 |

## Bands, registered before the run

| Figure | Band | Source | Measured, repetitions 1 to 3 | Result |
|---|---|---|---|---|
| stream id calls per repetition | 1,500,000 to 1,800,000 | issue #5364, comment 7999913319 | 1,648,177 in each | met |
| tenant hash calls per repetition | 3,000 to 3,010 | issue #5364, comment 7999913319 | 3,000 in each | met |
| bloom calls per line | 0.5 to 12 | issue #5364, comment 7999913319 | 3.525 in each | met |
| stream id CPU, µs per line | 0.05 to 0.50 | issue #5364, comment 7999913319 | 0.0928, 0.0930, 0.0927 | met |
| tenant hash share of process CPU | under 0.001 | issue #5364, comment 7999913319 | 0.0000073, 0.0000073, 0.0000074 | met |
| sum of the three, µs per line | 0.25 to 1.0 | issue #5364, comment 7999913319 | 0.4243, 0.4244, 0.4240 | met |

`blake3_callers_in_band` in crates/ravel-bench/benches/common/logs_ingest_cpu.rs
checks the same values on every stage-timing run at this configuration.

## Results

CPU is thread CPU. Share is the row over that repetition's process CPU.

| Repetition | Row | Calls | Input bytes | Bytes per call | ns per call | µs per line | Share of process CPU |
|---|---|---|---|---|---|---|---|
| 1 | `blake3_bloom_keys` | 7,050,322 | 193,741,312 | 27.5 | 94.0 | 0.331456 | 0.0182728 |
| 1 | `blake3_stream_id` | 1,648,177 | 104,650,354 | 63.5 | 112.5 | 0.092751 | 0.0051133 |
| 1 | `blake3_tenant_hash` | 3,000 | 81,000 | 27.0 | 88.8 | 0.000133 | 0.0000073 |
| 2 | `blake3_bloom_keys` | 7,050,530 | 193,744,553 | 27.5 | 94.0 | 0.331291 | 0.0182442 |
| 2 | `blake3_stream_id` | 1,648,177 | 104,650,354 | 63.5 | 112.8 | 0.092997 | 0.0051213 |
| 2 | `blake3_tenant_hash` | 3,000 | 81,000 | 27.0 | 88.7 | 0.000133 | 0.0000073 |
| 3 | `blake3_bloom_keys` | 7,050,089 | 193,736,738 | 27.5 | 93.9 | 0.331165 | 0.0182146 |
| 3 | `blake3_stream_id` | 1,648,177 | 104,650,354 | 63.5 | 112.5 | 0.092695 | 0.0050984 |
| 3 | `blake3_tenant_hash` | 3,000 | 81,000 | 27.0 | 89.3 | 0.000134 | 0.0000074 |

Repetition 1's stage table, as printed, with its check line:

```text
process CPU 18.14 µs/line | wall 4.44 µs/line (8.89 s)
stage                       µs/line      samples clock       source / note
request_decode                3.240       400000 thread_cpu  bench wrapper around a public call (replay): gzip inflate when on, then prost decode
projection                    0.164       400000 thread_cpu  bench wrapper around a public call (replay): project_log_resolved_label_bytes
normalize                     2.098       400000 thread_cpu  bench wrapper around a public call (replay): normalize_logs_projected
stream_admission              0.125       400000 thread_cpu  bench wrapper around a public call (replay): check_stream_creation_rate + admit_streams
handler_poll_cpu              7.600         3476 thread_cpu  bench poll clock around each request future: polls of the request future; one sample per poll
admit                         0.184         1000 wall        existing stage clock (stage-timing): router byte-budget charge
route                         0.090         1000 wall        existing stage clock (stage-timing): includes the channel-send wait
buffer_merge                  0.280         4000 wall        existing stage clock (stage-timing): excludes the declared-stats fold
buffer_merge_cpu              0.280         4000 thread_cpu  in-place CPU clock (stage-timing): nested in shard_actor_cpu
declared_stats_fold           0.000            0 wall        existing stage clock (stage-timing): typed attribute columns only; cut out of encode
declared_stats_fold_cpu       0.000            0 thread_cpu  in-place CPU clock (stage-timing): nested in encode_job_cpu; typed columns only
flush_permit_wait             0.000          198 wall        existing flush-phase histogram: flush share and permit wait
flush_resolve                 0.000          198 wall        existing flush-phase histogram: tenant config resolve
encode                        9.120          198 wall        existing stage clock (stage-timing): batch build + RLOG writer; hash and fold excluded
encode_bloom                  2.209          392 wall        existing stage clock (stage-timing): nested inside encode
flush_encode_phase            9.143          198 wall        existing flush-phase histogram: write-gate wait + encode + content hash
content_hash                  0.015          198 thread_cpu  bench wrapper around a public call (replay): blake3 over each stored data object
content_hash_cpu              0.015          198 thread_cpu  in-place CPU clock (stage-timing): nested in encode_job_cpu, blake3
blake3_bloom_keys             0.331      7050322 thread_cpu  bench wrapper around a public call (replay): bloom key hash, inside enc_bloom_cpu; samples are calls; 193741312 input bytes
blake3_stream_id              0.093      1648177 thread_cpu  bench wrapper around a public call (replay): stream id hash, inside normalize; samples are calls; 104650354 input bytes
blake3_tenant_hash            0.000         3000 thread_cpu  bench wrapper around a public call (replay): tenant hash, three per routed request; samples are calls; 81000 input bytes
put                           1.114          198 wall        existing flush-phase histogram: data object PUT, memory store
put_cpu                       0.860          198 thread_cpu  in-place CPU clock (stage-timing): nested in flush_task_cpu, every poll of the PUT
commit_build                  0.000          198 wall        existing flush-phase histogram: commit record + declared stamps
commit_build_cpu              0.000          198 thread_cpu  in-place CPU clock (stage-timing): nested in flush_task_cpu
commit_publish                0.323          198 wall        existing flush-phase histogram: commit record PUT
commit_publish_cpu            0.003          198 thread_cpu  in-place CPU clock (stage-timing): nested in flush_task_cpu, every poll of the PUT
flush_total                  10.626          198 wall        existing flush-phase histogram: flush task spawn to ack fan-out
shard_actor_cpu               0.291         3379 thread_cpu  in-place CPU clock (stage-timing): every poll of the shard actor task
flush_task_cpu                0.899          396 thread_cpu  in-place CPU clock (stage-timing): every poll of a flush task, encode job carved out
encode_job_cpu                9.130          198 thread_cpu  in-place CPU clock (stage-timing): the encode job closure, content hash included
page_tasks_cpu                0.132         1639 thread_cpu  in-place CPU clock (stage-timing): page encode jobs run off the encode job's thread
encode_row_sort_cpu           0.049          198 thread_cpu  in-place CPU clock (stage-timing): nested in encode_job_cpu
encode_pivot_cpu              2.778          198 thread_cpu  in-place CPU clock (stage-timing): nested in encode_job_cpu, row sort excluded
enc_sort_group_cpu            0.037          198 thread_cpu  in-place CPU clock (stage-timing): nested in encode_job_cpu, writer section
enc_column_build_cpu          1.163          198 thread_cpu  in-place CPU clock (stage-timing): nested in encode_job_cpu, writer section
enc_page_encode_cpu           2.302          198 thread_cpu  in-place CPU clock (stage-timing): nested in encode_job_cpu, writer section
enc_group_layout_cpu          0.228          198 thread_cpu  in-place CPU clock (stage-timing): nested in encode_job_cpu, writer section
enc_section_zstd_cpu          0.028          198 thread_cpu  in-place CPU clock (stage-timing): nested in encode_job_cpu, writer section
enc_bloom_cpu                 2.211          198 thread_cpu  in-place CPU clock (stage-timing): nested in encode_job_cpu, writer section
enc_postings_cpu              0.002          198 thread_cpu  in-place CPU clock (stage-timing): nested in encode_job_cpu, writer section
enc_skip_key_idx_cpu          0.001          198 thread_cpu  in-place CPU clock (stage-timing): nested in encode_job_cpu, writer section
enc_framing_cpu               0.054          198 thread_cpu  in-place CPU clock (stage-timing): nested in encode_job_cpu, writer section
check blake3_callers_in_band             ok   bloom 3.525 calls/line 0.3315 µs/line (share 0.01827), stream id 1648177 calls 0.0928 (0.00511), tenant hash 3000 calls 0.000133 (0.0000073), sum 0.4243 (0.02339)
```

## How each row is measured

- Bloom keys: the calls and token bytes are counted. Under `stage-timing` the
  RLOG writer reads `BloomBuilder::distinct_keys` just before each block's
  filter is built, and the flushes sum them. The CPU is a replay: 1,048,576
  calls of the same construction (8-byte seed, 4-byte column id, token) over
  synthetic tokens whose lengths are the recorded mean rounded down and up,
  15.5 bytes here, times the counted calls.
- Stream ids: one call per `ScopeLogs` sent, counted on the fixture. The replay
  hashes the real preimages: the records `normalize_logs_projected` returns
  carry them as `stream_attrs`, so ravel-otlp needed no change. It covers the
  first 200 requests of the 1,000; CPU and input bytes are their per-call means
  times the counted calls.
- Tenant hash: three calls per request, from reading `LogIngestRouter::write`;
  no counter confirms it. The replay hashes the bench tenant id 1,048,576
  times. The shard actor also hashes the tenant id in `flush_tenant`, which
  this row leaves out: one call for each of the 198 objects of a repetition, at
  about 89 ns, is about 0.018 ms of 36 s.

Limits:

- The replays run on one thread after the timed window, on data that is in
  cache or read in order. The run itself keeps up to 32 clients busy on 16
  vCPU. A hash can cost more there than the replay shows.
- The synthetic tokens keep the mean length, not the spread. BLAKE3 compresses
  64-byte blocks, so a token above 52 bytes takes a second compression, which
  tokens of the mean length do not show.
- Counting the bloom keys walks each block's staged keys inside the bloom
  section, so `enc_bloom_cpu` and process CPU carry that walk in a stage-timing
  build. Its cost was not measured apart.

## Against the profile

The BLAKE3 leaf share of 0.027 to 0.036 is 0.49 to 0.65 µs per line at this
run's process CPU. The three callers sum to 0.424 µs per line, a share of
0.0233 to 0.0234, and with `content_hash_cpu` (0.015 to 0.016 µs per line)
0.0242 to 0.0243. That is 0.065 to 0.067 µs per line under the low end of the profile's
range without the content hash, and about 0.05 with it. The replay limits above
could account for a gap in this direction; this run does not test that.

## Verdict

The rule, set before the run: a caller at or above 0.01 of process CPU gets a
follow-up ticket, one below does not.

| Caller | Share of process CPU, repetitions 1 to 3 | Follow-up ticket |
|---|---|---|
| bloom key hash | 0.0183, 0.0182, 0.0182 | yes |
| stream id hash | 0.0051, 0.0051, 0.0051 | no |
| tenant hash | 0.0000073, 0.0000073, 0.0000074 | no |

The bloom key hash is 0.15 of `enc_bloom_cpu` (0.331 of 2.21 to 2.22 µs per
line), so most of the bloom section is not hashing. Its input and output are
part of the stored filter: a ticket that changes either needs an ADR.

These figures are for the base in the stamp. Issue #5421 landed later: it
hashes a token of at most 64 bytes with one BLAKE3 call and adds a larger key
cache to the bloom builder, with the same stored bytes. Its figures are in
[bloom-front-cache-5421.md](bloom-front-cache-5421.md).
