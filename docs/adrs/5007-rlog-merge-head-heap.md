# ADR-5007: the RLOG merge picks its next row from a heap, not a scan of every input

Status: Accepted (2026-12-10). Epic #5007, from finding #5003. The number is
the epic issue number. This ADR changes no persistent format and no merge
output byte. It changes how the logs compaction merge finds its next row, so
that its cost per row stops growing with the bucket's input count.

Amends: none

## Context

In the searchbench 1B load (#4994), `maintain compact-tenant` was 10,685.7 s
of a 13,603.8 s load. Wall time per shard bucket, from the compaction output
(epic #5007 body):

| run | shard | inputs | records | µs/row |
|---|---|---|---|---|
| 100M | 1 | 162 | 44,161,325 | 2.82 |
| 1B | 3 | 401 | 16,532,534 | 4.44 |
| 1B | 7 | 801 | 89,370,113 | 7.86 |
| 1B | 5 | 1,478 | 318,767,262 | 11.80 |
| 1B | 1 | 1,601 | 428,637,901 | 12.76 |

**Controlled Stage 0 measurement** (2026-12-10, box `i-0012c6f122ba66b8a`,
main 560809fee, m8gd.4xlarge, S3 us-east-1):
- **Setup.** One 100,000,000-row slice of the same corpus, loaded twice into
  a scratch bucket and compacted under `perf record -F 499`:
  - `profa` at the loader defaults;
  - `profb` with `--target-bytes 1 --batch-rows 62500`, which writes 1,604
    inputs per shard bucket.
- **Result.** Each shard holds the same rows in both tenants. The input count rises about 11×, so rows per input fall by the same factor. Every bucket merged in resident mode.

| tenant | shard | streams | inputs | records | wall | µs/row |
|---|---|---|---|---|---|---|
| profa | 1 | 1 | 162 | 44,161,325 | 130 s | 2.94 |
| profb | 1 | 1 | 1,604 | 44,161,325 | 608 s | 13.76 |
| profa | 5 | 3 | 140 | 30,669,629 | 91 s | 2.98 |
| profb | 5 | 3 | 1,604 | 30,669,629 | 580 s | 18.91 |

Shard 1 at 1,604 inputs (13.76 µs/row) reproduces the 1B run's shard 1 at 1,601 inputs (12.76 µs/row).

**Where the time goes.** With 1,604 inputs, 84% of CPU self time is in two
merge loops: `run_stream_pass` (51.3%) and `cursor_merge_one_stream` (32.6%).
By source line:
- 38.9% is attributed to `int_macros.rs:3213`, the standard library's integer-method source. The head key's `div_euclid` call inlines from there; perf's line attribution does not separate it further;
- 17.5% is `HeldBlocks::peek` (crates/ravel-maintain/src/rlog.rs:5395);
- 5.6% and 4.7% are the head-pick comparisons at rlog.rs:8345 and :5702.

With 140 inputs, the same loops are 21.8%.

**The cause.** For every output row, each merge loop scans every input head,
computing `(ts.div_euclid(width_ns), input_index)` and keeping the least:
- `run_stream_pass`, rlog.rs:5695-5706;
- `merge_cursor_batch`, rlog.rs:8343-8350.

The `Overlap` admission frontier rescans the open cursors the same way
(rlog.rs:8228-8232). The work per row is linear in the number of inputs.

That order is a contract. Records leave the merge in `(stream, ts bucket,
input index)` order, with the input-index tie-break making it total and
deterministic (rlog.rs:8331-8340; ADR-0032, a deterministic k-way merge whose
bytes do not depend on concurrency; ADR-3853 S2). Any change must reproduce it
exactly.

## Decision

1. **A min-heap of heads.** Each merge loop keeps its live heads in a binary
   min-heap keyed by `(ts.div_euclid(width_ns), input_index)`.
   - The key is computed once, when a head's next row becomes visible: after
     a refill or an emit.
   - Taking the next row is a pop. Refilling the winner and pushing its new
     key is O(log k).
   - Because `input_index` is unique per head, the heap's minimum is the same
     row the linear scan picks. The output is byte-identical.
2. **The frontier comes from the heap.** The `Overlap` admission frontier is
   the heap's minimum bucket, read in O(1), instead of a scan of the open
   cursors.
3. **Both loops, and only the selection.** The change covers
   `run_stream_pass` and `merge_cursor_batch`. Refill, decode, rebuild, part
   sizing and the record-count conservation gate are untouched. An exhausted
   head leaves the heap. A head whose next row belongs to a later stream stays
   out until its stream's pass, exactly as `peek` returns `None` today. A
   head whose next row belongs to an earlier stream, which means that
   stream's rows were not all emitted, still fails the pass with the same
   invariant error `peek` raises today.
4. **A pinned order.** A test builds merges over inputs with heavy timestamp
   overlap, ties, equal buckets and empty inputs, and compares the output rows
   and part bytes of the heap merge with the linear-scan merge it replaces.
   The linear scan is kept as a test-only reference.

```mermaid
flowchart LR
  subgraph today["today: O(k) per row"]
    A["every head: peek ts, div_euclid, compare"] --> B["least (bucket, input)"]
  end
  subgraph heap["decision: O(log k) per row"]
    C["heap min (bucket, input)"] --> D["emit row"]
    D --> E["refill winner, compute key once, push"]
    E --> C
  end
```

## Rejected alternatives

1. **Run more buckets at once (`--bucket-concurrency`).**
   - Buckets are already independent (services/ravel-cli/src/maintain.rs
     `run_bucket_walk`).
   - It splits the 20 GiB merge budget N ways, and it does nothing for one
     hot bucket. Shard 1's 5,470 s bucket stays one task.
   - It is the right setting once rows are spread, which ADR-5008 does for
     the benchmark, but it does not remove the per-row growth.
     (Narrowed: see the bucket concurrency amendment below.)
2. **Parallelize within one bucket** (decode, rebuild and encode on separate
   tasks, or the two-level merge for resident single-stream buckets).
   - It hides the O(k) cost behind more cores rather than removing it. At
     1,604 inputs, the selection's own source lines (the division, `peek`
     and the two comparisons) hold about 67% of CPU samples; decode, rebuild
     and encode hold a few percent each.
   - Worth measuring again after this change, against a profile with the
     selection gone.
3. **Keep the scan and drop `div_euclid` when `width_ns` is 1.** It removes
   the 38.9% division cost on unkeyed buckets. It keeps the scan linear in k,
   and keyed buckets keep the division.
4. **A loser tree instead of a binary heap.** It makes fewer comparisons per
   pop, but needs more code. A heap reaches O(log k), and the measured gap is
   linear against logarithmic. The two are interchangeable behind the same
   selection function if a later profile shows a difference.

## Consequences

Pre-registered for the re-measure (task T2: same box type, slice and flags).
Each band would count as a miss outside it.

| figure | today | predicted band |
|---|---|---|
| profb shard 1 µs/row (1,604 inputs) | 13.76 | 2.0 to 4.5, predicted |
| profb shard 5 µs/row (1,604 inputs) | 18.91 | 2.0 to 4.5, predicted |
| profa shard 1 µs/row (162 inputs) | 2.94 | 1.8 to 3.2, predicted |
| profb/profa µs/row ratio, shard 1 | 4.7 | 0.9 to 1.6, predicted |
| merge-loop self time at 1,604 inputs | 84% | under 20%, predicted |
| compacted output vs pre-change | | byte-identical parts, predicted |

- **1B compaction.** Shard 1's 428.6M-row bucket is predicted at 3 to
  4.5 µs/row, so 1,300 to 1,950 s instead of 5,470 s. With ADR-5008's spread
  and `--bucket-concurrency 8`, the 1B compaction phase is then bounded by
  the largest bucket rather than by the sum of buckets. (Narrowed: see the
  bucket concurrency amendment below.)
- **Memory.** The heap holds one `(i64, usize, usize)` per open head: a few
  tens of kilobytes at 1,604 inputs.

## Task decomposition

| ID | Title | Crates | Acceptance test | Risk | Deps |
|---|---|---|---|---|---|
| T1 | Heap head selection in both RLOG merge loops | ravel-maintain (rlog.rs, tests), crates/ravel-bench (overlapping-input generator option for `rlog_compaction_profile`) | `ravel-maintain` test `heap_merge_output_identical_to_scan_merge`: output rows and part bytes equal to the test-only linear-scan reference over overlapping, tied, equal-bucket and empty inputs at k = 1, 2, 64 and 1,024. Plus a key-count test: no head key is recomputed for each emitted row (it counts key computations, not heap comparisons; cost per row against input count is pinned by T2) | high | none |
| T2 | Re-measure profa and profb on the box | operator, AWS | The Consequences bands. For the byte-identical row: load once, copy the tenant's L0 objects to a second scratch bucket before any compaction, compact one copy with the pre-change binary and one with the new, and compare the L1 parts' bytes. | low | T1 |

T1 is high risk: compaction writes the objects that replace L0 data. It rides
alone in its wave and dispatches at `effort: high`.

## Amendment (2026-12-15): eight buckets at once do not fit the merge budget on the 1B corpus

<!-- amendment-applies: sections="Consequences|Rejected alternatives" pointer="bucket concurrency amendment" -->

The Consequences section expected that, with ADR-5008's spread and
`--bucket-concurrency 8`, the 1B compaction phase is bounded by the largest
bucket and not by the sum of buckets. Issue #5187 measured otherwise. The
decision itself, the heap of heads, is unchanged.

What was measured, on m8gd.4xlarge with S3 in us-east-1. Every figure below
is from the result comment of 2026-12-15 on issue #5187.

- Run searchbench-20261214T165301Z-25049-9034, main 4a7fb7c74, at
  `--bucket-concurrency 1`. The pass took 2,723 s for eight buckets with 0.93
  of 16 cores busy. The buckets hold 401 or 801 inputs and 78,913,082 to
  181,653,437 records each. The compared bytes ran from 2,710,209,414 to
  4,042,516,457 with `hot_streams` 0 on all eight buckets, so every bucket
  merged in resident mode. The walls of shards 1, 3 and 6 were 212.2, 217.1
  and 216.2 s, and part PUT latency summed over shard 1 was 16.9 s.
- Run searchbench-20261215T071148Z-34982-18677, the same commit, at
  `--bucket-concurrency 3`. The three 401-input buckets compacted with
  36, 38 and 35 parts for shards 1, 3 and 6, the same counts as at 1. Shard 3
  was resident with no hot stream, and shards 1 and 6 were resident with two
  hot streams each. Their walls were 286.9, 287.6 and 285.2 s. Process CPU
  was 597.9 core-seconds for the pass, and part PUT latency summed over shard
  1 was 93.7 s. The five 801-input buckets were refused with
  `MergeCursorBudgetExceeded`. Nothing was published for them and their L0
  inputs stayed live. Each of those buckets holds one stream whose cursors
  needed 7,161,308,010 to 7,167,732,927 bytes.

Why 8 does not fit. `compact-tenant` calls `per_bucket_config`
(services/ravel-cli/src/maintain.rs:1647) for each bucket. It divides the
cursor budget by the bucket concurrency only when the base budget equals the
default (`DEFAULT_MERGE_CURSOR_BUDGET_BYTES`, 20 GiB, crates/ravel-maintain/
src/config.rs:1730; the test is at maintain.rs:1651) and then sets the bucket's
resident ceiling to its own budget (maintain.rs:1655). With the default
budget each of N buckets gets 20 GiB / N as budget and ceiling. No
`compact-tenant` flag sets the cursor budget today (superseded by the 2026-12-16 flag amendment below): `build_compactor_config`
builds its config from `CompactorConfig::default()` (maintain.rs:503 to 519),
`ScratchArgs::options` passes `merge_resident_ceiling_bytes: None`
(services/ravel-cli/src/main.rs:2401), and the only non-test caller of
`per_bucket_config` is the bucket walk (maintain.rs:1993). So the default
branch is the only one an operator can reach, and the divided figures in the
table are the only states `compact-tenant --bucket-concurrency N` can be in.
The other branch, a budget away from the default given to each bucket
undivided so that N buckets hold N times it together
(`merge_cursor_budget_total_bytes`, maintain.rs:1666), is reached only by
tests. The table is for the default budget.

A bucket merges in resident mode only when its raw row groups, the pass floor
and the cursor charge of the streams left on cursors fit the ceiling
(`plan_merge_with`, crates/ravel-maintain/src/rlog.rs:5064; the resident
sum is computed at rlog.rs:5222, and the test is that sum within the ceiling
and the budget left for hot streams above zero, rlog.rs:5224). The pass floor is `rlog_memory_target_bytes`
(config.rs:2948, passed as `floor` at rlog.rs:2095), the derived L1 part
memory target. A bucket that cannot merge resident is tried fetch-per-pass
next (rlog.rs:5230 to 5238), and only when that fails too does it take cursor
mode (rlog.rs:5240).

| N | ceiling per bucket, bytes | outcome on this corpus |
|---|---|---|
| 1 | 21,474,836,480 | all eight resident, no hot stream (measured, run at 1) |
| 3 | 7,158,278,826 | the five 801-input buckets refused (measured, run at 3) |
| 8 | 2,684,354,560 | 20 GiB / 8; not measured. At 3 the 801-input buckets were refused, and a smaller ceiling is not expected to admit what a larger one refused (an expectation, not shown: a bucket's charge for a hot stream is capped by the budget, rlog.rs:5181 and 5182, so it can fall as the budget does). Cursor mode alone would be refused at 8, because those cursors needed 7,161,308,010 to 7,167,732,927 bytes at 3 against a budget of 2,684,354,560 (rlog.rs:8190); whether resident or fetch-per-pass is tried first and fails at 8 for these buckets is not established |

The pass floor is not fixed. `derive_l1_part_memory_target`
(config.rs:1334) takes the smallest of `memory_budget / 8 / concurrent_merges`
(config.rs:1340), the claim-lease cap of 1,572,864,000 bytes
(`claim_lease_max_part_bytes`, config.rs:1271, at the 300 s lease)
and 8 GiB, then lifts it to 256 MiB. `build_compactor_config`
(maintain.rs:536 to 547) passes it the host budget less the cursor budget
total, and `compact-tenant` passes the bucket concurrency as
`concurrent_merges` (maintain.rs:1431 to 1440). The runs printed a memory
budget of 42,575,925,248 bytes on the 64 GiB box. At 1 and 3 the share is
above the lease cap, so the cap of 1,572,864,000 bound. At 8 the share is
42,575,925,248 / 8 / 8 = 665,248,832 bytes, under the cap, so the floor is
665,248,832 and not 1,572,864,000. The pass floor of 1,572,864,000 seen at 1
and 3 therefore does not carry over to 8, and no claim is made here about
whether any bucket has a resident plan at 8. For the smallest bucket, whose
raw row groups are 2,710,209,414 less 1,572,864,000 = 1,137,345,414 bytes, the
resident sum with no hot stream is 1,137,345,414 + 665,248,832 =
1,802,594,246 bytes against the ceiling of 2,684,354,560. Whether the three
401-input buckets run resident at 8 was not measured. The part target falls
to about 0.67 GB at 8, so the parts differ from a run at 1.

What replaces the expectation. On this corpus the compaction phase is
bounded by the sum of the bucket walls, divided by the number of buckets the
memory budget admits at once, times the slowdown of running side by side.
The slowdown measured at 3 was 1.32 to 1.35 on resident merges (walls of
286.9, 287.6 and 285.2 s at 3 against 212.2, 217.1 and 216.2 s at 1). Process
CPU was 597.9 core-seconds for the pass at 3, and the added time sits inside
part PUTs (93.7 s against 16.9 s summed over shard 1). The default split
does not leave the 801-input buckets a budget at 3, where five buckets were
refused, and an operator cannot change that today because no flag sets the
cursor budget (superseded by the 2026-12-16 flag amendment below). Issue #5187 plans a `compact-tenant` flag for it (task T1 of
the plan posted there) and the measurement that chooses the setting and the
budget for the benchmark; this ADR does not predict it.

Rejected alternative 1 said bucket concurrency "is the right setting once
rows are spread". That holds only together with a cursor budget sized to the
corpus, which needs the flag above first.

## Amendment (2026-12-16): `compact-tenant --merge-cursor-budget-bytes` sets the cursor budget (issue #5187)

<!-- amendment-supersedes: phrase="flag sets the cursor budget today" pointer="2026-12-16 flag amendment" -->
<!-- amendment-supersedes: phrase="no flag sets the" pointer="2026-12-16 flag amendment" -->

The 2026-12-15 amendment says no flag sets the cursor budget. Issue #5187
task T1 added one: `maintain compact-tenant --merge-cursor-budget-bytes`.
When given, each bucket's merge cursor budget and resident ceiling is the
flag's value, undivided by the bucket concurrency, instead of the default
20 GiB divided by it. Without it the behaviour the 2026-12-15 amendment
measured is unchanged. The measurement that chooses the setting is still
the one #5187 plans; this amendment records no figure.
