# RLOG compaction profile

`rlog_compaction_profile` (crates/ravel-bench/src/bin/rlog_compaction_profile.rs,
issues #3819 and #3877, ADR-3853 task T7) measures where the CPU of one RLOG
L0 -> L1 compaction goes. It changes no library behaviour.

## What it does

1. Generates one sealed logs bucket (one tenant, one shard, one ingest hour)
   of synthetic L0 objects on an in-memory `MemoryStore`, together with
   their commit records, or with `--l0-dir` reads the objects from a
   directory (see "Objects from a directory and the run census").
   Generation runs on every core and is not measured.
2. Reads the shape back from the written objects (see "Bucket shape").
3. Runs `ravel_maintain::compact_bucket` over the bucket once, with the
   configuration `ravel-cli maintain compact-bucket` resolves when no knob is
   set and one merge runs at a time. The memory target is sized from the
   host's memory.
4. Reports the wall time and process CPU of that one call, records/s per
   core, L0 and L1 bytes, the L1 part count and the merge read mode. It also
   reports a timeline built from store-operation timestamps and the
   compactor's tracing events, the request ledger per phase, and the
   per-thread CPU.
5. With `--page-choice-ab`, it then re-encodes every published L1 part from
   its decoded records, once with `PageChoice::Exhaustive` and once with
   `PageChoice::Estimated`, using the compactor's writer settings.
   `CompactorConfig` does not expose the page choice, so this is the only way
   to compare the two. The Exhaustive re-encode should reproduce the
   published bytes; `parts_byte_identical_to_published` checks that.
6. With the `profiling` feature and `RAVEL_BENCH_PROFILE_SVG` set, it samples
   the compaction call at 997 Hz. It writes a flamegraph, the top 15
   exclusive leaves, the top inclusive frames and the samples split by phase
   using stack markers. It also splits the samples by merge level, using
   the `rlog::level1_worker` and `rlog::level2_worker` frames; work a worker
   hands to another task or thread lands in the "neither" row,
   which held 56 % of arm A's samples (profile-4141.md).
7. With `--scratch-dir`, it lets the call take the ADR-3853 two-level merge
   (issue #4141). The worker, run block and range knobs set the same
   `CompactorConfig` fields as `ravel-cli maintain`'s flags of the same
   names. The report splits the call's wall time and process CPU into
   level 1 and level 2 at the compactor's events, and gives each level's
   CPU per input record.
8. With `--copy-census` (issue #4902), it runs
   `ravel_maintain::rlog_copy_census::census` over the bucket after
   generation and before the compaction call. The census counts the input
   rows and stored bytes that could reach L1 as whole copied blocks, gives
   each other block its first failing reason, and adds two what-if tables.
   It reads the store and writes nothing. See "Copy census".
9. With `--scatter` (issue #4976), a unit bound for the two-level merge
   first tries the one-pass scatter route (ADR-3853 S2). Every run reports
   which route built the bucket under `run.route`, read from the request
   ledger and the two-level events, never from the flags: `scatter` when the
   route published records, `two_level` when the two-level merge ran,
   `single_level` otherwise. It also reports the route's counters and stage
   split under `run.scatter` and an output identity under
   `run.output_identity` for a text diff between runs.

One JSON document goes to stdout. A human-readable table goes to stderr.

## Bucket shape

At the defaults (`--inputs 230 --streams 2477`, seed 3819) each L0 object
has:

- 2,200 to 2,480 streams (capped at the 2,477 in the bucket), drawn from
  2,477 streams in the bucket. Each stream has the resource attributes
  `app`, `host` and `pod`.
- A log-normal record count with median 10,900 and sigma 0.35, clamped to
  5,000..29,000. Records are sorted by (stream, timestamp) and span 700 ms;
  objects follow each other in time.
- 58 named fields per record: `body` plus 57 attributes. Five attributes are
  `i64`: `bytes_sent`, `duration_ms`, `replicas`, `retries` and `status`.
  The other 52 attributes are strings, and so is `body`. Each attribute is
  null in 40% to 70% of records.
- Blocks of 8,192 records (`RlogConfig::default()`). Every full block spans
  at least 1,000 stream refs. Only the last block of an object can be
  shorter than 8,192 records, and it spans fewer streams.

The test `synthetic_bucket_matches_the_hour_498274_shape` checks the stream
count, the field set and types, and the block spans. It builds 8 full-size
objects one at a time, not the whole 230-input bucket.

### Cluster shape

`--shape cluster` (issue #3853) keeps each object's record count and
streams from the default shape. Timestamps and severities follow the same
distributions, but not the same values, because the attribute draws share
their random stream. The record attributes and bodies change. Each stream draws one field set, by the cluster rule in
`crates/ravel-bench/benches/common/logs_ingest_cpu.rs`:

- the 3 fields of its host (`zone`, `instance_type`, `os_image`), one value
  per host;
- n fields drawn per stream, n from 22 to 32: k = (n + 5) / 10 (integer
  division) per-record enum fields, k per-record high-cardinality fields,
  and n - 2k fields from the 48-field constant pool, each with one value for
  the stream over the whole bucket.

So a record carries 25 to 35 fields, of which 21 to 29 are constant for its
stream. Bodies run 100 to 200 bytes. `--drop-constant-fields` builds the same
records with the host and constant-pool fields left out. `--fields` applies
to the default shape only.

`cluster_shape_draws_one_field_set_per_stream_with_constant_values` checks
the per-stream field set, the constant count, one value per constant field
per stream, and the body length on a small bucket.
`drop_constant_fields_keeps_the_records_and_omits_only_constant_fields`
checks that the drop changes nothing else.

### Objects from a directory and the run census

`--l0-dir DIR` (issue #3853, M0) reads the bucket from the `.rseg` files of
a directory instead of generating it. Each file must be an RLOG level-0
object, all of one tenant and shard; a file that is not is refused with a
typed error (`run_census::L0DirError`), and files with another extension (a
manifest) are skipped and listed under `l0_source.skipped`. The objects are
compacted in writer sequence order, renumbered under the binary's own writer
and tenant, with their bytes unchanged. `--drop-constant-fields` re-encodes
them with this build's writer and without every cell whose `(name, type,
value)` holds over every row of its stream in every object; `--l0-reencode`
re-encodes them with nothing dropped, as the control for that writer
change. When no cell of the objects is constant over its whole stream, the
drop omits nothing: the run says so on stderr and in
`workload.drop_arm_empty` and does not count it as a failed check. With
`--l0-dir` the generator flags (`--inputs`, `--streams`, the per-object
stream and record counts and `--records-sigma`) are ignored; `--seed` still
sets the writer id the objects are keyed under. The realism band is not
applied.

`--census` prints the run-space census of the inputs and exits without
compacting. Its document holds `host`, `l0_source`, `workload`, `census`
and `checks.failures`. A run is the consecutive rows of one stream inside
one object.
It reports rows, streams, objects, runs, rows per stream per object (mean,
nearest-rank median and p90), attribute fields per row, the share of cells
constant over their run and over their whole stream and, for each minimum
run length m of 1, 2, 4 and 8, the share `a` of cells admitted in run form,
the mean admitted run length `L`, `a x (1 - 1/L)`, the predicted CPU ratio
`1 - 0.485 x (a / 0.82) x (1 - 1/L)` and the most and mean distinct constant
sets per 8,192 rows in `(stream, ts)` order. The module doc of
`crates/ravel-bench/src/run_census.rs` defines each figure. Every figure
must appear exactly once, the census rows must equal the objects'
records, and the workload bands of "Bands and exit status" must hold
(`--expect-rows-per-stream-per-object` and, under `--shape cluster`, the
cluster bands), or the run exits 1. `census_pins_the_seeded_bucket` pins the
figures of a seeded bucket and `census_matches_a_hand_worked_bucket` a
bucket worked by hand.

A bucket of a few dozen objects plans a resident merge at the default part
target. `--l1-part-memory-target-bytes` (which also sets the stored-size
cap), `--run-memory-target-bytes` and `--geometry-floor-decoded-rows` set
the compactor fields that let it plan a cursor merge and reach the scatter
route under a small `--merge-resident-ceiling-bytes`.

## Commands

The plain build is used for timing:

```sh
cargo build --release -p ravel-bench --bin rlog_compaction_profile
B=target/release/rlog_compaction_profile    # or $CARGO_TARGET_DIR/release/...

$B                          # defaults: 230 inputs, compactor default zstd level (3)
$B --zstd-level 3           # L1 parts at zstd level 3
$B --zstd-level 1
$B --page-choice-ab         # plus the Exhaustive / Estimated re-encode
$B --inputs 60              # smaller bucket; the realism band is not applied
$B --copy-census            # plus the copy census (minimum block rows 1024)
$B --copy-census --census-min-rows 4096
```

To take the two-level merge, give it a scratch directory and a resident
ceiling below the bucket's resident need. With the ceiling at 4 GiB, the
460-input bucket plans cursor mode and routes two-level (profile-4141.md):

```sh
S=.gate-logs/scratch        # local disk, never a tmpfs HOME
$B --inputs 460 --scratch-dir $S --merge-resident-ceiling-bytes 4294967296
$B ... --run-block-records 8192 --level1-workers 1 --level2-workers 2
$B ... --level2-workers 1   # one level-2 worker, pipelined encode
$B ... --range-records 1000000000000   # one range
```

To try the scatter route first, add `--scatter`. The route's knobs need
it, and it needs `--scratch-dir`. The bin sets the route from the flag, not
from `CompactorConfig`'s default (on since ADR-3853's scatter default
amendment): without `--scatter` the route is off and the call takes the
two-level or single-level merge. With `--scatter` and without
`--scatter-scratch-need-percent`, the route's scratch need is 130 percent,
the two-level merge's figure and the compactor's default before that
amendment, not its default of 300 since. The recorded scatter runs in this
directory give `--scatter-scratch-need-percent 600`, except those of
`pinning-cores-5454.md`, which give 300. To bring a bucket of a few dozen objects
onto the route, lower the part and run targets (see "Objects from a
directory and the run census"):

```sh
$B ... --scatter --scatter-scratch-need-percent 600
$B ... --scatter --scatter-spill-workers 8 --scatter-group-memory-bytes 268435456
$B ... --scatter --scatter-encode-tasks 2 --level2-workers 1
```

| Flag | `CompactorConfig` field | Needs |
|---|---|---|
| `--scratch-dir` | `scratch_dir` | |
| `--merge-resident-ceiling-bytes` | `merge_resident_ceiling_bytes` | |
| `--level1-workers` | `level1_workers` | `--scratch-dir` |
| `--level2-workers` | `level2_workers` (the scatter route's range workers too) | `--scratch-dir` |
| `--run-block-records` | `rlog_run_block_target_records` | `--scratch-dir` |
| `--range-records` | `rlog_range_records` | |
| `--scatter` | `rlog_scatter_route` | `--scratch-dir` |
| `--scatter-scratch-need-percent` | `rlog_scatter_scratch_need_percent` | `--scatter` |
| `--scatter-group-memory-bytes` | `rlog_scatter_group_memory_bytes` | `--scatter` |
| `--scatter-spill-workers` | `rlog_scatter_spill_workers` | `--scatter` |
| `--scatter-encode-tasks` | `rlog_scatter_encode_tasks` | `--scatter` |
| `--scatter-min-unit-rows` | `rlog_scatter_min_unit_rows` | `--scatter` |
| `--count-index-build` | `count_index_build` and `count_index_scatter_build`, both true | |
| `--l1-part-memory-target-bytes` | `rlog_l1_part_memory_target_bytes` and `rlog_max_l1_part_bytes` | |
| `--run-memory-target-bytes` | `rlog_run_memory_target_bytes` | |
| `--geometry-floor-decoded-rows` | `geometry_floor_decoded_rows` | |
| `--zstd-level` | `rlog_zstd_level` | |

An unset knob keeps the compactor default, or for the part target the
host-derived one; `--scatter` and `--scatter-scratch-need-percent` are the
exceptions above. Pinning one worker count leaves the other derived, and the
joint derivation can move it: `--level2-workers 1` alone derives W1 = 2 on
the 460-input bucket. To change W2 alone, pin both. `--scatter-spill-workers`
runs as given, even above the unit's core share; the route refuses the unit
as `worker_memory` when those workers do not fit the resident ceiling
together.

`--scatter-min-unit-rows N` sends a unit that the single-level merge would
build, with at least N input records, to the scatter route first (issue
#5201). Such a run must report a resident or fetch-per-pass read mode and
`scatter_widened` true, and the realism band is reported as not applied to
it, because the band was calibrated on the single-level route.
`--count-index-build` builds the count index on every route and reports it
under `run.count_index`. The bin installs no compat policy, so the index is
built in memory and never published: the CPU it adds covers the build, not
the publication.

The bin refuses (exit 2, before it builds or reads the bucket) any of
these:

- a flag of the table without the flag in its "Needs" column;
- `--level1-workers`, `--level2-workers`, `--run-block-records`,
  `--range-records`, `--scatter-scratch-need-percent`,
  `--scatter-group-memory-bytes`, `--scatter-spill-workers`,
  `--scatter-encode-tasks`, `--scatter-min-unit-rows`,
  `--l1-part-memory-target-bytes`, `--run-memory-target-bytes` or
  `--fields` at 0;
- `--m2-verdict` without `--m2-fixture` or without both `--m2-single` and
  `--m2-scatter`; `--m2-reference` with a fixture other than
  `cluster-index` or `cluster4x`, or missing for one of those two; any
  other `--m2-` flag without `--m2-verdict`;
- `--fields` above 57, or with `--shape cluster`;
- `--drop-constant-fields` without `--shape cluster` or `--l0-dir`;
- `--l0-dir` with `--shape cluster` or `--fields`; `--l0-reencode` without
  `--l0-dir`, or with `--drop-constant-fields`;
- `--expect-rows-per-stream-per-object` not given as `MIN,MAX` with MIN at
  most MAX.

It also exits 2 when `--l0-dir` names a directory that cannot be read, that
holds no `.rseg` file, or whose `.rseg` files are not all RLOG level-0
objects of one tenant and shard (`run_census::L0DirError`), and when this
build's writer refuses a row of a re-encode.

The profiled build needs frame pointers. Build it from `crates/ravel-bench`
with `RUSTFLAGS` unset (see `crates/ravel-bench/PROFILING.md`):

```sh
cd crates/ravel-bench
cargo profile-build --bin rlog_compaction_profile
RAVEL_BENCH_PROFILE_SVG=/tmp/rlog-compaction.svg \
  "$CARGO_TARGET_DIR"/release/rlog_compaction_profile
```

The sampler drops samples whose leaf is in libc (memcpy, malloc), so the
sample count is lower than the process CPU. To sample libc too, set
`RLOG_COMPACTION_PROFILE_SAMPLE_LIBC=1`, at the signal-safety risk
`ravel_bench::profiling` describes. A profiled run is slower than an
unprofiled one. Read it for attribution, not timing.

To compare against jemalloc, the allocator ravel-cli installs:

```sh
cargo build --release -p ravel-bench --features compaction-jemalloc --bin rlog_compaction_profile
```

The other flags:

| Flag | Default | What it does |
|---|---|---|
| `--inputs` | 230 | L0 objects generated |
| `--streams` | 2,477 | distinct streams in the bucket |
| `--min-streams-per-object`, `--max-streams-per-object` | 2,200, 2,480 | streams one object carries (the most capped at `--streams`) |
| `--median-records`, `--min-records`, `--max-records` | 10,900, 5,000, 29,000 | records per object, log-normal around the median, clamped |
| `--records-sigma` | 0.35 | log-normal sigma of records per object |
| `--seed` | 3819 | the generator's seed and the objects' writer id |
| `--shape` | `profile` | `profile` or `cluster` (see "Cluster shape") |
| `--fields N` | all 57 | the first N attribute field specs only (profile shape) |
| `--drop-constant-fields` | off | omit the stream-constant cells (cluster shape or `--l0-dir`) |
| `--expect-rows-per-stream-per-object MIN,MAX` | none | exit 1 unless rows per (object, stream) pair fall in the band |
| `--l0-dir DIR` | none | read the L0 objects from DIR |
| `--l0-reencode` | off | with `--l0-dir`, re-encode the objects with nothing dropped |
| `--census` | off | print the run-space census and exit without compacting |
| `--page-choice-ab` | off | the Exhaustive / Estimated re-encode |
| `--copy-census` | off | run the copy census before compacting |
| `--census-min-rows` | 1,024 | the copy census's minimum rows per copyable block |

## Output (stdout JSON)

- `host`: arch, kernel, `available_parallelism`, `mem_total_kib`.
- `generate_wall_s`: time spent building or reading the bucket (not
  measured).
- `l0_source`: null for a generated bucket. With `--l0-dir`: `dir`,
  `files`, `skipped` (entries without the `.rseg` extension),
  `stored_bytes`, `footer_records`, `writer_seq_first`, `writer_seq_last`,
  `stream_constant_cells` and `reencoded`.
- `shape`: values read back from the objects: `objects`,
  `distinct_streams_in_bucket`, and min/median/max/mean/sum spreads for
  `records_per_object`, `streams_per_object`, `blocks_per_object`,
  `row_groups_per_object`, `bytes_per_object` and `ts_span_ms_per_object`.
  Also `records_per_stream_per_object_x100`, `objects_consecutive_in_time`,
  and `first_object_fields`, with each field's type, null share and
  distinct count.
- `workload`: cells counted by the generator over every record, or with
  `--l0-dir` from the decoded rows: `shape` (`profile`, `cluster` or
  `l0_dir`), `constant_fields_dropped`, `drop_arm_empty`,
  `records_counted`, `cells`, `constant_cells`, `omitted_constant_cells`,
  `fields_per_record`, `constant_cell_share`, the same two
  `_before_drop`, and `rows_per_stream_per_object` (records over (object,
  stream) pairs). Of the generated shapes only the cluster shape has
  constant cells; for `--l0-dir` objects they are the cells constant over
  their whole stream.
- `run`:
  - `config`: the resolved compactor settings, including
    `rlog_zstd_level`, `rlog_l1_part_memory_target_bytes`,
    `rlog_scatter_min_unit_rows` and `count_index_build`.
  - `build`: the build profile and `binary_blake3`, the BLAKE3 of the
    running binary, so runs can be checked to come from one binary.
  - Counts and sizes: `records_in`, `records_out`, `l0_objects`,
    `l0_bytes`, `l1_bytes`, `l1_l0_ratio`, `l1_parts`, `l1_part_bytes`,
    `l1_parts_reported_by_outcome`, `publish_outcome`, `merge_read_mode`.
  - CPU and time: `wall_s`, `process_cpu_s`, `cpu_us_per_input_row`,
    `cores_busy (cpu/wall)`,
    `records_per_s_wall`, `records_per_s_per_core (records / process cpu)`,
    `busiest_thread_cpu_s`, `threads_cpu_s`.
  - Memory: `peaks`, `memory_target_flushes`, and `peak_rss_bytes`, the
    process VmHWM in bytes (null off Linux). VmHWM is not reset before the
    compaction, so it includes the generated inputs and the in-memory store.
  - `count_index`: with `--count-index-build`, `outputs` (the number of
    outputs that reported a result), `result` (`built` or `not_built`),
    `not_built_reason`, `abandoned`, `terms` and `share_bytes`.
  - `timeline`: event times and store-operation unions per phase.
  - `request_ledger`: requests and wire bytes per phase.
  - `route`: `scatter`, `two_level` or `single_level`, from the request
    ledger and the two-level events (see "What it does", item 9).
  - `scatter`: the route's figures, null where the event that carries them
    did not fire.
    - From the request ledger: `scatter_rows`, `fallback_rows`,
      `fallback_reason`.
    - Event counts: `spill_events`, `built_events`, `refused_events`, and
      the refusal's `refusal_detail` and `refusal_rows_read`.
    - From the spill event: `spill_groups`, `inputs_per_group`,
      `spill_workers`, `spill_rows`, `spill_fragments`,
      `spill_scratch_bytes`, `spill_peak_tracked_bytes`, and
      `scratch_over_stored` (scratch bytes over `inputs_stored_bytes`).
      `spill_shape` holds the spill's group memory, estimates, heap and
      fragment figures and their per-row ratios. The spill event on `main`
      carries only the scratch bytes of them, so every `spill_shape` figure
      but `scratch_per_row` prints null.
    - From the built event: `group_memory_bytes`, `range_workers`,
      `encode_tasks`, `window_budget_bytes`, `windows`,
      `scratch_need_bytes`.
    - `stages`: process CPU per record before the route, in the spill
      (read-mode event to spill event), in the build (spill event to built
      event) and after it, their wall, `route_share_of_process_cpu`, the
      build's own read, order, append, cut and encode timers as wall per
      record, and `part_put_wall_us_per_record`. On the scatter route it
      also carries eleven encode keys: one per writer encode section,
      `build_encode_SECTION_wall_us_per_record` (SECTION is the
      `EncodeSections` field name without `_ns`: `sort_group`,
      `column_build`, `page_encode`, `group_layout`, `section_zstd`,
      `bloom`, `postings`, `skip_key_idx`, `framing`),
      `build_encode_sections_sum_wall_us_per_record`, and
      `build_encode_unattributed_pct`, which is 100 times (`encode_ns` minus
      the section sum) over `encode_ns`, signed. The nine are wall summed over
      the encode tasks, like `encode_ns`. The two derived keys are null when
      `encode_ns` or a section is absent or `encode_ns` is zero. The table
      prints them on a `scatter encode sections (wall us/record):` line.
  - `output_identity`: `l1_segment_keys` sorted, `l1_segments_blake3` over
    every key and its bytes in that order, `compaction_record_key` and
    `compaction_record_blake3`. Two runs that published the same objects
    print the same values. Without `--l1-part-memory-target-bytes` the part
    target is derived from the host's `MemTotal`, so the same binary and
    input can print different values on two hosts, or on one host across a
    kernel update; pass the flag when an identity is compared across hosts
    (`output-identity-bisect-2026-12-11.md` has the worked case).
  - `two_level`:
    - `two_level_events`: the count of "rlog two-level merge (ADR-3853)"
      events.
    - `event_fields`: that event's fields, among them W1, W2, group size,
      runs, run blocks, ranges and encode builders.
    - `ledger`: the request ledger's level-1 groups and workers, level-2
      workers and ranges, encode builders, and scratch bytes written and
      read.
    - `split`: `level1_wall_s`, `level1_cpu_s`, `level1_cpu_us_per_record`,
      the same three for level 2, `plan_*`, `publish_*` and
      `levels_share_of_process_cpu`. Level 1 runs from the first read-mode
      event to the two-level event, so it includes the run catalog load and
      the level-2 plan. Level 2 runs from there to "compaction merge
      ended". Both divide by `records_in`. On a single-level run, the level
      figures are null.
  - `profile`: null unless the run is profiled. When profiled, it holds
    `samples`, `phases`, `levels` (samples per merge level, each with its
    own top 15 exclusive leaves), `scatter_stages` (samples per scatter
    route stage by stack marker, 11 rows from "spill: partition" to "not
    on a scatter stack", each with its top 12 exclusive leaves),
    `leaf_exclusive_top15`, `inclusive_top10_distinct_below_95pct` and the
    other profile fields.
- `page_choice_ab`: null, or two rows (Exhaustive, then Estimated). Each row
  has `bytes`, `l1_l0_ratio`, `encode_thread_cpu_s`, `encode_wall_s`,
  `decode_thread_cpu_s` and `parts_byte_identical_to_published`.
- `copy_census`: null without `--copy-census`. Otherwise: `inputs`,
  `min_block_rows`, `output_block_records`, `wall_s`, the totals
  `classified_blocks`, `classified_rows` and `classified_bytes`,
  `inputs_blocks_section_bytes` (the inputs' BLOCKS section lengths, read by
  the bin from each footer), `copyable` and `reasons` (blocks, rows and
  bytes each), `copyable_row_share`, `copyable_byte_share`,
  `metadata_decided_blocks`, `exact_blocks`, `exact_decoded_blocks`,
  `output_dynamic_columns`, `output_overflow_columns`,
  `inputs_at_column_cap`, `store_cost` (requests and response body bytes
  for the `catalog`, `exact` and `what_if` phases),
  `overlap_cross_check_mismatches`, `what_if` (`chunk_windows` and
  `relaxed_order`) and `stream_order` (`rows`, `out_of_order_rows`,
  `out_of_order_row_share`, `streams`, `streams_out_of_order`,
  `max_stream_out_of_order_rows`, `max_displacement_inputs` and
  `footer_out_of_order_input_count`, a count of inputs where the CLI's
  `footer_out_of_order_inputs` lists their positions). `stream_order` comes
  from the same decode as `what_if`.
- `checks`: `realism_band_records_per_s_per_core`, `realism` (pass, the
  miss, or why the band was not applied) and `failures`.

## Bands and exit status

The bin exits 1, after printing the document, when any of these is true:

- **Realism band missed.** At `--inputs 230` on a generated bucket,
  records/s per core (records divided by process CPU) must fall within
  **8,000 to 70,000** inclusive. Outside that range, the run is not
  profiling the production compactor: either the compactor is broken, or
  the host is starved. At any other bucket size, and with `--l0-dir`, the
  band is not applied, and `checks.realism` says so.
- **A figure is missing or duplicated.** The 11 figures in `RUN_FIGURES`
  (records in and out, L0 and L1 bytes, L1/L0, parts, read mode, wall,
  process CPU, CPU us per input row, records/s per core) must each appear
  exactly once in the serialized `run`, with a non-null value. The 5
  `WORKLOAD_FIGURES` must each appear exactly once in `workload` as a
  number.
- On a scatter run (`run.route` is `scatter`): `scatter.built_events` is not
  exactly 1; any of the five build timer keys, the nine encode section keys
  or the two derived keys is missing, duplicated or null in the serialized
  `run`; or `build_encode_unattributed_pct` is below 0 (the sections sum to
  more than `encode_ns`) or above **5.0** (`MAX_ENCODE_UNATTRIBUTED_PCT`, the
  band `rlog_writer_path_ab` holds the same window to). The other routes are
  not checked. When `run.count_index.result` is `built`, only the five build
  timer keys are checked and the 5.0 upper bound is skipped, because the
  route's build records no encode sections for a part it indexes (#5456);
  a negative unattributed share still fails.
- With `--count-index-build`, `run.count_index.outputs` is not exactly 1.
- `workload.records_counted` differs from `records_in`.
- Under `--shape cluster`, fields per record falls outside **25 to 35** or
  the constant-cell share outside **0.78 to 0.86** (the `_before_drop`
  figures with `--drop-constant-fields`).
- With `--drop-constant-fields`, a constant cell was written, or on a
  generated bucket none was omitted. Without the drop, one was omitted. An
  `--l0-dir` drop that omitted nothing is an empty arm, reported in
  `workload.drop_arm_empty`, not a failure.
- With `--expect-rows-per-stream-per-object MIN,MAX`, rows per stream per
  object falls outside the band.
- `records_in` differs from `records_out`.
- `l1_parts` (from the compaction record) differs from
  `l1_parts_reported_by_outcome` (from the compaction outcome).
- `publish_outcome` is anything other than `Published`.
- `shape.objects` differs from `--inputs`, or with `--l0-dir` from the
  count of objects read.
- With `--page-choice-ab`: the rows are not Exhaustive then Estimated, or a
  row has no bytes, ratio or encode CPU.
- On a profiled run: there are no samples, or the phase, leaf or inclusive
  table is empty, or attribution failed (`ravel_bench::profiling`).
- With `--scatter` (`check_route`), any of these:
  - `run.scatter.scatter_rows` differs from `records_in`, or
    `fallback_rows` is not 0: the route did not build every record;
  - `run.config.rlog_scatter_route` is not true, or a given
    `--scatter-scratch-need-percent` differs from
    `run.config.rlog_scatter_scratch_need_percent`;
  - when the built event fired, a given `--scatter-group-memory-bytes`,
    `--scatter-spill-workers`, `--scatter-encode-tasks` or
    `--level2-workers` differs from the event's `group_memory_bytes`,
    `spill_workers`, `encode_tasks` or `range_workers`;
  - with `--scatter-min-unit-rows`: `run.config.rlog_scatter_min_unit_rows`
    differs from the flag, `run.merge_read_mode` is not `resident` or
    `fetch-per-pass`, or the read mode event's `scatter_widened` is not
    true. The realism band is not applied to such a run.
- With `--scratch-dir` and `--merge-resident-ceiling-bytes` and without
  `--scatter` (`check_route`): the ledger's `level1_groups` is 0 or
  missing.
- With `--scratch-dir` and without `--scatter` (`check_two_level`), any of
  these:
  - `run.route` is not `two_level`, or the two-level event did not fire
    exactly once;
  - one of the 7 `TWO_LEVEL_FIGURES` in `two_level.split` is not reported
    exactly once with a positive value;
  - the levels cover less than **0.80** of the process CPU, or more than
    1.0;
  - a given knob's value differs from the one in `run.config` or is missing
    there, or, for the worker counts, differs from the event's or is
    missing there.

- With `--copy-census` (`check_copy_census`), any of these:
  - `classified_rows` or `classified_bytes` is not reported exactly once
    with a value;
  - `classified_rows` differs from `run.records_in`, or `classified_bytes`
    from `inputs_blocks_section_bytes`;
  - copyable plus every reason does not sum to the total, for rows or for
    bytes;
  - `overlap_cross_check_mismatches` is not 0.

- With `--census`, which exits before compacting, so only these apply: a
  census figure is missing or duplicated, the census rows differ from the
  objects' records (`check_census`), or a workload band above is missed
  (`check_census_workload`: the cluster bands and
  `--expect-rows-per-stream-per-object`, whose figure must then be
  present).

### The M2 verdict mode

`--m2-verdict --m2-fixture NAME` compacts nothing. It reads the saved stdout
documents of earlier runs, `--m2-single FILE` and `--m2-scatter FILE`
(repeatable, paired in the order given), and prints one JSON object `m2`
judging the fixture against the bands pre-registered on issue #5201
(comment 8008654469). `--m2-reference FILE`, the cluster fixture's saved
verdict document, is required for `cluster-index` and `cluster4x` and
refused for the others.

It checks every precondition first: one release binary, the fixture's
bucket and pair count, the default resident ceiling and cursor budget,
equal `records_in`, `l0_bytes` and core count across runs, each arm on its
route (arm B on the scatter route for every row, widened, at a 300 percent
scratch need), equal part PUTs in each pair, and a per-arm spread of at
most 0.10. A failed precondition gives INVALID, and a pair whose output
identities differ gives IDENTITY_MISMATCH. The `profile` fixture, and no
other, is REFUSED when every arm B run fell back on its scratch need and
every other precondition holds; a fallback on some runs only is INVALID, and
on any other fixture a fallback fails its route precondition. A figure missing, null or present more than once in the
serialized output fails the run, and an input document with a key named
twice is refused. A cluster HIT on the ratio with a CPU, scratch, peak RSS
or block GET figure outside its band is HIT_PENDING_SURPRISE, and the
out-of-band figures are listed under `out_of_band`. The peak RSS bar applies
only when every document reports 16 cores; `rss_bar_applied` and
`rss_bar_reason` say when it did not.

The mode exits 0 for HIT or REPORT_ONLY_OK, 1 for any other verdict and 2
when a document cannot be read or parsed. It judges one fixture per call;
the overall M2 rule, which needs every gating fixture at HIT, is applied by
the reader. The 2026-12-24 run is in `crates/ravel-bench/fixtures/rlog_m2/`.

`realism_band_refuses_outside_8k_to_70k` checks the band's edges,
`check_copy_census_refuses_totals_off_by_one` the copy census checks, the
`check_route_*` and `check_two_level_*` tests the route checks,
`census_applies_the_workload_bands` and
`census_reports_every_figure_once_and_checks_the_rows` the census checks,
and `an_l0_dir_drop_that_omits_nothing_is_an_empty_arm` the empty arm.

## Copy census

The census (`crates/ravel-maintain/src/rlog_copy_census.rs`, issue #4902)
asks how much of a bucket a block-copy path could carry to L1 unchanged. The
module doc is normative for the definitions; in short:

- **Global key.** A row's key is `(stream identity, ts)`. Each input's
  local `stream_ref` maps to the stream's ordinal in the sorted union of
  every input's STREAM_DIR. A block's key range is closed, from its first
  stream's min ts to its last stream's max ts.
- **(a) overlap.** A row of another input has a key inside the block's
  range; a shared boundary key counts. SKIP_IDX bounds and STREAM_DIR
  block spans decide it where they can. Exact mode reads only the `ts` and
  `stream_ref` pages of the blocks they leave open.
- **(b) descriptor.** The input's sort descriptor or clustering generation
  differs from the output's, which comes from the first input carrying the
  highest generation.
- **(c) column ids.** Output dynamic column ids are assigned as the writer
  assigns them over the whole bucket. A block is in the conflict tier when
  a name it uses has two types in the bucket, and in the renumber tier when
  a column it uses gets another output id. Body paths take the first ids,
  sorted by encoded path and then type. Every block of an input that lacks a
  body path the output lists is in the renumber tier, whatever columns it
  uses, because the path's values have to be read out of the input's bodies. A
  body path under two types is no conflict.
- **(d) column cap.** A `(name, type)` the block uses falls past the
  output's dynamic-column cap.
- **(e) shared dictionary.** The block shares a row-group dictionary page,
  directly or through a chain, with a block failing another reason.
- **(f) minimum rows.** The block holds fewer than `--census-min-rows`
  rows (default 1024).

A failing block counts under its first reason in the order a, b, c, d, e,
f. A block's bytes are its pages' stored lengths, with each dictionary page
charged to the lowest block using it, so the bytes sum to the BLOCKS
section lengths, which the bin checks. The shares count rows and bytes, not
blocks.

The what-if tables decode every block's `(stream, ts)` columns.
`chunk_windows` cuts each stream into chunks by flush window (each input's
own, then 2 s, 10 s and 60 s windows by footer `min_ts`). A chunk is
copyable when it holds at least the minimum rows and meets no other window's
chunk of the same stream. `relaxed_order` groups inputs whose footer ts
ranges meet into slices, orders L1 by `(slice, stream, ts)`, and reports the
copyable share under that order plus the blocks and stored bytes a
one-stream read over the bucket touches (median and p99 over streams),
today versus relaxed.

### Census results

Host: x86_64, 16 vCPU, 32,132,612 KiB memory, kernel 7.0.0-1011-aws. Binary
built with `cargo build --release` at commit 6075930; later commits change
only formatting, tests and docs in the census and the bin. Both runs
passed every check, including the realism band, with census wall 0.68 s
(seed 3819) and 0.79 s (seed 4902).

| | seed 3819 (default) | seed 4902 (held out) |
|---|---|---|
| blocks / rows | 454 / 2,739,830 | 452 / 2,759,353 |
| stored bytes | 334,305,475 | 341,253,300 |
| copyable rows / bytes | 0.00% / 0.00% | 0.00% / 0.00% |
| overlap (a) | 454 blocks, all rows | 452 blocks, all rows |
| (b) to (f) | 0 | 0 |
| decided by metadata / exact mode | 454 / 0 | 452 / 0 |
| output dynamic columns, overflow | 57, 0 | 57, 0 |
| catalog phase | 230 GETs, 30,146,560 B | 230 GETs, 30,146,560 B |
| exact phase | 0 GETs | 0 GETs |
| what-if phase | 230 GETs, 334,305,475 B | 230 GETs, 341,253,300 B |

Every block overlaps. Each input carries at least 2,200 of the bucket's
2,477 streams over its own time range, so the stream-major key ranges of all
inputs interleave. SKIP_IDX and STREAM_DIR metadata settle every block, and
no block reaches exact mode.

Per-stream chunks, copyable row share by minimum chunk rows:

| seed | window | chunks | 64 | 256 | 1024 | 4096 |
|---|---|---|---|---|---|---|
| 3819 | as written | 538,035 | 0.00% | 0.00% | 0.00% | 0.00% |
| 3819 | 2 s | 200,485 | 0.00% | 0.00% | 0.00% | 0.00% |
| 3819 | 10 s | 42,089 | 74.35% | 0.00% | 0.00% | 0.00% |
| 3819 | 60 s | 7,431 | 100.00% | 99.57% | 0.00% | 0.00% |
| 4902 | as written | 539,155 | 0.00% | 0.00% | 0.00% | 0.00% |
| 4902 | 2 s | 200,340 | 0.00% | 0.00% | 0.00% | 0.00% |
| 4902 | 10 s | 41,966 | 74.12% | 0.00% | 0.00% | 0.00% |
| 4902 | 60 s | 7,431 | 100.00% | 98.00% | 0.00% | 0.00% |

Relaxed `(slice, stream, ts)` order over 230 slices:

| | seed 3819 | seed 4902 |
|---|---|---|
| copyable rows / bytes | 83.62% / 83.53% | 89.05% / 89.01% |
| min rows (f) | 40 blocks, 22,709 rows | 26 blocks, 15,455 rows |
| shared dictionary (e) | 52 blocks, 425,984 rows | 35 blocks, 286,720 rows |
| one-stream read today, blocks median / p99 | 1 / 2 | 1 / 2 |
| one-stream read today, bytes median / p99 | 999,562 / 1,999,124 | 1,013,116 / 2,026,233 |
| one-stream read relaxed, blocks median / p99 | 217 / 225 | 218 / 225 |
| one-stream read relaxed, bytes median / p99 | 211,208,152 / 223,151,054 | 216,966,450 / 228,885,941 |

The relaxed order would let most rows be copied, but a one-stream read would
then touch about 217 blocks and over 200 MB instead of one or two blocks and
about 1 MB.

### Stream order

The what-if decode also walks the inputs in canonical order, `(writer_id,
writer_epoch, writer_seq)`, the order the compactor loads them in and the
order the merge breaks a ts tie by (issue #4928). For each global stream it
keeps the largest ts seen so far.

- **Out-of-order row.** A row whose ts is strictly below its stream's
  running maximum. An equal ts is in order: the merge keeps input order on a
  tie.
- **Displacement.** For an out-of-order row, its input's position less the
  position of the earliest input that carried a larger ts for the stream:
  how far back an ordered merge has to reach for that row.
  `max_displacement_inputs` is the largest over the bucket.
- **Footer-flagged inputs.** Inputs whose footer `min_ts` is below the
  largest footer `max_ts` of an earlier input. This uses footer bounds only,
  so it can flag an input with no out-of-order row (its streams differ from
  the earlier input's); it is a cheaper bound, not the row count.

This is not rule (a). Rule (a) asks whether key ranges of two inputs
interleave at all; stream order asks whether a later input carries a row
older than one an earlier input already carried for the same stream.

Fixture results, release build of the bin from pull request #4933 (issue
#4928), default 230 inputs. No row is out of order, so the displacement
figure does not depend on how far back it measures. Both runs passed every check,
including the realism band:

| | seed 3819 (default) | seed 4928 (held out) |
|---|---|---|
| blocks / rows | 454 / 2,739,830 | 457 / 2,762,038 |
| stored bytes | 334,305,475 | 345,771,880 |
| streams | 2,477 | 2,477 |
| out-of-order rows | 0 (0.00%) | 0 (0.00%) |
| streams out of order | 0 | 0 |
| max per stream, max displacement | 0, 0 | 0, 0 |
| footer-flagged inputs | 0 | 0 |

In canonical order the fixture's inputs have disjoint, ascending footer ts
ranges (230 relaxed-order slices for 230 inputs, 0 footer-flagged inputs), so
no row can be out of order: the fixture cannot say how often production writers deliver a
stream out of order. `ravel-cli maintain copy-census --what-if` reports the
same table for a real bucket (see the operations guide, "Measuring the copy
census of one log bucket").

## Results

- [profile-2026-11-05.md](profile-2026-11-05.md): the ADR-3853 T7
  measurement, re-run on 2026-11-06.
- [profile-4141.md](profile-4141.md): two-level CPU per record by arm
  (issue #4141, measured 2026-11-13 and 2026-11-14). At 460 inputs and
  U = 4 GiB, the phase-B default costs 50.6 us/record at level 1 and 49.3
  at level 2. Run block 8,192, the range cut and W1 up to 4 move neither
  level by 10% or more. W2 = 1 with pipelined encode costs 25-30% more at
  level 2. A single-level merge costs 53.8 us/record (reference arm S: 230
  inputs, 2.74M records, resident read mode, so not the same bucket or read
  mode as the two-level arms).
- [run-space-ablation-2026-12-09.md](run-space-ablation-2026-12-09.md):
  stream-constant cells on the scatter route, one worker, cluster shape
  (issue #3853). Dropping the constant fields (82 % of cells) takes the
  median CPU from 20.39 to 10.50 us per input row (0.515); 49 rows per
  stream per object instead of 7.7 costs 18.40 (0.902 as the ratio of the
  medians, 0.908 as the median of the per-repetition ratios).
- [run-census-2026-12-10.md](run-census-2026-12-10.md): the run-space
  census (M0, issue #3853) of thirty consecutive L0 objects of one shard from
  a logs benchmark run. At m = 4, a = 0.723 and L = 9.29, a predicted CPU
  ratio of 0.618; at most 235 distinct constant sets per 8,192 rows. On the
  scatter route with one worker, dropping the stream-constant cells (70.5 %)
  takes the mean CPU per input row from 19.42 to 10.11 us (B over A 0.521).
  No kill criterion of the pre-registration fired.
- [run-form-spill-2026-12-11.md](run-form-spill-2026-12-11.md): the scatter
  spill in run form (RS-S2, issue #3853) on the same thirty objects, one
  core. Before the port onto a main whose build reads run form, both
  registered bands missed: the spill took 1.107 of main's CPU per input row
  and the whole process 1.029, with identical output. At the default set cap
  the gather admits 0.316 of attribute cells run-form; with the cap lifted,
  0.723 and a spill at 0.926 of main's. After the port, with spill and build
  both in run form under the consistent columns rule, the route took 0.777
  of main's CPU per input row on the real objects (registered 0.78 to 0.90,
  a miss below) and 0.728 on the synthetic cluster fixture (registered 0.72
  to 0.84), with identical output on both.
- [pinning-cores-5454.md](pinning-cores-5454.md): compaction CPU on pinned
  cores and capped scatter workers (issue #5454), cluster shape, 16 vCPU.
  Pinning the widened scatter route to 4 cores took 0.914 of its CPU per
  input row (INCONCLUSIVE against the 0.80 bar) at the same wall time;
  capping it at 4 spill and 4 range workers took 0.957 (MISS) and 1.108 of
  the wall time. Single-level did not move when pinned. The command of M1,
  the 2026-12-16 scatter measurement of issue #5201, read 12.027 us per row
  against its original 12.358.
- [run-gather-5422.md](run-gather-5422.md): the run gather that walks only
  the entries a stream run can use (issue #5422), cluster shape at 600 inputs,
  4 pinned cores and 3 spill workers. Total spill CPU fell 0.243 us per input
  row (4.351 to 4.108), a figure that needs no sampling and the one to carry
  forward. The gather part fell 0.278 as a share of spill samples times timed
  spill CPU (HIT against the 0.17 bar) and 0.095 as samples / 997 (MISS
  against the 0.10 floor). Page decode stayed within 0.05 and the output was
  identical.
- [scatter-group-memory-2026-12-25.md](scatter-group-memory-2026-12-25.md):
  the spill group memory on the synthetic bucket (issue #5419), 600 inputs,
  1,250 streams, 3 spill workers and 3 range workers. At 512 MiB the
  fragments were 0.494 of the 256 MiB count and the four per-fragment stages
  0.929 of its time (registered 0.80 to 0.95, a HIT); at 1 GiB the stages
  were 0.929 of the 512 MiB time (registered 0.92 to 1.08). A first set of
  runs on a loaded host missed three bands and is kept and listed, not used.
