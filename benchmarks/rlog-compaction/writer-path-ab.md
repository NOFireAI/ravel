# RLOG writer path A/B: row versus columnar encode

`rlog_writer_path_ab` (crates/ravel-bench/src/bin/rlog_writer_path_ab.rs,
issue #4929, issue #3853 phase 3 tasks T1b and T1c, issue #4934) measures
what the RLOG writer costs per record when the compactor feeds it rows, as it
does today, against feeding it a columnar batch. It changes no library
behaviour; the per-section encode clock it reads is compiled into ravel-logseg
only under the `stage-timing` feature.

## What it measures

For every input part it:

1. Reads the footer and decodes every record (`RlogReader::scan` with an
   empty `And` predicate), which rebuilds a `LogRecord` per row. The decode
   is timed on its own and reported as `decode_rebuild_us_per_record` (and,
   as before, `decode_thread_cpu_us_per_record`); it is never part of an
   arm's figure.
2. Decodes the part a second time block by block to `RowBlock`
   (`RlogReader::scan_blocks` with the same predicate and every column,
   then `BlockScan::next_row_block`) and gathers each whole block with
   `RowBlock::gather`, one `ColumnarLogBatch` per block and no `LogRecord`.
   This window is timed with thread CPU apart from the first decode and
   reported as `decode_gather_us_per_record`; the rows it produced are
   `gathered_records`, and the run fails unless they equal the footer sum.
3. Recovers the writer settings the part was written with, in a window
   timed apart from the decode and reported as
   `settings_recovery_thread_cpu_us_per_record`. When the part has a
   POSTINGS section that window holds one full probe row encode as well as
   the section reads. From the bytes:
   identity, level, input set hash and part index, sort descriptor and
   clustering generation (footer); write version (trailer); bloom scope and
   whether token blooms were on (BLOOM's covered column list); indexed fields
   (POSTINGS, with a retry that adds every attribute above the POSTINGS
   distinct cap when the probe encode leaves POSTINGS different; the fields
   it added are listed per part as `capped_retry`, and if the row arm then
   misses, the stop message names them); KEY_IDX fields (KEY_IDX header). An RLOG object does not record the zstd level, the page choice,
   the blocks per row group or the records per block, so those come from
   flags whose defaults are the compactor's: `--zstd-level 3`
   (`DEFAULT_RLOG_ZSTD_LEVEL`), `--page-choice estimated` (the L1 page
   choice), `--group-target-blocks 32`, `--block-target-records 8192`.
4. Encodes the part five ways, each with a fresh writer built with those
   settings and closed with `finish_compacted`:
   - `row`: `RlogWriter::push` of the decoded `LogRecord`s;
   - `columnar`: `RlogWriter::push_columnar` of
     `ColumnarLogBatch::try_from_records`;
   - `columnar_dict`: the same batch after `with_dictionaries`, so every
     Str/Bytes column carries its dictionary shape. Today's API supports it,
     so the arm is always available;
   - `gather`: one `push_columnar` per batch of step 2, in block order;
   - `feed`: the columnar feed of issue #5201, modelled. Per repetition it
     decodes the part block by block to `RowBlock`, splits each block's rows
     into consecutive runs of `--feed-run-rows` rows (default 8), gathers
     each run on its own with `RowBlock::gather`, appends it to an emit batch
     with `ColumnarLogBatch::append`, and hands the emit batch to the writer
     with `push_columnar` once it holds 8,192 rows or more and at the end of
     the part. The runs come from one source, in order; the real merge
     alternates sources, so the figure is a lower bound on the feed's cost.
     The decode, per-run gather and append are timed apart from the encode
     and reported as `feed_decode_gather_append_us_per_record` (the arm's
     `batch_build_thread_cpu_us_per_record`, with spread over the
     repetitions); the encode (writer construction, push, finish) is
     `feed_encode_us_per_record`. The run fails unless the arm's first encode
     of every part equals the part and the rows it handed over (`feed_records`)
     equal the footer sum.
5. Times each encode (writer construction, push, finish) with the encoding
   thread's CPU clock and with wall time. The batch build of the
   `columnar` and `columnar_dict` arms is timed separately
   (`batch_build_thread_cpu_us_per_record`), and
   `encode_plus_build_thread_cpu_us_per_record` adds the two. The row arm's
   input is a clone of the decoded rows, and the gather arm's a clone of the
   gathered batches; neither clone is timed, and the gather arm's build cost
   is the `decode_gather_us_per_record` window. `--repetitions N` encodes
   every part N times per arm, interleaved, with the arm order rotated each
   repetition.
6. In every repetition, after the arms, encodes the part under three
   variations of the `columnar` arm whose output differs from the original
   by design. Each reports its encode thread CPU per record and its output
   bytes against the original's (`bytes_vs_original_pct`); none is compared
   byte for byte:
   - `zstd1`: zstd level 1 instead of the part's level;
   - `no_token_blooms`: `RlogWriter::without_token_blooms`;
   - `postings_original`: the indexed fields the POSTINGS probe sees, without
     the fields the capped-field retry added. Against `columnar` it shows
     whether the retry's extra fields add encode cost. A part where the retry
     did not run gets the same settings as `columnar`.

   For each variation, `parts_with_settings_unlike_the_part` counts the parts
   whose settings it changes: `zstd1` on a part already at level 1,
   `no_token_blooms` on a part without token blooms and `postings_original`
   on a part the retry did not touch encode with the part's own settings and
   are not counted.
7. With `--features stage-timing`, in every repetition, encodes the part
   once more under the `columnar` arm, closed with
   `RlogWriter::finish_compacted_with_sections`, and reports the encode's
   wall time split into rows (`encode_sections`):

   | Row | Writer sections it holds |
   |---|---|
   | `sort_and_grouping` | stream directory merge, fixed-column gather, clustering key values, row sort, block cut |
   | `string_and_dictionary_column_build` | dynamic column assignment, `attrs_raw`, the dictionary fast path, each block's row materialization |
   | `page_encoding_and_page_choice` | each block's page staging, page choice and sealing, plus the row-group dictionary decision and page placement, less the page zstd replay below |
   | `zstd` | zstd of STREAM_DIR, FIELD_DIR, SKIP_IDX and PAGE_DIR, plus the page zstd replay |
   | `bloom_staging_and_build` | each block's bloom build and the BLOOM section encode |
   | `postings` | the POSTINGS term pass, field table and section encode (its own zstd included) |
   | `skip_idx_and_key_idx` | SKIP_IDX build and encode, KEY_IDX encode and placement |
   | `section_framing` | per-block bookkeeping, directory encodes, section placement, footer and trailer |
   | `unattributed` | the measured encode less every section: writer construction, `push_columnar` validation, routing, and the drop of the input batch after the footer write |

   The writer charges every instant between its columnar build's entry and
   its footer write to exactly one section (a lap clock), so the sections
   cannot sum past the encode unless a section is charged twice. The run
   fails when they do, when `unattributed` is above 5 % of the measured
   encode, when any other row is negative (the page zstd replay below taking
   longer than the page sections it is subtracted from), or when this encode
   does not reproduce the part. Page zstd runs inside page sealing, which
   ravel-logseg does not time apart, so the tool replays it: it recompresses, at the part's level, the encoded form of
   every page in PAGE_DIR at or above the 512-byte compression floor, and
   moves that time from the page row to the `zstd` row
   (`page_zstd_replay_us_per_record`). The replay is a lower bound on the
   page zstd: a page the writer compressed and did not store (a per-block
   page a row-group dictionary replaced, an unchosen candidate) is not in
   PAGE_DIR. Without the feature `encode_sections` is
   `{"available": false}`.
8. After every part is measured, runs the thread-count arm (`threads_arm`):
   the `columnar` arm over the measured parts, `--threads N` parts at a time
   (default 1), one worker thread per part. Each round decodes and builds
   its batches untimed, releases every worker at once, and measures wall
   time until the last worker finishes; each worker times its own encode
   with its thread CPU clock. It reports records per wall second and encode
   thread CPU per record, and the run fails unless the arm's records equal
   the input footer sum and every part reproduces.
9. Compares the first encode of every arm with the original part byte for
   byte. A mismatch is reported with the first differing section (in the
   original's section order, `footer` when every section matches) and the
   run exits non-zero. A part the row arm does not reproduce means the
   recovered or flagged settings are wrong: the run stops at that part.

Per arm, the JSON document on stdout carries the parts and records encoded,
the bytes, the parts reproduced byte for byte, and for each figure the median,
min, max and spread `(max - min) / median` over the repetitions of the summed
per-repetition CPU divided by records. stderr gets the same as a table. The
input part count and the footer record sum of every input part are taken
before any part is measured (`input_parts`, `input_footer_records`). The exit
status is non-zero unless every input part was measured, every arm encoded
exactly the record count the input parts' footers sum to, both decodes saw the
footer count of the parts they read, the first encode of every arm on every
part was byte identical, the thread-count arm's checks of step 8 held, and,
with `stage-timing`, the section checks of step 7 held. Repetitions of the
arms after the first are not compared.

## Commands

Build:

```sh
cargo build --release -p ravel-bench --bin rlog_writer_path_ab \
  --features stage-timing
```

Without `--features stage-timing` every arm runs except the section
breakdown.

Over published L1 segments copied to local disk (every `*.rseg` file in the
directory is read, in name order):

```sh
rlog_writer_path_ab --parts-dir /mnt/ssd/l1-parts --repetitions 5 \
  --threads 4 > writer-path-ab.json
```

If the parts were written with a non-default `rlog_zstd_level`, pass the
same level with `--zstd-level`; otherwise the row arm does not reproduce the
first part and the run stops.

Synthetic fixture:

```sh
rlog_writer_path_ab --fixture --repetitions 7 > writer-path-ab.json
```

Feed arm flags:

- `--feed-run-rows N` (default 8): rows per run the `feed` arm gathers on
  its own. 0 is refused with exit 2.
- `--expect-feed-ratio MIN,MAX`: `feed_ratio` is the `feed` arm's
  (`feed_decode_gather_append_us_per_record` median plus
  `feed_encode_us_per_record` median) divided by (`decode_rebuild_us_per_record`
  plus the `row` arm's `encode_thread_cpu_us_per_record` median). With the
  flag the run exits 1 when `feed_ratio` is missing, appears more than once in
  the JSON document or lies outside the closed band. Without it the figure is
  reported (JSON and the stderr line `feed run rows N: ...`) and not checked.
  Fixture result and bands: `single-level-feed-stage0.md`.

The variation arms, the section breakdown and the thread-count arm run on the
`columnar` arm's input only; the `feed` arm is not part of them.

The fixture is not the `rlog_compaction_profile` generator, which lives in
that binary and is not shared code. `--fixture` writes `--fixture-inputs` L0
objects (default 24) of `--fixture-records` records each (default 4,000;
40 streams, a few Str/I64/F64 attributes, word bodies) with ravel-logseg on a
`MemoryStore`, commits them, and compacts the bucket with the real
`ravel_maintain::compact_bucket` under the default `CompactorConfig` with
`rlog_l1_part_memory_target_bytes` set to
`--fixture-part-memory-target-bytes` (default 8 MiB) so the bucket closes
several parts. The parts measured are the ones that compaction published.

## Pre-registered expectation for the `--parts-dir` run

Written before the production run that issue #3853 gates on. The figure that
decides the scatter route is the encode-only thread CPU saving of the
`columnar` arm against the `row` arm, `(row - columnar) / row` of the
`encode_thread_cpu_us_per_record` medians.

| Figure | Expected | Counts as a miss |
|---|---|---|
| `(row - columnar) / row`, encode only | 10 % to 35 % (predicted; the fixture measured 21 %) | below 10 % or above 35 % |
| Same, encode plus batch build | 5 % to 30 % (predicted; the fixture measured 16 %) | below 5 % or above 30 % |
| Spread of each arm's encode median | under 5 % | 5 % or more: rerun on a quieter host before reading the deltas |
| `parts` / `input_parts`, every arm's `parts_byte_identical` | all equal | any difference (the tool exits non-zero) |
| Every arm's `records` | equal to `input_footer_records` | any difference (the tool exits non-zero) |

A miss is investigated before the figure is used: first that the parts and
flags are the ones stamped, then which phase moved. The pre-registration
comment on issue #3853 that carries this table is https://github.com/NOFireAI/ravel/issues/3853#issuecomment-7461513071. It was posted
after a first 6-part, one-repetition production run, so that run is not a
pre-registered result; the next full run is.

## Fixture result, T1b arms (measured 2026-12-06)

This run was not pre-registered. It is the template for the stamp and a check
that the tool works, not a result for the #3853 decision.

| What | Value |
|---|---|
| Host | x86_64, 16 vCPU (`nproc`), 30.6 GiB RAM (`MemTotal` 32,132,612 kB), kernel 7.0.0-1011-aws; fleet amd64 executor, shared with other builds |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Source | built on top of commit e3f04fd (the dispatch base) with this binary added |
| Build | `cargo build --release -p ravel-bench --bin rlog_writer_path_ab` |
| Command | `rlog_writer_path_ab --fixture --repetitions 7` |
| Input | 8 L1 segments, 96,000 records, 2,796,575 bytes |
| Recovered settings | write version 5, no indexed fields, no KEY_IDX fields, no sort descriptor, generation 0, token blooms on with `BloomScope::All` (all 8 parts) |
| Decode | 0.441 us/record thread CPU (not in any arm figure). Measured before settings recovery got its own window; the parts carry no POSTINGS, so no probe encode ran inside it |
| Exit | 0; every arm 96,000 records, 8/8 parts' first encode byte identical |

Encode thread CPU per record, 7 repetitions:

| Arm | Median us | Min us | Max us | Spread | Batch build us | Encode + build us |
|---|---|---|---|---|---|---|
| `row` | 2.907 | 2.898 | 2.939 | 1.4 % | 0 (not timed) | 2.907 |
| `columnar` | 2.297 | 2.273 | 2.321 | 2.1 % | 0.148 | 2.447 |
| `columnar_dict` | 2.348 | 2.336 | 2.365 | 1.2 % | 0.231 | 2.582 |

Wall time per record matched thread CPU to three decimals in every arm (the
encode is single threaded).

On this fixture the columnar push encodes for about 21 % less thread CPU
than the row push, and about 16 % less once the batch build is counted. A
batch built by the ingest path from source columns would not pay the
`try_from_records` build, so the encode-only figure is the bound for that
case. The dictionary shape did not help here. The fixture has few, short
attributes; the figure that decides the question is the run over the
production parts.

## Pre-registered expectation for the T1c arms on the `--parts-dir` run

Written before any production run of the T1c arms (issue #4934). The
predicted values are the real-part A/B in issue #3853 comment
https://github.com/NOFireAI/ravel/issues/3853#issuecomment-7461107692, which
measured the `rebuild_record` decode at about 28.7 us/record and the
columnar encode at about 15.5 us/record on production parts. The bands are
this document's.

| Figure | Predicted (source: comment 7461107692) | Counts as a miss |
|---|---|---|
| `decode_rebuild_us_per_record` | about 28.7; band 20 to 40 | below 20 or above 40 |
| `columnar` arm `encode_thread_cpu_us_per_record` median | about 15.5; band 11 to 21 | below 11 or above 21 |
| `decode_gather_us_per_record` / `decode_rebuild_us_per_record` | well below 1; band under 0.5 | 0.5 or more |
| `gather` arm `parts_byte_identical`, `gathered_records` | every part; equal to `input_footer_records` | any difference (the tool exits non-zero) |
| `encode_sections.unattributed_pct` | 0 to 5 % | outside (the tool exits non-zero) |
| `threads_arm.records`, `threads_arm.parts_byte_identical` | `input_footer_records`; every part | any difference (the tool exits non-zero) |
| `threads_arm.records_per_wall_s` at `--threads N` over the same figure at `--threads 1`, on an 8-vCPU host (4 physical cores) | 0.6 N to 0.95 N for N up to 4; 3.0 to 5.5 for N = 6 or 8 (predicted: SMT siblings add less than a core each) | outside the band |
| `threads_arm.encode_thread_cpu_us_per_record` at `--threads N` over the `columnar` arm's median | 1.0 to 1.15 for N up to 4; 1.1 to 1.6 for N = 6 or 8 (predicted) | outside the band |
| `zstd1` variation: encode CPU over the `columnar` arm; `bytes_vs_original_pct` | 0.90 to 1.00; +1 % to +6 % (predicted; the fixture measured 0.97 and +2.15 %) | outside either band |
| `no_token_blooms` variation: encode CPU over the `columnar` arm; `bytes_vs_original_pct` | 0.45 to 0.80; -3 % to -10 % (predicted; the fixture measured 0.46 and -6.24 %) | outside either band |
| `postings_original` variation: encode CPU over the `columnar` arm; parts whose bytes differ | 0.97 to 1.03; none unless the capped-field retry added a field for that part | outside the band, or a differing part with no retry field |

The threads and variation rows were added on 2026-12-06 while two 20-part
production runs at `--threads 1` were in progress and before any of their
output was read; those runs test the variation rows, and the threads rows
wait for a run at N above 1. The `zstd1` and `no_token_blooms` predictions
also draw on a node-wide `perf` sample of a real level-2 merge taken the
same day (issue #3853), in which zstd compression was about 3 % of busy CPU
and bloom building with its hashing about a quarter.

The fixture below measured the gather ratio at 0.79, above the band. The
prediction rests on production parts carrying more and longer attributes per
record than the fixture, which is what makes rebuilding a `LogRecord` per row
costly; a miss on production parts is read as that premise failing.

## Fixture result, T1c arms (measured 2026-12-06)

This run was not pre-registered. It checks that the new arms work and is the
template for the stamp, not a result for the #3853 decision.

| What | Value |
|---|---|
| Host | x86_64, 16 vCPU (`nproc`), 30.6 GiB RAM (`MemTotal` 32,132,612 kB), kernel 7.0.0-1011-aws; fleet amd64 executor, shared with other builds |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Source | built on top of commit 1b53f79 (the dispatch base) with this change |
| Build | `cargo build --release -p ravel-bench --bin rlog_writer_path_ab --features stage-timing` |
| Commands | `rlog_writer_path_ab --fixture --repetitions 7 --threads 4` (every table below), and the same with `--threads 1` (the one-thread row of the thread-count table) |
| Input | 8 L1 segments, 96,000 records, 2,796,575 bytes |
| Recovered settings | write version 5, no indexed fields, no KEY_IDX fields, no sort descriptor, generation 0, token blooms on with `BloomScope::All` (all 8 parts); the capped-field retry ran on no part |
| Exit | 0 for both runs; every arm 96,000 records and 8/8 parts byte identical; 96,000 gathered rows; 56/56 section encodes byte identical; thread-count arm 96,000 records, 8/8 parts identical |

Decode thread CPU per record (not in any arm figure):

| Decode | us/record |
|---|---|
| `decode_rebuild_us_per_record` | 0.435 |
| `decode_gather_us_per_record` | 0.342 |

Encode thread CPU per record, 7 repetitions:

| Arm | Median us | Min us | Max us | Spread | Batch build us |
|---|---|---|---|---|---|
| `row` | 2.909 | 2.878 | 3.010 | 4.5 % | 0 (not timed) |
| `columnar` | 2.325 | 2.288 | 2.394 | 4.6 % | 0.150 |
| `columnar_dict` | 2.414 | 2.346 | 2.557 | 8.7 % | 0.238 |
| `gather` | 2.201 | 2.176 | 2.247 | 3.2 % | 0 (the gather decode) |

Variations of the `columnar` arm, 7 repetitions:

| Variation | Encode median us | Spread | Bytes | Against the original |
|---|---|---|---|---|
| `zstd1` | 2.252 | 6.4 % | 2,856,778 | +2.15 % |
| `no_token_blooms` | 1.075 | 5.6 % | 2,622,153 | -6.24 % |
| `postings_original` | 2.292 | 1.6 % | 2,796,575 | 0 % (same settings as `columnar` on all 8 parts) |

Encode sections of the `columnar` arm, wall time summed over 56 encodes (8
parts, 7 repetitions), 2.312 us/record measured:

| Row | us/record | Share |
|---|---|---|
| `sort_and_grouping` | 0.020 | 0.9 % |
| `string_and_dictionary_column_build` | 0.484 | 20.9 % |
| `page_encoding_and_page_choice` | 0.323 | 14.0 % |
| `zstd` | 0.210 | 9.1 % |
| `bloom_staging_and_build` | 1.227 | 53.1 % |
| `postings` | 0.002 | 0.1 % |
| `skip_idx_and_key_idx` | 0.000 | 0.0 % |
| `section_framing` | 0.023 | 1.0 % |
| `unattributed` | 0.024 | 1.0 % |

The page zstd replay moved 0.206 us/record (0.005 of it row-group dictionary
pages) from the page row to the `zstd` row.

Thread-count arm, `columnar`:

| `--threads` | Records per wall second | Encode thread CPU us/record |
|---|---|---|
| 1 | 435,435 | 2.294 |
| 4 | 1,435,422 | 2.455 |

On this fixture the gather decode costs 0.79 of the `rebuild_record` decode,
and its batches encode for about 5 % less thread CPU than the `columnar` arm's.
Bloom construction is about half of the columnar encode, and turning token
blooms off cuts the encode by 54 % while the object shrinks by 6 %. zstd level 1
saved about 3 % of the encode for objects 2 % larger. The `postings_original`
arm says nothing about the capped-field retry here: the fixture parts carry no
POSTINGS, so its settings equal the `columnar` arm's and its difference is
noise. Four threads gave 3.3 times the one-thread rate, with per-record CPU 7 %
higher.
