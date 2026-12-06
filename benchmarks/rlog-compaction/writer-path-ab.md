# RLOG writer path A/B: row versus columnar encode

`rlog_writer_path_ab` (crates/ravel-bench/src/bin/rlog_writer_path_ab.rs,
issue #4929, issue #3853 phase 3 task T1b) measures what the RLOG writer
costs per record when the compactor feeds it rows, as it does today, against
feeding it a columnar batch. It changes no library behaviour.

## What it measures

For every input part it:

1. Reads the footer and decodes every record (`RlogReader::scan` with an
   empty `And` predicate). The decode is timed on its own and reported as
   `decode_thread_cpu_us_per_record`; it is never part of an arm's figure.
2. Recovers the writer settings the part was written with. From the bytes:
   identity, level, input set hash and part index, sort descriptor and
   clustering generation (footer); write version (trailer); bloom scope and
   whether token blooms were on (BLOOM's covered column list); indexed fields
   (POSTINGS, with a retry that adds fields above the POSTINGS distinct cap
   when the first try leaves POSTINGS different); KEY_IDX fields (KEY_IDX
   header). An RLOG object does not record the zstd level, the page choice,
   the blocks per row group or the records per block, so those come from
   flags whose defaults are the compactor's: `--zstd-level 3`
   (`DEFAULT_RLOG_ZSTD_LEVEL`), `--page-choice estimated` (the L1 page
   choice), `--group-target-blocks 32`, `--block-target-records 8192`.
3. Encodes the part three ways, each with a fresh writer built with those
   settings and closed with `finish_compacted`:
   - `row`: `RlogWriter::push` of the decoded `LogRecord`s;
   - `columnar`: `RlogWriter::push_columnar` of
     `ColumnarLogBatch::try_from_records`;
   - `columnar_dict`: the same batch after `with_dictionaries`, so every
     Str/Bytes column carries its dictionary shape. Today's API supports it,
     so the arm is always available.
4. Times each encode (writer construction, push, finish) with the encoding
   thread's CPU clock and with wall time. The batch build of the two columnar
   arms is timed separately (`batch_build_thread_cpu_us_per_record`), and
   `encode_plus_build_thread_cpu_us_per_record` adds the two. The row arm's
   input is a clone of the decoded rows and is not timed. `--repetitions N`
   encodes every part N times per arm, interleaved, with the arm order
   rotated each repetition.
5. Compares the first encode of every arm with the original part byte for
   byte. A mismatch is reported with the first differing section (in the
   original's section order, `footer` when every section matches) and the
   run exits non-zero. A part the row arm does not reproduce means the
   recovered or flagged settings are wrong: the run stops at that part.

Per arm, the JSON document on stdout carries the parts and records encoded,
the bytes, the parts reproduced byte for byte, and for each figure the median,
min, max and spread `(max - min) / median` over the repetitions of the summed
per-repetition CPU divided by records. stderr gets the same as a table. The
exit status is non-zero unless every arm encoded exactly the record count the
parts' footers sum to, the decode saw that same count, and every encode was
byte identical.

## Commands

Build:

```sh
cargo build --release -p ravel-bench --bin rlog_writer_path_ab
```

Over published L1 segments copied to local disk (every `*.rseg` file in the
directory is read, in name order):

```sh
rlog_writer_path_ab --parts-dir /mnt/ssd/l1-parts --repetitions 5 \
  > writer-path-ab.json
```

If the parts were written with a non-default `rlog_zstd_level`, pass the
same level with `--zstd-level`; otherwise the row arm does not reproduce the
first part and the run stops.

Synthetic fixture:

```sh
rlog_writer_path_ab --fixture --repetitions 7 > writer-path-ab.json
```

The fixture is not the `rlog_compaction_profile` generator, which lives in
that binary and is not shared code. `--fixture` writes `--fixture-inputs` L0
objects (default 24) of `--fixture-records` records each (default 4,000;
40 streams, a few Str/I64/F64 attributes, word bodies) with ravel-logseg on a
`MemoryStore`, commits them, and compacts the bucket with the real
`ravel_maintain::compact_bucket` under the default `CompactorConfig` with
`rlog_l1_part_memory_target_bytes` set to
`--fixture-part-memory-target-bytes` (default 8 MiB) so the bucket closes
several parts. The parts measured are the ones that compaction published.

## Fixture result (measured 2026-12-06)

| What | Value |
|---|---|
| Host | x86_64, 16 vCPU (`nproc`), 30.6 GiB RAM (`MemTotal` 32,132,612 kB), kernel 7.0.0-1011-aws; fleet amd64 executor, shared with other builds |
| Toolchain | rustc 1.100.0 (0ef1bc386 2026-11-09) |
| Source | built on top of commit e3f04fd (the dispatch base) with this binary added |
| Build | `cargo build --release -p ravel-bench --bin rlog_writer_path_ab` |
| Command | `rlog_writer_path_ab --fixture --repetitions 7` |
| Input | 8 L1 segments, 96,000 records, 2,796,575 bytes |
| Recovered settings | write version 5, no indexed fields, no KEY_IDX fields, no sort descriptor, generation 0, token blooms on with `BloomScope::All` (all 8 parts) |
| Decode | 0.441 us/record thread CPU (not in any arm figure) |
| Exit | 0; every arm 96,000 records, 8/8 parts byte identical |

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
