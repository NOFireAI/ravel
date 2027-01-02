# Inspecting data

`ravel-cli` reads segments and commit records directly from the object
store. It does not need a running `ravel-server`.

No published image carries `ravel-cli`. Build it from source with
`cargo build -p ravel-cli --release`, which leaves the binary at
`target/release/ravel-cli`. The examples invoke it as `ravel-cli`, so put
`target/release` on your `PATH` or type the full path.

The examples run against the bucket that `make demo` writes to
([getting started](getting-started.md#building-from-source)). Every command
needs the same store flags:

```sh
export RAVEL_S3_ENDPOINT=http://127.0.0.1:9000
export RAVEL_S3_BUCKET=ravel-dev
export RAVEL_S3_ACCESS_KEY=ravel
export RAVEL_S3_SECRET_KEY=ravel-dev-secret
```

## Key layout

![tenancy and key layout](../diagrams/tenancy-key-layout.svg)

Everything lives under one bucket root, prefixed by a hash of the tenant
name ([docs/catalog-and-mvcc.md](../catalog-and-mvcc.md)):

```
t/<tenant_hash>/m/l0/<shard>/<writer_id>.<epoch>.<seq>.<hash16>.rseg   segment (data) object
t/<tenant_hash>/m/c/<shard>/<ingest_hour>/<writer_id>.<epoch>.<seq>.cmt commit record
```

- `tenant_hash` is a hex-encoded BLAKE3 hash of the tenant name. Under the
  default posture it is a keyed hash. A fresh bucket refuses to start unless
  the server names a deployment key with `--tenant-hash-key-file` or opts out
  with `--tenant-hash-unkeyed`, which selects the plain unkeyed hash. The
  bucket pins the choice permanently on first use.
- `m` is the signal letter for metrics. Logs use `l` and spans use `s`.
  - Logs have their own RLOG object format. See [`rlog inspect`](#rlog-inspect).
  - Spans have the RSPAN format
    ([span-segment-format.md](../span-segment-format.md)) and a SQL query path
    over the `spans` table.
- `shard` is the ingest shard, zero-padded to 4 digits.
- `ingest_hour` is the UTC hour that the commit landed in (`YYYYMMDDTHH`).
  With it, the catalog finds recent commits by listing a small, bounded set of
  prefixes instead of the whole bucket.

## `catalog list`

The command shows which segments are visible now.

```sh
ravel-cli catalog list --tenant demo-tenant --hours 1
```

```
t/3f2a.../m/l0/0000/6a9c....rseg shard=0 samples=120 series=3 min_event_ts_ns=1732400000000000000 max_event_ts_ns=1732400059000000000 created_unix_ns=1732400060123456789
1 segment(s)
```

The command resolves the same catalog snapshot that a query resolves, over
the last `--hours` hours (default 1<!-- pin: cli:catalog list:--hours -->) and `--shards` shards (default 4<!-- pin: cli:catalog list:--shards -->).
`--shards` must match the shard count that the writer used, which is `4` for
`make demo`.

Each line is one committed segment. It shows the data object key that the
segment is stored under, its shard, its sample and series counts, its
event-time span, and when the flush that created it ran (`created_unix_ns`).
Use this command to get a real key for `segment inspect` or `commit decode`.

## `segment inspect`

The command shows what one segment contains.

![RSEG layout](../diagrams/rseg-layout.svg)

A segment is RSEG version 7 or 8, and `version:` in the output says which. Ravel
writes 7 until an operator activates 8
([Rolling a format bump](operations/maintenance.md#rolling-a-format-bump)).

```sh
ravel-cli segment inspect \
  "t/c5c5.../m/l0/0000/6a9c....rseg"
```

```
total_size: 924
trailer_offset: 908
version: 7
footer_offset: 660
tenant_hash: c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7
shard: 7
writer_id: golden-v7-writer
writer_epoch: 7
writer_seq: 70
min_event_ts_ns: 1650000000000000000
max_event_ts_ns: 1650000000000000758
min_ingest_ts_ns: -2000
max_ingest_ts_ns: 30000
sample_count: 15
series_count (footer): 9
base_created_unix_ns: 219
level: 1
input_set_hash: 4747474747474747474747474747474747474747474747474747474747474747
part_index: 2
sections:
  kind=1 name=LABEL_DICT offset=0 len=106 uncompressed_len=111 comp=2
  kind=5 name=SERIES_IDS offset=106 len=148 uncompressed_len=148 comp=0
  kind=6 name=SERIES_META offset=254 len=116 uncompressed_len=200 comp=2
  kind=3 name=TS_PAGES offset=370 len=75 uncompressed_len=75 comp=0
  kind=4 name=VAL_PAGES offset=448 len=75 uncompressed_len=75 comp=0
  kind=7 name=HIST_PAGES offset=523 len=96 uncompressed_len=96 comp=0
  kind=10 name=EXEMPLARS offset=619 len=41 uncompressed_len=41 comp=0
schema_count (derived): 1
  schema[0]: __name__,inst,job
series_count (decoded): 9
series:
  series_id=00000000000000000000000000000000 labels=__name__=golden_v7,inst=i0,job=job0 sample_count=1 min_ts_ns=1650000000000000000 max_ts_ns=1650000000000000000 value_kind=HIST_SPANS run_count=1
    run[0] created_unix_ns=219 writer_epoch=2 writer_seq=3 sample_count=1 ts_range=[370, 377) hist_range=[523, 555)
    hist[0]: ts_ns=1650000000000000000 scale=2 zero_threshold=0.000001 sum=0.125 reset_hint=UNKNOWN
      count_kind=INT zero_count=1 count=4
      positive: spans=[(0, 2)] counts=[2,1]
      negative: spans=[] counts=[]
  series_id=010000000000010000000100000001b3 labels=__name__=golden_v7,inst=i1,job=job1 sample_count=2 min_ts_ns=1650000000000000001 max_ts_ns=1650000000000000751 value_kind=VAL_SCALAR run_count=1
    run[0] created_unix_ns=220 writer_epoch=2 writer_seq=3 sample_count=2 ts_range=[377, 386) val_range=[448, 460)
  ... (7 more series)
```

Field by field:

- `total_size`, `trailer_offset`, `footer_offset`: the byte layout of the
  object. RSEG segments are footer-first-readable. The 16-byte trailer at
  the very end gives the length and checksum of the footer. A reader therefore
  needs one suffix GET to find and validate the footer before it fetches
  anything else.
- `version`: the trailer format version, always `7`. A non-7 version gets a
  typed error. Ravel never half-parses it.
- `tenant_hash`, `shard`, `writer_id`, `writer_epoch`, `writer_seq`: the
  identity components embedded in the object's key and its commit token. Use
  them to confirm that a segment and a commit token or record agree on what
  wrote it.
- `min/max_event_ts_ns`: the span of sample timestamps inside the segment.
- `min/max_ingest_ts_ns`: when this server received those points.
- `base_created_unix_ns`, `level`, `part_index`: compaction provenance from
  the footer. An L0 flush stamps `level = 0`, `part_index = 0`. A compacted
  object carries real values (as here). `base_created_unix_ns` is the
  minimum run creation time, the base that the per-run `created_unix_ns`
  deltas reconstruct against.
- `sample_count`, `series_count (footer)`: the totals that the footer claims.
- `sections`: the sections of the object and their byte ranges:
  - `kind=1` `LABEL_DICT`: the string table.
  - `kind=5` `SERIES_IDS`: the sorted ids.
  - `kind=6` `SERIES_META`: the run-major catalog. It holds the schema, value
    kind, and per-run provenance and page ranges of each series.
  - `kind=3` `TS_PAGES`.
  - `kind=4` `VAL_PAGES`: scalar values. Absent when no series is scalar.
  - `kind=7` `HIST_PAGES`: histogram values. Absent when no series is a
    histogram.
  - `kind=8` `SERIES_IDX` and `kind=9` `SERIES_META_CHUNKS`: the sparse
    catalog. A large object (`series_count >= 4096`) carries these two in
    place of the whole `SERIES_META`.
  - `kind=10` `EXEMPLARS`: the exemplars that samples in this object
    carried. The section is present only when at least one sample carried
    one. An absent `EXEMPLARS` section is normal and is not an error.

  `comp` is the raw wire integer (`0` none, `1` lz4, `2` zstd).
- `schema_count (derived)` / `schema[N]:`: SERIES_META groups series by
  distinct label-*name* set (a "schema"). Each line lists the names of that
  schema, resolved through `LABEL_DICT`. `ravel-cli` derives this from the
  decoded per-series label sets.
- `series`: one line per series: id, resolved labels, sample count,
  event-timestamp bounds, `value_kind` (`VAL_SCALAR`, `HIST_SPANS`, and in a
  version 8 segment also `DELTA_SCALAR` or `DELTA_HISTOGRAM`), and
  `run_count`. Each series then prints one `run[N]` line per run:
  - Each `run[N]` line gives its provenance (`created_unix_ns`,
    `writer_epoch`, `writer_seq`), its sample count, and the **absolute** byte
    ranges of the TS and VAL-or-HIST pages of that run
    (`ts_range`/`val_range`/`hist_range`, half-open `[start, end)`).
  - `ravel-cli` reconstructs these ranges from SERIES_META the way the reader
    does before it fetches the bytes.
  - An L0 flush produces one run per series. A compacted object can carry
    several.
- Every run of a histogram kind (`HIST_SPANS`, `DELTA_HISTOGRAM`) is followed by one `hist[N]:` line per decoded
  histogram sample. Each line gives `scale`, `zero_threshold`, `sum` (`none`
  if absent), and `reset_hint`, then `count_kind` (`INT`/`FLOAT`) with
  `zero_count`/`count`, then the spans (`(offset, length)` pairs) and bucket
  counts of the positive and negative sides, in stored order.
- `series_count (decoded)`: the series count from a decode of the catalog,
  which does not trust the footer alone. If it matches
  `series_count (footer)`, the segment is internally consistent.

## `rlog inspect`

The command shows what one log segment contains.

Log data lives in RLOG objects (`.rlog`), the columnar log segment format
([docs/log-segment-format.md](../log-segment-format.md), trailer version 5 or 6).
RLOG shares the 16-byte trailer, the protobuf footer, and the crc32c
discipline with RSEG, and it has its own sections. The ingest path writes RLOG
objects. The `logs` SQL table on `POST /api/v1/sql` reads them back.
Maintenance compacts and retains them.

The writer of the format wrote the object below directly, not through the
ingest path, to show the format in isolation.

```sh
ravel-cli rlog inspect "t/abab.../l/l0/0000/....rlog"
```

```
total_size: 913
version: 5
signal: 2
tenant_hash: abababababababababababababababab
shard: 3
writer_id: cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd
writer_epoch: 7
writer_seq: 42
min_ts_ns: 100
max_ts_ns: 250
min_observed_ts_ns: 105
max_observed_ts_ns: 255
record_count: 4
block_count: 2
stream_count: 2
level: 0
input_set_hash: 
part_index: 0
sort_descriptor: none
clustering_generation: 0
sections:
  kind=1 name=STREAM_DIR offset=0 len=64 comp=zstd uncompressed_len=96
  kind=2 name=FIELD_DIR offset=64 len=30 comp=zstd uncompressed_len=21
  kind=3 name=BLOCKS offset=94 len=120 comp=none uncompressed_len=120
  kind=4 name=SKIP_IDX offset=214 len=75 comp=zstd uncompressed_len=104
  kind=8 name=PAGE_DIR offset=289 len=164 comp=zstd uncompressed_len=193
  kind=5 name=BLOOM offset=453 len=175 comp=none uncompressed_len=175
  kind=6 name=POSTINGS offset=628 len=66 comp=none uncompressed_len=66
skip_index level 0 (2 block(s)):
  block[0] offset=0 len=113 crc32c=941f3f49 record_count=2 ts_range=[100, 200] stream_ref_range=[0, 0]
    stat column_id=10 type=i64 min_bits=200 max_bits=504 null_count=0 has_nan=false resolved_min=200 resolved_max=504
  block[1] offset=4 len=116 crc32c=88078374 record_count=2 ts_range=[150, 250] stream_ref_range=[1, 1]
    stat column_id=10 type=i64 min_bits=200 max_bits=401 null_count=0 has_nan=false resolved_min=200 resolved_max=401
stream_dir (2 entry(ies)):
  stream_ref=0 stream_id=01000000000000000000000000000000 blob_len=27 blocks=[0, 0]
  stream_ref=1 stream_id=02000000000000000000000000000000 blob_len=27 blocks=[1, 1]
field_dir (2 entry(ies)):
  column_id=10 name=code type=i64 present_blocks=2 null_count=0
  column_id=11 name=svc type=str present_blocks=2 null_count=0
bloom_coverage (3 column(s)):
  column_id=4 name=severity_text kind=fixed
  column_id=5 name=body kind=fixed
  column_id=11 name=svc kind=str
page_dir (1 row_group(s)):
  row_group[0] first_block=0 block_count=2 chunks=9
  row_groups 1, blocks 2, group_target_blocks implied >= 2
```

Field by field:

- `total_size`, `version`, `signal`: the byte length of the object, the
  trailer format version, and the signal byte (`2` = logs). The version is
  `5`, or `6` in an object written after `rlog` was activated at 6. The reader
  accepts those two versions, and any other version gets a typed error. Like RSEG, the object is footer-first-readable: the 16-byte
  trailer at the end gives the length and crc of the footer, and a reader
  validates the footer in one suffix GET before it fetches anything else.
- `tenant_hash`, `shard`, `writer_id`, `writer_epoch`, `writer_seq`: the
  identity components. They must match the commit record that the reader
  resolved the object from. `writer_id` and `tenant_hash` are printed as hex.
- `min/max_ts_ns`: the span of record event timestamps.
  `min/max_observed_ts_ns`: the span of observed (ingest-side) timestamps.
  These four values plus the counts are level 2 of the skip index, the
  whole-object summary in the footer.
- `record_count`, `block_count`, `stream_count`: the totals that the footer
  claims.
- `level`, `input_set_hash`, `part_index`: compaction provenance,
  the same convention that RSEG uses. An L0 flush object (every object shown in
  this guide) stamps the sentinels `level=0`, empty `input_set_hash`, and
  `part_index=0`. An L1 compacted object carries real values.
- `sort_descriptor`, `clustering_generation`: the clustering key that the
  records of the object were sorted by, and the tenant clustering generation
  that the object was written under.
  - `none` means the default order: the records of each stream by `ts`.
  - With generation `0`, the tenant never set a key or a bloom scope.
  - With a nonzero generation, the key was cleared. Or the tenant never set
    one, and a bloom scope or declared-column change gave it a generation.
  - A clustered object prints `sort_descriptor: bucket_width=6h key_columns=2`
    followed by one `key[i] name=... type=...` line per key column.
- `sections`: the mandatory sections and their byte ranges:
  - `kind=1` `STREAM_DIR`: stream_id to canonical resource+scope blob and
    block range.
  - `kind=2` `FIELD_DIR`: dynamic attribute columns.
  - `kind=3` `BLOCKS`: the columnar row blocks, in row groups.
  - `kind=4` `SKIP_IDX`: the multi-level min/max index.
  - `kind=8` `PAGE_DIR`: per row group, per column chunk, per page: offset,
    length, encoding, and crc32c.
  - `kind=5` `BLOOM`: per-block token blooms.

  `kind=6` `POSTINGS` is optional and present here because the object declared
  an indexed field. STREAM_DIR, FIELD_DIR, SKIP_IDX, and PAGE_DIR use
  whole-section zstd (`comp=zstd`). BLOCKS and BLOOM are containers that a
  reader reads entry by entry, so they are `comp=none`. `comp` is printed by
  name (`none`/`zstd`).

  `kind=9` `KEY_IDX` is optional and present only when the tenant declared
  exact-key index fields (see `key_idx` below). Its line adds `prefix_len`,
  the bytes a probe reads first.
- `skip_index level 0`: one line per row block. Each line gives its byte
  `offset` (into BLOCKS) and `len`, the `crc32c` that the reader verifies
  before it decodes the block, `record_count`, and the `ts_range` and
  `stream_ref_range` of the block (both inclusive). The skip index prunes on
  those two ranges.

  `offset` and `len` describe the *page span* of the block, not a contiguous
  block. The pages of a row group are stored column-major, so the spans of
  consecutive blocks overlap. The `crc32c` covers the pages of the block
  concatenated in column-id order, not a contiguous byte range. The pages
  themselves are located through `PAGE_DIR`.

  Under each block line is one `stat` line per numeric column that the records
  of the block resolve a value for: `column_id`, `type`
  (`i64`/`f64`/`bool`/`bytes`), `min_bits`/`max_bits`, `null_count`, and
  `has_nan`. `min_bits`/`max_bits` are the bit pattern that the min/max are
  stored as: two's complement for i64, and `to_bits` for f64, so f64
  comparison is bit-exact. In the example, both blocks carry column 10
  (`code`), an i64 attribute. The string column `svc` is not numeric and so
  has no stat.

  A stat bounds the value that each row *resolves* for the column's attribute
  name, not the content of the column's value page. Resolution is what a query
  sees: the record's resource and scope attributes, overridden by the record's
  own. A record that carries `code` twice (two types, or a duplicate that
  spilled into `attrs_raw`) is reduced to the one value that a read reports. A row whose resolved value is
  of another type, or which resolves the name to nothing, counts in
  `null_count` instead. Three consequences follow from this rule:

  - The `null_count` of a `stat` can exceed the `field_dir` `null_count` of
    the same column, which counts raw column presence.
  - The bounds can exclude a value stored in the block.
  - A stat can appear for a column that the block has no page for at all. This
    happens when its records resolve the name off their resource or scope and
    do not carry it themselves.
- `stream_dir`: one line per stream, in the sorted stream_id order of the
  object. The line number is the `stream_ref` used everywhere else (the
  0-based ordinal of the entry). `stream_id` is the 16-byte identity in hex.
  `blob_len` is the length of the canonical resource+scope attribute blob.
  `blocks` is the inclusive block range that holds the records of that stream,
  printed half-open.
- `field_dir`: one line per dynamic attribute column: `column_id` (dynamic
  columns start at 10; fixed columns 0..=9 are implicit and never listed),
  `name`, `type`, `present_blocks` (blocks with at least one value), and the
  object-wide `null_count`. A key seen with two value types appears as two
  entries (per-type splitting). In a version 6 object each line also gives
  `origin=attribute`, or `origin=body_path` for a column copied out of the JSON
  body, which prints `path=` with the path's keys as a JSON array in place of
  `name`.
- `body_paths`: printed for a version 6 object only. One line per body path the
  object extracted, with `path` and `type`. A path that is not listed was not
  extracted for this object, which says nothing about what its bodies hold. The
  ingest log flush extracts the paths the tenant declares. A compacted object
  lists every path that one of the objects it was made from listed, up to the
  1,000-column cap. The list of an alert object or an audit object is empty:

  ```
  field_dir (2 entry(ies)):
    column_id=11 origin=attribute name=code type=i64 present_blocks=2 null_count=0
    column_id=10 origin=body_path path=["user","id"] type=str present_blocks=2 null_count=0
  body_paths (1 path(s)):
    path=["user","id"] type=str
  ```
- `bloom_coverage`: the columns that the filters of BLOOM cover, named through
  FIELD_DIR (`kind=fixed` for the fixed columns, otherwise the type of the
  attribute column). The default scope covers `body`, `severity_text`, and
  every string attribute column. A word or equality predicate on a column that
  the list omits is never bloom-pruned.
- `page_dir`: the row groups decoded from PAGE_DIR after validating chunk
  extents against BLOCKS, total block count against SKIP_IDX and the footer,
  and dictionary page column types. Prints one `row_group[i]` line per group
  with its `first_block`, `block_count`, and column `chunks` count, followed by
  a summary line giving `row_groups`, total `blocks`, and the implied
  `group_target_blocks` lower bound (`>= max block_count`).
- `key_idx`: printed only when the object has a KEY_IDX section. The header
  line gives the section's `version` byte (2 from a current RLOG writer,
  whose keys follow the reader's resolution of declared fields; 1 on an older
  RLOG object, whose keys may not), `bucket_bits` (each field has
  `2^bucket_bits` buckets), `prefix_len`, and the field count. Then one line
  per indexed field: its `key_type` (`I64`, `Str`, `Bytes`, or `Id16` for
  `trace_id`), `entries` (distinct key and block pairs), the bucket count,
  and the spread of entries over buckets (min, median, max, and how many are
  empty). The object above, written with `svc` and `code` indexed, adds:

  ```
    kind=9 name=KEY_IDX offset=214 len=2244 comp=none uncompressed_len=2244 prefix_len=2091
  key_idx: version=2 bucket_bits=8 prefix_len=2091 fields=2
    field name=code key_type=I64 entries=4 buckets=256 entries_per_bucket=[min=0 median=0 max=2] empty_buckets=253
    field name=svc key_type=Str entries=2 buckets=256 entries_per_bucket=[min=0 median=0 max=1] empty_buckets=254
  ```

  The section is crc-verified before anything is printed. No query reads
  the index yet.

- Beyond the crc, each entry's block ordinal is checked against the object's
  block count (RLOG's footer `block_count`; RSPAN uses the decoded SKIP_IDX's
  block count, the same bound the probe path binds against). An entry naming
  a block at or past that count is a finding, one line per finding, naming
  the field, the bucket, and the bad ordinal:

  ```
  key_idx finding: field=svc bucket=5 names block 2, object has 2 blocks
  ```

  Every bad entry is reported, not just the first. A section with one or more
  findings fails the inspect the same way a corrupt crc does (below): the
  finding lines print, then the command exits non-zero. `inspect kidx` (the
  leaf inspector, below) checks only the `.kidx` object's own grammar: a leaf
  carries no block count to check an ordinal against, so this check runs only
  on `rspan inspect` and `rlog inspect`.

A corrupt object never inspects as a success. The footer open protocol and
every section decode return a typed `Corrupted` error with a non-zero exit.
The lines printed before the failing section stay on stdout.

- A corrupt SKIP_IDX is an error, not a degrade. Its level-0 entries are the
  only source of block byte ranges and per-block checksums.
- BLOOM and KEY_IDX are read with their whole-section crc verified, so a
  damaged BLOOM or KEY_IDX fails `rlog inspect`. A query scan over the same
  object at worst prunes fewer blocks and still answers exactly.
- A KEY_IDX block-ordinal finding (above) is the same non-zero exit, even
  though the section's own crc is clean: the index resolved to a value the
  object cannot back.

## `rlog footprint`

The command attributes every stored byte of one or more RLOG objects to a
section, a column, and an encoding.

- It takes object keys or local paths. It also takes `--tenant <id>`, which
  measures every logs data object that the catalog resolves for that tenant
  over all time (live L0 flush and L1 compacted segments).
- Per object it fetches four ranges: the 16-byte trailer, the footer,
  FIELD_DIR, and PAGE_DIR. It never fetches page bodies, so the cost does not
  grow with the BLOCKS section.
- `--json` prints the same report as one JSON document, with the per-object
  figures under `objects` and the sums under `total`.

The figures below come from one small example object, and yours differ. The
BLOOM figure includes the covered-column list and its crc32c. A body path's
column is listed by its path, with type `body_str`, `body_i64` or `body_bool`.

```sh
ravel-cli rlog footprint a.rlog
```

```
object_count: 1
record_count: 12
total_bytes: 1134
gap_bytes: 0
page_stored_bytes: 264
objects:
  a.rlog version=5 level=0 records=12 bytes=1134
sections:
  BLOCKS count=1 bytes=264 uncompressed_bytes=264
  BLOOM count=1 bytes=255 uncompressed_bytes=255
  FIELD_DIR count=1 bytes=30 uncompressed_bytes=21
  FOOTER count=1 bytes=188 uncompressed_bytes=188
  PAGE_DIR count=1 bytes=235 uncompressed_bytes=319
  SKIP_IDX count=1 bytes=94 uncompressed_bytes=141
  STREAM_DIR count=1 bytes=52 uncompressed_bytes=50
  TRAILER count=1 bytes=16 uncompressed_bytes=16
columns:
  body type=fixed pages=3 stored_bytes=159 uncompressed_bytes=4144
    enc=plain pages=3 stored_bytes=159 uncompressed_bytes=4144
  code type=i64 pages=3 stored_bytes=15 uncompressed_bytes=15
    enc=delta_zigzag pages=3 stored_bytes=15 uncompressed_bytes=15
  flags type=fixed pages=3 stored_bytes=3 uncompressed_bytes=3
    enc=constant pages=3 stored_bytes=3 uncompressed_bytes=3
  observed_ts type=fixed pages=3 stored_bytes=12 uncompressed_bytes=12
    enc=for_bitpack pages=3 stored_bytes=12 uncompressed_bytes=12
  severity_num type=fixed pages=3 stored_bytes=3 uncompressed_bytes=3
    enc=constant pages=3 stored_bytes=3 uncompressed_bytes=3
  severity_text type=fixed pages=3 stored_bytes=21 uncompressed_bytes=21
    enc=dictionary pages=3 stored_bytes=21 uncompressed_bytes=21
  stream_ref type=fixed pages=3 stored_bytes=3 uncompressed_bytes=3
    enc=constant pages=3 stored_bytes=3 uncompressed_bytes=3
  svc type=str pages=3 stored_bytes=36 uncompressed_bytes=36
    enc=dictionary pages=3 stored_bytes=36 uncompressed_bytes=36
  ts type=fixed pages=3 stored_bytes=12 uncompressed_bytes=12
    enc=for_bitpack pages=3 stored_bytes=12 uncompressed_bytes=12
```

The figures reconcile per object, or the command prints no report:

- The `sections` bytes, including the `FOOTER` and `TRAILER` rows, plus
  `gap_bytes` (bytes that no section covers) sum to `total_bytes`.
- `page_stored_bytes`, the sum of the `stored_bytes` of every column, equals
  the `BLOCKS` section length.

The command refuses an object that breaks either rule, for example two
sections whose byte ranges overlap. The error names the object and the two
figures that differ, and the command exits non-zero.

- The `uncompressed_bytes` of a section is its length before whole-section
  zstd. It equals `bytes` for a `comp=none` section.
- The `stored_bytes` of a column is its page bytes as stored. A page of at
  least 512 bytes is stored zstd-compressed when that is smaller.
  `uncompressed_bytes` is the same pages before compression. The `body` column
  above shows 4144 bytes of text stored in 159.
- Fixed columns appear by name. Dynamic columns appear by their FIELD_DIR name
  and type. A column that PAGE_DIR has no chunk for is not listed.
- A column stores one value page per block that carries it, and no page for a
  block where it is absent from every row. A block where it is present on only
  some rows adds a presence bitmap page (`enc=bitmap`) before that value page.
  The `pages` count of a column is therefore the number of blocks that carry
  it plus the number of those blocks where it is only partly present.

## `commit decode`

The command shows what a commit record says.

```sh
ravel-cli commit decode \
  "t/3f2a.../m/c/0000/20251127T18/6a9c....cmt"
```

```
format_version: 2
tenant_hash: 3f2a...
signal: 1
shard: 0
writer_id: <uuid>
writer_epoch: 0
writer_seq: 0
object_key: t/3f2a.../m/l0/0000/6a9c....rseg
object_size: 8421
content_hash: 6a9c...
sample_count: 120
series_count: 3
min_event_ts_ns: 1732400000000000000
max_event_ts_ns: 1732400059000000000
min_ingest_ts_ns: 1732400060000000000
max_ingest_ts_ns: 1732400060050000000
segment_format_version: 7
created_unix_ns: 1732400060123456789
ingest_hour_bucket: 2025112718
stamp: entries=0 kept=0
```

A commit record never holds sample data. It is a small pointer plus enough
metadata to prune without opening the segment.

- `object_key` and `object_size` name the segment that this record publishes.
- `content_hash` is the blake3 hash embedded in the key of that segment
  (`hash16` in the key layout, extended here to the full hash). With it, a
  retried commit PUT can tell two cases apart:
  - "already published, same content", which is safe
  - "already published, different content", which is a fatal split-brain. Two
    different segments must never share a `(writer_id, epoch, seq)`.
- `signal` is the numeric signal code (`1` = metrics).
- `ingest_hour_bucket` is the same hour that the key of the object encodes.
  The catalog groups listings by it.

The last lines are the record's declared-column stamp (field 20): one
`stamp[i]` line per entry, then `stamp: entries=<n> kept=<k>`. A metrics
record carries none, as above. A logs record carries one entry for each
declared `I64` or `BOOL` column it covers:

```
stamp[0]: name="AdvEngineID" declared_type=2 (I64) min=0 max=5 null_count=0 sum=21 sum_wide=ABSENT zero_count=4
stamp[1]: name="ResolutionWidth" declared_type=2 (I64) min=1000 max=1009 null_count=0 sum=10045 sum_wide=ABSENT zero_count=0
stamp[2]: name="UserID" declared_type=2 (I64) min=4611686018427387904 max=4611686018427387913 null_count=0 sum=ABSENT sum_wide=46116860184273879085 zero_count=0
stamp: entries=3 kept=3
```

- Each line prints the entry as stored, before any validation. A field the
  entry does not carry prints `ABSENT`, never `0`.
- `sum` is the exact sum of the column's non-null values when it fits a
  64-bit integer, and `sum_wide` the same sum when it does not, printed as
  an exact decimal. A 16-byte `sum_wide` prints as its decimal;
  any other length prints `INVALID(<n> bytes)`. A valid entry never carries
  both, so an entry that does is printed with both and is dropped by the
  reader.
- `zero_count` counts the non-null rows equal to 0 (or `false`).
- A `BOOL` entry carries no sum, and no zero count unless 0.37.0 wrote it,
  so it prints `sum=ABSENT sum_wide=ABSENT zero_count=ABSENT` even when its
  writer emitted the sum and zero count of the `I64` entries beside it.
- An entry written by a release that predates the sum and zero count, or
  by a load run with `--no-declared-stat-aggregates`, has `sum=ABSENT
  sum_wide=ABSENT zero_count=ABSENT`. On an unfolded catalog a query over
  that segment then scans for `SUM`, `AVG` and a `<> 0` count where 0 lies
  inside the segment's min and max.
- `kept` counts the entries the query reader keeps after checking them
  against the record's row count. `kept` below `entries` means the reader
  dropped an entry as inconsistent.

`commit decode-compaction` prints the same lines for each output part,
indented under that part's line, with `kept` from the part's own row count.

## `catalog inspect`

The command decodes a signal's catalog HEAD and every snapshot part it
names. For each part, after the `entries (decoded):` count, it prints a
census of the declared-column stamps the part's entries carry:

```sh
ravel-cli catalog inspect --tenant acme --signal logs
```

```
  part[0] range=0..=496953 key=t/3f2a.../catalog/l/snap/....csnap blake3=... size=... entry_count=3
    ...
    entries (decoded): 3
    stamps: entries=3 stamped=2 with_sum=1 with_sum_wide=1 with_zero_count=1
```

- `stamped` counts the entries with at least one stamp entry.
- Each `with_` figure counts the entries with at least one stamp entry
  that carries that field: `with_sum` the narrow sum, `with_sum_wide` the
  wide sum, `with_zero_count` the zero count. An entry sealed from records
  that carry no sum or zero count, such as records written under
  `--no-declared-stat-aggregates`, counts in `stamped` and in none of them.

`--entries` adds, under the census, each entry's identity, its data
object key and its stamp lines, in the form `commit decode` prints them.
`kept` there counts what the query reader keeps of the entry's stamp:

```sh
ravel-cli catalog inspect --tenant acme --signal logs --entries
```

```
    stamps: entries=3 stamped=2 with_sum=1 with_sum_wide=1 with_zero_count=1
      entry[0] level=0 shard=0 ingest_hour_bucket=496953 writer_id=0101... writer_epoch=1 writer_seq=1 key=t/<tenant-hash>/l/l0/0000/01010101-....1.00000000000000000001.bbbbbbbbbbbbbbbb.rseg
        stamp[0]: name="AdvEngineID" declared_type=2 (I64) min=0 max=3 null_count=0 sum=12 sum_wide=ABSENT zero_count=4
        stamp: entries=1 kept=1
      ...
```

The key is derived from the entry's identity the way the catalog derives
it to fetch the object. A level 0 entry is an ingest object, keyed by its
shard, writer id, epoch, sequence and content hash. A level 1 entry is a
compaction or rewrite part: its `writer_id` holds the input-set hash and
its `writer_epoch` the part index, and the key is the L1 segment key
built from the first 8 bytes of each hash, the shard, the ingest hour and
the part index. When the identity cannot form a key (a writer id or content
hash of the wrong length, a shard or part index past the key's width,
another level), the line prints `key=UNDERIVABLE(<reason>)` and the listing goes
on. `--entries` cannot be combined with `--json`, which reads HEAD alone
and fetches no part.

The line `rollups (field 14):` names the metrics rollup manifest of this
HEAD: its key, blake3 and size. It reads `ABSENT` when HEAD names none. No
server process builds a rollup yet, so expect `ABSENT`.

When HEAD names a manifest, the report lists it after the snapshot parts:

```
rollup manifest: days=2
  rollup_day[0] day=2024-10-04 (20000) ingest_hours=480000..=480025 hours_with_sources=2/24 parts=2
    coverage_digests: 00=8d67bc7836d128b1 01=EMPTY ... 23=EMPTY
    rollup_part[0] key=t/<tenant-hash>/catalog/m/idx/20241004.<hash16>.rday blake3=... size=593 series_ids=...
      header: format_version=1 signal=metrics day=2024-10-04 (20000) resolution_seconds=3600 series_count=2 ...
```

- `day` is the UTC event day, then the same day as a number of days since
  1970-01-01. `ingest_hours` is in hours since 1970-01-01.
- `coverage_digests` holds the first 16 hex digits of each event hour's
  digest. `EMPTY` marks an hour with no source.
- `header` is read from the part itself, with one ranged GET that ends
  before the part's labels and rows. `sources_per_hour` is the number of
  source segments of each event hour.
- The command prints no label value and no sample value of a rollup.
- The part's blake3 is the one the manifest names. The command does not
  read the whole part, so it does not check it: a part whose rows are
  damaged still prints a normal header.

A manifest that cannot be used prints `rollup manifest: UNUSABLE cause=...`
and the command exits non-zero. A part that cannot be used prints
`header: UNUSABLE: <reason>`; the parts after it are still printed, and the
command exits non-zero at the end.

`--json` has a `rollups` object under `head` with `key`, `blake3` and
`size`, or `null`. It does not read the manifest.

## `inspect cstat`

The command shows what a column-statistics object declares.

```sh
ravel-cli inspect cstat \
  "t/3f2a.../catalog/l/idx/20260910T09.76b5680....cstat"
```

```
envelope_version: 3
header_len: 84
format_version: 1
tenant_hash: 3f2a1c9e4b7d0a62
signal: 2
part_blake3: 98c85b7a1f2e3d4c
segment_count: 2617
body_uncompressed_len: 268427456
over_ceiling (body_uncompressed_len > 268435456): false
  segment shard=0 ingest_hour_bucket=496953 writer_epoch=1 writer_seq=1 column=service.name dictionary_present=true
  segment shard=0 ingest_hour_bucket=496953 writer_epoch=1 writer_seq=1 column=http.route dictionary_present=false
```

A `.cstat` object carries the per-column minimum, maximum, count, sum and
value dictionary of the values set on each segment's records. A value a row
takes from its resource or scope is not in it, so a query answers from it only
where the statistics carried with the segment itself, which do count those
values, state the same minimum, maximum and NULL count, and otherwise reads
the segment.

`signal` is the raw numeric code from the header, not a word: 1 is metrics,
2 is logs, 3 is spans (the commit record's `Signal` numbering).
`part_blake3` is comma-joined when a header covers more than one part.

Read `body_uncompressed_len` and the `over_ceiling` verdict first. A reader
refuses any object that declares more than 256 MiB **before** it decompresses
the object. An over-ceiling object is therefore undecodable by every reader,
and nothing uses its statistics, however healthy the object looks in a
listing. The command computes the verdict from the header alone, so it can
report on an object that a full decode refuses:

```
over_ceiling (body_uncompressed_len > 268435456): true
dictionary_present listing: unavailable, body_uncompressed_len exceeds the decode ceiling and no reader can decompress this object
```

Under the ceiling, the command prints one
`segment ... column=... dictionary_present=` line per column per segment.

- `dictionary_present=false` means that the fold dropped the value dictionary
  of that column to bring the part under the ceiling. The fold drops whole
  dictionaries, largest first, and never truncates one. A column has its full
  dictionary or none of it.
- A run of `false` on an object that is itself under the ceiling means that
  the statistics survived but most of the dictionaries did not. Predicate
  pruning falls back to min/max for those columns.

A truncated, bad-magic, wrong-version or checksum-mismatched object fails
with the specific reason, not a generic error.

## `inspect kidx`

The command shows what a per-part key-index leaf declares, after verifying
the whole object: its header, directory and every bucket frame.

```sh
ravel-cli inspect kidx \
  "t/3f2a.../catalog/l/idx/20260910T09.5c0e....kidx"
```

```
format_version: 1
tenant_hash: 11111111111111111111111111111111
signal: 2 (Logs)
part_blake3: 2222222222222222222222222222222222222222222222222222222222222222
field: service.name
key_type: 3 (Str)
key8_lo: 0x0000000000000000
key8_hi: 0xffffffffffffffff
bucket_bits: 3
entry_count: 5
part_entry_count: 7
uncovered_entry_ordinals: [3, 6]
body_len: 142
prefix_len: 148
size: 290
blake3: ca7633f6e4c56394f4df4ae4c5da96ea53f20df604185ae6fc653d1805b244b4
body_uncompressed_len: 58
buckets: 8 min=0 median=0 max=2 empty=4
```

A `.kidx` leaf is the second tier of the exact-key index: for one part of
the catalog snapshot, one indexed field and one range of `key8` values, it
lists which of the part's entries hold each key and in which blocks.

- `part_blake3` is the one part the leaf belongs to. A probe made for a
  different part rejects the leaf, and that part counts as unindexed for
  the field.
- `uncovered_entry_ordinals` are the part's entries the leaf could not index
  for this field. Every probe reports them, whatever it finds for the key,
  so they stay candidates.
- `key8_lo` and `key8_hi` bound the slice. An unsliced leaf covers the whole
  range, as here.
- `buckets` is the bucket size distribution, in entries per bucket.

With `--entries` the command also prints one line per entry: its bucket,
`key8`, entry ordinal and block list. Given several leaves of one part and
field, the command also checks that their slices tile the whole `key8`
range and agree on the uncovered entries. A truncated, corrupt or
disagreeing leaf fails with the specific reason and prints no report.

## `inspect cidx`

The command reads a count-index object (`.cidx`) the way a query
reader does: one read of the object's last 64 KiB, then any earlier range
the parse asks for, as when OBJECTS does not fit in that read.

```sh
ravel-cli inspect cidx --term Error \
  "t/1111.../l/cidx/0003/20260910T09/2222....d37a....cidx"
```

```
object_size: 499
container_version: 1
kind: 1
grammar_version: 1
tenant_hash: 11111111111111111111111111111111
signal: 2
shard: 3
ingest_hour: 496953
input_set_hash: 2222222222222222222222222222222222222222222222222222222222222222
binding_kind: 1
column_id: body
token_class: 1
tokenizer_id: rules=1 tables=3424b0933bf5263e3b45f4e83bb19fea
key_binding: matches the key on tenant, signal, shard, hour, input_set_hash; blake3 not checked without --verify
objects: 2
  object content_hash=71e0a99173564931c0b8acc52d2685a8e39c64dc52e3d02390fdac2a12b155cb block_count=2
  object content_hash=1a0d12016999e47689dae5744d2b8c1903faf7ca2886a658150083100ef2c8ee block_count=2
total_blocks: 4
rule: CI(1/16, 4096)
builder_budget_bytes: 1048576
builder_id: inspect-test
term_count: 4
dict_blocks: 1
read: tail [0, 499)
term_input: "Error" folds to "error"
term "error": df=2 rows_total=5
  block=0 rows=2
  block=2 rows=3
```

- The `read:` lines list every ranged read the command issued, in order:
  `tail`, then `need_more` when the parse asked for more, then the
  `dict_block` and `payload` reads `--term` needs, the `dict` read `--top`
  needs and the `head` read `--verify` needs. A range already held is not
  read again: each later read fetches only the bytes no earlier read
  returned, so `--verify` after `--term` skips the DICT block and payload
  the lookup fetched.
- The key check. For a store key, the command rebuilds the key from the
  header's tenant hash, signal, shard, ingest hour and `input_set_hash`
  and compares it with the key given, segment by segment. Without
  `--verify` it compares every segment except the blake3 one; with
  `--verify` it compares that one too, against the blake3 of the bytes it
  read. A mismatch exits 3 and names the segment, for example
  `key does not match the header binding: segment shard: key has "0004",
  the header gives "0003"`. When `--verify` finds the object corrupt, its
  blake3 cannot match the key's blake3 segment, so the command keeps the
  whole verify report and records the key's mismatch as a second finding:
  a `key_binding: MISMATCH: segment blake3: ...` line after the
  `verify: FAILED` line, `key_check.mismatch` with `--json`, exit 3. A
  local file has no key, so its binding is not checked against one, and the
  `key_binding:` line says so and lists the fields not checked: tenant,
  signal, shard, hour, input_set_hash, blake3.
- `--term WORD` folds the word with the tokenizer, the way `has_word` folds
  its argument: lowercased, non-word characters split off, cut to 64 bytes.
  The `term_input:` line shows the folded term, which is what the dictionary
  is searched for. A word that folds to no token, or to more than one, is a
  usage error (exit 2). The block numbers count over every covered object's
  blocks in OBJECTS order. A term with no dictionary entry prints
  `no entry for "TERM"`. The index holds entries only for the terms its rule
  chose (the `rule:` line), so no entry does not mean the term occurs in no
  row.
- `--top N` reads the whole DICT section and prints the N terms with the
  highest df, ties by term bytes, each with its df and rows_total, under a
  `top_terms: N` line.
- `--verify` reads the rest of the object, prints its blake3 and one
  `crc32c` line per checked range (trailer, header, directory and the five
  sections), then decodes every DICT block and payload. `--expect-blake3 HEX`
  compares the blake3 with the one a reference carries.
- `--json` prints the same report as one JSON object. A failure that leaves
  no report (a corrupt tail, an incompatible object, a key mismatch, a usage
  error) prints `{"error": ..., "exit_code": N}` instead.

Exit codes: 0 done, 1 any other error (I/O, store), 2 a usage error, 3 a corrupt
object (the typed reason names the section) or a key that differs from the
header's binding, 4 an incompatible one (a
container version, kind, grammar version, binding kind, column, token class
or tokenizer this build does not read), and 5 a blake3 that differs from
`--expect-blake3`.

## `idem inspect`

The command shows what an idempotency marker says.

```sh
ravel-cli idem inspect \
  "t/3f2a.../l/idem/9a1c....0495972.idm"
```

```
magic: valid (RIDM)
version: valid
crc32c: valid
written_count: 42
commit_tokens: [v2:token-abc, v2:token-def]
```

An idempotency marker is the receipt that a keyed log or span ingest request
writes after a successful flush. A retry of the same request replays this
receipt and does not ingest again.

- `written_count` is the row or span count that the original request wrote.
- `commit_tokens` is the full `x-ravel-commit-token` set that the ack carried,
  one token per shard that the points of the request flushed through.

A truncated, bad-magic, wrong-version, checksum-mismatched, or malformed
marker fails with the specific reason, not a generic error or a report that
looks `valid`.

The command decodes through the one decoder for this format, the function
that the ingest path uses. A marker whose version is above the one this build
reads is the exception: the command fails on it with the unsupported-version
reason, but the ingest path does not treat it as a miss. A newer build wrote
it, so the request may already have landed, and a keyed request that finds it
is refused with a retryable error (HTTP 503, gRPC `UNAVAILABLE`) and counted
on `ravel_ingest_idempotency_newer_marker_refusals_total`. Any other marker
that this command reports as corrupt is one that the ingest path treats as a
miss (fail-open to at-least-once), never the reverse.

## `cluster status`

The command shows which servers form a deployment, which of them owns each
shard of a tenant, and which compactions hold a claim. It reads the bucket and
needs no running server.

```sh
ravel-cli --store s3 --tenant-hash-key-file deployment.key \
  cluster status --tenant acme \
  --maintain-key-file maintain.keys --fragment-key-file fragment.keys
```

```
now=2027-01-15T08:30:00.000Z now_unix_ns=1800001800000000000 (this host's clock; liveness is judged against it)
liveness_window maintain=3m query=3m gateway=3m
tenant_hash=3f2a...

responder: unavailable reason=no_server
  the answer was read from the bucket; no server answered

maintain_workers: ok
  key_source=file
  worker 0000...0001 state=live verified=true age=5s heartbeat=2027-01-15T08:29:55.000Z started=2027-01-15T06:30:00.000Z last_modified=- version=0.42.0 mode=maintain advertised_address=maintain-0.internal:4320 info_rejected=-
  reject sys/maintain/workers/0000...0004 reason=bad_mac
  hint: a record is signed under a key this file does not hold. ...

query_workers: ok
  worker 5c1e... state=live verified=true age=1s heartbeat=2027-01-15T08:29:59.000Z started=2027-01-15T06:31:00.000Z last_modified=- fragment_endpoint=10.0.0.1:9443 protocol_version=3 version=0.42.0 mode=query info_rejected=-

gateways: ok
  gateway 7d20... state=live verified=true age=20s heartbeat=2027-01-15T08:29:40.000Z started=2027-01-15T06:29:40.000Z last_modified=- version=0.42.0 mode=gateway advertised_address=gateway-0.internal:4320 info_rejected=-

ownership: ok
  scope=(tenant, signal, shard) units of the discovery loop
  members=verified complete=true
  worker 0000...0001 units=3
  largest_over_mean=1.00
  unit signal=metrics shard=0 owner=0000...0001
  unit signal=logs shard=0 owner=0000...0001
  unit signal=spans shard=0 owner=0000...0001

claims: ok
  claim 9a1c... signal=logs shard=0 hour=499998 (2027-01-15T06:00:00.000Z) state=running owner=0000...0001 attempt=0000...0065 renewals=0 age=10s lease=5m lease_expired=false
```

`--json` prints the same report in the shape of
[`GET /api/v1/admin/cluster`](../reference/http-api.md). A server answers that
route from its own memory; this command gives one view of the whole bucket, and
is not itself in the lists.

`--store` is required. Without it the command exits with an error and reads
nothing.

### What it reads

The command sends LIST and GET requests and writes nothing. It needs both on
these prefixes:

- `sys/maintain/workers/`
- `sys/query/workers/`
- `sys/gateway/workers/`
- `sys/maintain/claims/compaction/`

With `--tenant` it also reads:

- `sys/tenancy`, which says how the bucket hashes a tenant name
- the tenant's provisioning record, `t/<tenant_hash>/<signal>/prov`, which holds
  the shard count, for each of metrics (`m`), logs (`l`) and spans (`s`)
- a listing of `t/<tenant_hash>/`, when none of the three records exists, to
  tell a tenant with data from an unknown one

The admin role under [`deploy/iam`](../../deploy/iam/README.md) allows all of it.

A section that cannot be read is printed as `unavailable reason=store_error`
with the error, and the other sections are still attempted. `ownership` needs
several reads, and is `unavailable` in each of these cases:

- `sys/tenancy` cannot be read. The tenant then has no hash, so none of its
  claims is named either.
- The maintain workers cannot be read, because the owners are computed over
  them.
- The read of at least one provisioning record failed, and no signal's shard
  count is known.
- No provisioning record exists, and the listing of the tenant failed.

When the maintain workers cannot be read and a read of the tenant (a
provisioning record or the listing) failed as well, the error of `ownership`
names both, the maintain workers first. Do not split the text on `; `: it also
separates several failed provisioning records.

When a provisioning record cannot be read and another signal's shard count is
known, `ownership` stays `ok` and shows the owners it can compute. The failed
signal is a `not_enumerated` row with the error beside it, `complete` is `false`,
and `--json` lists the signal and the error under `unread_signals`.

The exit codes are:

- 0: every section that was attempted was read.
- 3: the report was printed, and the store failed at least one read. A section is
  `unavailable` with `store_error`, or `ownership` lists `unread_signals`.
- 1: any other error, such as a key file that cannot be read, or with `--tenant`
  a `--tenant-hash-key-file` that does not match the bucket.
- 2: a usage error.

### Workers

A worker is `live` when its last heartbeat is inside the liveness window, and
`stale` when it is not. A worker that shut down cleanly is `drained` until its
key is older than the window, and `stale` after that. A `drained` maintain worker
owns nothing. A worker that crashed, whose shutdown ran out of time before its
last write, or whose store did not take it, goes from `live` to `stale`, and so
does a maintain worker of a release that does not write the drained record.

A `worker` line names every field of its row and prints `-` for a field that the
row does not have. `--json` leaves such a field out. `version`, `mode` and
`advertised_address`, and `started` of a query worker, come from an information
block in the record. They are `-` when the server that wrote the record runs a
release that writes no block, when the key was not read, and when the block was
rejected, which `info_rejected=true` says. A rejected block does not reject the
record: the worker keeps its state and its units. `advertised_address` is also
`-` when that server runs without `--advertise-address`. The
[route reference](../reference/http-api.md#worker-records) describes each field.

Liveness is judged against the clock of the host the command runs on. The first
line prints that time. If that clock is wrong by more than the window, in either
direction, a running worker is shown as `stale`.

`verified` says whether the record was checked against a key:

- With a key file, `verified=true` means that the record is signed under one of
  its keys. Give the servers' own `--maintain-key-file` and
  `--fragment-key-file`.
- Without a key file, the command checks no signature. Each record that decodes
  is shown with `verified=false`, and `key_source=none` says why for the
  maintain workers. Any process that can write to the prefix can write such a
  record. The version, mode and address on such a line are unchecked too.
- A key whose modification time is outside the liveness window is not read. It is
  shown as `stale`, with `last_modified` in place of a heartbeat, and stays
  `verified=false` even with the right key file.

A `reject` line names a record that was not accepted and the reason. The reason
`bad_mac` means that the record is signed under a key that is not in the file. A
server started with `--mode all` and no `--maintain-key-file` always looks like
this when you pass a key file, because it signs with a key it makes at start. Run
the command without `--maintain-key-file` to see such a server, unverified.

### Gateways

`gateways` lists the processes that serve ingest and run no maintenance loop:
`--mode gateway`, and `--mode all` with `--disable-maintenance`. A process that
runs the maintenance loop is under `maintain_workers` instead. So a deployment of
`--mode all` servers normally has no gateway record. The section is then `ok` and
says `no gateway records`, and the exit code is not affected. A gateway owns no
maintenance unit.

A gateway that runs and is not listed has no record in the bucket. Either it runs
a release that writes none, or its write fails, for example because its storage
role may not PUT under `sys/gateway/workers/`. A failed write is a warning in the
gateway's log.

The states, the liveness window and the fields mean the same as for a worker.
`started`, `version`, `mode` and `advertised_address` come from the information
block. Such a process writes its record at start and every 60 s, and marks it as
drained on a planned stop.

The records are verified with the bucket's deployment key, the file the servers
take as `--tenant-hash-key-file`. It is a top-level flag of `ravel-cli`, so it
comes before `cluster`. Without `--tenant` the command does not compare the key
with the bucket. With a wrong key, a signed record that it reads and can check is
then a `bad_mac` reject, and the exit code stays 0. On a bucket without a
deployment key the gateways write no MAC. Run the command without the flag there;
with a key, such a record is a `missing_mac` reject once it is read.

An unverified gateway row is a claim and not a fact. Any holder of the gateway
storage role can write one, on every bucket:

- Without the key nothing is checked, and a bucket that has no key can only be
  read this way. Each record that decodes is a row with `verified=false`.
- With the right key, a record whose information block does not decode or has
  another version can still be a row with `verified=false` and
  `info_rejected=true`, because the command has nothing to check its MAC against.
  The row can be `live`, `drained` or `stale`, and shows no version, mode or
  address. Another version alone does not prove a forgery: a release with another
  block version would look the same.

A row with `last_modified` is unverified because the record was not read.

### Ownership

`ownership` is computed for one tenant, so without `--tenant` it is
`unavailable reason=needs_tenant`. The owners are computed from the live workers
that were accepted. `members=unverified` says that no key was given.

`not_enumerated` marks a signal whose shard count the command does not know. The
counts then cover the other signals only, and `complete` is `false`. The row says
which of two causes applies:

- `the bucket has no readable shard count for this signal`: the signal has no
  provisioning record. A signal gets its record at its first write, so one with
  no data usually has none. A record that this build cannot decode or does not
  support gives the same row, with the reason on stderr. This cause alone
  leaves the exit code at 0; beside a failed read of another signal the exit
  code is 3.
- `the shard count could not be read`, with the error: the store failed the read.
  The signal can have data. The exit code is 3.

`unknown_tenant` means that the bucket holds nothing for the tenant.

The owners are computed from the bucket. They can differ from what the servers
do. These are the cases known, and the list may not be complete:

- No server maintains the tenant. `--maintain-tenant` or static tenant tokens can
  leave out a tenant that has no config record. A server's route then answers
  `unknown_tenant`, and the command still names an owner for each shard.
- The command runs without a key file, so the members are unverified. Two `--mode
  all` servers started without `--maintain-key-file`, for example, reject each
  other's record and each maintain every unit, while the command divides the
  units between them.
- A signal has no provisioning record. The command reports it as
  `not_enumerated`, while a server lists units for it from its own `--shards`.
- A server could not refresh the tenant's legal holds in its last discovery
  cycle. It leaves all three signals of the tenant out of that cycle, and its
  route reports them as left out, while the command still names owners.
- A worker has just started or stopped. Each server reads the registry once per
  heartbeat interval, so the live set it uses can be that old, and older while
  its reads fail.

### Claims

A claim's key is a hash and does not say what the claim is for. With `--tenant`
the command computes the hash for each shard of that tenant and each of the last
`--claim-hours` ingest hours (72 by default, the current hour included), and
names the claims that match. Any other claim is printed as `unidentified` with
its hash:

- a claim of another tenant, and every claim without `--tenant`
- a claim on an ingest hour before the last `--claim-hours`
- a claim on a signal that is `not_enumerated`. When the store failed the read of
  its shard count, a `naming incomplete` line names the signal
- every claim, when `sys/tenancy` could not be read

`lease_expired=true` marks a claim whose lease has run out. Completed claims are
listed too, with `state=completed`.

Two limits bound the cost: `--max-claim-pages` (default 100<!-- pin: cli:cluster status:--max-claim-pages -->) and
`--max-claim-gets` (default 1000<!-- pin: cli:cluster status:--max-claim-gets -->). The report says when it is not the whole
answer:

- `truncated` and `not_fetched`: that many recent claims were listed and not
  read.
- `list_incomplete`: the listing stopped at the page limit, so more claims may
  exist and the counts are lower bounds.
- `past_lease_cap`: claims last written more than 24 hours ago, which are not
  read.
- `foreign_keys`: keys under the prefix that are not claims.
- `vanished`: claims deleted while the command ran.

## `store inventory`

The command reports how many objects and bytes the bucket holds, in four
breakdowns: by state, by key class, by age and by storage class. The report is
made from listing requests alone, unless
[`--with-deletion-state`](#held-and-delayed-objects) asks for the held and the
delayed objects too. The command writes nothing and deletes nothing.

Building the store sends no request on S3 and GCS. On Azure it sends Get Account
Information, once or twice, as for any command that uses the store, and the
`LIST calls` line of the report does not count it. Credentials that are not
static come from their own credential service, not from the bucket.

```sh
ravel-cli --store s3 store inventory --store-cost-profile profile.toml
```

```
store: s3
prefix: ""
total: 4 objects, 160 bytes
total complete: yes

state                     objects                bytes
current                         2                  107
noncurrent                      1                   40
held                 not available: a listing does not show holds: ...
delayed              not available: a listing does not show what a compaction record, ...
incomplete_upload               1                   13

key class                 objects                bytes
data_l0                         2                  140
data_l1                         1                   13
commit_records                  0                    0
catalog                         1                    7
index                           0                    0
count_index                     0                    0
unclassified                    0                    0

age                       objects                bytes
under_1d                        0                    0
1d_to_7d                        0                    0
7d_to_30d                       0                    0
30d_to_90d                      0                    0
90d_and_over                    3                  153
unknown                         1                    7

storage class             objects                bytes            per month
not reported                    1                    7           not priced
GLACIER                         1                   40           not priced
STANDARD                        1                  100         $0.000000100
STANDARD_IA                     1                   13           not priced

storage cost: $0.000000100 per month for 100 bytes under profile "mine"; 60 bytes not priced; total complete: yes
delete markers: 2
LIST calls: 6 (pages: 0 object, 2 version, 1 upload, 2 upload part)
```

- `--prefix` limits the inventory to the keys that start with it, for example
  `t/<tenant_hash>/`.
- `--store-cost-profile` names a
  [store cost profile](operations/configuration.md#the-store-cost-profile).
  Without one, or for a storage class that it does not price, the report has
  bytes and the words `not priced`.
- `--with-deletion-state` fills the `held` and `delayed` rows. See
  [Held and delayed objects](#held-and-delayed-objects).
- `--store` is required in practice: with no store flag the command refuses,
  because the default memory store is empty.

The rows of each breakdown add up to the total. If they do not, the command
prints the report and then exits non-zero.

### What the total covers

`total` is the bytes and objects of every state row that has a figure, and of the
objects that `--with-deletion-state` reports as not known. The storage cost is
computed from the same bytes. The `total complete` line, the end of the
`storage cost` line and `total.complete` in the JSON form say whether that is
everything:

| Case | `total.complete` | `total.left_out` |
|---|---|---|
| `noncurrent` and `incomplete_upload` both have a figure, zero included | `true` | `[]` |
| the listing of versions was refused | `false` | `["noncurrent"]` |
| the listing of uploads, or of the parts of one, was refused | `false` | `["incomplete_upload"]` |
| the memory store, GCS and Azure, for which Ravel implements neither listing, or an S3-compatible store that answers that it has neither | `false` | `["noncurrent", "incomplete_upload"]` |

The last case is `false` by design. A GCS or an Azure bucket can hold old
versions and unfinished uploads that the provider bills, and the command cannot
tell such a bucket from one that holds none. `held` and `delayed` are not in
`left_out`: those objects are in the total with the flag and without it.

### States

| State | What it counts | Where it is available |
|---|---|---|
| `current` | the object that a plain read of the key returns. With `--with-deletion-state`, only those that are neither `held` nor `delayed` | every backend |
| `noncurrent` | versions that a later write or a delete replaced | S3, with permission to list versions |
| `held` | current objects that a legal hold or the format-version hold keeps | every backend, with `--with-deletion-state` |
| `delayed` | current objects that a record names for deletion and that no hold keeps | every backend, with `--with-deletion-state` |
| `incomplete_upload` | multipart uploads neither completed nor aborted, with the bytes of their stored parts | S3, with permission to list uploads and their parts |

Where a state has no figure, its row prints the reason in place of the counts,
as `held` does above, so a zero in this table is a count of what the listing
returned. Ravel records holds and pending deletions inside objects. Without
`--with-deletion-state` the command reads none, so `held` and `delayed` have no
figure and those objects are counted in the other states.

Some S3-compatible stores list incomplete uploads only for a prefix that is an
exact object key. MinIO documents this. On such a store the listing succeeds and
is empty, so the `incomplete_upload` row can read 0, and the total can call
itself complete, while uploads exist. The command was not verified against such
a store.

### Held and delayed objects

`--with-deletion-state` reads the records that hold an object or name it for
deletion. The report then has a section of its own after the states:

```
state                     objects                bytes
current                         4                 1240
noncurrent           not available: this backend does not list object versions
held                            1                    7
delayed                         4                  116
incomplete_upload    not available: this backend does not list multipart uploads

deletion state            objects                bytes
delayed, inside                 2                   45
delayed, past                   2                   71
held and named                  0                    0
not known                       0                    0
protection horizon: 90300000000000 ns
```

`current`, `held` and `delayed` divide the current objects of the listing. With
the flag, `current` means an object that no hold covers and no record names for
deletion. The three rows and `not known` add up to what was listed.

| Row | What it counts |
|---|---|
| `delayed, inside` | The protection horizon has not ended, so the sweep may not delete the object yet. |
| `delayed, past` | The horizon has ended. The sweep has not reached the object, or something blocks it, such as a catalog HEAD that still names it. The report does not say which. |
| `held and named` | The part of `held` that a record also names for deletion. |
| `not known` | Objects whose state a record decides that could not be read or decoded, or whose bucket has records that do not resolve. |

An object is named for deletion when it is:

- in a bucket with a retention tombstone: every record, data object, part and
  count index of that shard and ingest hour;
- an input that a compaction or an erasure rewrite replaced: its commit record
  and data object, or a replaced record with its parts.

The horizon is `protection_horizon_ns` of the object `sys/gc`. It runs from the
time in the tombstone or in the replacing record.

A hold counts where the sweep would honor it. A legal hold on one object of a
tombstoned bucket, or of a replaced input, holds everything the sweep would
delete with it. The format-version hold is looked at where the sweep looks: in a
tombstoned bucket whose horizon has ended.

The query-audit age sweep applies the
[format-version hold](operations/maintenance.md#the-format-version-hold) too. No
record names the audit objects that it keeps, so they are in `current` and not in
`held`.

These objects stay in `current`, because no record names them for deletion:

- orphans, unreferenced parts and unreferenced catalog objects
- copies under `quarantine/`
- erasure requests, and the unnamed-since markers that the sweeps write
- what a time window alone retires: idempotency markers, expired alerts and query
  audit records

**When a record cannot be read, or the records of a bucket do not resolve,** the
objects they decide are in `not known`, and a line names the record or the bucket
and gives the reason. The command prints the report and exits non-zero. The scope
depends on what the line names:

| The line names | Objects that are not known |
|---|---|
| a tombstone, a compaction or rewrite record, or a commit record that one of them needs | the objects of its bucket |
| a data object of a tombstoned bucket whose horizon has ended, read for the format-version hold | the objects of its bucket |
| a key among the records of a bucket that is no record this build knows | the objects of its bucket |
| the prefix of a bucket, `t/<tenant_hash>/<signal>/c/<shard>/<hour>/`: its compaction and rewrite records can be read but do not resolve, for example a rewrite chain of more than 64 records | the objects of the bucket |
| a legal-hold record, the audit object it names, or a key among those records that is no record | the objects of its tenant |
| `sys/gc`, or it is absent | the objects named for deletion |

An object that a hold covers directly stays in `held` when only a record of its
bucket cannot be read.

The bucket can change while the command runs. A record that the sweep deleted
after the listing cannot be read, and its objects are then not known. Run the
command again.

**Cost.** The `GET calls` line counts the GETs and the bytes read. They are:

- one for `sys/gc`
- two for each legal-hold set or clear record
- one for each tombstone, and for each commit record in a tombstoned bucket
- one for each compaction and rewrite record under the prefix
- one for the commit record of each input that still exists
- in a tombstoned bucket past its horizon, up to four ranged reads for each data
  object and part

A bucket with long retention has one or more compaction records for each shard
and hour, so on a large bucket their number leads the cost. The command keeps
the key and size of every current object in memory while it runs.

`--prefix` must cover whole tenants, for example `t/<tenant_hash>/`, because the
records of an object are under other prefixes than the object. The command
refuses any other prefix with this flag.

### Permissions on S3

The full report needs `s3:ListBucketVersions`, `s3:ListBucketMultipartUploads`
and `s3:ListMultipartUploadParts`. Without the first, the command lists current
objects with `s3:ListBucket`, and the `noncurrent` row has no figure. If the
listing of one upload's parts is refused, the whole `incomplete_upload` row has no
figure. `--with-deletion-state` also needs `s3:GetObject` on the records and data
objects it reads, and `kms:Decrypt` where a KMS key encrypts them.

Two role files are described in
[`deploy/iam/README.md`](../../deploy/iam/README.md#inventory-listings-inventoryjson).
`inventory.json` grants the listings and no read of an object.
`inventory-deletion-state.json` grants the reads. Attach it only for the flag,
because it lets the identity read the telemetry of every tenant.

With the flag and without the second file, the store refuses the reads. The
objects that the refused records decide are in `not known`, each line gives the
reason `access denied: the credential may not read this object`, and the command
exits non-zero. A refused `sys/gc` is worded `access to sys/gc was refused`.

The four server roles beside it grant none of the first three, and each of their
`s3:ListBucket` grants names the prefixes it allows. So with a server role:

- The default, the whole bucket, is refused: no grant allows the empty prefix.
- `--prefix t/` is allowed by all four roles and lists the current objects of
  every tenant.
- `--prefix sys/` and `--prefix t/<tenant_hash>/` are allowed by the admin role
  only. The other three allow narrower prefixes below a tenant, such as
  `t/<tenant_hash>/<signal>/l0/`.
- The report then has current objects only, with `noncurrent` and
  `incomplete_upload` in `total.left_out`.

### Key classes

| Class | Keys below `t/<tenant_hash>/` |
|---|---|
| `data_l0` | `<signal>/l0/` data objects |
| `data_l1` | `<signal>/l1/` compacted parts |
| `commit_records` | `<signal>/c/`: commit, compaction and rewrite records, and retention tombstones |
| `catalog` | `catalog/<signal>/HEAD` and `catalog/<signal>/snap/` |
| `index` | `catalog/<signal>/idx/`: name postings, column statistics and key-index leaves |
| `count_index` | `l/cidx/` |
| `unclassified` | every other key |

A key must have the full shape of its class. A stray file below `l0/` is
`unclassified`, and so are the tenant records, erasure requests, idempotency
markers, agent objects and everything below `sys/`, `admission/` and
`quarantine/`.

### Age and storage class

Age is the time from the last-modified time to the start of the command, or
from the start of an upload. The age of a noncurrent version counts from when
it was written, not from when it was replaced. Each band includes its lower
bound and excludes its upper bound. A time in the future counts in `under_1d`,
and an entry with no time counts in `unknown`.

The storage class comes from the listings. The command uses the plain object
listing on GCS and Azure, and on S3 when the version listing is refused or the
store does not support it. On GCS and Azure it gives no class. Entries with no
class are in the row `not reported`, which has no price: the command does not
guess `STANDARD`. A price is the bytes times the price per GiB-month. It leaves
out minimum billable sizes and minimum storage durations.

When a cost profile is given and nothing is priced, the `storage cost` line says
why:

| Reason on the line | What to do |
|---|---|
| `no storage class was reported for <n> bytes` | The profile is not the cause: the store's listing gave no class for them. |
| `profile "<name>" has no storage price for <n> bytes of a reported storage class` | Add a price for each class that the table names and shows as `not priced`. A class that the profile format does not know cannot be priced. |
| both, joined by `, and` | Both of the above. |
| `no bytes were listed` | Nothing: there is nothing to price. |

The JSON form has no field for this reason. The `storage_classes` rows show it:
`storage_class` is `null` for the bytes with no class.

### JSON output

`--json` prints one object. An unknown figure is `null`.

| Field | Content |
|---|---|
| `report_version` | `1`, or `2` with `--with-deletion-state`, where the `current` row of `states` leaves out held and delayed objects. A removed, renamed or redefined field raises it. A new field does not. |
| `store`, `prefix`, `now_unix_ms` | the backend, the prefix, and the time that ages are measured from |
| `total` | `objects`, `bytes`: the sum of every state row that has a figure, and of `deletion_state.not_known`. `complete`: `false` when `noncurrent` or `incomplete_upload` has no figure. `left_out`: the names of those rows, `[]` when `complete` is `true`. |
| `states[]` | `state`, `available`, `objects`, `bytes`, `reason`. When `available` is `false`, `objects` and `bytes` are `null` and `reason` says why. |
| `key_classes[]` | `key_class`, `objects`, `bytes` |
| `age_bands[]` | `age_band`, `min_age_days` (inclusive), `max_age_days` (exclusive), `objects`, `bytes` |
| `storage_classes[]` | `storage_class` (`null` when not reported), `objects`, `bytes`, `nanodollars_per_month` (`null` when not priced) |
| `pricing` | `profile`, `nanodollars_per_month`, `priced_bytes`, `unpriced_bytes` |
| `delete_markers` | delete markers on a versioned bucket, `null` when `noncurrent` has no figure. They are not in `total`. |
| `deletion_state` | Only with `--with-deletion-state`; the fields are below. |
| `requests` | `list_calls`, `object_pages`, `version_pages`, `upload_pages`, `upload_part_pages`. With `--with-deletion-state` also `get_calls` and `get_bytes`, the body bytes of the GETs that succeeded. |

| Field of `deletion_state` | Content |
|---|---|
| `protection_horizon_ns` | from `sys/gc`, `null` when it could not be read |
| `delayed_inside_horizon`, `delayed_past_horizon` | `objects`, `bytes`. The two add up to the `delayed` row. |
| `held_named_for_deletion` | `objects`, `bytes`: the part of the `held` row that a record names for deletion |
| `not_known` | `objects`, `bytes`, and `records[]`: `record` (a key, or the prefix of a bucket whose records do not resolve), `reason`, `objects`, `bytes` |

`list_calls` counts a refused listing too, so it can be larger than the sum of
the pages. It counts calls, not billed requests: a call that the client
retried is one call. The calls count under the store task `harness`.

## `store probe-create`

The command measures how a second create of an object name fares while the first
create of that name is still open. A server that wanted to send an upload again
when the first request hangs would need that figure. Run it once for each store
you want to know about, from a host in the zone of your servers.

It writes to the bucket, and it costs money. Give it an empty bucket of its own:

- It refuses to start when the bucket holds a key under `t/` or `sys/`, where
  Ravel keeps its own objects, or when `--prefix` is under either.
- It writes only under its prefix, `probe/` and a run id unless you give one.
- It deletes each single upload that was stored, as it goes. `--keep-objects`
  leaves them. It leaves the objects of the pairs, counted or not, and those of a
  create that was dropped or got no 2xx. A run that Ctrl-C or a broken contract
  ends can leave the uploads that were open at that moment. Delete the bucket, or
  the prefix, when you are done.
- On GCS, turn soft delete off for the bucket first. On S3, leave versioning off.
  Otherwise the store keeps, and bills, every upload the run deleted.

It works with `--store s3` and `--store gcs`, and refuses `--store azure`. Each
create and each read is one HTTP request: nothing is retried, and no redirect is
followed. Deletes and the listing at the start use the ordinary client, with its
retries.

There are three arms:

```sh
# Uploads at a steady rate. An upload open for 1 s makes a pair.
ravel-cli --store gcs --gcs-bucket my-empty-bucket store probe-create

# Stalls the first create of each pair before its last 64 KiB.
ravel-cli --store gcs --gcs-bucket my-empty-bucket store probe-create --arm forced

# Drops uploads open for 5 s, and reads each name for 70 minutes.
ravel-cli --store gcs --gcs-bucket my-empty-bucket store probe-create --arm late \
  --json > late.json
```

- **natural** starts 50 uploads a second. When the request of one has been open
  for 1 s, it creates the same name again with the same bytes, and at the same
  moment a fresh name, the control. It stops at 100 pairs, unless they leave the
  question open. They do when the second request took over 1 s in fewer than 10 of
  them, and either took over 1 s in 6 or more or has an excess of 6 or more
  ([the report](#the-report) says what the excess is). Then it goes on to 300.
- **forced** makes 20 pairs, one after another. The first create is sent without
  its last 64 KiB, the second create and the control follow when its request has
  been open for 1 s, and the first gets its last bytes when the second has ended,
  or at its own request timeout.
- **late** starts uploads as natural does, and drops each whose request has been
  open for 5 s. It reads the name at once and then every 10 s for 70 minutes. It
  drops 5, and then starts no more uploads.

A create can wait for an access token before its request is sent, and then all
creates wait together. That wait is not the store's: the 1 s, the 5 s and the
request timeout run from the moment the request is handed to the HTTP client. An
upload that gets no token makes no pair and no drop.

Three creates are a pair when all of them have ended, and the requests of the
second and of the control were both sent before the first ended. The time a first
create spends getting a connection counts as open, so one that connects after the
second request was answered still makes a pair, and one that never connects does
not. Creates that are no pair are in no count over the pairs, the report lists
them as `not overlapping`, and the command makes another pair in their place.
Their PUTs count toward `--max-puts`. The forced arm also sends no more than the
three PUTs for each pair that it announced, so it can end with fewer pairs than
you asked for.

After every 409 and every 412 the command reads the name and keeps the answer:
`absent`, `same`, `other` bytes, or `failed`.

An upload that hangs does not lower the rate. In an outage where every upload
hangs for the 20 s request timeout, 50 a second are 1,000 open uploads and
780 MB of memory, and each pair adds two connections. Uploads that wait for an
access token first are held in memory for that long too. Raise the open file limit
(`ulimit -n`) above that.

### What a run costs

Before the first upload the command prints, to stderr, the bucket, the prefix,
the arm, the rate, and the most requests and bytes it may send. Retries of the
deletes, and the listing at the start, are not in those figures.

If one upload in 7,000 is open for 1 s, a natural run finds its 100 pairs in
about 700,000 uploads. With no `--max-puts` it stops at 1,000,000 PUTs whatever
it has found.

A run that goes on to 300 pairs needs about three times the uploads, 2,100,000 at
that rate of pairs, and so more than those 1,000,000 PUTs. It then stops sending
at the limit with about 140 pairs, says that it ended with less than was asked
for, selects `not-decided` and exits 1. To let it reach 300 pairs, raise
`--max-puts` above 2,100,000, to 3,000,000 for example.

At 50 a second, 700,000 uploads take 3 h 53 min, 1,000,000 take 5 h 33 min and
2,100,000 take 11 h 40 min. With the list prices of S3 Standard and of GCS
Standard in one region, $5.00 for a million PUTs and $0.40 for a million GETs:

| | 700,000 PUTs (100 pairs) | 1,000,000 PUTs (the limit) | 2,100,000 PUTs (300 pairs) |
|---|---|---|---|
| PUTs | 0.7 x $5.00 = $3.50 | 1 x $5.00 = $5.00 | 2.1 x $5.00 = $10.50 |
| GETs, about one after the 412 of each pair | 0.0001 x $0.40 = $0.00004 | about $0.00006 | 0.0003 x $0.40 = $0.00012 |
| Deletes | free | free | free |
| Bytes sent | 700,000 x 780,000 = 546 GB | 780 GB | 1,638 GB |
| If soft delete is left on for 7 days, at $0.020 per GiB-month | 508.5 GiB x 7/30 x $0.020 = $2.37 | 726.4 GiB x 7/30 x $0.020 = $3.39 | 1,525.5 GiB x 7/30 x $0.020 = $7.12 |

Sending the bytes is free from a host in the bucket's region. The 200 objects
that 100 pairs leave are 156 MB and the 600 of 300 pairs are 468 MB, less than one
cent a month each. Check your own region's prices.

### The report

The report has the counts over the first 100 pairs, in order of the second
request's send, and over the first 300 when the run went on. Then it names the
rows of the table below that the counts select, or says `no row applies`.

More than one row can apply, and then each is named. At most one of the first
three does. `both-slow` always comes with `held-by-the-first`, and
`conflict-on-gcs` and the two rows of a broken contract can come with any row.

| Row | The counts |
|---|---|
| `like-another-key` | The second request took over 1 s in at most 5 pairs of 100, was answered with a 2xx, a 409 or a 412 before the first ended in 90 or more, and has an excess of at most 5. |
| `held-by-the-first` | It took over 1 s in 10 pairs of 100 or more, or has an excess of 10 percent or more over 300 pairs. 100 pairs never select this row on the excess alone. |
| `not-decided` | There are not 300 pairs, it took over 1 s in fewer than 10 of the first 100, and it either took over 1 s in 6 or more or has an excess of 6 or more. |
| `both-slow` | The second request and the control both took over 1 s in 10 pairs of 100 or more. |
| `conflict-on-gcs` | GCS answered a create with a 409, in a pair or not. In the natural arm this row decides nothing that the shares of the pairs leave open. |
| `refused-without-object` | A create got a 412, and the name held no object. |
| `created-twice` | Two creates of one name both got a 2xx. |
| `late-landing` | A dropped create landed more than 60 s after it was dropped. |

Over 300 pairs the same shares decide: 5 percent, 10 percent and 90 percent. A
share of slow second requests or an excess that is over 5 and under 10 percent
there selects no row, so a run with no other share row ends undecided. The first
four rows need 100 pairs and come from the natural arm only. In the forced arm the
first request ends because the second did, so its times say nothing about chance.

The excess is `second ended within 0.3 s of the first` less the same line for the
control. The report prints it below the two, as `excess of the second over the
control`. The second request and the control are sent when the first create has
been open for 1 s. A first create that ends soon after that ends within 0.3 s of
any fast request sent then, on any name, and the control's line is how often that
happens. An excess below zero means that the control ended with the first more
often than the second request did, and counts as at most 5 percent.

`second failed` counts second requests that got no answer, or one other than a
2xx, a 409 or a 412. One that failed before the first ended is in `second ended
before the first` and not in `second answered before the first ended`, which
`like-another-key` is read from. One that hung until the request timeout is in
`second over 1 s`.

After the rows come a record for each pair, with its names, times in nanoseconds
from the start of the run, statuses and reads, the same for the creates that did
not overlap, and then the uploads: how many, the failures by kind, and the p50, p99
and p99.9 of their time, failed ones included. A create that ended before its
request was sent, for want of a token for example, is listed as `not_sent`. Its time
runs from the call, and it is in the totals of uploads and creates like any other.

With `--json` the report is one JSON object. Its `version` is 1. A change that
removes or renames a field, or changes what one means, raises it.

| Exit code | Meaning |
|---|---|
| 0 | The counts decide. In the late arm: as many dropped creates as you asked for were followed for the whole 70 minutes, and no failed read leaves open whether one landed more than 60 s after the drop. |
| 1 | They do not. That includes fewer pairs than you asked for, fewer than 100 pairs, a natural run that selects none of the first four rows, even when `conflict-on-gcs` applies, `not-decided`, which a run that went on and ran out of PUTs selects, a 412 whose name could not be read, Ctrl-C, and every run of the forced arm. An error also exits 1, with `Error:` on stderr and no report. |
| 2 | A usage error. |
| 3 | The store broke the contract: `refused-without-object` or `created-twice`. The run stops at once. |

## `cost ledger`

The command says what the store requests of one `ravel-server` process cost
between two moments, by the task that sent them. It reads files only: two saved
scrapes of `/metrics`, a price profile and, if you have them, an inventory and a
[billing export](#joining-a-bill). It opens no store and sends no request.

```sh
curl -s http://127.0.0.1:4318/metrics > before.prom
# let the workload run
curl -s http://127.0.0.1:4318/metrics > after.prom
ravel-cli --store s3 store inventory --json > inventory.json
ravel-cli cost ledger --before before.prom --after after.prom \
  --inventory inventory.json --store-cost-profile profile.toml
```

The counts of requests, bytes, rows and queries are the second scrape minus the
first. Lines of this example report are left out at each `...`:

```markdown
# Cost ledger

...

## Store requests by task and operation

| Task | Operation | Calls | Cancelled calls | Attempts | Attempts by kind | Retries | Failed calls by class | Bytes | Wire bytes sent | Wire bytes received | Request cost | Byte cost | Cost |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| ingest | put | 1000 | 1 | 1025 | multipart_abort 1, multipart_complete 2, multipart_create 2, multipart_part 10, whole 1010 | 12 | already_exists 3, throttled 1 | 971500000 | 983000000 | 4096 | $0.005120100 | not priced | $0.005120100 |
| ingest | get | 50 | 0 | 50 | whole 50 | 0 | not_found 40 | 1024 | 0 | 9000 | $0.000020000 | $0.000000009 | $0.000020009 |
| scan | get | 100 | 3 | 200 | range 180, whole 20 | 2 | timeout 1 | 1073741824 | 0 | 1073741831 | $0.000080000 | $0.010000000 | $0.010080000 |
...
| all | all | 1255 | 4 | 1426 | multipart_abort 1, multipart_complete 2, multipart_create 2, multipart_part 10, range 256, whole 1155 | 16 | already_exists 3, not_found 40, precondition_failed 1, throttled 1, timeout 1 | 7414055696 | 3130513648 | 4295215539 | $0.005391100 | $0.040000696 | $0.045391796 |

52 more pairs of task and operation have no figure other than zero.

Idempotency probe GETs, in the `ingest` `get` row too: logs 26, spans 3.

Bucket-protection control plane, in no row and no total: 3 requests, $0.000001200 at the GET-class price.

## Ingest data PUTs by flush trigger

| Trigger | Signal | Data objects put | Body bytes |
|---|---|---|---|
| size | metrics | 100 | 800000000 |
| age | logs | 300 | 150000000 |
...
| all | all | 471 | 971000500 |

## Unit costs

- Per billion rows: $7.343013623. Tasks: ingest, $0.005140109. Rows admitted into shard buffers: 700000 (logs 250000, metrics 400000, spans 50000). The rows are those that the shard buffers took, not committed rows. A row whose flush later failed is counted, so the figure can read low. A row still buffered at the second scrape is counted while its PUTs are not yet issued, so the figure can read low. A row buffered before the first scrape and flushed after it is not counted while its PUTs are, so the figure can read high.
- Per 1,000 queries: $0.202805732. Tasks: resolve, plan, probe, scan, $0.010140286. Queries: 50 (background 10, interactive 40). The queries are those that completed and reported accounting. The cost includes the requests of queries that failed, timed out or were cancelled, so the figure can read high. A Flight SQL statement counts once when it is planned and once for each result stream, also one that failed, so with Flight SQL the figure can read low. The queries of alert rules are in the cost and not in the divisor. The figure is over all workload classes: store cost is not split by class.
- Per retained GiB-month: $0.020576923. No task: the storage table below.

Background cost, in no unit cost:

- compaction: $0.030046000, attempts 69
- maintenance: $0.000038000, attempts 37
- fold: $0.000015000, attempts 3
- control: $0.000012000, attempts 7
- total: $0.030111000

...

## Storage at rest

| Storage class | Objects | Bytes | Cost per month |
|---|---|---|---|
| STANDARD | 120 | 10737418240 | $0.230000000 |
| STANDARD_IA | 4 | 3221225472 | $0.037500000 |
| all | 124 | 13958643712 | $0.267500000 |

Complete: yes.

...

## Bill

no bill joined
```

The files behind this example are in
`services/ravel-cli/tests/fixtures/cost_ledger/`.

- `--store-cost-profile` is required. It names a
  [store cost profile](operations/configuration.md#the-store-cost-profile). The
  stored bytes have a cost only for the classes of its
  `storage_nanodollars_per_gib_month` table.
- `--inventory` takes the output of
  [`store inventory --json`](#store-inventory). The command prices the bytes
  again with its own profile. It cannot check that the inventory and the scrapes
  are of the same bucket and the same time.
- `--mode` picks the process when both files hold the samples of more than one
  `mode` label. Without it such a file is refused.
- `--json` prints the report as JSON in place of Markdown.
- `--bill` and the arguments that start with it [join a bill](#joining-a-bill).
  Without them the report ends in `no bill joined`, as above.

### How the figures are made

- **Request cost** is billed attempts times the price of their class. A retry is
  an attempt, so it is in the cost. PUT and LIST attempts have the PUT-class
  price, GET and HEAD attempts the GET-class price, and DELETE attempts the
  DELETE-class price. A multipart abort counts under `put` and has the
  DELETE-class price.
- **Request cost is an upper bound.** An attempt is counted before it is sent, so
  one that got a 5xx or no answer is priced. AWS does not bill a request that it
  answers with a 5xx, 503 Slow Down included, and bills most 4xx. The bound is
  loosest under throttling. This is the rule of AWS. Other providers differ.
- **A cost that is not known** reads `not known`, or `null` with a `reason` in
  JSON. A row with calls and no attempts has none, because the store counts no
  billed attempts. The memory store is such a store. A sum or a unit cost that
  includes the row has none either. If a store that counts attempts has such a
  row, a call may have been sent before the first scrape and have ended after it:
  scrape over a longer interval.
- **Byte cost** is the payload of a `get` times the transfer price plus the
  retrieval price of the profile. When both are zero, and for every other
  operation, it reads `not priced`. The transfer price is applied to every `get`,
  whatever path its bytes took.
- **Per billion rows** is the cost of the task `ingest` over the rows that the
  shard buffers took (`ravel_ingest_buffered_items_total`). `/metrics` does not
  count committed rows, which moves the figure in three ways:
  - A row whose flush later failed is counted. The figure reads low.
  - A row still buffered at the second scrape is counted, and its PUTs are not
    yet issued. The figure reads low.
  - A row buffered before the first scrape and flushed after it is not counted,
    and its PUTs are. The figure reads high.
- **Per 1,000 queries** is the cost of `resolve`, `plan`, `probe` and `scan` over
  `ravel_query_queries_total`, the queries that completed and reported
  accounting. The store counters are not split by workload class, so neither is
  the figure. Three things move it:
  - The cost includes the requests of queries that failed, timed out or were
    cancelled, and the divisor does not. The figure reads high.
  - The queries of alert rules are not in the divisor, and their requests are in
    the cost. The figure reads high.
  - A Flight SQL statement counts once when it is planned and once for each
    result stream, also one that failed. The figure reads low.
- **Per retained GiB-month** is the monthly cost of the priced bytes of the
  inventory over those bytes. It is marked incomplete when the inventory leaves
  out a state or covers only a prefix, or when some bytes have no price.
- **Background cost** is the tasks `compaction`, `maintenance`, `fold` and
  `control`. It is not spread over rows or queries. The tasks `harness` and
  `unattributed` are apart from both.
- **Rounding.** Costs are summed and divided exactly. Each printed cost is rounded
  down once, from its exact value, to a whole nanodollar, so a printed sum can be
  higher than the sum of the printed rows.

A unit cost with nothing to divide by has a reason in place of a figure.

Four counts are missing on a store that does not make them: `cancelled`,
`retries` and the two wire byte counts. They read `not counted`, or `null` in
JSON, which is not zero. No cost is built on them.

### When the command refuses

These end the command with a non-zero exit code and no report:

- a needed family or series is missing from a scrape, or a series is there twice
- a series of the four counts above is in one scrape only
- a scrape file is larger than 64 MiB
- a counter is lower in the second scrape, which means that the process restarted
- the two scrapes are of different modes or, if they carry a `build_info` series,
  of different builds
- a scrape is cut off or is not the Prometheus text format (CRLF line ends are
  accepted)
- a series has a label, a task or an operation that this build does not know
- a cost or a sum does not fit 64 bits (a unit cost that does not fit is left out,
  with that reason)
- the inventory contradicts itself or has a `report_version` other than 1 and 2

A restart is not seen when every counter has passed its old value by the second
scrape. Compare the start time of the process with the time of the first scrape.

A process in `query` or `maintain` mode renders no ingest family. Its report has
no data PUTs and no cost per billion rows.

### Joining a bill

`--bill` joins a billing export of the bucket. The report then says, for each of
the two request tiers, how many requests AWS billed and how many attempts the
scrapes counted, and it lists what else Amazon S3 billed on the bucket.

```sh
ravel-cli cost ledger --before before.prom --after after.prom \
  --inventory inventory.json --store-cost-profile profile.toml \
  --bill bill.csv --bill-bucket ravel-cost-fixture \
  --bill-from 2026-12-28T00:00:00Z --bill-to 2026-12-28T03:00:00Z \
  --bill-band-tier1 -10..0 --bill-band-tier2 0..5 \
  --bill-contributor "tier2:2:store qualify, run from the operator's shell"
```

- `--bill` names a file of an AWS Data Export: CUR 2.0, hourly, with resource
  ids, as CSV. It may be gzip. The command finds the columns by name. A file may
  have at most 256 MiB after decompression. Repeat the argument for each file of
  one delivery. Do not mix two deliveries of the same month: the command refuses
  a file with the same content as an earlier one, but it adds up rows that two
  different files both have.
- `--bill-bucket` is the bucket, as `line_item_resource_id` spells it.
- `--bill-from` and `--bill-to` are the hours that are joined. The first is
  included, the second is not. Each is a whole UTC hour. When both scrapes carry
  a time, both must lie in the window. `ravel-server` writes no time, and then
  the report says that the window was not checked. The Amazon S3 request rows of
  tier 1 or 2 in the files, of any bucket, must reach both ends of the window, as
  said below.
- `--bill-band-tier1` and `--bill-band-tier2` are the bands of the unexplained
  residuals, in requests. Both ends are included and may be negative. State them
  before the run.
- `--bill-contributor` names a part of a residual that you can explain, as
  `TIER:COUNT:TEXT`. Repeat it for each part.

`--bill` needs all of these but the last. None of them is accepted without
`--bill`.

Lines of this example report are left out at each `...`:

```markdown
## Bill

- window: from 2026-12-28T00:00:00Z to 2026-12-28T03:00:00Z, the end not included. The window was not checked against the scrapes, because a scrape carries no time.
- the Amazon S3 request rows of tier 1 or 2 in the files, of any bucket: the earliest starts at 2026-12-27T23:00:00Z, the latest ends at 2026-12-29T01:00:00Z
- rows used: 21. Rows left out: 2 of products other than Amazon S3, 3 of other buckets, 1 of no bucket, 2 of the bucket outside the window, and of the bucket with another line item type: Credit 1, Tax 1

### Requests of tier1

| Operation | Billed requests | Counted attempts | Billed minus counted | Billed cost |
|---|---|---|---|---|
| PutObject | 1009 | 1017 | -8 | $0.005448600 |
| InitiateMultipartUpload | 2 | 2 | 0 | $0.000010800 |
| UploadPart | 10 | 10 | 0 | $0.000054000 |
| CompleteMultipartUpload | 0 | 2 | -2 | $0.000000000 |
| ListBucket | 23 | 19 | 4 | $0.000124200 |
| ListMultipartUploads | 4 | no attempt maps to it | named by the bill | $0.000021600 |
| all | 1048 | 1050 | -2 | $0.005659200 |

- residual, billed minus counted: -2 requests
- named by the bill: 4 requests, $0.000021600
- named by the caller: 0 requests
- unexplained, the residual minus what is named: -6 requests, inside the band -10..0
- billed $0.005659200, the counted attempts at the prices of the profile $0.005250000, difference $0.000409200

...

- residual, billed minus counted: 29 requests
- named by the bill: 24 requests, $0.000010320
- named by the caller: 2 requests
  - 2: store qualify, run from the operator's shell
- unexplained, the residual minus what is named: 3 requests, inside the band 0..5
- billed $0.000160820, the counted attempts at the prices of the profile $0.000138000, difference $0.000022820

...

### Billed and not joined

...

| Usage type | Operation | Amount | Unit | Billed cost |
|---|---|---|---|---|
| EUC1-Requests-SIA-Tier2 | GetObject | 6 | Requests | $0.000006000 |
| EUC1-TimedStorage-ByteHrs | StandardStorage | 0.0131506849 | GB-Mo | $0.000322191 |

- EUC1-Requests-SIA-Tier2: The server does not know the storage class of an object, so its attempts on objects of this class are counted in tier 1 or tier 2.
```

Only rows whose `line_item_product_code` is `AmazonS3` are joined, listed or used
to check the window. A row of another product is counted as left out, also when
its resource id is the bucket.

How to read a tier:

- **The tiers.** AWS bills PUT, COPY, POST and LIST requests as tier 1 and GET
  and HEAD requests as tier 2. A usage type such as `EUC1-Requests-Tier1` names
  the tier, with or without a region before it.
- **The first rows of the table** are the operations that the store's attempts
  map to. `ListBucket` is both `list` and `list_delimited`, and `GetObject` is
  whole and ranged gets. The counted attempts are those of every task, `harness`
  and `unattributed` included. An operation with attempts and no row in the bill
  is billed zero.
- **Named by the bill** are the operations that no attempt maps to, such as a copy
  or a read of the bucket's configuration. Other processes send these. So does
  `ravel-server`, when it checks the protection of the bucket: those requests are
  the control-plane line of the report, which is in no row and in no tier.
- **The residual** is billed minus counted. **Unexplained** is the residual minus
  what the bill names and minus what you name. The band is for this figure.
- **The dollars** are what AWS billed for the tier, the counted attempts at the
  prices of the profile, and the difference. The costs of the bill are summed
  exactly and rounded down once, to a whole nanodollar. A negative cost is
  rounded to the next lower.
- **Attempts in no tier** are deletes and multipart aborts. AWS bills no row for
  them.

When an unexplained residual is outside its band, the command prints the whole
report and then exits with a non-zero code. The error names the tier, the figure
and the band.

Five things move a residual. The report says them too:

- The bill is in whole hours and holds every billed request to the bucket in
  them, from any process, so a request of another process (the CLI that qualified
  or listed the bucket, a console, a scanner) is in billed and not in counted.
- Counted is attempts, so a request answered with a 5xx is in counted and not in
  billed, which pulls the residual below zero.
- Requests on objects of a storage class other than STANDARD are billed under
  usage types of their own, such as Requests-SIA-Tier1, which are listed as not
  joined, while the ledger counts their attempts in tier 1 or tier 2, which pulls
  the residual below zero.
- Requests that the server sent before the first scrape or after the second,
  inside the window, are in billed and not in counted.
- AWS can add rows for an hour after a delivery, so a residual read from a
  delivery inside the billing month is not final.

Storage, transfer and any other request tier are listed as billed and not joined,
one line for each usage type, operation and unit. A storage row covers a day. It
is listed when the day starts in the window, with the usage of the whole day. A
usage type such as `EUC1-Requests-SIA-Tier1` or `Requests-GIR-Tier2` bills
requests on objects of the storage class it names. The report says below the
table why it is not joined.

These end the command with a non-zero exit code and no report:

- a file without a column that the join reads, or with one of them twice
- a file larger than the bound, a damaged gzip file, or the same content twice
- no Amazon S3 row of the bucket in any hour: the name is probably wrong
- files whose latest Amazon S3 request row of tier 1 or 2, of any bucket, ends
  before `--bill-to`, because the delivery may not hold the window yet
- files whose earliest such row starts after `--bill-from`, because a file of an
  earlier period, such as the month before, may be missing
- files without such a row
- a request row of the bucket that does not lie in one hour
- a row of the bucket in the window in a currency other than USD, or a row of
  tier 1 or 2 whose unit is not `Requests`
- a count of requests that is negative, has a fraction or does not fit 64 bits
- a cost or an amount with a digit below 10^-18
- attempts of an operation and kind that the command cannot map to a billed one

In the checks of the window a request row is an Amazon S3 `Usage` row of tier 1
or 2, of any bucket or of none. The report prints the start of the earliest and
the end of the latest. A storage row, which ends with its day, a credit, a tax
and a row of another product do not count. The check is of the two ends: hours
without a row between them are not reported. When no bucket of the account had a
request in the first or the last hour of the window, the window is refused too,
and a shorter one is needed.

### Fields of the JSON form

`--json` prints one object. A field named `nanodollars`, or that ends in it, is
an integer number of nanodollars.

| Field | Content |
|---|---|
| `report_version` | `1`, or `2` with a bill, because the `bill` object then has other fields. A removed, renamed or redefined field raises it. A new field does not. |
| `inputs` | `before` and `after`, each with `file` and `scraped_at_unix_ms` (`null` when no sample carries a timestamp; `ravel-server` writes none). `interval_ms`, `null` unless both have a time. `mode`. `inventory`: `file`, `store`, `prefix`, `taken_at_unix_ms`, `not_checked` (what the command cannot check about it, as a sentence), or `null`. `store_cost_profile`: the file. |
| `profile` | every field that the profile sets, under the names of the file |
| `pricing` | `rule` and `rounding`, as sentences |
| `requests` | `rows`, `zero_rows` (pairs of task and operation left out because every figure is zero), `total`, `not_counted` (families with no figure for some pair), `idempotency_probe_gets` by signal (`null` without ingest; the `ingest` `get` row has them too), `control_plane` with `requests` and `nanodollars` (in no total) |
| `requests.rows[]` | `task`, `op`, and the figures of the next row |
| `requests.total` | `calls`, `cancelled`, `attempts`, `attempts_by_kind`, `retries`, `failed_calls`, `failed_calls_by_class`, `bytes`, `wire_bytes_sent`, `wire_bytes_received`, `request_nanodollars`, `byte_nanodollars` (`null` when not priced), `nanodollars` (both costs), `reason` (why all three costs are `null`; else `null`). A kind or a class with no count is left out. |
| `ingest_data_puts` | `rows` with `trigger`, `signal`, `data_puts` and `body_bytes`; `zero_rows`; the sums `data_puts` and `body_bytes`. `null` without ingest. |
| `unit_costs` | `per_billion_rows`, `per_thousand_queries` and `per_gib_month`. Each has `nanodollars` and `reason`, one of them `null`. |
| `unit_costs.per_billion_rows` | also `of` (the tasks it sums), `basis` (what the divisor counts and which way that moves the figure, in sentences), `rows_admitted` (the rows that the shard buffers took, not committed rows), `rows_admitted_by_signal` |
| `unit_costs.per_thousand_queries` | also `of`, `basis`, `queries`, `queries_by_workload_class`, `split_by_workload_class` (`false`) |
| `unit_costs.per_gib_month` | also `complete`, `null` without a figure |
| `background`, `apart`, and each `of` | `tasks` with `task`, `attempts`, `nanodollars` and `reason`; their sum `nanodollars`, and its `reason`. One of `nanodollars` and `reason` is `null`. |
| `storage` | `complete`, `incomplete` (a sentence for each thing left out), `left_out` (the state rows that the inventory leaves out), `rows` with `storage_class`, `objects`, `bytes` and `nanodollars_per_month` (`null` when not priced), the sums `objects`, `bytes` and `nanodollars_per_month`, `priced_bytes`, `unpriced_bytes`. `null` without an inventory. |
| `not_measured` | `item` and `reason` of each cost that the ledger leaves out |
| `bill` | without `--bill`: `joined` (`false`) and `line` (`no bill joined`). With it: `joined` (`true`) and the fields of the next rows |
| `bill`, with a bill | `files` (`file` and `rows` of each), `bucket`, `window` (`from`, `to`, `checked_against_scrapes`, and `check`, which says it as a sentence), `earliest_usage_start` and `latest_usage_end` (the start of the earliest and the end of the latest Amazon S3 request row of tier 1 or 2 in the files, of any bucket or of none), `rows`, `tiers`, `attempts_in_no_tier`, `not_joined`, `rounding` and `statements`, as sentences |
| `bill.rows` | how many rows of the files are where: `kept` (used), `other_products` (rows of a product other than Amazon S3, whatever their resource id; the other counts are of Amazon S3 rows), `other_buckets`, `no_bucket`, `outside_window`, `other_line_item_types` (rows of the bucket that are not usage, by type) |
| `bill.tiers[]` | `tier`, `operations`, `billed_requests`, `counted_attempts`, `residual_requests`, `named_by_bill`, `named_by_caller`, `unexplained_requests`, `band` (`from`, `to`, `inside`), `billed_nanodollars`, `priced_nanodollars` (the counted attempts at the prices of the profile), `difference_nanodollars` |
| `bill.tiers[].operations[]` | `operation`, `billed_requests`, `counted_attempts`, `difference_requests`, `billed_nanodollars` |
| `bill.tiers[].named_by_bill` | `requests`, `billed_nanodollars`, and `operations` with `operation`, `requests` and `billed_nanodollars` |
| `bill.tiers[].named_by_caller` | `requests`, and `contributors` with `text` and `requests` |
| `bill.not_joined` | `reason`, and `rows` with `usage_type`, `operation`, `amount` (an exact decimal, as text), `pricing_unit`, `billed_nanodollars` and `reason` (for a request tier of a storage class; `null` when the `reason` above the rows holds) |

## `sql explain`

The command prints the physical plan of a SQL statement. With `--analyze`, it
runs the statement and prints the plan that ran, with the metrics each
operator recorded, followed by the row count.

The subcommand exists only in a binary built with the `sql-explain` feature:

```sh
cargo build -p ravel-cli --release --features sql-explain
```

A default build has no `sql` subcommand and no SQL engine.

```sh
ravel-cli --store s3 sql explain --unaudited --analyze \
  --tenant acme \
  "SELECT body, count(*) AS n FROM logs GROUP BY body"
```

```
ProjectionExec: expr=[body@0 as body, count(Int64(1))@1 as n], metrics=[output_rows=4, elapsed_compute=21.03µs, ...]
  AggregateExec: mode=FinalPartitioned, gby=[body@0 as body], aggr=[count(Int64(1))], metrics=[output_rows=4, elapsed_compute=301.44µs, ...]
    ...
      LogsScanExec: partitions=1, ..., metrics=[blocks_scanned=1, pages_decoded=3, pages_skipped=4, ...]
rows: 4
```

Each `metrics=[...]` belongs to the operator on that line. An operator that
registers DataFusion's baseline metrics shows `output_rows`, the rows it
emitted, and `elapsed_compute`, the CPU time it spent. The logs scan and the
slice-compaction node register neither and show their own counters, such as
`pages_decoded`, `pages_skipped`, `fast_path_whole_object_segments` and
`fast_path_ranged_segments` on the scan.

Without `--analyze` the command runs no query and prints the plan with no
metrics. It still reads the store to plan: catalog LIST and GET requests and
column-statistics GETs.

The two modes do not plan the same way. The plain mode plans as
`SqlExecutor::explain` does, with the request's own `--start`/`--end` window
for column statistics, which is the window `POST /api/v1/sql` also uses.
`--analyze` plans as the Flight SQL path does (`plan_pinned_with_inputs`),
whose column-statistics window is the one covering the resolved snapshot's
segments (`snapshot_covering_window`). An `--analyze` plan can therefore
differ from the HTTP endpoint's plan for data at the edges of the window.

- `--unaudited` is required. This command writes no query-audit record, so it
  refuses to run without the flag, before it builds the store or sends a
  single request.
- The statement is a plain query, checked by the same read-only gate the HTTP
  endpoint applies. Do not prefix it with `EXPLAIN`: the gate refuses that
  word here as it does on `POST /api/v1/sql`, and the HTTP endpoint still
  refuses every `EXPLAIN` statement. This command is the only way to see a
  plan with metrics.
- `--start` and `--end` (RFC 3339) bound the event-time window. They default
  to the hour ending now, for every statement. The HTTP endpoint has the same
  default, except that it reads a
  [lookup of one trace](traces.md#lookups-without-a-window) from the
  statement's own lower time bound, or from time zero without one; to plan
  the time-zero window here, pass `--start 1970-01-01T00:00:00Z`. As on that endpoint,
  `--start` equal to `--end` is accepted and `--start` after `--end` is
  refused.
- `--shards` and `--max-ingest-lag` resolve the catalog as they do for
  `export`. `--deadline` (default `30s`<!-- pin-allow: no manifest key: cli:sql explain:--deadline, a flag of the sql-explain feature build only -->) bounds the resolve, the plan and,
  with `--analyze`, the run. The steps before them, the read of the bucket's
  tenancy scheme, the tenant-presence check and the read of the tenant's
  config record, are not bounded by it.
  `--max-rows` stops an `--analyze` run after that many rows plus one. The
  row line then reads `rows: <max-rows>+ (stopped at --max-rows)`, the cap
  rather than the extra row read to detect the cut. The plan's metrics then
  cover only the work done before the cut, so they understate what the
  whole statement costs.
- Without `--sql-max-query-bytes`, the per-query memory ceiling is computed
  with the server's rule from the memory the CLI detects where it runs: on
  Linux the host's memory or the container's limit, whichever is smaller.
  The memory free when the command starts counts too. That is not the ceiling
  of any running server, which also depends on that server's flags and on the
  memory free when it started. A computed ceiling below 256 MiB is raised to
  256 MiB, also in a container with less memory than that, where a statement
  that uses it all can be killed. Outside Linux
  the memory is unknown and the ceiling is 256 MiB. To match a server, pass
  its effective limit in bytes, for example `--sql-max-query-bytes 1073741824`
  for 1 GiB. An explicit value is used as given.
- The engine's default partition count can differ from the server's. Pass
  `--sql-partitions` with the server's `--sql-partition-count` to get the same
  partitioning. `--sql-partitions 0` is refused before any store request, as
  the server refuses a zero `--sql-partition-count`. A server can plan an
  aggregate statement at a second, larger count. Pass
  `--sql-aggregate-partitions` with the `value` of its
  `setting="sql_aggregate_partition_count"` startup line to plan such a statement
  at the count `/api/v1/sql` gives it. Other statements keep the
  `--sql-partitions` count, and `--sql-aggregate-partitions 0` is refused before
  any store request. A tenant's durable typed attribute columns
  (`typed-attr-column set`) and its
  [log body paths](operations/configuration.md#declared-log-body-paths)
  (`body-path declare`) are read from its config record. A record whose stored
  list is not valid fails the command, where a server falls back to an earlier
  list or to its flags. Columns declared only by a server's `--typed-attr-column` or `--typed-attr-column-tenant`
  flags are not visible to this command.
- Parquet tables are not supported. The command installs no Parquet
  sources, so a Parquet table is never registered in its session and a
  statement over one cannot be planned, as on a server with no Parquet
  sources configured.
