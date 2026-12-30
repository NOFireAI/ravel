# ADR-0109: Columnar bulk-load fast path for Parquet ingest

Status: Accepted

Amends: none
Amended-by: ADR-3853, ADR-5200, ADR-5213

## Context

`ravel-cli load --parquet` (ADR-0089) reads a columnar file and writes a
columnar object, and pivots to rows and back in between.

The CLI decodes an Arrow `RecordBatch` and runs `build_record` once per row
to produce a `NormalizedLogRecord` (`services/ravel-cli/src/load.rs:888`).
`LogIngestRouter::write` charges the byte budget and routes per record
(`crates/ravel-ingest/src/log_router.rs:293`). The shard actor buffers a
`Vec<NormalizedLogRecord>` and hands each record to `RlogWriter::push` at
flush (`crates/ravel-ingest/src/log_shard.rs:334`). The writer resolves
each record again in `resolve_row` (`crates/ravel-logseg/src/writer.rs:733`)
and `write_block` finally pivots the rows back into columns
(`crates/ravel-logseg/src/block.rs:236`).

### Where the CPU actually goes

Measured on the reference box (c6a.4xlarge, 2M-row sample of ClickBench
`hits.parquet`, S3 backend, pprof lane, recorded on #560):

| region | share of load CPU |
|---|---|
| shard-side encode (`flush_tenant` -> `build_object`), of which: | ~89% |
| &nbsp;&nbsp;`write_block` | 41.9% |
| &nbsp;&nbsp;`LogRecord` -> `ResolvedRow` resolution | 29.1% |
| &nbsp;&nbsp;dynamic-column map lookups (`column_of`) | 8.3% |
| &nbsp;&nbsp;zstd | 1.7% |
| &nbsp;&nbsp;remainder (bloom, postings, skip index, section assembly) | ~8% |
| Parquet decode + loader record build (`decode_and_build`), of which: | ~4.2% |
| &nbsp;&nbsp;`build_record` | 3.5% |
| &nbsp;&nbsp;Parquet reader | 0.6% |

The CLI side is nearly free. The cost is the writer, and inside the writer
most of it is not encoding at all. `write_block` reads each row's value for
a column through `row_column`, a **linear `.iter().find()`** over that row's
column vector (`crates/ravel-logseg/src/block.rs:431`), and `winner_value`
does the same over `stat_winners`. It runs three such scans per plan column
per row (presence, values, stat values). ClickBench `hits` maps 105
attribute columns, so the gather is quadratic in column count: about 16,500
comparisons per row, roughly 11 billion for the 2M-row sample.

A microbench over an 8192-row block confirms the shape (local release
build, 70 `I64` and 35 `Str` columns, criterion at 10 samples, so read the
ratio and not the absolute times):

| columns | `write_block` | the gather scans alone |
|---|---|---|
| 10 | 6.7 ms | 1.5 ms (~22%) |
| 105 | 431 ms | 477 ms (same magnitude) |

At 10 columns the gather is a fifth of the block encode. At 105 it is
effectively the whole of it: a 10.5x widening costs 64x more `write_block`
time for the same row count and the same bytes per row. So of `write_block`'s
41.9%, encoding proper is around 5 points and the row gather is around 37.

Tiers 1-3 (#519, #560, #570, #584, #585) spread this work across cores and
hide I/O behind it. They do not remove it. The reference load burns ~234
CPU-minutes at one core; perfect 16-way scaling of the current pipeline
still floors around 15 minutes.

Two constraints frame the design. ADR-0089 made the loader an in-process
caller of `LogIngestRouter` (the same shard actors, flush cadence, and
commit protocol), so bulk load has no durability story of its own to get
wrong. ADR-0069 charges every buffered byte against one process-wide
ceiling, and `est_record_bytes` is how the log path counts its share.

## Decision

### 1. The columnar batch crosses every layer intact

A new type, `ColumnarLogBatch`, carries a batch of log records in
column-major form from the CLI, through the router and the shard buffer,
into the RLOG writer. No layer materializes a per-row struct.

The win is writer-side: `resolve_row`, the `column_of` lookups, and
`write_block`'s gather are about 78 of the 89 points the writer spends. The
CLI's own 4.2% is not why the CLI changes. The CLI changes because that is
where the data is already columnar and the shape costs nothing to keep; if
the columnar form is not built there, something further down has to build
it from rows, which is the per-row work this ADR exists to delete.

```mermaid
flowchart LR
  subgraph now["today: two pivots"]
    direction LR
    P1[Parquet<br/>RecordBatch<br/>columnar] -->|build_record<br/>per row, 3.5%| R1[Vec of<br/>NormalizedLogRecord<br/>row-major]
    R1 -->|route + buffer<br/>per record| R2[shard buffer<br/>row-major]
    R2 -->|resolve_row<br/>per row, 29.1%| R3[Vec of ResolvedRow<br/>row-major]
    R3 -->|write_block<br/>linear gather per<br/>column per row, ~37%| O1[RLOG object<br/>columnar]
  end
```

```mermaid
flowchart LR
  subgraph fast["fast path: no pivot"]
    direction LR
    P2[Parquet<br/>RecordBatch<br/>columnar] -->|column-wise map<br/>+ vectorized checks| C1[ColumnarLogBatch<br/>columnar, dict preserved]
    C1 -->|route: partition<br/>by shard| C2[shard buffer<br/>columnar]
    C2 -->|append columns| C3[staged columns]
    C3 -->|stage_column,<br/>no gather| O2[RLOG object<br/>columnar]
  end
```

### 2. `ColumnarLogBatch` is storage-native, not Arrow

The type lives in `ravel-logseg` beside `ResolvedRow`, and owns plain
column buffers: `Vec<i64>` for the timestamps, `Vec<u8>` for severity
numbers, offset+bytes pairs for the variable-width columns, fixed-width
buffers plus a validity bitmap for trace and span ids, `Vec<u32>` of stream
refs beside the distinct `stream_attrs` blobs, and one typed column per
dynamic attribute. A string column carries either plain values or a
distinct set plus one id per row, the same two shapes a decoded RLOG string
column already has (`StrColumn`, ADR-0099 decision 4).

Arrow stops at the CLI boundary. `ravel-logseg` owns a frozen format and
today depends on nothing but the codec, proto, types, and compression
crates; pulling Arrow into it to describe data that must be converted to
RLOG's own value model anyway (typed dynamic columns, canonical bytes for
`List`/`Map`, `f64` stored as bit patterns) would buy no zero-copy and cost
a large dependency. The conversion happens once per column at the CLI,
which is where the Arrow arrays already are.

### 3. Per distinct value, not per row

Removing the gather is necessary but not sufficient for the target in
decision 8. Two costs that survive it are proportional to rows where the
data only justifies proportional to distinct values, and this path knows
the distinct values because Parquet already grouped them:

- **Dictionary-preserving string columns.** When a mapped Parquet column
  arrives dictionary-encoded (most of ClickBench's 105 do), the batch
  carries that dictionary and its ids. Whether it arrives that way is the
  loader's choice, not the file writer's: the reader is opened with a schema
  derived from the footer that types every string column whose data pages are
  dictionary encoded as `Dictionary(Int32, Utf8)` (amended 2026-08-26, issue
  #660; without it arrow-rs fuses the Parquet dictionary away on any file
  that lacks `ARROW:schema` metadata, `hits.parquet` included). The writer
  maps each distinct value to its RLOG dictionary entry once per block rather
  than once per row. It
  must reproduce exactly the page `encode_strings` derives today
  (`crates/ravel-codec/src/encoding.rs:480`): the entry order is the
  distinct values sorted, and the dictionary-versus-plain choice is
  `dict_is_worth_it(distinct, total)`. Both are computable from the
  incoming dictionary and the row count alone, so the per-block work is
  sorting and remapping a distinct set, never a pass over the values.
- **Dictionary-aware bloom.** `insert_text` tokenizes every `Str`/`Bytes`
  value of every row (`crates/ravel-logseg/src/writer.rs:493-501`). Over a
  dictionary column it needs to run once per distinct value per block.
  Bloom bit setting is idempotent, so the section bytes are unchanged.

The general rule this ADR follows: per distinct value where the data is
dictionary-shaped, per column otherwise, per row only where the semantics
demand it (which is the rejection index, and nothing else).

### 4. The router still owns durability; only its input shape changes

`LogIngestRouter` gains `write_columnar`, which does exactly what `write`
does (charge the byte budget, resolve the generation view, partition by
shard, dispatch, await Strict acks), with the partition step operating on
column selections instead of a `Vec` per shard. The commit protocol, the
object key layout, the `WriteMode::Strict` ack contract, the flush
triggers, and the RLOG format are unchanged. This ADR changes a CPU path
and nothing else; no frozen format is touched and no version is bumped.

### 5. A tenant's shard buffer is columnar or row-major, never both

The columnar path is bulk-load only. `LogShardMsg::Write` gains a columnar
variant, and a tenant buffer that holds columnar batches refuses a
row-major write for the same tenant rather than merging the two
representations. OTLP ingest is untouched: it arrives row-shaped over the
wire, so converting it to columnar per request would add a pivot rather
than remove one.
A buffer of one shape now converts a write of the other instead of refusing
it, and OTLP/HTTP logs can arrive as columnar pieces (see the direct OTLP
log decode amendment below).

ADR-2467 proposed pivoting a row-major buffer to columnar inside the writer
at flush, and then parked it, so this decision stands as written; see the
ADR-2467 amendment and the amendment of 2026-10-05 below.

That refusal is an API-level guard, not a behavior change on any live path.
The loader builds its own `LogIngestRouter` in its own process
(`load_instrumented`), while OTLP traffic goes through the server's router,
so a mixed buffer cannot arise today; a bulk load running alongside OTLP
ingest is two independent writers under one commit protocol, exactly as it
is now.
With the direct OTLP/HTTP logs path on, a mixed buffer can arise behind the
server's router (see the direct OTLP log decode amendment below).

### 6. Every per-row obligation gets a stated columnar equivalent

The obligations are not dropped; they move from per cell to per column or
per distinct value. Row-granular *reporting* survives even where the
*check* is vectorized. The compaction route's run-form input adds a column
to this table, per constant set; see the run-space input amendment below.

| Obligation (row path) | Columnar equivalent |
|---|---|
| Future-skew rejection (`build_record`, `limits.max_future_skew_ns`) | Vectorized compare over the ts column; the first violating index is reported, so `LoadError::RowRejected` still carries an absolute row index (#541) and `file_base` accounting (#560) is unaffected |
| Type coercion / Arrow downcast (`read_i64`, `read_string`, `read_ts`, ...) | Once per column per batch. The mapping already declares each column's type, so the downcast and the unit scaling are resolved before the first cell is read |
| Body and attribute length caps (`check_attr`, `max_body_len`) | Vectorized over the offset array: a violation is a difference between consecutive offsets |
| Per-record attribute cap (`LOADER_MAX_ATTRIBUTES_PER_RECORD`) | The mapped attribute count is a property of the mapping, checked once per batch, plus a per-row non-null count when the mapping declares more columns than the cap |
| Stream identity (`log_stream_id` per row) | Hashed once per distinct resource-attribute tuple, cached by the tuple's dictionary codes, and expanded to a `Vec<u32>` of stream refs |
| Dynamic column assignment (`distinct` set built by walking every record's attrs) | Derived from the mapping, restricted to the columns that are non-null somewhere in the object, sorted by `(name bytes, type)` and truncated at `max_dynamic_columns` exactly as the row path does. It must also grant the stream-level-only columns `build_object` grants today (indexed keys, and numeric resource or scope keys that no record carries), or byte-identity fails on any input with an indexed resource attribute |
| Value gather (`row_column`, `winner_value`) | Deleted. The column is already contiguous, so `stage_column` and the NumStat fold read it directly |
| Token bloom (`insert_text` per value per row) | Once per distinct value per block on a dictionary column (decision 3); unchanged for a plain column |
| `attrs_raw` overflow | Static per `(name, type)` from the mapping, but the per-row canonical bytes must preserve the row path's attribute order and duplicate-key folding exactly |
| POSTINGS and NumStat merged view (ADR-0049, ADR-0095) | Built from the same single resolution, per column rather than per row; the two projections still come from one merged view, never two derivations |
| `InconsistentStreamAttrs` | By construction: the batch carries one blob per distinct stream id |
| Byte budget (`est_record_bytes`, ADR-0069) | Computed column-wise and required to equal the row path's number exactly for the same records, so the shared ceiling means the same thing on both paths (retired by the columnar charge amendment below: a batch is charged the bytes it holds) |
| Block chunking (`chunk_blocks` / `row_estimate`) | Computed column-wise and required to equal the row path's number exactly, so the two paths cut blocks at the same rows |
| `WriteStats` reporting (ADR-0100 decision 1) | Populated identically by the columnar writer path. The loader's dynamic-column overflow and near-cap warnings read these counters through the router metrics snapshot, so a columnar path that left them at zero would silently turn the warning off |

### 7. Byte-identical output is the acceptance anchor, at two levels

The row path and the columnar path must produce byte-identical RLOG objects
for the same records. Every ordering in the writer is sorted or canonical
and `chunk_blocks` is deterministic given per-row estimates, both of which
decision 6 requires the columnar path to reproduce exactly, so byte-identity
is achievable and is the strongest available statement that no admission,
coercion, dictionary, or column-assignment rule drifted.

One test cannot carry that, because the two paths differ in what they can
even express. The guard is two permanent differential tests, each with the
corpus it can actually reach:

- **Writer level**, in `ravel-logseg`: a proptest-built sequence of
  `LogRecord`s pushed through `RlogWriter::push` against the same records as
  a `ColumnarLogBatch` through the columnar entry point, compared byte for
  byte. This is the only level that reaches `List`/`Map` attributes and the
  canonical-bytes path, duplicate keys within a record, dynamic-column
  budget overflow, stream-level-only columns, plain-versus-dictionary
  string columns at the encoder's threshold, and more than one batch merged
  into a single object. The loader runs with `target_bytes: 1`, so one
  write is one object and the Parquet-level test never merges two batches;
  only this level exercises the distinct-column union and the
  stream-directory merge across appends.
- **End to end**, in `services/ravel-cli`: the same Parquet file and
  mapping loaded through both paths, compared byte for byte. This is where
  the vectorized admission checks, the per-column coercion, the `TsUnit`
  scaling, out-of-`u8` severity numbers, nulls in every mapped column,
  all-null attribute columns, and `RowRejected` index parity live. The
  loader's `ColType` admits scalars only, so `List`/`Map` values have no
  Parquet source and are covered at the writer level instead.

A third leg, at the writer level, holds the run-form input of the RLOG
compaction route to the columnar entry point; see the run-space input
amendment below.
A fourth leg holds the direct OTLP/HTTP logs walker's pieces to
`try_from_rows` of the normalized prost request; see the direct OTLP log
decode amendment below.

Decoded equality is a fallback only if a specific chunking input turns out
not to be reproducible column-wise, and that would be recorded here as an
amendment with the reason.

ADR-2467 proposed encoding row-shaped input through the columnar builder,
with the row builder kept as a reference, and then parked it, so this
decision stands as written; see the ADR-2467 amendment and the amendment of
2026-10-05 below.

### 8. The target is under 10 minutes, and here is the arithmetic

Addressable CPU, from the table above: `build_record` 3.5, `resolve_row`
29.1, `column_of` 8.3, and the gather share of `write_block` around 37, so
roughly 78 points of load CPU. Against that the columnar path adds the
Arrow-to-storage-native copy, which is a bulk copy per column rather than a
per-cell one, and decision 3 removes rather than adds work on the bloom.
Calling the remainder 25-35% of today's CPU is the honest range.

234 CPU-minutes times 0.25-0.35 is 60-80 CPU-minutes. On the 16-core
reference box, with shard count near core count, `--read-cursors` giving
the stride diversity #560 landed, and at least two writes in flight (#585)
so the S3 PUT round trip is hidden, 60-70% scaling efficiency puts wall
time at roughly 6-9 minutes. Under 10 minutes is the target and the
arithmetic reaches it across most of that range, not only at the optimistic
end; it does not reach it if the shard count is left well below the core
count, which is a provisioning condition and is stated as such.

The gather share is the load-bearing number and it is a microbench ratio,
not a production profile. Wave 1 lands that microbench as a permanent
`ravel-logseg` bench so the assumption is checkable, and the epic's final
measurement is a before-and-after on the reference box, not this
arithmetic.

**Measured (issue #606): the arithmetic above does not hold at ClickBench
width.** The first end-to-end differential between the two write paths
contradicts the leap from the gather microbench ratio to "roughly 78 points of
load CPU". It is a local figure (`ravel-bench`'s `columnar_load_compare`,
x86_64 EPYC-Rome, 8 cores, release, in-memory `MemoryStore`, `--shards 1`) on a
bounded synthetic ClickBench-shaped sample, not the reference-box result, and
it deliberately excludes decision 3's dictionary path and all S3, multi-shard,
and real-PUT cost:

- At ~100 attribute columns (ClickBench's shape) the columnar path shows **no
  measurable write-path CPU reduction** over the row path -- three runs at
  50,000 rows landed between -4% and +1%, i.e. within run-to-run noise, the
  columnar path if anything marginally slower.
- A reduction appears only at 300 attribute columns (~14-16%, three times
  wider than ClickBench). The saving scales super-linearly with column count,
  consistent with the removed cost being the quadratic gather, but that term is
  not a large share of the full object build at ClickBench width.

The microbench this decision rests on is real and reproduces: on the same host
`wide_gather` (`--quick`) puts the isolated gather at ~99% of `write_block` at
105 columns (413 ms vs 419 ms) and ~23% at 10. What does not survive is the
inference from that ratio to the end-to-end load. Two costs the arithmetic
counted as removed are still paid on the landed columnar path: `resolve_row`'s
per-row merged-view and `attrs_raw` derivation is reproduced per row inside
`build_object_columnar` (only the `column_of` probe and the gather change
shape), and the columnar block build materializes a dense per-column value
matrix whose copies replace part of the gather it removes. The 25-35%-of-CPU
remainder and the "under 10 minutes on 16 cores" wall-time target are therefore
**not confirmed by this measurement**; whether they hold on the reference box
with the full ClickBench corpus and decision 3 engaged remains the open
before-and-after that measurement (still unpaid here) is meant to answer. This
result is not evidence the fast path is worthless -- it removes a genuinely
quadratic cost and it wins at high column counts -- but it is evidence that the
specific magnitude decision 8 predicted does not appear at ClickBench width in
the write path this harness can see. See docs/ingest.md ("CPU cost of the
columnar load path vs the row path (measured)") for the full method and scope.

**Amended 2026-08-26 (issue #660).** The parenthesis struck from the paragraph
above said decision 3's dictionary path "does not engage on plain-`BYTE_ARRAY`
ClickBench Parquet anyway". That was true of the loader, not of the file.
ClickBench's `hits.parquet` does dictionary-encode its string columns; what did
not engage was the reader. arrow-rs materializes a `BYTE_ARRAY` column as a
plain `StringArray` unless the file embeds `ARROW:schema` metadata written from
an Arrow `DictionaryArray`, which `hits.parquet` does not, so the Parquet-level
dictionary was fused away before the loader ever saw it. The loader now derives
its own reader schema from the footer and types every string column whose data
pages are dictionary encoded as `Dictionary(Int32, Utf8)`, so decision 3
engages on any Parquet file whose string columns are dictionary encoded, which
`hits.parquet`'s are. A string column the writer left plain (a unique-per-row
column, whose dictionary outgrows the writer's page limit) still takes the
plain path: the rule preserves an encoding the file carries and never forces
one. The RLOG bytes are unchanged either way, which is what decision 7's
byte-identity anchor pins. The `columnar_load_compare` figures above still
exclude the dictionary path: that harness materializes rows before the timed
region, so no Arrow column type reaches the writer in it.

## Rejected alternatives

**Bypass the router: have the CLI build and commit RLOG objects directly.**
The per-row pivot is not in the commit path, so this removes no CPU that
decision 1 does not already remove, while creating a second implementation
of the commit protocol, the shard-count and generation checks, and the ack
semantics ADR-0089 deliberately reused.

**Pivot once, at flush inside the shard actor.** Keep the row API through
the router and build columns in `flush_tenant` from the buffered
`Vec<NormalizedLogRecord>`. It touches one crate instead of three and looks
like most of the win. It is not: building columns from owned row structs is
`resolve_row` under another name, and it still pays the per-row,
per-attribute walk over `String` keys that costs 29.1 points, plus the
`column_of` lookups. It would delete the gather and leave the rest.

**Use Arrow as the interchange type all the way into `ravel-logseg`.**
RLOG's value model does not match Arrow's: dynamic columns are split by
observed type, nested values are stored as canonical bytes, and floats are
stored as bit patterns. Some conversion is unavoidable, so Arrow in the
storage crate buys no zero-copy and adds a large dependency to the crate
that owns a frozen format.

**Fix the gather in place: make `row_column` a map lookup or sort the
column vector.** This is the narrow read of the measurement, and it would
recover a real share of `write_block`. It leaves `resolve_row`'s 29.1 and
`column_of`'s 8.3 untouched, keeps every row's values in owned per-row
allocations, and leaves the bloom per row. It is a tune of the pivot, not
its removal, and it cannot reach decision 8's target.

**Make the OTLP path columnar too, so there is one path.** OTLP records
arrive row-shaped over the wire. Building a columnar batch from them adds a
pivot instead of removing one, and it would put this change on the live
ingest path's durability surface for no CPU win. The cost of two paths is
the risk that they drift, which decision 7 addresses directly.

**Reject at batch granularity to avoid per-row bookkeeping.** #541's
`RowRejected` reports an absolute row index and #560's `file_base`
accounting builds on it. A vectorized check already knows the index of the
first violating element, so batch-granular rejection would give up
operator-facing precision for no measurable saving.

## Consequences

- `ravel-logseg`, `ravel-ingest`, and `services/ravel-cli` each gain a
  columnar entry point beside the row one. Two paths into the same object
  format is a drift risk; the byte-identity differential tests are
  permanent tests, not migration checks, and they are what keeps the risk
  bounded.
- #570 (intern the `column_of` key) is not subsumed: it remains the right
  fix for the OTLP path, which keeps `RlogWriter::push`. Note that the
  quadratic gather is specific to wide bulk schemas; an OTLP record
  carrying a few dozen attributes is not where that pathology bites.
- #584 (intra-object parallel encode) should be re-evaluated against the
  post-columnar profile rather than dispatched on the current one. With the
  gather gone and shard count near core count, intra-object parallelism may
  no longer be needed for the target; it stays the right lever when shard
  count is constrained below core count.
- #585 (wider write pipeline) is complementary and assumed by decision 8's
  arithmetic: once encode CPU falls, the S3 PUT round trip is the visible
  serial term.
- Bulk load stops being a thin caller of the ingest router and becomes a
  second producer of RLOG objects. The shard-buffer split in decision 5
  keeps that from reaching OTLP. (See the direct OTLP log decode amendment
  below: a server buffer may now hold both shapes, and what keeps bulk load
  away from OTLP is the loader's own router in its own process.)
- No frozen format changes: the RLOG layout, the protobuf schemas, series
  and stream identity, commit tokens, and the object key layout are all
  untouched, so no format version bump is required.
- The reported number is a measured before-and-after on the reference box.
  No load-time win is claimed from the arithmetic in decision 8.

## Amendment (2026-10-04): the row builder becomes a reference behind a cargo feature (ADR-2467)

<!-- amendment-applies: sections="5. A tenant's shard buffer is columnar or row-major, never both|7. Byte-identical output is the acceptance anchor, at two levels" pointer="ADR-2467 amendment" -->

ADR-2467 routes row-shaped input through the columnar builder: a writer that
received records by `push` folds them into one batch at `finish`. The row
builder stops being a production path and stays in the crate as a reference
behind an off-by-default cargo feature, which tests and benches enable.

Decision 5. The buffer rule stands: a tenant's shard buffer is columnar or
row-major, never both, and OTLP ingest still buffers rows. What no longer
holds is "the columnar path is bulk-load only" and the reason given for it.
The pivot from rows to columns now happens once per flush inside the writer,
not per request, and ADR-2467 measured it: on its corpus the routed encode
takes 0.93 to 1.00 times the row builder's time, and ADR-2467 estimates its
peak memory at 23% to 25% under the row builder's. On 105-column records the
columnar route measured 0.84 to 0.86 times the row builder's time, which
passed the gate ADR-2467 set for the change.

Decision 7. The requirement is unchanged: the two builders produce
byte-identical objects for the same records, and both differential tests stay.
What each one compares changes. The writer-level test used to push records
through `RlogWriter::push`; that entry point now leads to the columnar
builder, so its row arm calls the reference builder directly, and it remains
the test that holds the two object builders to each other. The end-to-end
test in `services/ravel-cli` needs no code change, and what it anchors
narrows: both of its arms now encode through the columnar builder, so it
compares the loader's batch builder with the record-based fold, two batch
builders, and no longer two object builders.

## Amendment (2026-10-05): ADR-2467's routing is parked; decisions 5 and 7 stand as written

<!-- amendment-applies: sections="5. A tenant's shard buffer is columnar or row-major, never both|7. Byte-identical output is the acceptance anchor, at two levels" pointer="amendment of 2026-10-05" -->

The amendment above described a change that has not been made. ADR-2467
parked its routing decision after a measurement on records with many distinct
attribute names: the record-to-batch conversion it would have used holds
memory in proportion to records times distinct names, 668 MB against the row
builder's 58 MB at 20,000 records and 1,000 names.

So decision 5 stands in full: the columnar path is bulk-load only, and OTLP
ingest is row-shaped from the wire to the row builder.
(The direct OTLP log decode amendment below changes decision 5 for
OTLP/HTTP logs and mixed buffers, and adds a leg to decision 7.) Decision 7 stands in
full: the row builder and the columnar builder are both production paths,
and both differential tests compare them as they always have. The row
builder is not behind a cargo feature. ADR-2467 records what would have to
be true before the routing is proposed again.

## Amendment (2026-12-10): the run-space input amendment, a run-form input for the RLOG compaction route (ADR-3853)

<!-- amendment-applies: sections="6. Every per-row obligation gets a stated columnar equivalent|7. Byte-identical output is the acceptance anchor, at two levels" pointer="run-space input amendment" -->

ADR-3853's run-space input amendment gives the writer a second columnar
input, `RlogWriter::push_runs` over a `RunLogBatch`: a `ColumnarLogBatch`
plus a run tier, in which an attribute cell constant over a run of rows is
held once per run as a member of the run's constant set. `push_columnar(b)`
becomes `push_runs` of `b` with an empty run tier, so there is still one
columnar build function. The RLOG compaction route's scatter build is its
only producer. None of it is built yet; ADR-3853's amendment names the
tasks.

Decision 5 is untouched. Ingest, bulk load and OTLP alike, does not build
run batches, and a tenant's shard buffer stays columnar or row-major as
decision 5 says.
(Decision 5's refusal of the other shape is replaced by a conversion in the
direct OTLP log decode amendment below; no run batch is built there either.)

### Decision 6: the run-form column

A run batch means exactly its expansion to a `ColumnarLogBatch`
(`to_columnar()`), so each obligation's run-form equivalent must produce
the columnar equivalent's result for that expansion. Where a row below says
"per set", a slot that any cell-form, overflow or residual occurrence
touches anywhere in the object stays per row.

| Obligation (row path) | Columnar equivalent | Run-form equivalent |
|---|---|---|
| Loader admission (future skew, type coercion, length caps, per-record attribute cap) | Vectorized per column, as above | Not reached: only the compaction route builds a run batch, from rows an L0 object already holds. A value the batch validation refuses as a cell is refused as a table entry |
| Stream identity, `InconsistentStreamAttrs` | One blob per distinct stream id | Unchanged: the streams live in the wrapped batch |
| Dynamic column assignment | Distinct `(name, type)` set, sorted and truncated at `max_dynamic_columns` | The same set, taken over the run tier and the cell tier of every batch pushed into the object plus the stream-level-only columns the build grants. A run column past the budget is expanded to cells at the start of the build, once that object-wide set is known, never per batch at push time (ADR-3853, R4 item 4) |
| `attrs_raw` overflow | Static per `(name, type)`, row order and duplicate folding kept | Reached only through cells: an overflowed run column is expanded at the start of the build, so the canonical bytes come from the columnar path |
| Value gather | Deleted; columns are contiguous | First version: a run fills its constant into the value vector and the existing stagers run. A run-aware stager must join equal runs left adjacent by absent rows |
| Token bloom | Once per distinct value per block on a dictionary column | Once per (set, block) for a constant cell; staging is a set, so the bits are the same |
| POSTINGS and NumStat merged view | One resolution, per column | The same resolution, stamped once per (set, stream, block) |
| Byte budget (`est_record_bytes`, ADR-0069) | Column-wise, equal to the row path (now the bytes the batch holds, see the columnar charge amendment below) | Not reached: a run batch does not pass through the ingest router |
| Block chunking | Column-wise per-row estimate, equal to the row path | The same per-row estimate: a set adds its byte sum to every row of its run |
| `WriteStats` reporting | Populated by the columnar writer | Populated by the same build function |

### Decision 7: the third differential leg

Decision 7's two tests stay as they are. A third, at the writer level in
`ravel-logseg` (`tests/rlog_run_parity.rs`), is a proptest that writes
`push_runs(b)` and `push_columnar(b.to_columnar())` and compares the
objects byte for byte. Its required corpus is listed once, in ADR-3853's
run-space input amendment (R5); it includes several batches pushed into
one object, since the column budget is applied to the object-wide set.
Its seed file is checked in.

What it anchors is narrower than the first leg: both of its arms reach one
build function, so it holds the run tier to the cell tier, not one object
builder to another. The first leg still holds the columnar builder to the
row builder, and ADR-3853's scatter differential holds the compaction route
to the two-level merge.

## Amendment (2026-12-15): the direct OTLP log decode amendment (ADR-5213, #5213)

<!-- amendment-applies: sections="5. A tenant's shard buffer is columnar or row-major, never both|7. Byte-identical output is the acceptance anchor, at two levels|Amendment (2026-10-05): ADR-2467's routing is parked; decisions 5 and 7 stand as written|Amendment (2026-12-10): the run-space input amendment, a run-form input for the RLOG compaction route (ADR-3853)|Consequences" pointer="direct OTLP log decode amendment" -->

ADR-5213 (epic #5213) adds a direct path for clean OTLP/HTTP log requests.
A walker reads the protobuf wire bytes once and builds one
`ColumnarLogBatch` piece per shard, which the shard buffers on its columnar
path. gRPC logs and every request that bails to prost still arrive as rows.
So with the direct path on, one tenant buffer in the server can receive
both shapes. This amends decisions 5 and 7. Bulk load is unchanged: the
loader still builds its own router in its own process.

### Decision 5: a write of the other shape is converted

Decision 5's refusal (`MixedBufferRepresentation`) is replaced. A buffer
that holds one shape and receives the other converts the row side into a
columnar batch, in both directions, as `merge_hand_back` does
(ADR-5213 decision 6):

- **Rows into a columnar buffer.** The incoming records are converted and
  appended as a batch.
- **Pieces into a row buffer.** The buffered rows are converted to a batch,
  and the pieces follow it.

The reason is a buffered write. It has no waiter to answer, and the router
has already returned success, so a refusal would lose its lines with no
error (ADR-5213, Context, "The mixed-shape refusal"). A buffered write of
the other shape is stored, not dropped.

**Stream-attribute conflicts.** `check_stream_attrs` compares only a row
set's records with each other, and on main it runs only at a row buffer's
flush; the conversions `merge_hand_back` uses do not call it, and
`try_from_rows` keeps the first blob per stream id. So the conversion runs
`check_stream_attrs` over the row side before converting it. That check
cannot see a conflict with the side already buffered, so the conversion
also adds a cross-side check
before the merge: the incoming side's stream blobs against the buffered
side's, for the same stream ids. A conflict refuses that write with
`StreamIdCollision`. A buffered write's refused lines are counted by reason
and the refusal is logged, so the loss is visible. The writer's directory
merge at flush stays as the backstop. A stream id is a hash of its blob, so
a conflict needs a hash collision; the check makes sure one is refused and
counted, not merged.

A tenant that mixes the shapes pays a row-to-batch conversion on the shard
actor thread (ADR-5213, Consequences). A piece's column headers and
validity bitmaps are not in the buffered charge, which still equals the row
path's estimate as decision 6 requires; the walker's distinct-column cap
bounds them (same section). The columnar charge amendment below puts them
in the charge, which no longer equals the row path's estimate.

### Decision 7: the fourth differential leg

Decision 7's legs stay as they are. A fourth, in `ravel-otlp`, compares the
walker's pieces with `try_from_rows` of the normalized prost request for
the same bytes, per shard, over contiguous input and over input split into
chunks as a gzip body is (ADR-5213 task T4). It holds the walker to the row
path's batch build, not one object builder to another. Object bytes are
compared end to end, with the direct path on and off, by ADR-5213's task T5
test.

## Amendment (2026-12-19): the columnar charge amendment (ADR-5200, #5347)

<!-- amendment-applies: sections="6. Every per-row obligation gets a stated columnar equivalent|Amendment (2026-12-10): the run-space input amendment, a run-form input for the RLOG compaction route (ADR-3853)|Amendment (2026-12-15): the direct OTLP log decode amendment (ADR-5213, #5213)" pointer="columnar charge amendment" -->

ADR-5200 decision 1 changes what a columnar log batch is charged against
the ADR-0069 ceiling. Decision 6 required that charge, `est_columnar_bytes`,
to equal the row path's `est_record_bytes` for the same records. That
figure charged a `(String, AttrValue)` pair header and the column name for
every attribute cell and the stream attribute blob for every row. A row
buffer holds those; a batch holds none of them per cell or per row.
`est_columnar_bytes` now charges the bytes the batch's buffers hold: the
length of each buffer times its element width, with each column's name and
each distinct stream blob counted once per batch, plus the
`ColumnarLogBatch` struct once per batch. Its doc comment
(crates/ravel-ingest/src/log_shard.rs) and docs/ingest.md state every term.
A row buffer is still charged `est_record_bytes`, and rows a columnar
buffer converts keep that charge.

What stands: the object-bytes estimate the size trigger reads,
`est_columnar_object_bytes`, still equals the row path's for the same
records, and block chunking does not read the memory charge, so both paths
still cut objects and blocks at the same rows and decision 7's
byte-identical output is untouched. Tests in
crates/ravel-ingest/src/log_shard.rs: the proptest
`columnar_charge_is_what_the_buffers_hold` replaces
`columnar_byte_estimate_equals_row_estimate` and keeps its object-estimate
equality; `a_columnar_batch_is_charged_the_bytes_its_buffers_hold` pins the
charge of one batch as a number; and
`the_columnar_charge_leaves_default_config_objects_unchanged` pins the
objects a fixed input writes at the default config, with rows and with
pieces.

Refs: #586, #519, #541, #560, #570, #584, #585, #660
