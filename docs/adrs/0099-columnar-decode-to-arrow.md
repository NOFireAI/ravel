# ADR-0099: columnar decode-to-Arrow path for SQL scans

Status: Accepted

Amends: none

## Context

Both SQL scans decode columnar data, rebuild it as rows, and then rebuild
columns again for Arrow. The row form in the middle is pure loss.

**Logs.** `read_block_columns` (`crates/ravel-logseg/src/block.rs:535`)
produces a `DecodedBlock` holding one `Vec<Option<T>>` per column
(`block.rs:396-438`). Nothing outside `ravel-logseg` ever sees it: the type is
`pub` but is not re-exported from `lib.rs`, no public API returns one, and
every `*_col()` call site in the workspace is inside `reader.rs`.
`BlockScan::next_block` (`reader.rs:608-657`) converts each surviving row to a
`LogRecord` through `rebuild_record_projected` (`reader.rs:821-881`), which
clones the STREAM_DIR resource+scope blob per record, allocates owned
`String`s for `severity_text` and `body`, and clones a `String` key per present
attribute per row.

`build_batch` (`crates/ravel-sql/src/logs_scan.rs:807-927`) then calls
`merged_attrs` once per record (`crates/ravel-sql/src/rlog_attrs.rs:40-50`):
a fresh varint decode of the same stream blob for every record that shares a
`stream_ref`, plus a linear `iter_mut().find()` overlay per attribute key, with
another clone of every key and value. Only after that does each value get
copied into an Arrow builder. A string cell crosses four allocations between
the zstd frame and the operator, and a declared typed column
(`declared_column_array`, `logs_scan.rs:942-993`) reaches its array through a
per-row `find_attr` over that merged vector.

**Dictionary pages.** `dict_is_worth_it`
(`crates/ravel-codec/src/encoding.rs:444`) picks `Enc::Dict` whenever at most
half the values are distinct, so low-cardinality string columns are stored as
a dictionary plus bit-packed ids. The decoder throws that structure away
immediately: the `Enc::Dict` arm of `decode_strings` (`encoding.rs:525-546`)
materializes the dictionary, decodes the ids, then returns
`ids.map(|id| dict[id].clone())` — one heap allocation per row, with the
distinct set dropped at the end of the arm. `DecodedBlock` records no `Enc`
either, so by the time a caller holds one, a dict page and a plain page are
indistinguishable. A column with 1k distinct values across millions of rows is
fully materialized per row and then re-hashed by every downstream group-by. The
codebase already proves Arrow dictionaries work here: the metrics `labels`
column is `Dictionary(Int32, Map(Utf8,Utf8))`
(`crates/ravel-sql/src/schema.rs:57-60`, built at
`crates/ravel-sql/src/labels.rs:23-39`), and the JSON renderer already handles
dictionary columns (`crates/ravel-sql/src/output.rs:157`).

**Metrics.** `FetchedSeriesSoa` (`crates/ravel-query/src/fetcher.rs:221-233`)
is handed out as `timestamps: Vec<i64>` / `values: Vec<f64>` moved straight out
of the decoder — its own doc comment says "ready for zero-copy Arrow buffer
adoption in `ravel-sql`". `ravel-sql` ignores that: `prepare_partition`
(`crates/ravel-sql/src/scan.rs:411-434`) explodes the two vectors into one
7-field `ScanRow` per sample (`scan.rs:119-142`, ~64 bytes), stamping run-wide
provenance onto every row; the rows are sorted per segment (`scan.rs:446`),
k-way merged by value (`scan.rs:487-501`), and `build_batch`
(`scan.rs:576-626`) rebuilds the SoA it destroyed with seven
`rows.iter().map(...).collect()` passes, one per column.

Three constraints on that path are load-bearing and easy to break silently:

- The emitted stream is ordered by the full 6-tuple `(series_id, ts,
  created_unix_ns, writer_epoch, writer_seq, in_page_index)`, declared to the
  optimizer in `RsegScanExec::compute_properties` (`scan.rs:228-253`) and
  required above by `SortPreservingMergeExec` (`provider.rs:196-209`) and
  `RsegDedupExec::input_ordering` (`dedup.rs:58-67`), where a comment records
  that dropping the declaration once let the optimizer strip the merge and
  silently execute one partition.
- `build_batch` itself depends on that order: the labels dictionary loop
  (`scan.rs:590-608`) keeps one entry per series by run-length detecting
  series boundaries, which is only correct while a series' rows are contiguous.
- `size_of::<ScanRow>()` is the unit of the fetch/decode memory reservation
  (`scan.rs:439-442`), deliberately disjoint from the per-batch Arrow charge
  (module doc, `scan.rs:29-50`) and asserted by
  `crates/ravel-sql/tests/scan_budgets.rs:498`.

**Where filtering happens.** On the logs path the row form is not only a
materialization, it is where correctness filters run: content predicates are
evaluated per row inside `RlogReader` before a `LogRecord` is built, and
erasure filtering runs record-level in the fetcher plus `retain_unerased` at
the scan (`logs_scan.rs:748`, ADR-0064). Anything that builds arrays straight
from `DecodedBlock` bypasses both, and the failure mode of getting erasure
wrong is an erased record served to a client, not a slow query.

**Arrow version split** (closed by the arrow 59 amendment below). At the
time of this decision `ravel-sql` did not compile against the workspace
`arrow = "59"`; it used `datafusion = "54"`, which carried arrow 58, and every
import went through `datafusion::arrow`. Buffer-level code added to
`ravel-sql` had to use `datafusion::arrow::buffer`, and no arrow type may
cross into `ravel-logseg`.

**Measurement.** The repo has an allocation-counting pattern
(`stats_alloc` + a `Region` around one untimed run,
`crates/ravel-otap/benches/decode.rs:24-25,66-86`) but no bench gate: no
workflow runs `cargo bench`, `bench-s3.yml` is explicitly non-blocking, and
`--all-targets` clippy only proves benches still compile. `ravel-sql` has no
`benches/` directory at all.

## Decision

Seven parts. The first three are the logs fast path, then the dictionary
end-to-end, then the metrics scan, then measurement.

### 1. A columnar block view out of `ravel-logseg`

`BlockScan` gains a second exit, next to `next_block`, that hands out what it
already decoded instead of rows: a borrowed view over the block, the stream and
field directories, and the surviving row indices after the block's content
predicate has been evaluated.

The view exposes **accessors, never the storage type**: per-column, per-row
readers and gather iterators over the surviving indices, plus the resolved
column ids for declared keys. `DecodedBlock` stays an implementation detail and
is not re-exported. This is what lets decision 4 change how string columns are
stored (dictionary form instead of one `Vec<u8>` per row) without touching a
single caller: a view that handed out `&[Option<Vec<u8>>]` would either block
that change or force it to materialize exactly the allocations this ADR
deletes, and would couple two otherwise independent pieces of work into one
serialized chain.

`next_block` keeps its exact signature and behaviour, implemented over the same
primitive, so `scan`, `scan_pruned`, and the ranged reader used by
`ravel-maintain` compaction stay byte-identical — the same constraint ADR-0087
placed on `read_block`'s signature change.

No Arrow types enter `ravel-logseg`. The view is slices and indices;
`ravel-sql` owns every Arrow decision.

`ravel-query`'s `LogSegmentScan` (`crates/ravel-query/src/log_fetcher.rs:209`)
gains the matching pass-through and keeps its row API unchanged.

### 2. Direct Arrow construction, behind an explicit eligibility rule

`LogsScanExec` builds arrays straight from the view's column slices, gathering
through the surviving row indices, with no `LogRecord` and no `merged_attrs`.
Declared typed columns resolve to their FIELD_DIR column id once per block
rather than through a per-row `find_attr`.

The fast path is taken only when **all** of the following hold; otherwise the
existing row path runs unchanged:

- the projection touches only fixed columns and declared typed columns — the
  `attrs` map column (`LOG_COL_ATTRS`) makes a query ineligible, because the
  merged map needs the stream-blob overlay the fast path exists to avoid;
- the block carries no `attrs_raw` overflow column — a declared key that
  spilled to `attrs_raw` is only visible after canonical-attr decode, which
  the fast path does not do;
- no pending erasure predicate applies to the query.

The `attrs_raw` clause is decided from page descriptors, not from decoded
data: a block whose records all fit their FIELD_DIR columns has no `attrs_raw`
page at all (`absent_column_occupies_no_page`,
`crates/ravel-logseg/src/block.rs:927`), so eligibility is a metadata read.
Decoding `attrs_raw` to check whether it is empty would pay exactly the cost
the rule avoids.

The erasure clause is the one that fails closed on purpose: erasure is a rare
tenant state, and columnar erasure evaluation is a separate change that must
not ride along with a performance rewrite. A test asserts the fallback fires
with a pending erasure predicate active.

Memory accounting follows ADR-0087 unchanged in contract and changes in unit:
the fast path holds a decoded block and the batch under construction rather
than a `Vec<LogRecord>`, so `hold_block` charges the block's decoded bytes
instead of `records_memory` over row structs. The reservation still tracks
what is concurrently held, and `crates/ravel-sql/tests/memory_accounting.rs`
is updated in the same commit.

### 3. The chosen path is observable

`LogsScanExec` publishes `columnar_batches` and `rowpath_batches` partition
metrics, alongside the existing `pages_decoded`/`pages_skipped` from ADR-0087,
so `EXPLAIN ANALYZE` shows which path ran and a test can assert eligibility
rather than infer it from output that is identical by construction.

### 4. Dictionary pages survive decode

`ravel-codec` gains a non-fusing string decode entry point returning either
`Plain(Vec<Vec<u8>>)` or `Dict { dict: Vec<Vec<u8>>, ids: Vec<u32> }`.
`decode_strings` stays, as a thin wrapper that fuses, so every existing caller
is untouched. `DecodedBlock` keeps the dict form for string columns, and row
rebuilding materializes from it exactly as before, byte-identical.

The columnar view of decision 1 gains the matching accessor in the same
change: for a string column, the distinct values plus the ids of the surviving
rows, presence-aware (page ids are per present row, before the presence
scatter). Without it the view's per-cell readers are the only way in, and
`ravel-sql` would have to rebuild a dictionary row by row — the cost this
decision exists to remove — or reach past the view at `DecodedBlock`, which
decision 1 forbids.

This is a decode-API addition, not a format change: `Enc` tags, page layout,
and the bytes on disk are unchanged, and `docs/log-segment-format.md` needs no
edit.

### 5. Declared `Str` columns are `Dictionary(Int32, Utf8)` end to end

DataFusion validates every batch against one schema, so the type cannot vary
per block. `logs_schema_with_declared`
(`crates/ravel-sql/src/logs_schema.rs:109-115`) therefore types every declared
`Str` column as `Dictionary(Int32, Utf8)` unconditionally. "End to end" is
the wire and scan type only: the grouping-type amendment below reads this
decision down to that: the engine cannot group on it. Nor is it the type of a
value a scalar function computes from the column (see the computed-value
amendment below). A dict-encoded page
becomes the dictionary and its ids with no per-row allocation; a plain page
becomes a degenerate identity dictionary (values as-is, keys `0..n`), which
costs no hashing and no dedup pass and leaves that case exactly as expensive
as it is today.

Because the schema is one schema for both paths, the **row path builds
dictionary arrays too**: `declared_column_array`
(`crates/ravel-sql/src/logs_scan.rs:942-993`) switches its `Str` arm to a
`StringDictionaryBuilder<Int32Type>`. Changing only the fast path would make
every fallback batch — an erasure-pending query, an `attrs` projection — fail
DataFusion's schema validation at runtime.

Dictionary ids decode as `u64` (`decode_dict_ids`,
`crates/ravel-codec/src/encoding.rs:419`) and Arrow keys are `i32`, so each
column pays one checked id-vector conversion. It is a conversion, not a
reinterpretation: `unsafe` is denied workspace-wide and a transmute here would
be wrong on width as well as forbidden.

The nine fixed columns keep their types. `severity_text` is the obvious next
candidate and is deliberately deferred: it is not opt-in the way ADR-0090's
declared columns are, so changing its Arrow type breaks every existing client
at once for a win this ADR does not need to claim.

On egress, the public Flight statement path
(`crates/ravel-sql/src/flight/stream.rs:201`) sets
`DictionaryHandling::Resend`, matching what the internal worker path already
does (`stream.rs:322-323`). Without it the encoder hydrates dictionaries back
to plain values on the wire and the win stops at the operator boundary. The
Flight SQL metadata path (`flight/service.rs:215`) is unchanged: one small
metadata batch, no dictionary columns.

### 6. The metrics scan merges columnar

`ScanRow` is deleted. Per-run SoA is kept as fetched; the k-way merge yields
`(run, offset)` cursors and gathers straight into column buffers. Where a
batch's rows come from a single run in contiguous ascending order — the common
case when a series is covered by one non-overlapping run — `ts` and `value`
adopt that run's `Vec<i64>`/`Vec<f64>` through `ScalarBuffer` with no copy.
Otherwise the gather copies values, still without ever building the 64-byte row
struct. The three run-constant provenance columns are built by run length, not
per row.

Emitted order is unchanged, so the declared 6-tuple `LexOrdering`, the
`SortPreservingMergeExec` above it, `RsegDedupExec`, and the labels
one-entry-per-series contiguity all keep holding for the same reason they do
today.

The decode reservation switches from `rows * size_of::<ScanRow>()` to the SoA
bytes actually held (timestamps, values, and per-sample priorities when
present). That is the same live-bytes contract, measured on the buffers that
now exist; `scan_budgets.rs`'s 64-bytes-per-row assumption is restated in the
same commit.

### 7. The win is a number, and a test that fails when it regresses

Each implementation task ships, in the crate it changes:

- a criterion throughput bench at its boundary, following the existing
  `logseg_scan.rs` / `otap decode.rs` shape (`ravel-sql` gets its first
  `benches/` directory), reporting before and after; and
- an allocation-count assertion using `stats_alloc`, as a `#[test]` in an
  integration test file **containing exactly that one test**, so the process
  running it has no other thread allocating into the global allocator's
  `Region`. A multi-test binary would make the count non-deterministic under
  `cargo test`'s thread pool; a one-test binary is deterministic under both
  `cargo test` and nextest.

The assertion is an upper bound on allocations per 8192-row batch, not an
equality, so an unrelated small change does not fail it but a return to
per-row allocation does. No CI bench job is created; there is none to extend.

```mermaid
flowchart LR
    subgraph before["logs today"]
        P1[RLOG pages] --> D1["decode: DecodedBlock<br/>columnar, private"]
        D1 --> R1["rebuild_record_projected<br/>per row: blob clone,<br/>String body/severity, key clones"]
        R1 --> M1["merged_attrs per record<br/>re-decode blob + linear overlay"]
        M1 --> B1["per-cell copy into Arrow builders"]
        B1 --> A1[RecordBatch]
    end
    subgraph after["logs, this ADR"]
        P2[RLOG pages] --> D2["decode: DecodedBlock<br/>+ dict form kept for Str"]
        D2 --> V2["columnar view:<br/>slices + surviving row indices"]
        V2 --> E2{"eligible?<br/>no attrs map,<br/>no attrs_raw declared,<br/>no pending erasure"}
        E2 -- yes --> C2["gather columns into Arrow<br/>dict pages to Dictionary(Int32,Utf8)"]
        E2 -- no --> R2["existing row path, unchanged"]
        C2 --> A2[RecordBatch]
        R2 --> A2
    end
```

```mermaid
flowchart LR
    subgraph mbefore["metrics today"]
        S1["FetchedSeriesSoa<br/>Vec i64 + Vec f64"] --> X1["explode: one 64B ScanRow<br/>per sample"]
        X1 --> S2[sort per segment]
        S2 --> K1["k-way merge, copy row by value"]
        K1 --> RC1["re-collect 7 Vecs, one per column"]
        RC1 --> AB1[RecordBatch]
    end
    subgraph mafter["metrics, this ADR"]
        S3["FetchedSeriesSoa kept as SoA"] --> K2["k-way merge over (run, offset) cursors"]
        K2 --> G2{"batch inside one run,<br/>contiguous?"}
        G2 -- yes --> Z2["adopt Vec via ScalarBuffer<br/>no copy"]
        G2 -- no --> Y2["gather copy, no row struct"]
        Z2 --> AB2[RecordBatch]
        Y2 --> AB2
        K2 --> P3["provenance columns by run length"]
        P3 --> AB2
    end
```

## Rejected alternatives

- **Keep the row form, just make it cheaper** (cache the stream-blob decode
  per `stream_ref`, intern attribute keys). Rejected: it removes one of the
  four copies and leaves the per-row struct, the per-key clones, and the
  builder copy in place. More importantly, neither the dictionary win nor
  buffer adoption is reachable from a row form at all, so this buys a fraction
  of the win and forecloses the rest.
- **Return Arrow arrays directly from `ravel-logseg`.** Rejected: it puts an
  arrow dependency — and a choice between arrow 58 (via DataFusion) and the
  workspace's arrow 59 — into the storage crate and into compaction's
  dependency graph. The arrow-free boundary is deliberate and recorded in
  `Cargo.toml`; slices and row indices cross it just as well.
- **`Utf8View` instead of `Dictionary(Int32, Utf8)`.** Rejected: no in-repo
  precedent, uneven kernel support in the arrow 58 that DataFusion 54 pins,
  and no Flight `DictionaryHandling` analogue for view types, whereas
  dictionary columns are already proven end to end by the metrics `labels`
  column, the JSON renderer, and the internal worker Flight path.
- **Give the fast path columnar erasure evaluation so it covers every
  query.** Rejected for this ADR: erasure decides whether an erased record
  reaches a client. Getting it wrong is a data-protection failure, not a
  performance regression, and it is the exact defect class this repo has
  already shipped once. The eligibility rule fails closed and the fast path
  can be widened later against a proven baseline.
- **Also rebuild the merged `attrs` map columnar, so eligibility is
  unconditional.** Rejected: the map needs stream-blob decode plus
  record-wins-on-collision overlay semantics, which is a separate design, and
  a query selecting the whole attribute map is not the CPU-bound aggregation
  shape this epic targets.
- **Unsafe reinterpretation of `Vec<Option<u64>>` f64 bits as an arrow
  `Buffer`.** Rejected twice over: `unsafe` is denied workspace-wide, and
  `Option<u64>` has no layout relationship to a packed `f64` buffer, so the
  cast would be wrong even if it were permitted. Only the metrics path, whose
  SoA is already `Vec<f64>`, adopts buffers without copying.
- **Change `severity_text` (and `body`) to dictionary columns too.**
  Rejected here: `body` is high-cardinality and would lose; `severity_text`
  would win but is a fixed column, so its type change breaks every client at
  once rather than only tenants who opted into a declared column. Deferred to
  a follow-up that can be argued on its own.
- **Add a CI benchmark-regression gate.** Rejected as out of scope: nothing
  in CI runs `cargo bench` today, `bench-s3.yml` is explicitly non-blocking,
  and building baseline storage and comparison is its own decision. The
  single-test allocation-count binary is a real gate that needs no new
  infrastructure.

## Consequences

- **New public surface** in `ravel-logseg` (the columnar view, `DecodedBlock`
  re-exported) and `ravel-query` (`LogSegmentScan` pass-through). Row APIs are
  unchanged and `ravel-maintain` compaction, `scan`, `scan_pruned`, and the
  ranged reader must produce byte-identical output; their existing
  differential tests run unmodified as the proof.
- **Client-visible schema change:** a declared `Str` column arrives as
  `Dictionary(Int32, Utf8)` instead of `Utf8`, and the public Flight statement
  path now resends dictionaries rather than hydrating them. HTTP JSON output
  is unchanged — `output.rs` already renders dictionary columns. Declared
  columns are an opt-in per-tenant feature (ADR-0090), so no tenant sees this
  without having declared a column. `docs/query-engine.md` (the ADR-0090
  section) and `docs/guides/query.md` record the type.
- **Two new scan metrics** appear in `EXPLAIN ANALYZE` output for the logs
  scan.
- **The metrics decode reservation changes unit** from `ScanRow` count to SoA
  bytes held. The pool contract from ADR-0087/0088 — concurrently-held scan
  memory, not cumulative output — is unchanged; `scan_budgets.rs` and the
  `scan.rs` module doc are updated in the same commit.
- **The logs scan reservation changes unit too**, from row-form
  `records_memory` to held decoded-block bytes on the fast path;
  `memory_accounting.rs` pins that charge and is updated with it.
- **Two implementations of logs batch construction now exist.** The
  differential proptest (`crates/ravel-sql/tests/logs_differential.rs:956`)
  must run over both paths, and the eligibility rule must be asserted
  directly through the new metrics, or the two drift apart silently.
- **No frozen format is touched.** RLOG and RSEG bytes, `Enc` tags, the proto
  schemas, canonical series identity, commit tokens, and the object key layout
  are all unchanged. This is a read-path and API change only.
- **Still deferred:** `f64` declared columns (ADR-0090, gated on fold-order),
  dictionary types for fixed string columns, columnar erasure evaluation, and
  the spans scan (`crates/ravel-sql/src/spans_scan.rs`), which has the same
  row-rebuild shape and is left for a follow-up rather than widened into this
  epic.

  The spans scan is no longer deferred: ADR-0110 delivered it, following this
  ADR's decisions 1 to 3 for RSPAN. Columnar erasure evaluation is still open,
  and is what forces ADR-0110's eligibility rule to fail closed to the row path
  whenever an erasure predicate is pending.

## Amendment: decision 5 is a wire type, not a grouping type (issue #737)

<!-- amendment-applies: sections="5. Declared `Str` columns are `Dictionary(Int32, Utf8)` end to end" pointer="grouping-type amendment" -->

Decision 5 fixes `Dictionary(Int32, Utf8)` as the type a declared `Str` column
is scanned into and delivered as. That part stands unchanged: the scan builds
dictionary arrays on both paths, the Flight statement path resends
dictionaries, and a client sees the same column type it saw before.

What the decision did not say, and was read as saying, is that the same type is
what the engine groups on. It is not, and cannot be. DataFusion 54 has no
specialized group-value table for `Dictionary`, so a `GROUP BY` over a declared
`Str` column falls to `GroupValuesRows`, whose emit decodes the whole group
table into one array through `arrow_row`'s `i32` offsets and panics with
`offset overflow` past `i32::MAX` bytes of key data. A ClickBench-shaped tenant
reaches that in one query.

The `logs` table therefore now groups such a column as `Utf8View` for the
duration of the aggregation, and casts it back to `Dictionary(Int32, Utf8)` in
a projection directly above the aggregate that produces final values (moved
up the plan since: see the #3271 amendment below). The rule
is `DictionaryGroupKeysAsViews` (`crates/ravel-sql/src/group_keys.rs`),
installed by `build_session` on every session. The rewrite is schema-preserving
by construction and DataFusion asserts it (the rule sets `schema_check`), so
this amendment changes an in-memory representation inside one operator (the
operators up to the restore, under the #3271 amendment below) and
nothing on the wire. `Utf8View`, not `Utf8`: the latter carries the same `i32`
offsets in a single values buffer and would move the limit rather than remove
it.

Two follow-ups this amendment does not close:

- A single `Utf8` group key (`attrs['k']`, which is what a non-declaring tenant
  writes) takes `GroupValuesBytes::<i32>`, whose emit has its own `i32` offset
  limit in one values buffer. The rule above does not touch it, because that
  path is not what issue #737 reported.
- `severity_text` is still `Utf8`, unchanged and still deferred for the reason
  decision 5 gives.

## Amendment: decision 5 is a wire type, not the type of a computed value (issue #2918)

<!-- amendment-applies: sections="5. Declared `Str` columns are `Dictionary(Int32, Utf8)` end to end" pointer="computed-value amendment" -->

Decision 5 and the grouping-type amendment above stand: a declared `Str`
column is scanned and delivered as `Dictionary(Int32, Utf8)`, and its type in
a plan is unchanged
(`string_results_and_the_column_keep_their_types` in
`crates/ravel-sql/tests/declared_str_function_results.rs`).

What DataFusion 55.2 changed is the type of a function's result over that
column. Its string functions declare
`EncodingPreservation::dictionary()` on their argument (for example
`datafusion-functions` `src/string/octet_length.rs:61-64`), and their return
type keeps the argument's dictionary around the computed value type
(`transform_leaf_type_preserving_encoding`, `src/utils.rs:81`). So `length`,
`char_length`, `character_length`, `octet_length`, `bit_length` and `ascii`
over a declared `Str` column return `Dictionary(Int32, Int32)`. `coalesce`
coerces its arguments to one type, which for the column and an integer
literal is `Dictionary(Int32, Int64)`, and returns that. The test
`no_scalar_function_returns_a_dictionary_of_non_strings` reads these types
from a stock DataFusion session and asserts that the functions it finds are
exactly these, by canonical name (`length` and `char_length` are aliases of
`character_length`); the unit test
`the_wrapped_functions_are_exactly_the_numeric_dictionary_results` asserts
the seven registry names the rule wraps. A dictionary of integers is not a
type the SQL planner's unary minus accepts (it rejects
`-length("Referer")`), and `avg`'s exact integer path does not admit it
(`SequentialAvg::coerce_types`, `crates/ravel-sql/src/avg.rs:195`), so the
average ran in Float64 with a single-partition final aggregation.

The rule: a call to one of those functions whose result would be
`Dictionary(_, V)`, with `V` not `Utf8`, `LargeUtf8` or `Utf8View`, is typed
`V` and planned as `CAST(<call> AS V)` (`computed_value_type`,
`crates/ravel-sql/src/value_typed_results.rs:52`). The call's output name does
not change: `SELECT length("Referer") FROM logs` still returns a column named
`length(logs.Referer)`, typed `Int32`
(`length_keeps_its_output_name_and_type`).
`negated_length_over_a_declared_str_plans_and_answers` and
`avg_of_length_over_a_declared_str_is_exact_and_partitioned` pin the two
statements this restores.

The result is cast, not the argument. Casting the argument to a string type
would hydrate the column to one string per row before the function runs;
given the dictionary, the function computes over the dictionary's values once
and reuses the keys (`src/unicode/character_length.rs:127-130` in
`datafusion-functions`), and the cast of its result back to `V` is a take of
those values. The physical plan therefore reads
`CAST(character_length(Referer@0) AS Int32)`, with the column passed uncast
(`the_cast_wraps_the_result_not_the_argument`).

Out of scope: a function whose result is a dictionary of strings keeps that
type, because a string-valued dictionary is the column's own wire type and
the grouping-type amendment above already keeps it off the row-based group
values. These are `lower`, `upper`, `btrim`, `ltrim`, `rtrim`, `initcap`,
`reverse`, `coalesce`, `greatest` and `least` over the column and string
literals, `nullif` with the column and a string, `nvl2` with the column first
and two string branches, `cast_to_type` and `try_cast_to_type` to a string
type, and `with_metadata` (`Dictionary(Int32, Utf8)`), and `union_tag`
(`Dictionary(Int8, Utf8)`), as the registry test prints them; `lower` is
pinned by `string_results_and_the_column_keep_their_types`. `nvl` with the
column first, and `nullif` and `nvl2` with an integer argument, already
return a plain type. An explicit cast to a dictionary type is not rewritten
either: `arrow_cast(1, 'Dictionary(Int32, Int64)')` keeps that type, and
`arrow_typeof` reports it
(`an_explicit_cast_to_a_numeric_dictionary_keeps_its_type`).

Where it is installed: `build_session` calls `unpack_dictionary_results`
(`crates/ravel-sql/src/session.rs:953`, `value_typed_results.rs:149`) after
its last scalar registration. It replaces only the functions that return a
dictionary of non-strings, each with a wrapper whose return type is already
`V` when the SQL planner and the analyzer read it (`return_type` and
`return_field_from_args`, `value_typed_results.rs:217` and `:231`), and whose
`simplify` (`value_typed_results.rs:279`) rewrites the call into the cast of
the unwrapped function's call. When a call is evaluated before that rewrite
(the simplifier's constant evaluator, or a physical expression built from the
wrapped call), the wrapper runs the function and casts its result
(`invoke_with_args`, `value_typed_results.rs:252`;
`a_folded_or_unsimplified_call_answers_the_value_type`).

Which functions: each registered function is probed with the argument lists
in `PROBE_ARGUMENTS` (`value_typed_results.rs:82`), each with a
`Dictionary(Int32, Utf8)` first or second argument, coerced as the planner
coerces them, and is wrapped when one of them returns a dictionary of
non-strings (`returns_a_computed_dictionary`, `value_typed_results.rs:118`).
Today that is `length`, `char_length`, `character_length`, `octet_length`,
`bit_length`, `ascii` and `coalesce`
(`the_wrapped_functions_are_exactly_the_numeric_dictionary_results`). The
answer is kept per function name for the life of the process
(`PROBED`, `value_typed_results.rs:144`), so a later session does not probe
again (`a_second_session_does_not_probe_again`). That is sound because a name
resolves to the same function in every session of one process; the cache is
keyed by name, not filled once, because a metrics session and a logs session
register different functions.

Every other function stays DataFusion's own. An expression planner builds a
call from DataFusion's function value rather than from the session registry
(`EXTRACT` builds `date_part`, `POSITION` `strpos`, `SUBSTRING` `substr`,
`OVERLAY` `overlay`, `attrs['k']` `get_field`), and the SQL planner matches a
SELECT expression against the GROUP BY list by expression equality, which
compares the function's implementation. Wrapping one of those would make the
syntax-built call and its by-name spelling two different expressions, and a
statement that mixes them would be refused
(`a_syntax_built_call_matches_its_by_name_spelling`). None of the seven
wrapped functions is built by a planner or a parser keyword.

The class stays closed by test: the registry walk runs every registered
scalar function over the column in the production session and fails if any
call shape still returns a dictionary of non-strings, if the set of stock
functions that do changes, or if a function it cannot call is not one of six
named exceptions (`arrow_cast` and `arrow_try_cast`, whose second argument
must name an Arrow type, `get_field`, `pi`, `to_local_time` and
`union_extract`), each listed with its reason.

Every session `SqlExecutor` plans in is built by `build_session`, including
the throwaway session it analyses a statement in to decide whether its
aggregates are exact (`analyzed_classification_plan`,
`crates/ravel-sql/src/executor.rs`); the averaging test fails if that session
alone keeps the unwrapped functions. An analyzer or physical rule could not do
this: unary minus is refused while the SQL text is planned, before either runs
(`datafusion-sql` `src/expr/unary_op.rs:132`).

## Amendment (2026-10-11, #2720): the arrow version split is gone

<!-- amendment-applies: sections="Context" pointer="arrow 59 amendment" -->

The Context's "Arrow version split" paragraph described a tree in which
`ravel-sql` built against `datafusion = "54"` and its arrow 58 while the
rest of the workspace built against arrow 59. Issue #2720 moved `ravel-sql`
to `datafusion = "55.2"` (`crates/ravel-sql/Cargo.toml`), which carries
arrow 59, so every `arrow*` crate in `Cargo.lock` is one version, 59.3.0 at
the time of this amendment, and the workspace carries one arrow major.

What stays: `ravel-sql` keeps importing arrow through `datafusion::arrow`
(38 of its source files do; 4 name the workspace crate directly, which now
resolves to the same crate), and no arrow type crosses into `ravel-logseg`.
That rule rests on decision 4's layering, not on the version split, and
stands on its own. Buffer-level code in `ravel-sql` may use either path;
there is no longer a second arrow to get wrong.

## Amendment (2026-10-26, #3271): the cast back runs above the TopK

<!-- amendment-applies: sections="Amendment: decision 5 is a wire type, not a grouping type (issue #737)" pointer="#3271 amendment" -->
<!-- amendment-supersedes: phrase="directly above the aggregate that produces final values" pointer="#3271 amendment" -->
<!-- amendment-supersedes: phrase="inside one operator" pointer="#3271 amendment" -->

The grouping-type amendment placed the cast back to `Dictionary(Int32, Utf8)`
directly above every aggregate that produces final values. Under
`GROUP BY <declared Str> ORDER BY <aggregate> LIMIT k` that cast runs on every
distinct group, and the TopK above it then keeps `k` of them. A
`COUNT(DISTINCT ..)` planned as two aggregate levels paid it twice: back to
the dictionary above the inner level, and to `Utf8View` again in the outer one.

`DictionaryGroupKeysAsViews` now carries the `Utf8View` group column up
through the operators above the aggregate that read it, if at all, only as
the bare column, and places the one restore projection under the first
ancestor outside that set, or above the plan root when there is none. The set
is the coalesce, limit and cooperative-yield operators, which evaluate no
expression; the sort, merge and repartition operators and a projection, each
when every expression of theirs that reads the column, at any depth of its
tree (a sort or merge ordering, the ordering a repartition preserves, its hash
partitioning, a projection's outputs), is the bare column; and an aggregate
that reads it only as a bare group key. A sort key that
computes on the key, such as `ORDER BY k = 'a'` or a `CASE` over it, was
planned against the declared type (the comparison is with a dictionary
literal) and is evaluated on the sort's input, so the restore goes below that
sort (`sort_key_computing_on_the_group_key_restores_below_the_sort`). The module
docs of `crates/ravel-sql/src/group_keys.rs` ("Where the cast back runs") list
the exceptions and why each is one: a TopK that orders by group keys alone, a
hash exchange on the key under a parent that is not an aggregate, and an input
ordered on the key under a parent other than the plan root. Under
`ORDER BY <aggregate> ... LIMIT k` whose sort keys read the group key only as
the bare column, the cast now runs above the TopK, on the `k`
rows the statement returns (`group_by_str_limit_restores_above_the_topk`), and
the outer level of a two-level `COUNT(DISTINCT ..)` groups on the inner
level's views with no cast between the levels
(`single_distinct_two_level_aggregate_keeps_views_between_levels`), both in
`crates/ravel-sql/tests/group_by_string_keys.rs`.

Unchanged: the plan's output schema is the declared one, the rule still sets
`schema_check`, and a client sees the same column type and the same rows in
the same order, because no operator evaluates an expression other than the
bare column over the views (`results_and_types_match_the_unrewritten_plan` in
`crates/ravel-sql/src/group_keys.rs`, rule on against rule off, sort keys that
compute on the key included). A parent
outside the set, such as the filter of a `HAVING`, still reads the declared
type from a projection directly above the aggregate
(`having_on_an_aggregate_restores_below_the_filter`).

What changes is that the `Utf8View` representation now spans every operator
between the aggregate and the restore projection instead of one. The bound the
cast back relied on holds with the new placement: the cast runs one batch at a
time and packs a `Utf8` values buffer of that batch's rows only, and the batch
is now one the topmost carried operator emits instead of one the aggregate
emits. The TopK in between now holds views rather than dictionary arrays. Their
string bytes live in the aggregate's 2 MiB blocks. `CompactSlicesExec` (issue
#2720) is not one of the carried operators: `build_session` installs the
`CompactSlices` rule after `DictionaryGroupKeysAsViews`, so it runs on the
plan this rule produced and inserts the exec later, directly above the final
aggregate, between that aggregate and the TopK, where it copies a batch whose charge is more than twice the bytes
its rows reference before the TopK keeps it.

## Amendment (2026-10-26, #3280): joins over carried group keys

<!-- amendment-applies: none reason="adds the Partitioned hash join to the carried set the #3271 amendment describes and retires no earlier wording" -->

`SqlExecutor` sessions set `repartition_joins` off
(`crates/ravel-sql/src/session.rs`) and a client cannot turn it on, since
`SET` is refused (`crates/ravel-sql/src/validate.rs`), so every hash join they
plan is `CollectLeft`. The shape below is reachable only from a session that
turns `repartition_joins` on.

A hash join in `Partitioned` mode needs both inputs hash-partitioned on its
keys, and a restore cast on a partitioning column leaves its input's
partitioning unknown, so a restore directly under such a join made the plan
fail DataFusion's executable-plan invariant (issue #3280). Such a join is in
the carried set when, for every key that reads a carried column, both inputs
carry the views and the key is the bare column on both sides, its join filter
reads no carried column, and no node below it holds the dynamic filter it
publishes: both inputs then hash views and the one restore runs above the join
(`partitioned_join_of_two_grouped_inputs_restores_above_the_join`). Otherwise,
including when only one input carries the views, the join does not carry: each
carrying input is restored below it, above its final aggregate, and exchanged
again on its original hash expressions, so both inputs hash the declared type
(`partitioned_join_with_one_grouped_input_keeps_both_inputs_co_partitioned`).
The join-filter and dynamic-filter conditions are pinned on a hand-built join
whose inputs are both final aggregates carrying the views
(`partitioned_join_filter_on_a_carried_key_restores_below_the_join` in
`crates/ravel-sql/src/group_keys.rs`): without either filter the join carries,
and with either one each input is restored below it. A `CollectLeft` hash
join and the sort-merge, nested-loop and cross joins keep the restore under
the join as before.
