# ADR-3326: a byte-budgeted cache of decoded column blocks for log scans

Status: Accepted (2026-10-28; Stage 0 passed, see the Stage 0 result
amendment). Issue #3326, under epic #3231 (hot-path
program, workstream E). No persistent format change: the cache holds
in-process copies of what the reader already decodes from immutable
objects, and nothing it holds is written anywhere.

Amends: ADR-0088 (the tenant ceiling), ADR-1170 (which refusals move the catalog's evictions counter), ADR-1702 (the decoded caches' eviction under pressure), ADR-2633 (section 3, the eviction pass on a host-memory refusal)
Amended-by: ADR-2677, ADR-5480

## Context

On `main` 909aac68c the hot ClickBench sweep spends most of its server CPU
turning cached object bytes back into columns. The cpu-stage profile of run
`prof-20261027T0415Z` (stamps and method in #3231 comment 6438733052; raw
profiles under
`s3://ravel-clickbench-5b7101/reports/cold-floor/prof-20261027T0415Z/`)
puts `decode_block` at 36.6% of the sweep's 703 core-seconds per pass, zstd
alone at 12.1%. Every hot try repeats that work on bytes the fetch cache
already holds, because nothing decoded survives the statement.

The program's other levers are smaller. Ranked by their ceiling on the hot
geomean (569 ms over 43 statements), with the rule that a lever is built
only if its ceiling is 0.95 or lower and it keeps answers exact (#3231
comments 6438733052 and 6438869054):

| Lever | Geomean ceiling | Basis |
|---|---|---|
| Resolve floor, exact part (overlap the provisioning GET) | about 0.99 | #3231 comment 6438869054 |
| Fused single-stage aggregate, if the repartition also goes | 0.905 | #3231 comment 6438733052 |
| Plain string pages as one buffer plus offsets, realistic half | 0.960 | #3231 comment 6438733052 |
| This ADR, at an 8 GB budget (modelled, below) | 0.715 | predicted |

### What a cache can reuse

The decode path for one block (all on `main` 2c0528a1b):

1. `LogSegmentScan::next_block_columnar`
   (`crates/ravel-query/src/log_fetcher.rs:598`) calls
   `BlockScan::next_block_columnar` and `decode_block`
   (`crates/ravel-logseg/src/reader.rs:1422`, `:1470`).
2. `decode_v4_block_with` (`reader.rs:1739`) reads the projected pages,
   skipping pages outside the projection (`:1761-1764` for dictionary
   pages, `:1796-1800` for data pages). The projection
   includes every column a pushed predicate names
   (`crates/ravel-sql/src/logs_scan/mod.rs:254-266`). Through
   `read_block_pages_with_shared_dicts` and `decode_columns`
   (`crates/ravel-logseg/src/block.rs:1642`, `:1736`), it produces one
   column per kind:
   - `I64Column { values: Arc<[i64]>, validity }` (`block.rs:1048`);
   - `StrColumn::Plain(Vec<Option<Vec<u8>>>)` or
     `StrColumn::Dict(DictColumn { Arc<DictValues>, keys: Vec<i32> })`
     (`block.rs:785-787`, `:797-800`, `:1858-1882`);
   - f64, bool and fixed-width columns as owned
     `Vec<Option<u64>>`, `Vec<Option<bool>>` and `Vec<Option<Vec<u8>>>`
     (`block.rs:1226-1230`).

   Of these, only `I64Column`'s values and a dictionary's `DictValues` sit
   behind an `Arc` today; every other form is an owned `Vec`.
3. `block_survivors` (`reader.rs:1526`, `:2171`) evaluates the pushed
   predicate over the whole block. `build_survivor_values` (`:1535`)
   narrows a Contains-tested column to the survivors
   (`DictColumn::restrict_to`, `block.rs:912`).
4. `build_columnar_batches` (`crates/ravel-sql/src/logs_scan/batch.rs:1645`)
   builds Arrow arrays for surviving rows only.

Step 2's output, for a column not deferred by a Contains arm, is a pure
function of the object's bytes, the block index and the column id:
- no row selection narrows it, since no path decodes a subset of a page's
  rows;
- late materialization's second phase decodes whole blocks and picks rows
  by position (`logs_scan/mod.rs:2808-2860`). It reaches the decoder
  through the row path (`next_block_on_gate`), not the columnar path, so
  this ADR does not serve it from the cache;
- the tenant's declared-column list enters only at step 4.

Steps 3 and 4 depend on the statement. In the profile, step 2
(`decode_v4_block_with`) is 64.0% of q21, 69.4% of q23, 24.3% of q34 and
67.3% of q04. Steps 3 and 4 (`block_survivors`, `build_columnar_batches`)
are 15.3%/1.5% of q21 and 0.2%/4.7% of q34. A cache at step 2 removes step
2's share and leaves steps 3 and 4 in place.

Objects are immutable and content-addressed
(`docs/adrs/0046-read-cache-tier.md:14`,
`docs/adrs/0010-spec-amendments-review-1.md:14-21`). The fetch cache
already keys on the object's 32-byte content hash
(`crates/ravel-cache/src/key.rs:113-117`). A decoded copy keyed the same
way never needs invalidating.

### How big the working set is

ClickBench restarts the server and clears caches before each statement's
first try. Its README, section "Caching", item 2.a: "it is _required_ to
restart the database before the first run of each query". A decoded cache
therefore holds one statement's columns between try 1 and tries 2 and 3,
never the whole sweep's.

The model (script `analysis/budget.py` under the run's results; inputs are each
statement's per-call `decompressedBytes`, `blocksScanned` and its column
list): decoded bytes per statement are 12 B per row for `ts` and
`stream_ref` on every scan, plus:
- 8 B per row per integer column;
- per string column, the column's string data plus a per-row cost that
  depends on the layout:
  - 4 B in a buffer-plus-offsets layout;
  - about 40 B in today's `Vec<Option<Vec<u8>>>`: 24 B for the `Option`
    plus about 16 B of allocator overhead per cell.

Statements that scan a block subset are scaled by `blocksScanned / 13235`.
Each column's string data is inferred from the statements that read only
that column: URL 5.29 GB, Title 3.64 GB, SearchPhrase 1.55 GB, Referer
3.83 GB. q24 (`SELECT *`, late materialization) is left out.

| Statement | Buffer + offsets | Today's layout | Basis |
|---|---|---|---|
| q04 (UserID) | 2.0 GB | 2.0 GB | predicted |
| q17 (UserID, SearchPhrase) | 4.0 GB | 7.6 GB | predicted |
| q21, q34, q35 (URL) | 6.9 GB | 10.5 GB | predicted |
| q22 (URL, SearchPhrase) | 8.8 GB | 16.0 GB | predicted |
| q23 (URL, Title, SearchPhrase, UserID) | 13.7 GB | 24.5 GB | predicted |
| q29 (Referer) | 5.4 GB | 9.0 GB | predicted |

The hot-geomean ceiling assumes that every statement whose set fits
loses its whole step 2 share and nothing else changes. q21 to q24 gain
nothing, because their string columns are Contains-tested (decision 1;
the LIKE-deferred amendment below makes those columns cacheable, and the
serve-if-fits amendment below serves them only for a scan that fits the
cache: q21 and q24 at 8 GB).

| Budget | Fit, buffer + offsets | Geomean ratio | Fit, today's layout | Geomean ratio | Basis |
|---|---|---|---|---|---|
| 2 GB | 19 of 43 | 0.860 | 19 of 43 | 0.860 | predicted |
| 4 GB | 30 of 43 | 0.771 | 21 of 43 | 0.842 | predicted |
| 8 GB | 39 of 43 | 0.715 | 32 of 43 | 0.762 | predicted |
| 12 GB | 39 of 43 | 0.715 | 39 of 43 | 0.715 | predicted |
| unbounded | 39 of 43 | 0.715 | 39 of 43 | 0.715 | predicted |

Biases:
- Dictionary-shaped string columns hold keys plus distinct values, smaller
  than the model's per-row string data, so string sizes are biased high.
- A hit is costed at zero, so the ratio is biased low.
- All-or-nothing fitting ignores a statement that fits partly, which
  biases the ratio high at small budgets.

### Memory on the reference box

On the c6a.4xlarge (32 GB) the server's memory budget is 27.8 GB. The
fetch cache takes 25% of it (6.9 GB, 24% on a loopback store), and the
catalog byte and column-statistics caches take fixed shares. That leaves
an 18.9 GB remainder shared by SQL, the fetchers and PromQL
(`services/ravel-server/src/lib.rs:757-767`, `:2800`;
`docs/internal/clickbench.md:823-840`). The largest recorded SQL figure is
q33's aggregate state at 10.09 GB
(`crates/ravel-sql/src/bounded_topk.rs:7-9`). A fixed carve of 8 GB would
leave q33 about 0.8 GB of slack. That is why decision 4 charges the cache
to the shared budget and evicts it under pressure instead.

## Decision

### 1. The cache holds step 2's output, per (object, block, column)

- **Key:** tenant hash, object content hash (32 bytes), block index,
  column id, and a layout tag.
- **Value:** the decoded column as `decode_columns` produces it for a
  column that no Contains arm defers:
  - `I64Column` (`Arc<[i64]>` plus validity), shareable as it is;
  - a dictionary column as `Arc<DictValues>` plus `Arc<[i32]>` keys and an
    `Arc`'d validity, where today's `DictColumn` holds `keys: Vec<i32>`;
  - a plain string column in decision 2's layout, behind an `Arc`;
  - f64, bool and fixed-width columns in `Arc`'d buffers, where today they
    are owned `Vec`s.
- **Hits share the entry by `Arc`**, so a hit copies nothing. Today that
  holds only for `I64Column` and `DictValues`. Making the other forms
  shareable is a representation change in `DecodedBlock`, delivered as its
  own pull request after decision 2's layout (Delivery, step 2). Until it
  lands no other kind is
  cached, because a hit that clones a column costs what the model counts
  as free. Steps 3 and 4 run on the hit exactly as on a fresh decode.

Exclusions, each a property the implementation tests:
- **Deferred Contains columns.** A column a Contains arm defers is decoded
  with its dictionary unvalidated and then narrowed to survivors
  (`reader.rs:1766-1784`, `:1554-1580`), so it is neither cached nor served
  from the cache. Caching a validated copy for later Contains statements
  is a separate decision, not taken here, and taken by the LIKE-deferred
  amendment below, which serves and admits such a column only validated,
  and, under the serve-if-fits amendment below, only for a scan that fits
  the cache.
- **Narrowed values never populate an entry.** No narrowed, survivor-only
  or Arrow value populates an entry, and nothing after step 2 reads from
  one (narrowed by the zero-copy values amendment below: an entry keeps one
  whole-block Arrow values array over its own buffers, and step 4 reads it).
- **Blocks with an erasure pending bypass the cache.** The columnar path
  decodes nothing while an erasure is pending (`log_fetcher.rs:599-601`).
  Such blocks take the row path, where erased rows are filtered after
  decode. The row path produces the same step-2 `DecodedBlock`, so it is
  not cache-free by construction: it must neither read nor fill an entry,
  and the implementation tests that (narrowed by the Stage 0 result
  amendment below).
- **Entries expire.** Every entry carries the fetch cache's maximum age
  and is dropped at its first access or sweep after it (see the Stage 0
  result amendment below).

Entries of an object no longer referenced by any snapshot age out by
eviction, as its raw bytes do in the fetch cache. Whether erasure
completion purges both caches eagerly for the compliance path (ADR-0042)
is a Stage 0 check below, not an assumption. It does not, so every entry
also carries the fetch cache's maximum age (see the Stage 0 result
amendment below).

### 2. Plain string columns use one values buffer plus offsets

A cached plain string column is one contiguous values buffer, `u32`
offsets and a validity bitmap. It costs 4 B per row plus its data, against
about 40 B per row plus data for `Vec<Option<Vec<u8>>>`. At an 8 GB budget
that difference is 39 against 32 statements fitting (Context).

The decoder produces this layout for every plain string page, cached or
not. This is the plain-page layout lever from #3231 (realistic ceiling
0.960 on its own). On its own it fails the program's 0.95 rule, so it
lands only as the first step of this lever: its own pull request with its
own A/B, merged only once Stage 0 has passed.

Only one consumer reads plain cells through the `cell()` accessor
(`crates/ravel-logseg/src/block.rs:982`). The others destructure
`StrColumn::Plain` and use the `Vec<Option<Vec<u8>>>` payload directly:
- the contains and equality kernels (`reader.rs:2292`, `:2320`, `:2439`,
  `:2810`);
- `str_dict` (`block.rs:1494`);
- `decoded_heap_bytes` (`block.rs:1374`).

The layout PR rewrites each site against offsets. `decoded_heap_bytes`
is a memory-charge figure whose value changes with the layout, so that PR
pins the new figure in a test, beside the existing kernel tests and the
proptest against row-by-row `eval` that pin answers.

### 3. Admission lets a statement's later tries hit, and a one-pass scan does not displace a working set

- **Interactive statements** (`AccessIntent::Interactive`,
  `crates/ravel-sql/src/access_intent.rs:47-103`) admit on first decode.
- **Bulk-scan statements** admit on a second touch: the first decode
  records the key in a ghost list, and a decode whose key is in the ghost
  admits the entry. The ghost window spans the whole budget in bytes. A
  ghost key costs about 64 B, and a full scan of 13,235 blocks over five
  columns is about 66,000 keys, about 4 MB.

In the profile run, 36 of the 43 statements are classified Interactive
and admit on try 1. Seven are BulkScan: q01, q03 to q07 and q30. A
BulkScan statement decodes on tries 1 and 2 and hits on try 3. That keeps
its whole gain under ClickBench's hot metric (README, "Results"): "For the
Hot Run, the smaller of the 2nd and 3rd runtime is used if both runs are
successful". A one-pass scan in production fills no entry at all. The S3-FIFO
in the fetch cache does not have that property for a working set larger
than its 10% probation queue: only the ghost list carries it into the
main queue, and #3323 sized that ghost at 30% of the budget.

Eviction is CLOCK over admitted entries, weighted by bytes. Stage 0
compares this policy with admit-on-first-decode by simulation before
anything is built (Measurement). An admission that would evict an entry
accessed at least as often as the newcomer is refused (see the
LIKE-deferred amendment below; the serve-if-fits amendment below withdraws
it after its revert, so admission stays CLOCK and the intent rule).

### 4. Entries are charged to the shared memory budget and give way to queries

- **Charging:** each entry holds a reservation on the process
  `MemoryBudget` (`crates/ravel-memory/src/lib.rs:32`) for the bytes its
  buffers hold, taken best effort as the PromQL selector cache does
  (`crates/ravel-promql/src/selector_cache.rs:537`). The cache is not a
  separate carve.
- **A hit is charged once.** Today the scan charges the whole decoded
  block to its resident reservation (`crates/ravel-sql/src/logs_scan/scan.rs:663`,
  `DecodedBlock::decoded_heap_bytes`, `crates/ravel-logseg/src/columnar.rs:435-445`).
  For a column served from the cache, the scan's charge at that call site
  leaves out the column's bytes, because the entry's reservation already
  covers them. `decoded_heap_bytes` itself is unchanged for its other
  callers (`crates/ravel-maintain/src/rlog.rs:2265`,
  `crates/ravel-logseg/src/ranged.rs:717`). A pinned test asserts the
  scan's charge for a block with one cached column and one fresh column.
  Charged once means once on the process budget (narrowed for the values
  array by the zero-copy values amendment below): the per-query and
  per-tenant ceilings do not count served columns (see the tenant-ceiling
  amendment below).
- **The reservation travels with the bytes.** It is owned by the shared
  buffer and released when the last `Arc` drops, not when the entry leaves
  the index. Evicting an entry a live scan still holds removes it from the
  index but frees nothing until that scan drops it. A pressure-eviction
  pass therefore counts toward the request only the bytes of entries it
  holds the last reference to. Evicting a referenced entry does not
  pretend to free memory the host still holds. The shared buffer includes
  an Arrow array built over the entry's buffers, so a batch that holds one
  keeps the reservation (see the zero-copy values amendment below).
- **Eviction under pressure:** when a reservation from any other consumer
  would be refused, the budget first asks the decoded cache to evict until
  the request fits. Both refusal causes trigger the pass: the budget's
  limit, and the host memory gate that `try_reserve` also checks
  (`crates/ravel-memory/src/lib.rs:262`). A cache that grows RSS closes the
  gate before it reaches the limit, so evicting only on the limit would
  refuse queries while the cache still holds memory. It refuses only if
  evicting every unreferenced entry would not make room. This narrows
  ADR-1702's eviction-skip test. That test counts entries a live reader
  still holds and errs toward running the pass
  (`docs/adrs/1702-cpu-gate-and-isolated-liveness.md:629-633`). Here a
  referenced entry's bytes stay resident after eviction, so counting them
  would admit a reservation the host has no room for. This needs a
  registered-evictor hook on `MemoryBudget`, which does not exist today
  (it does now; see the pressure-evictor amendment below).
  The catalog's `DecodedCaches::evict_until_fits`
  (`crates/ravel-catalog/src/cache.rs:1173-1240`) is crate-private and is
  not wired in the server (`services/ravel-server/src/lib.rs:2930`); the
  pressure-evictor amendment below wires the catalog's decoded caches into
  the one evictor the server registers.
  The hook alone does not keep a query admitted, so admission also keeps
  a headroom margin (see the admission-headroom amendment below), and the
  pass frees the shortfall plus that margin, not the shortfall alone (see
  the evictor-slack amendment below).
- **Cap:** a `--decoded-cache-max-bytes` flag sets the cap, with a default
  expressed as a share of the memory budget. Stage 0 picks the default;
  until then it is 0, which disables the cache. The cap bounds data
  entries; the GROUP BY views a plain-page memo keeps have a budget of
  their own beside it (see the view memo amendment below).
- **Metrics:** occupancy, hits, misses, admissions, ghost hits,
  pressure evictions and margin skips are exported, per tenant and per
  process.

### 5. Answers do not change

- A differential test runs the SQL logs suite twice per statement: once
  with the cache forced cold, once with every eligible column forced to
  hit. It asserts identical results and identical errors.
- A property test asserts that a cached column equals a fresh decode, bit
  for bit, for every column kind and layout.
- A cached column's UTF-8 validation state is part of the entry, so a hit
  validates nothing again (narrowed to the columns it holds for by the
  validation-state amendment below; the one build of an entry's Arrow
  values array validates again, see the zero-copy values amendment below).
  `str_cells_validated` therefore counts
  validation work done by this statement. A hot try served from the cache
  reports fewer cells than the cold try that filled it. The counter
  documentation says so, and the differential test asserts results and
  errors, not counters. `contains_cells_tested` is unaffected, because
  Contains-tested columns are not cached (they are cached under the
  LIKE-deferred amendment below, which states when the count still holds).

### 6. Whether the ClickBench entry runs with the cache is an owner decision

ClickBench's README, "Caching":
- "Caching source data (e.g. buffer pools) is fine."
- "Query result caches should be disabled."
- Caches for intermediate data are "generally okay, however if such caches
  are located near the end of the query execution pipeline, the effects
  are similar to query result caching and such caches should thus be
  disabled."

The cache holds source columns ahead of every predicate and operator, and
the restart before each first try empties it, so cold runs are unaffected.
The owner withdrew the fold from the competing entry on fairness grounds
(ADR-3217, decision 2 fairness amendment). Whether the entry runs with a
nonzero default is the owner's decision. It was made on 2026-10-28: the
entry runs with the cache once it ships (see the Stage 0 result amendment
below).
Every hot figure from a run with the cache on states the cap in its stamp.

## Measurement

### Stage 0, before any code that merges

1. **Admission simulation.** Extend the cache simulation harness
   (`crates/ravel-cache/src/s3fifo/ghost_window.rs` is the pattern) with
   this policy and with admit-on-first-decode. The trace is each
   statement's (object, block, column) access sequence, three tries per
   statement, each statement under its measured access intent, entry sizes
   from the model, at caps of 4, 8 and 12 GB. Add
   one production-shaped trace: an interactive working set interleaved
   with a full scan larger than the cap.
2. **Measurement branch** (not for merge): an unvalidated prototype of
   decisions 1, 3 and 4 with the cap flag, over today's string layout.
   It wraps each cached column in an `Arc` itself, so its hits copy
   nothing, and it charges each hit once.
   Run it paired against `main` on one c6a.4xlarge, using the `cpuab`
   stage (A B B A B A A B). Cap 8 GB in one pair and 4 GB in a second.
   Report:
   - per statement: hot wall, server CPU, decoded-cache hits and misses;
   - resident and RSS peak per statement;
   - the same-binary stamp.

   The `cpuab` stage runs no concurrent phase, so the branch at 8 GB and
   `main` also take one full entry run each on the same box type, for QPS
   and the error ratio.
3. **Erasure check.** Read whether erasure completion purges the fetch
   cache's entries for the object. If it does, decision 1 purges the
   decoded cache the same way.
4. **q33 simulation and re-run.** After the first paired runs, Stage 0
   adds a simulation of q33's shape and an 8 GB re-run with the admission
   margin (see the admission-headroom amendment below). Their rows are
   the three whose figure names "with the margin" or "without the margin":
   the simulation's control arm, its margin arm, and the re-run. Both ran
   on 2026-10-27. The simulation met its rows. The re-run missed its row,
   which led to a second simulation and re-run (see the evictor-slack
   amendment below). Their rows are the last three of the table. Stage 0
   passed on 2026-10-28 (see the Stage 0 result amendment below).

| Stage 0 figure | Band | Miss | Basis |
|---|---|---|---|
| Simulation: try-3 hit share for statements whose set fits, chosen policy, 8 GB | at least 0.95 | under 0.80 | predicted; met, measured 2026-10-27: 1.000, #3326 comment 6441843449 |
| Simulation: interactive working set retained through a scan larger than the cap, chosen policy | at least 0.90 | under 0.50 | predicted; met, measured 2026-10-27: 1.000, #3326 comment 6441843449 |
| Branch at 8 GB, today's string layout: hot geomean, B/A | 0.76 to 0.88 | above 0.92 | predicted; met, measured 2026-10-28: 0.7675, #3326 comment 6461898958 |
| Branch at 8 GB: q04 (BulkScan) server CPU on try 3, B/A | 0.30 to 0.50 | above 0.70 | predicted; met, measured 2026-10-28: 0.309, #3326 comment 6461898958 |
| Branch at 8 GB: q34 (modelled set 10.5 GB, larger than the cap) hot wall, B/A | 0.95 to 1.05 | above 1.10 | predicted; outside the band on the fast side, not a miss, measured 2026-10-28: 0.776, #3326 comment 6461898958 (the Stage 0 result amendment explains it) |
| Branch at 8 GB: any statement refused for memory or above 1.10 hot wall | none | any | predicted; met, measured 2026-10-28: every statement answered, highest 1.013, #3326 comment 6461898958 |
| Branch at 8 GB, full entry run with the concurrent phase: QPS | at least 0.60 and at least main's on the same box minus 5% | under 0.60 | ADR-3217 standing bar (#3217 comment 6366582370); met on the same box type, measured 2026-10-28: 0.817 against 0.777, #3326 comment 6462646965 |
| Branch at 8 GB, full entry run with the concurrent phase: error ratio | at most 0.058 | above 0.058 | ADR-2023 decision 4, `docs/adrs/2023-loopback-fetch-cache-share-and-independent-catalog-cache.md:100`; met, measured 2026-10-28: 0.058, #3326 comment 6462646965 |
| Same-binary stamp, A{4,6}/A{1,7} non-target median | 0.98 to 1.02 | outside | `cpuab` stage, #3231 comment 6433600863; met, measured 2026-10-28: 0.9887 |
| Simulation, q33 shape, without the margin (control): aggregate refusals at an 8 GB cap | at least one | none | met, measured 2026-10-27: 116, #3326 comment 6452444728 |
| Simulation, q33 shape, with the margin: aggregate refusals at caps of 4, 8 and 12 GB | none | any | met, measured 2026-10-27: 0 at each cap, #3326 comment 6452444728 |
| Branch at 8 GB with the margin: q33 answers on every B run | yes | any B run refused | missed, measured 2026-10-27: 0 of 4, #3326 comment 6455179106; superseded by the last row |
| Simulation, q33 shape with racing checked reservations, evictor freeing the exact shortfall (control): aggregate refusals at an 8 GB cap | at least one | none | met, measured 2026-10-28: 75, #3326 comment 6459628404 |
| Simulation, same shape, evictor freeing the shortfall plus the margin: aggregate refusals at caps of 4, 8 and 12 GB | none | any | met, measured 2026-10-28: 0 at each cap, #3326 comment 6459628404 |
| Branch at 8 GB, evictor slack added to margin build: q33 answers on every B run | yes | any B run refused | met, measured 2026-10-28: 4 of 4, #3326 comment 6461898958 |

The bands are copied to #3326 before launch. A miss on any row stops the
work, and the readout names the step that missed.

### Delivery, after Stage 0 passes

1. The decision 2 layout, as its own pull request and A/B, banded against
   its 0.960 standalone ceiling.
2. The representation change that puts every decoded column form behind
   an `Arc` (decision 1), as its own pull request. Its A/B bands no
   regression, since nothing copies before the cache exists.
3. The cache with the cap defaulting to 0, the hook of decision 4 and
   its admission margin (see the admission-headroom amendment below), the
   evictor's slack, the entry age bound and the row-path exclusion (see
   the Stage 0 result amendment below), the tests of decision 5 and the
   metrics.
4. The default cap, chosen from Stage 0 and the owner's decision 6, with a
   paired A/B on the reference box, bands pre-registered on #3326.

## Consequences

- Hot repeated scans stop paying zstd and page decode for columns that
  fit. Cold runs are unchanged, because the cache starts empty after the
  restart.
- The process holds decoded data that the fetch cache already holds in
  compressed form, up to the cap. Three rules together are meant to keep
  queries ahead of the cache: the budget hook, the admission margin (see
  the admission-headroom amendment below), and the hook freeing the
  shortfall plus that margin (see the evictor-slack amendment below).
  Stage 0 measured the hook alone and the hook with the margin, and both
  left q33 refused. RSS can be higher between
  statements than today; the
  jemalloc purge thread (`services/ravel-server/src/main.rs:769-774`)
  returns freed pages.
- A pressure eviction adds latency to the reservation that triggers it,
  bounded by the bytes it frees: the shortfall plus the margin (see the
  evictor-slack amendment below).
- Contains-tested columns gain nothing from this ADR. Their share of q21
  to q24 stays (changed by the LIKE-deferred amendment below, and for q21
  and q24 only under the serve-if-fits amendment below).
- The `MemoryBudget` hook is new shared machinery and needs its own
  tests for concurrent reservers and for a hook that cannot free enough.

## Alternatives considered

- **Cache Arrow arrays at step 4.** Rejected: they are survivor-only and
  built under the tenant's declared-column list, so they depend on the
  statement and the tenant config. A whole-block values array depends on
  neither, and an entry keeps one (see the zero-copy values amendment
  below).
- **Cache decompressed pages only (skip zstd, keep page decode).** The
  ceiling is zstd's 12.1% share against step 2's whole share. It is kept
  as the fallback if Stage 0 shows decoded entries cost more memory than
  modelled.
- **A fixed carve beside the fetch cache.** Rejected: at 8 GB it leaves
  q33 about 0.8 GB of slack, against an aggregate state of 10.09 GB.
- **Shrink the fetch cache to make room.** Rejected for now: hot tries
  are served from it (#3231), and a decoded miss falls back to it.

## Amendment (2026-10-27): admission keeps a headroom margin

<!-- amendment-applies: sections="4. Entries are charged to the shared memory budget and give way to queries|Stage 0, before any code that merges|Delivery, after Stage 0 passes|Consequences" pointer="admission-headroom amendment" -->

Stage 0 measured a prototype of decisions 1, 3 and 4 on paired box runs
against `main` (#3326 comments 6447399361 and 6450626784):

| Run | Hot geomean B/A, 43 statements | Without q33, 42 statements | q33 | Basis |
|---|---|---|---|---|
| `dc8-20261027T1431Z`, 8 GB cap, no pressure hook | 0.749 | 0.753 | refused on 4 of 4 runs | #3326 comment 6447399361 |
| `dc4-20261027T1431Z`, 4 GB cap, no pressure hook | 0.839 | 0.846 | refused on 4 of 4 runs | #3326 comment 6447399361 |
| `dc8h-20261027T1717Z`, 8 GB cap, with the decision 4 hook | 0.749 | 0.753 | refused on 4 of 4 runs | #3326 comment 6450626784 |

The 43-statement figure counts q33's B time as the time it took to be
refused, so it is not comparable with a sweep in which q33 answers. The
42-statement figure leaves q33 out of both arms.

With the hook in place q33 was still refused, on both the aggregate
envelope and the tenant accountant's process charge, and both paths reach
`MemoryBudget::try_reserve`. The cache stays at its cap through q33: while
the aggregate grows, q33's own column misses are admitted on 16 partitions
through `reserve_best_effort`. Bytes the hook frees for a refused
reservation are open to the next admission before the refused caller
retries. Evicting on refusal is therefore not enough while admission can
take back what eviction freed. This explanation is not yet measured: a
refused response carries no statistics.

Decision 4 gains one rule. A column of `bytes` is admitted only if
`reserved + bytes + margin <= limit` and the host memory gate is open,
where `margin = max(1 GiB, 5% of the budget's limit)`. The test and the
reservation are one step on the budget's ledger, evaluated on the
projected total before any byte is taken. A reserve-then-check would
briefly hold the bytes the hook just freed, which is the window the rule
closes. Below the margin, a miss is decoded and served as today, and
nothing is admitted.

- **The freed bytes go to the refused caller.** The refused requests
  Stage 0 recorded asked for 132 to 147 MB each (the requested bytes in
  the refusal messages, not the overshoot past the limit). That is under
  the 1 GiB floor of the margin. While the refused caller retries, the
  unreserved bytes are below the margin, so no admission can take them.
- **On a small budget the margin turns admission off.** The margin is
  measured against the process budget, which is the remainder after the
  fetch, catalog and column-statistics carves, not host memory. On the
  reference box that remainder is 18.9 GB and the margin is the 1 GiB
  floor. On a budget near or under 1 GiB, a nonzero cap admits nothing.
  The margin-skip counter shows it, and the server logs a warning at
  startup when the cap is nonzero and the budget's limit is under twice
  the margin.
- **The margin is stateless.** It needs no back-off timer or recovery
  rule. Once the query that took the memory releases it, the margin is
  met again and admission resumes.
- **The pressure hook is instrumented.** Each pass logs the bytes asked,
  the bytes freed, the cache's resident bytes and the bytes it could not
  evict because a live scan held them. A refusal that survives the hook
  can then be read from the server log, since the refused response
  carries no statistics.

Stage 0 continues with this rule before anything merges. A simulation of
the q33 shape comes first: 16 partitions interleave column admissions with
aggregate growth against one budget. It checks that the aggregate is never
refused with the margin and is refused without it. Then the 8 GB pair is
re-run against the bands registered on #3326 (comment 6448580460), with
the same rows. Both ran on 2026-10-27; their results are in the
evictor-slack amendment below.

## Amendment (2026-10-28): the evictor frees the shortfall plus the margin

<!-- amendment-applies: sections="4. Entries are charged to the shared memory budget and give way to queries|Stage 0, before any code that merges|Consequences" pointer="evictor-slack amendment" -->

The admission-headroom amendment's simulation and re-run both ran on
2026-10-27.

- **The admission-headroom amendment's q33-shape simulation (Trace C)
  met both of its rows** (#3326 comment 6452444728). Without the
  margin, q33's aggregate was refused 116 times at an 8 GB cap. With the
  margin it was refused none at 4, 8 and 12 GB.
- **The 8 GB control is the informative one.** At 4 GB the evictor never
  runs, because the budget never comes near its limit, so a 4 GB control
  could not show a refusal. At 12 GB the second simulation below shows the
  control refusing as well.
- **The re-run missed** (`dc8m-20261027T2059Z`, #3326 comment 6455179106).
  The hot geomean was 0.753 over 43 statements and 0.757 over 42, but q33
  was refused on all 4 B runs.

The server log now carries what the refused response cannot.

- **The evictor made 312 passes, and 71 refusals stood after it ran.** In
  each standing refusal the evictor freed close to the shortfall it was
  asked for: `held_bytes` was near 0, so live scans were not the cause.
  The caller was still short at its retry by 0.5 to 22 MB. Example:
  requested 146,800,640, freed 146,457,106, unreserved at the retry
  138,937,043.
- **The margin did its part.** It stopped cache admissions from taking the
  freed bytes: `marginSkips` was counted. What took them was q33's other
  aggregate streams and scans, reserving through `try_reserve` between
  one stream's eviction and its retry.
- **The admission-headroom amendment's explanation was half right.** It
  named admissions as the race. The race also includes the refused query's
  own concurrent reservations, which no admission rule can hold back.

A second simulation, Trace D (#3326 comment 6459628404), makes the racing
step a checked 2 MB reservation by each other partition.

- **Freeing the exact shortfall reproduces the miss:** 75 refusals at
  8 GB and 132 at 12 GB, where the aggregate stalls at 7.0 GB.
- **Freeing the shortfall plus the margin refuses none** at 4, 8 and
  12 GB, and the aggregate reaches 10.1 GB at each.

Decision 4 changes in one place. A pressure pass asks the cache to free
the shortfall plus the admission margin, `max(1 GiB, 5% of the budget's
limit)`, not the shortfall alone, then retries once. The request is best
effort: the retry runs on whatever the pass freed, so a reservation that
fits after freeing only the shortfall is still admitted, and decision 4's
rule stands that the refusal holds only if evicting every unreferenced
entry would not make room. Admission and eviction use one definition of
the margin.

- **Concurrent reservers find room.** A refused caller's own sibling
  streams can take up to the margin before its retry and still leave it
  room, and the cache shrinks in steps of about the margin while a query
  grows.
- **The cost is a larger eviction per pass:** the shortfall plus
  `max(1 GiB, 5% of the limit)` of cached columns per refused
  reservation. On the reference box the margin is the 1 GiB floor (its
  remainder is 18.9 GB, so 5% is 0.95 GB). At the request sizes Stage 0
  recorded (132 to 147 MB, which were also the shortfalls because the
  budget was at its limit) a pass evicts about 1.2 GB. On a budget above about
  21.5 GB the 5% term is larger. The cache refills once the query
  releases its memory and the admission margin is met again.

Stage 0 continues with this change. A prototype adds it to the measurement
branch, and the 8 GB pair is re-run against the same bands, with the last
row of the Stage 0 table, pre-registered on #3326 before launch.

## Amendment (2026-10-28): Stage 0 result, the entry decision and the age bound

<!-- amendment-applies: sections="1. The cache holds step 2's output, per (object, block, column)|Stage 0, before any code that merges|Delivery, after Stage 0 passes|6. Whether the ClickBench entry runs with the cache is an owner decision" pointer="Stage 0 result amendment" -->

**Stage 0 passed on 2026-10-28.** Each row of the Stage 0 table now
carries its measured figure. Every row is met, with two exceptions:
- the margin-only re-run row is missed and superseded by the
  evictor-slack re-run row below it;
- the q34 row lands outside its band on the fast side, not past its miss
  line.

| Stage 0 step | Result | Basis |
|---|---|---|
| Admission simulation (Traces A and B) | try-3 hit share 1.000 for every fitting statement at 8 GB; the interactive set retained 1.000 through scans larger than the cap | #3326 comment 6441843449 |
| q33-shape simulations (Traces C and D) | without the margin or with an exact-shortfall evictor: refused; with the margin and the evictor's slack: no refusal at 4, 8 or 12 GB | #3326 comments 6452444728 and 6459628404 |
| Paired 8 GB run with the hook, the margin and the slack (`dc8s-20261028T0428Z`) | hot geomean 0.7675 over 43 statements; q04 try-3 CPU 0.309; q34 0.776; every statement answered, q33 on 4 of 4 runs | #3326 comment 6461898958 |
| Erasure check | no purge on erasure anywhere in main; see the age bound below | #3326 comment 6461939175 |
| Full entry runs, one per arm (`qps-20261028T0558Z-A` and `-B`) | QPS 0.817 against main's 0.777; error ratio 0.058 against main's 0.064; cold sum 0.997 of main | #3326 comment 6462646965 |

Three of the paired run's figures need a reading beyond the table.

- **q34 is faster than predicted.** q34 was banded at no change because
  the model put its decoded set at 10.5 GB, over the 8 GB cap. On the
  box it hit 39,699 of 39,705 column accesses, so its set fit. The model
  costs each plain string row at about 40 B. The ADR named that string
  bias as running high; this is a measured instance of it.
- **Refusals happened inside q33 and were resolved.** The no-refusal row
  asks that no statement be refused. None was: every statement answered,
  q33 included. Across the run's four B rounds the server log records 38
  pressure-eviction passes, each one a refused reservation that the hook
  resolved before the refusal reached the statement. It has no
  `reservation refused after the pressure evictor ran` line.
- **QPS and the error ratio come from two boxes.** The full entry runs
  ran one arm per box, on the same box type, launched together. The rows
  are met on that same-box-type basis.
  - QPS: B's 0.817 is above A's 0.777. The row fails only if box-to-box
    noise exceeds about 10% in A's favour.
  - Error ratio: an absolute bar, independent of A.

The full entry runs are also the first measurement under the ClickBench
protocol, which restarts the server before each statement. There the hot
geomean was 0.719 of main and the hot sum 0.738. These carry the same
box-to-box noise; the paired figure is the banded one.

**Decision 1 gains an age bound.** Erasure completion purges no cache in
main. The fetch cache bounds erased residue by age: 23 hours per entry
plus a 1 hour sweep (`crates/ravel-cache/src/limits.rs:1-14`). ADR-0064's
acceptance criterion, that a later query cannot return erased bytes from
a cache, covers every tier (`docs/adrs/0064-selective-subject-erasure.md:101-104`).
The decoded cache therefore carries the same maximum age, from the same
constants, and drops an entry at its first access or sweep after that
age. Two more protections complete the argument.
- **New content hash after a rewrite.** This holds in main: a rewritten
  part has a new content hash, so snapshots taken after the rewrite never
  read the old entries.
- **The row path never touches the cache.** This is a requirement on the
  implementation, not a property of main. A block with an erasure pending
  takes the row path, and the row path produces the same step-2
  `DecodedBlock` the cache keys. Decision 1's exclusions now say so, and
  Delivery step 3 tests it.

Delivery step 3 now lists the age bound, the row-path exclusion and the
evictor's slack beside the hook and the margin.

ADR-0064's promise of tombstone-style invalidation for RAM-tier decoded
structures is not implemented in main. That is filed as #3401 and is not
decided here.

**Decision 6 is decided.** The owner decided on 2026-10-28 that the
ClickBench entry runs with the cache once the delivery steps ship. The
entry's default cap is chosen in Delivery step 4 from a paired A/B on the
reference box, with its bands registered on #3326. Every hot figure from a
run with the cache on states the cap in its stamp, as decision 6 requires.

## Amendment (2026-10-29): served columns are off the tenant ceiling

<!-- amendment-applies: sections="4. Entries are charged to the shared memory budget and give way to queries" pointer="tenant-ceiling amendment" -->

Decision 4 says a hit is charged once. Since the cache merged (#3439) that
charge is on the process budget only. A scan's resident charge goes
through the SQL memory pool, which charges the per-query ceiling, the
per-tenant ceiling and the process budget together. For a column served
from the cache, the scan leaves the column's bytes out of that charge,
because the entry's reservation already covers them on the process budget.
The per-query ceiling (`--sql-max-query-bytes`) and the per-tenant ceiling
(`--sql-tenant-max-bytes`) therefore do not count served columns.

The owner decided on 2026-10-29 to keep this by design (#3448, item 1).
The alternative was to charge the two ceilings for served columns while a
scan holds them, keeping the process budget charged once by the entry.

What this narrows: ADR-0088 describes the per-tenant ceiling as the
multi-tenant isolation bound, so that one tenant's wide scans cannot starve
another tenant's query pool. That bound no longer covers the served columns
of blocks a tenant's scans hold. The bytes involved are those of the blocks
in flight, not the cache's resident total: a scan holds the entries for the
block it is reading and lets them go when it moves on, and entries no scan
holds are evicted, as far as needed, when another consumer's reservation
would be refused (decision 4). Entries are keyed by tenant, so one tenant's statements are
never served another tenant's entries. The process budget still counts
every served byte once, so the process bound is unchanged.

The help text and flag reference rows for `--sql-max-query-bytes` and
`--sql-tenant-max-bytes`, `docs/guides/operations/configuration.md`,
`docs/guides/query.md` and `docs/query-engine.md` state this, and ADR-0088
carries an amendment pointing here.

## Amendment (2026-10-30): which cached string columns keep their validation

<!-- amendment-applies: sections="5. Answers do not change" pointer="validation-state amendment" -->

Decision 5 says a cached column's validation state is part of the entry.
For dictionary columns that was already so (`DictValues`, validated once
when the dictionary is built). For plain columns it was not: the cached
`PlainColumn` held raw bytes, and the columnar build validated every cell
it read with `std::str::from_utf8`, on a hit as on a miss (#3231).

A plain page of a `Str` attribute column that the columnar exit decodes on
a cache miss, and that the cache will admit when it is offered after the
decode, is now validated once at decode (`PlainColumn::validate_text`,
`crates/ravel-logseg/src/block.rs`). The set is the reader's `missed` list in
`BlockScan::decode_block`, `crates/ravel-logseg/src/reader.rs`, narrowed to
the columns `DecodedColumnCache::would_admit` accepts: under an interactive
intent every missed column, under any other intent only a column whose key
holds a ghost record, the second touch. `would_admit` reads the same
`Inner::intent_admits` check `offer` applies and changes no ghost record
(`would_admit_agrees_with_offer_and_changes_nothing` in
`crates/ravel-logseg/src/decoded_cache.rs`). A column a `Contains` arm tests
is never in the `missed` list (until the LIKE-deferred amendment below, whose
decision 3 puts a missed deferred column there). No other decode validates a plain page whole,
since nothing would keep that validation for a later read: the row path, the
columnar exit with no cache attached, a column not offered to the cache, and
a bulk-scan or maintenance first touch, which the cache answers with a ghost
record and does not admit, keep the raw buffer, and the build validates the
cells of the surviving rows one by one as before
(`the_row_path_validates_no_plain_page_at_decode` and
`an_uncached_selective_scan_validates_only_surviving_cells` in
`crates/ravel-sql/tests/logs_decoded_cache.rs`,
`a_plain_page_with_no_cache_is_validated_per_surviving_cell` and
`a_bulk_scan_first_miss_is_validated_per_surviving_cell` in
`crates/ravel-sql/src/logs_scan/batch.rs`; the last pins a bulk scan's first
touch at 2 decode-time validations and 4 per build, its second at 8 and 0,
and its hit at 0). A size, budget or concurrent-admission refusal in `offer`,
or a refusal by an admission gate (the LIKE-deferred amendment below
decided one, which the serve-if-fits amendment below withdraws), can still
leave a column validated at decode and not admitted; its
validation is then spent on this read alone, as it was for every missed
column before. When the whole values buffer is UTF-8
and every cell offset is a character boundary, the buffer is kept as a
`String`, so every cell is UTF-8 and a read is a slice with a boundary
check (`PlainColumn::text`). `StrCursor::text_at` in
`crates/ravel-sql/src/logs_scan/batch.rs` reads that slice through
`BytesCursor::validated_text_at` and validates nothing. The decode counts
the column's present cells in `str_cells_validated`, and a hit, which does
not decode, adds nothing: `a_cache_hit_on_a_plain_str_column_validates_nothing`
in `crates/ravel-sql/tests/logs_decoded_cache.rs` pins 48 on the cold run
and 0 on each hot run. The build of an entry's Arrow values array also
counts, once per entry, on whichever call builds it, a hit included (see
the zero-copy values amendment below), and the pull request that adds the
array re-pins that test. The `String` is the same allocation the raw buffer
was, so the entry's charge does not change
(`plain_text_is_validated_once_and_falls_back_per_cell` asserts equal
`heap_bytes` before and after validation).

The sentence holds for those columns only. These cached string columns
still validate on a hit, cell by cell as before:

- a `Str` attribute page whose buffer fails that check, either because a
  cell is not UTF-8 or because a cell offset falls inside a character. Its
  cells read exactly as before, a non-UTF-8 cell as absent so the
  resource/scope fallback applies (`validated_text_reads_as_per_cell_validation`,
  a property test against per-cell `from_utf8`);
- `body` and `severity_text`, which the columnar build reads through
  `view_str`, and which this change does not validate at decode.

A `Str` attribute column a `Contains` arm defers is neither validated at
decode nor cached (`BlockScan::decode_block` skips a deferred column before
the cache lookup; the LIKE-deferred amendment below changes this), so the cells of its surviving rows are validated in the
build, as before (`decoded_cache_serves_identical_rows_and_never_caches_contains_column`
pins that it is never cached;
`pushed_like_matches_the_unpushed_scan_and_counts_its_cells` in
`crates/ravel-sql/src/logs_provider.rs` pins the kept rows' cells as the
validated count).

## Amendment (2026-10-31): LIKE-deferred columns become cacheable, behind frequency-aware admission

<!-- amendment-applies: sections="1. The cache holds step 2's output, per (object, block, column)|3. Admission lets a statement's later tries hit, and a one-pass scan does not displace a working set|5. Answers do not change|How big the working set is|Consequences|Amendment (2026-10-30): which cached string columns keep their validation" pointer="LIKE-deferred amendment" -->
<!-- amendment-supersedes: phrase="Caching a validated copy for later Contains statements is a separate decision, not taken here" pointer="LIKE-deferred amendment" -->
<!-- amendment-supersedes: phrase="`contains_cells_tested` is unaffected, because Contains-tested columns are not cached" pointer="LIKE-deferred amendment" -->

**Status (2026-10-31): decision 1 was reverted, and decisions 2 to 4 are on
hold.** The gate landed and missed decision 6's hot bands on the paired run
(#3326 comment 6546999545). Hot wall geomean B/A was 1.0446 against a band
of 0.98 to 1.02, and q28 was 1.854. When one server process runs all 43
statements, the 8 GB cache is full. The gate refused 413,347 admissions
where CLOCK would have evicted, and it weighs access counts alone, so it
kept blocks that were cheaper to decode again than the ones it refused.
The revert put `decoded_cache.rs` back to its state before the gate. The
gate, its `frequency_refusals` counter and its tests are not in the tree.
The citations to `decoded_cache.rs` lines and gate tests in decision 1
below describe that reverted change, not the current file. A later
amendment was expected to replace decision 1 with a rule that weighs
decode cost. That amendment is the serve-if-fits amendment below, and it
withdraws decision 1 with no admission rule in its place, since the
cost-weighted variants lost too. It also re-decides decisions 2 to 4 and
replaces decision 6's band tables and the gate column of decision 5's
table.

On the v0.28.0 profile run `prof028-20261030T1244Z` (8 GB cap), most of
the decode left in the hot sum is in the columns a `Contains` arm defers.
q21 to q24 decompress URL, and q23 Title as well, on every call: 4,980 MB
per hot call for q21 and q22, 8,417 MB for q23 and 3,459 MB for q24. Their
other columns hit on every hot call. Weighted by hot wall, that is about
3.0 s of the 38.688 s hot sum. These figures come from an investigation of
that run (per-call statistics and profile shares; scripts `callstats.py`,
`decowner.py`, `predict.py` and `clocksim.py`). The admission models below
come from `gatesim2.py` and `tracesim.py`, with their outputs
`gatesim2.out` and `tracesim.out`. The investigation is #3326 comment
6542227753, and the scripts and model outputs are #3326 comment
6542228107.

On main, `contains_columns` (`crates/ravel-logseg/src/reader.rs:2132`)
puts each such column in `BlockScan.deferred` (`reader.rs:776`).
`decode_block` skips it before the cache lookup (`reader.rs:1554`), so it
is never served and never offered. Its dictionary is built unvalidated
(`reader.rs:1887-1906`; `crates/ravel-logseg/src/block.rs:2912-2913`) and
then narrowed to the survivors (`reader.rs:1663`).

Two facts make caching it possible, and a third makes it dangerous.
- The kernel is already exact over a validated dictionary.
  `EntryTexts::text_of` answers from the dictionary's own validity bits
  when `DictValues::validated()` holds, and counts nothing
  (`crates/ravel-logseg/src/dict_values.rs:329-333`, `:185`).
- Both builds decide UTF-8 with one function, `validate_entry`
  (`dict_values.rs:435-438`).
- An unvalidated dictionary served to a later scan without the arm reads
  wrong. `DictValues::unvalidated` marks no entry valid
  (`dict_values.rs:165-180`), and the columnar build reads a key only if
  `is_valid` holds for it (`crates/ravel-sql/src/logs_scan/batch.rs:328-331`).
  Every row of such a column would read as absent and take the fallback.
  `DecodedBlock::cached_column` hands out whatever the block holds
  (`block.rs:2341`), so removing only the `reader.rs:1554` exclusion would
  cache exactly that.

This amendment changes three decisions:
- decision 1, the deferred-column exclusion;
- decision 3, CLOCK admission;
- decision 5, the `contains_cells_tested` sentence.

Two pull requests deliver it, in order. The first is decision 1 below on
its own. The second is decisions 2 to 4, stacked on the first. (The
serve-if-fits amendment below withdraws decision 1 and makes them one
serving pull request, built on main.)

1. **An admission that would evict an entry accessed at least as often as
   the newcomer is refused.** This is option (c) of the investigation, and
   it lands as its own pull request. The serve-if-fits amendment below
   withdraws it after its revert.
   - **Counts.** Each resident slot (`Slot`,
     `crates/ravel-logseg/src/decoded_cache.rs:151`) and each ghost record
     (`decoded_cache.rs:167`) carries an access count, a `u8` that saturates
     at 15. Each columnar `lookup` (`decoded_cache.rs:401`) adds one:
     - a hit adds it to the slot's count;
     - a miss adds it to the key's ghost record, if the key has one.

     An admitted entry starts at its ghost record's count, or at 1 when it
     has none.
   - **Ghost records.** A non-interactive first touch still records one
     (`decoded_cache.rs:470-473`). So, now, does an admission the gate
     refuses, under any intent; the record carries the newcomer's count.
     Because an interactive key can now hold a record, an admission releases
     the key's ghost record and its bytes under every intent, not only a
     non-interactive one as today (`decoded_cache.rs:516-519`); otherwise a
     resident key's stale record would hold bytes of the ghost window and
     push out the records a non-interactive second touch depends on. An
     entry that leaves the index by CLOCK, pressure or age eviction leaves
     no record. In the model, ghost records on eviction made q22 and q23
     slightly worse (`gatesim2.out`). They would also let a bulk-scan
     re-read admit on its first touch. The ghost window still spans the
     cap in bytes (`decoded_cache.rs:580`).
   - **The gate.** When an offer has to evict to fit under the cap,
     `evict_until` (`decoded_cache.rs:597`) compares each unreferenced
     victim the hand reaches with the newcomer.
     - A victim whose count is at least the newcomer's ends the walk and
       refuses the admission, so ties refuse.
     - Victims the walk evicted before that stay evicted, and reference
       bits it cleared stay cleared.
   - **Aging.** Every count, on slots and on ghost records, is halved when
     the lookups since the last halving reach 10 times the number of slots
     plus ghost records, with a floor of 65,536. This is TinyLFU's reset. A
     ClickBench statement makes at most three lookups per key, so no
     halving happens inside one statement (model: no halvings for q21 to
     q24, `gatesim2.out`). A stale set therefore gives way when a newcomer
     out-counts it or when halving ages it out.
   - **Order in `offer`** (`decoded_cache.rs:453`):
     1. the size check;
     2. the intent rule (`Inner::intent_admits`, `decoded_cache.rs:180`,
        unchanged);
     3. decision 4's check;
     4. the gate, during eviction;
     5. the reservation with the headroom margin, unchanged.

     The second eviction, after the reservation (`decoded_cache.rs:524`),
     applies the gate too, and a refusal there drops the reservation. A
     refusal by the gate, at either eviction, leaves the ghost record and
     the ghost-hit counters as they were before the offer, the outcome a
     refused reservation already has
     (`a_refused_reservation_keeps_the_ghost_record_and_its_hit_uncounted`,
     `decoded_cache.rs:778`). Today the ghost record is removed and
     `ghost_hits` counted at `decoded_cache.rs:516-521`, before the second
     eviction, so the gate PR must move that consumption after the second
     eviction's gate decision (or restore the record and the counts on a
     refusal there), and a test must pin a second-eviction refusal leaving
     both unchanged.
   - **Intents.** The gate acts only after the intent rule passes, and only
     when admission needs an eviction.
     - An interactive statement still admits on first decode while the
       cache has room.
     - A bulk-scan or maintenance statement still admits only on its
       second touch.
     - A statement whose set fits under the cap never meets the gate.
   - **The pressure evictor ignores counts.** `evict_for_pressure`
     (`decoded_cache.rs:342`) frees any unreferenced entry no scan holds,
     as before, so a query's reservation never waits on a count. The
     admission margin and the evictor's slack are unchanged.
   - **`would_admit`** (`decoded_cache.rs:446`) stays the intent rule
     alone. A column validated at decode for admission can still be refused
     by the gate (see the open questions below). Its agreement with `offer`
     (`would_admit_agrees_with_offer_and_changes_nothing`,
     `decoded_cache.rs:705`) now holds only while the newcomer fits without
     eviction or outranks its victim, and that test is narrowed to say so.
   - **Metrics.** A `frequency_refusals` counter is exported per statement
     and per process, beside admissions and margin skips.

   Reason: CLOCK as built admits every miss and evicts the first
   unreferenced slot, and a new slot enters unreferenced
   (`decoded_cache.rs:534`). A repeated scan larger than the cap therefore
   evicts the entries just ahead of its own front. Once decision 2 caches
   q23's deferred columns, its set is about 12.5 GB against an 8 GB cap.
   The model puts its try-2 and try-3 hit share at 0.000 under CLOCK, base
   columns included, and at 0.620 to 0.629 with this gate (decision 5's
   table). Inference: without the gate q23 would regress, so the gate
   lands first.

2. **A deferred column with a cache entry is served from it** (option (a)).
   - `decode_block` looks up a deferred column like any other projected
     column; the `reader.rs:1554` exclusion goes. A hit seeds the block,
     and the column's pages are not read.
   - **The kernel runs over the cached strings.** For a dictionary, an
     entry's verdict comes from its bytes, plus its validity bit where the
     verdict and the stream fallback differ (`reader.rs:2574-2596`). For a
     plain column, a cell's verdict comes from its bytes, plus
     `from_utf8` where they differ (`reader.rs:2560-2571`). A cached copy
     holds the same bytes as a fresh decode and the same UTF-8 decision
     (`validate_entry` on both builds), so the surviving rows are the same
     rows.
   - **`contains_cells_tested` stays the same for per-block dictionaries
     and for row groups served or decoded whole.** The verdict memo is keyed
     by the identity of the `Arc<DictValues>` (`dict_slot`,
     `reader.rs:2267-2283`), so each entry is tested once per distinct
     dictionary the scan meets.
     - A per-block dictionary is one dictionary per block on either path,
       so the count equals a cold run's. URL and Title take this path in
       ClickBench.
     - For a row group dictionary, a call that serves every block of a
       group, or decodes every block of it, still meets one dictionary per
       group. A call that mixes the two within one group meets two and can
       test an entry twice. Only the counter changes then, not the results.
     - A plain cell is tested once per present selected cell on either
       path.
   - **`str_cells_validated`.** A hit validates nothing, and narrowing a
     validated dictionary reads its bits and counts nothing
     (`dict_values.rs:329-333`). Prediction: hot q21 counts 0, against
     10,138 today.
   - **Narrowing applies to every deferred column, not only unvalidated
     ones.** Today `build_survivor_values` skips a validated dictionary
     (`reader.rs:1675-1677`). It now narrows every deferred dictionary
     column. Without that, step 4 would build each block's whole URL
     dictionary (inference from q34, where `dict_values_array` is 2.7% of
     45 CPU-s). `restrict_to` gives the block its own keys and values and
     leaves the cached copy alone (`block.rs:1465`;
     `restrict_to_on_a_shared_column_leaves_the_other_holder_unchanged`,
     `block.rs:4580`).
   - **A narrowed served column is charged to the scan.** No code does
     this today: `BlockScan.served` is pushed at `reader.rs:1567`, cleared
     at `reader.rs:1524` and read through the getter at `reader.rs:1332`,
     and `build_survivor_values` (`reader.rs:1645-1686`) never sees it. The
     serving PR must remove a narrowed served column's id from the block's
     served list when it narrows it, so `resident_charge_bytes`
     (`crates/ravel-logseg/src/columnar.rs:499`), which excludes the served
     columns, charges the narrowed copy the block now owns and the entry's
     reservation does not cover. Without it the scan is undercharged by
     that copy on every such block. A test pins the scan's charge for a
     block whose served deferred column was narrowed.

   Reason: a hit skips the page read, the crc, zstd and the decode. Those
   are 59.6% to 68.1% of q21 to q24's server CPU (inclusive
   `decode_v4_block_with`). The kernel, the narrowing and step 4 stay.

3. **On a miss, a deferred column the cache will admit is decoded
   validated and offered** (option (b)).
   - **Which columns.** A missed deferred column joins `missed` like any
     other. The validate set (the missed columns `would_admit` accepts,
     `reader.rs:1574-1585`) now includes deferred columns, and the deferred
     list passed to the decode (`reader.rs:1593`) leaves them out.
   - **How they are decoded.** Their dictionaries are built with
     `from_entries` on both paths (`reader.rs:1908`, `block.rs:2915-2916`).
     A plain page is validated whole (`PlainColumn::validate_text`,
     `block.rs:1697`), as for any other admitted column.
   - **Row group dictionaries.** `DictCache` keeps validated dictionaries
     in `entries` and unvalidated ones in `raw` (`reader.rs:1785-1789`). A
     group whose blocks differ on `would_admit` holds both, each decoded
     once.
   - **A deferred column the cache will not admit** keeps today's path: an
     unvalidated decode, then the survivor-only build. It is still offered,
     so a bulk-scan first touch records its ghost record, and decision 4's
     check refuses it before any admission.
   - **With no cache attached, nothing changes.**
   - **Cold cost.** Try 1 validates every entry, not only the survivors'.
     Inference from the investigation: about 5 GB of URL text (8.4 GB of
     URL and Title for q23), 0.5 to 1 CPU-s per call, under 0.1 s of wall
     time with 12 or more cores busy. The cold-sum band covers it.

   Reason: decision 2 needs entries, and decision 4 admits only validated
   ones. Validating only what the cache will keep spends that cost where a
   later hit pays it back.

4. **`offer` refuses an unvalidated dictionary.** A `CachedColumn::Dict`
   whose `DictValues::validated()` is false is not admitted. `offer`
   returns `None`, the scan uses the column for this block as decoded, and
   an `unvalidated_refusals` counter adds one. The check runs after the
   intent rule, so a bulk-scan first touch of a raw column still records
   its ghost record.
   - **A refusal and a counter, not a typed error or a debug assertion.**
     The column is correct for the scan that decoded it, so failing that
     scan would turn a caching defect into a query error. The counter can
     also be nonzero without a defect: a ghost record that another scan
     creates between `would_admit` and `offer` makes the intent rule pass
     on a column decoded raw. A debug assertion would fire on that race.
     Tests assert the counter is zero only on single-threaded runs.
   - **Plain columns get no validation-state check.** A raw plain column
     reads exactly for every reader, which validates each cell it reads
     (`validated_text_reads_as_per_cell_validation`, `block.rs:4070`). The
     validation-state amendment keeps raw `body` and `severity_text`
     columns, and `Str` pages that fail the check, cached on purpose.
     Refusing them would lose that caching and protect nothing.
   - **Order keeps narrowed copies out.** `offer` runs before
     `build_survivor_values` (`reader.rs:1601`, `:1645`). No flag can do
     this: `DictColumn`'s `narrow` flag also marks every row group
     dictionary (`block.rs:1353-1356`).
   - **Tests.**
     - `offer_refuses_an_unvalidated_dictionary`, in `decoded_cache.rs`,
       offers one directly. It asserts no entry and one refusal.
     - `a_column_cached_by_a_contains_scan_serves_a_later_scan_exactly`, in
       `crates/ravel-sql/tests/logs_decoded_cache.rs`, is the test that pins
       the guard. It runs a LIKE scan, then a scan of the same column
       without the arm, served from the cache. It asserts that the second
       scan's rows equal a cold scan's and that `unvalidated_refusals` is
       zero. Two mutations must each fail it. Leaving the deferred columns
       out of decision 3's validate set offers them raw, and the counter
       goes above zero. Removing the guard as well makes the rows differ.
     - `a_contains_deferred_column_is_never_cached` (`reader.rs:7076`) is
       replaced. The new test asserts that the deferred column is served
       on the second scan and equals a fresh full decode bit for bit, which
       pins that no narrowed copy was admitted.

5. **Memory is charged as before.** Deferred columns go through the same
   `lookup` and `offer`. The process-budget charge, the headroom margin,
   the evictor's slack, the 23 h age bound and the tenant-ceiling rule
   apply to their entries as to every other entry.
   - **The ClickBench restart protocol.** The decoded sets in the table
     below are derived from the run's measured residencies, with Title's
     entry inferred. q22's set is about 2.4 MB over the cap. The largest
     set measured today is 6.89 GB (q28, q34 and q35).
   - **A long-lived server.** The union of the columns that full scans
     read is about 19.5 GB today and about 23.2 GB with Title. The loop
     server already churns it through 8 GB (about 2.2 admissions per union
     entry).

   The table is model output, not measurement: `clocksim.py`, and
   `gatesim2.py` under decision 1's exact rule, with 16 partitions, three
   tries, interactive intent and entry sizes from the run, over two seeds.

   | Statement, cap | Decoded set | CLOCK as built: try-2/3 hit share | With the gate: try-2/3 hit share |
   |---|---|---|---|
   | q21, 8 GB | 6.90 GB | 1.000 | 1.000 |
   | q22, 8 GB | 8.002 GB | 0.902 to 0.920 | 0.999 to 1.000 |
   | q23, 8 GB | about 12.5 GB | 0.000 | 0.620 to 0.629 |
   | q23, 12 GB | about 12.5 GB | 0.104 to 0.149 | 0.939 to 0.951 |
   | q24, 8 GB | about 5.2 GB | 1.000 | 1.000 |

   Two production-shaped traces from `tracesim.py` (a model with an 8 GB
   cap and uniform 400 KB entries):
   - **Trace B.** A 4 GB interactive working set is read through a 12 GB
     scan, every round. With a bulk-scan scan, the set is retained 1.000
     with or without the gate. With an interactive scan, it is retained
     0.000 under CLOCK and 0.486 with the gate.
   - **Trace E.** A 6 GB set B replaces a 6 GB set A that was read k
     times. Under CLOCK, B reaches a 0.90 hit share by its third pass. With
     the gate it needs 6 passes for k = 4, 12 for k = 15, and 9 for k = 30
     (halving ages A's saturated counts). This is the gate's cost: a
     working set that shifts takes longer to displace a stale one.

6. **Measurement.** Each pull request runs under the ClickBench restart
   protocol, where the hot figure is the smaller of tries 2 and 3. The runs
   are paired `cpuab` (A B B A B A A B) on one c6a.4xlarge at an 8 GB cap.
   Each A is the main commit its B is built on: main before the gate for
   the first pull request, main with the gate for the second. A per-try
   counter is read on the try the hot figure takes, except where a row
   names the try. The counter rows hold under this protocol only, not on a
   long-lived server. Trace B and Trace E run against `DecodedColumnCache`
   itself. They are scaled in bytes, not in entries: the model's entry and
   lookup counts, with smaller entries and cap. That keeps the aging
   window, whose 65,536 floor would otherwise govern, at the model's
   cadence. The bands are copied to #3326 before launch, and a miss on any
   row stops that pull request.

   | Gate pull request (decision 1 alone) | Band | Miss | Basis |
   |---|---|---|---|
   | Hot geomean, B/A, 43 statements | 0.98 to 1.02 | outside | predicted: no hot try on main is cap-bound |
   | Every statement, hot wall B/A | 0.95 to 1.05 | above 1.05 | predicted |
   | Every statement but q33: decoded-cache misses and `frequency_refusals` on try 3 (bulk-scan statements admit on try 2 by design) | 0 | above 0 | predicted; misses measured 2026-10-30: 0 on main |
   | q33 answers on every B run | yes | any B run refused | predicted |
   | Trace B, bulk-scan scan: interactive set retained | at least 0.90 | under 0.50 | predicted; model 1.000 |
   | Trace B, interactive scan: interactive set retained | at least 0.40 | under 0.10 | predicted; model 0.486, CLOCK 0.000 |
   | Trace E, A read 15 times: first pass of B at a 0.90 hit share | at most 13 | above 20, or never | predicted; model 12 |
   | Same-binary stamp, A{4,6}/A{1,7} non-target median | 0.98 to 1.02 | outside | `cpuab` stage, #3231 comment 6433600863 |

   | Serving pull request (decisions 2 to 4), per hot try | Band | Miss | Basis |
   |---|---|---|---|
   | q21 decoded-cache hits | exactly 39,423 (3 x 13,141) | any other | predicted; 26,282 on main, measured 2026-10-30 |
   | q21 decoded-cache misses | 0 | above 0 | predicted |
   | q21 `decompressedBytes` | 40 to 70 MB | above 200 MB | predicted; 4,980 MB on main, measured 2026-10-30 |
   | q21 `containsCellsTested` | 36,727,795, unchanged | any change | measured 2026-10-30 |
   | q21 `strCellsValidated` | 0 | above 0 | predicted; 10,138 on main, measured 2026-10-30 |
   | q21 hot wall, B/A | 0.35 to 0.55 | above 0.70 | predicted 0.40 |
   | q21 server CPU, B/A | 0.32 to 0.50 | above 0.65 | predicted 0.39 |
   | q22 hits / (hits + misses) | at least 0.95 | under 0.85 | predicted; model 0.999 |
   | q22 hot wall, B/A | 0.35 to 0.60 | above 0.80 | predicted 0.41 |
   | q23 hits / (hits + misses) | 0.45 to 0.75 | under 0.30 | predicted; model 0.62 |
   | q23 hot wall, B/A | 0.55 to 0.85 | above 1.00 | predicted 0.64; `predict.py` does not cost the re-decode of the about 38% of base-column accesses the gate refuses, or the full validation of refused deferred blocks (inference: a few hundredths of a second each) |
   | q24 `decompressedBytes` | under 100 MB | above 500 MB | predicted; 3,459 MB on main, measured 2026-10-30 |
   | q24 hot wall, B/A | 0.35 to 0.60 | above 0.75 | predicted 0.41 |
   | Every other statement, hot wall B/A | 0.95 to 1.05 | above 1.10 | predicted |
   | q33 answers on every B run | yes | any B run refused | predicted |
   | Hot sum, B/A | 0.90 to 0.95 | above 0.97 | predicted 0.924 |
   | Hot geomean, B/A | 0.91 to 0.95 | above 0.97 | predicted 0.929, the program's 0.95 rule |
   | Cold sum, B/A | 0.98 to 1.03 | above 1.05 | predicted about 1.01 |
   | Query results | identical | any difference | predicted |
   | Same-binary stamp, A{4,6}/A{1,7} non-target median | 0.98 to 1.02 | outside | `cpuab` stage, #3231 comment 6433600863 |

   The hot-sum and geomean predictions take q23 at 64% of its full saving
   (cb028 `predict.py`). The full saving for q21 to q24 is 3.61 s if every
   deferred entry hits.

**Out of scope.**
- **Arrow-ready string values kept with the entry** (option (e2), about
  1.8 s). It caches a step-4 form, which the alternatives rejected, and
  needs its own amendment.
- **A larger cap.** The model fits q23 whole at 13 GB, but that is the
  owner's cap decision. It would first need this ADR's q33 Trace D and the full
  entry run's QPS and error-ratio rows at that cap.
- **A decompressed-page cache for deferred columns** (option (d)). It
  saves about half as much for about the same memory.

**Open questions, each with the answer this amendment proposes.**
- **Should `would_admit` mirror the gate?** On q23 at 8 GB the gate
  refuses about 28,000 of 78,846 accesses per hot try in the model
  (85,116 refusals over three tries). Some are deferred columns that were
  validated whole and then refused. Proposed: no, in these pull requests.
  Inference: the waste is under about 0.05 s of wall time, about 36% of
  the cold validation cost above. The serving pull request's readout
  reports q23's `strCellsValidated` per hot try, and the change is made
  only if q23 misses its band.
- **Is the shift latency acceptable** (Trace E: up to 12 passes against
  CLOCK's 3)? Proposed: yes. A stale set costs hits for a bounded number
  of passes, while CLOCK's failure mode loses the whole set for as long as
  the over-cap scan repeats. The aging window is the setting to shorten if
  production shows otherwise.
- **q22 is 2.4 MB over the cap.** Proposed: band it as fitting (0.999 in
  the model), and read a miss on its hit share as a sizing finding, not as
  a defect of the gate.

## Amendment (2026-10-31): each cached string column keeps a zero-copy Arrow values array

<!-- amendment-applies: sections="1. The cache holds step 2's output, per (object, block, column)|4. Entries are charged to the shared memory budget and give way to queries|5. Answers do not change|Alternatives considered|Amendment (2026-10-30): which cached string columns keep their validation" pointer="zero-copy values amendment" -->
<!-- amendment-supersedes: phrase="or Arrow value populates an entry, and nothing after step 2 reads from one" pointer="zero-copy values amendment" -->
<!-- amendment-supersedes: phrase="Charged once means once on the process budget" pointer="zero-copy values amendment" -->

This is the separate amendment that the LIKE-deferred amendment's
out-of-scope list asks for (option (e2), Arrow-ready string values kept
with the entry). The evidence is an investigation of step 4 on cache hits,
#3231 comment 6548679399. It reads `main` 250106f77, the profile run
`prof028-20261030T1244Z` (8 GB cap), and two paired `cpuab` runs:
`abe2a-20261031T1346Z` (#3515 alone) and `abe1-20261031T1346Z` (#3524).
Its scripts are `strsplit.py`, `reapportion.py`, `remaining.py` and
`predict.py`, with the outputs `remaining.out` and `predict.out`.

**What a hit still pays.** A hit seeds the cached column into the block and
copies nothing. Step 4 then rebuilds the column as Arrow on every call.
- **Plain pages.** `build_str_block`
  (`crates/ravel-sql/src/logs_scan/batch.rs:1366`) reads each surviving row,
  pushes a key and a null bit, and `StrValuesCache::block_values`
  (`batch.rs:524`) copies every cell into a fresh `StringBuilder`. The
  cached `PlainColumn` already holds the block as one validated `String`
  plus `u32` offsets (`crates/ravel-logseg/src/block.rs:1597`). The
  `SearchPhrase` statements push no string filter, so every row of every
  block survives.
- **Dictionary pages.** `dict_values_array` (`batch.rs:778`) copies the
  whole dictionary text once per dictionary per scan. URL and SearchPhrase
  dictionaries are per block, so that is about one copy per block:
  13,086 to 13,132 per timed call of the statements in H that read a
  dictionary-page string column (H is defined under Measurement; the
  `strDictValuesBuilt` row there lists them), measured 2026-10-31, abe2a B.
- **Size.** `build_str_block` is 3.28 s of the 38.69 s hot sum, weighted
  by hot wall (measured 2026-10-30, prof028): 2.13 s in the plain
  SearchPhrase statements and 1.15 s in the dictionary-page statements.
  #3515 removed 0.47 s of it (measured 2026-10-31, abe2a), against a
  profile ceiling of 0.85 s. What is left is 1.28 to 1.66 s on plain pages
  and 1.15 s on dictionary pages (inference: profile share less the
  measured cut).

This amendment makes six decisions.

1. **An entry's string column keeps one Arrow values array, zero-copy
   over the entry's own validated buffers.**
   - **Plain.** `PlainColumn` gains a memo slot,
     `OnceLock<Arc<dyn ValuesMemo>>`. `ValuesMemo` is a trait that
     `ravel-logseg` defines and `ravel-sql` implements, with `Send + Sync`
     as supertraits: the cache is shared across tasks, so `PlainColumn`
     must stay `Send + Sync`. It has two methods:
     `held_outside(&self) -> bool`, true while any holder beyond the memo
     itself shares one of its buffers, and `as_any(&self) -> &dyn Any`,
     through which `ravel-sql` gets its own type back. `ravel-sql` fills the
     slot with the block's `StringArray` the first time step 4 takes the
     fast path below.
     The pressure pass needs `held_outside` (this amendment's decision 5).
     A bare `dyn Any` could not answer it: the counts live in Arrow's
     `Buffer`, which `ravel-logseg` cannot name, and `bytes::Bytes` exposes
     no count. `ravel-logseg` depends on no Arrow crate today
     (`crates/ravel-logseg/Cargo.toml`), and the trait keeps it so: the
     storage crate needs one yes or no from the memo, and an Arrow upgrade
     then never touches the crate that reads the on-disk format. Arrow `Utf8` takes
     `i32` offsets and the column holds `u32`; up to `i32::MAX` the bits are
     the same.
   - **Dictionary.** `DictValues` gains the same slot, and
     `StrValuesCache::values` (`batch.rs:464`) takes the memo instead of
     calling `dict_values_array`. A `Region::Text` shares its `String` and
     offsets. A `Region::Mixed` shares its `text` and `text_offsets`, with
     a `NullBuffer` from `valid`. A `Region::Raw` dictionary gets no memo,
     and an array extended by fallback values stays per scan.
   - **Which columns.** The memo is filled only on a column a cache entry
     holds, served or just admitted, and for a dictionary only when that
     entry charges the dictionary in full (`values_charge`, `block.rs:1363`).
     A row group's dictionary is shared by several entries, each charging a
     share, so no single reservation covers an array over all of it; it
     keeps today's per-scan build. Any other column keeps today's build.
     The dictionary rows of the bands below assume per-block dictionaries.
     That is measured for the statements in the `strDictValuesBuilt` row,
     about one build per block, and assumed for q37 to q40 (inference).
   - **Why ADR decision 1's exclusion is narrowed, not dropped.** The array
     covers the whole block, before survivors, and is a pure function of
     (object, block, column). The declared-column list decides only whether
     step 4 builds it, not what it holds. Narrowed and survivor-only values
     still never populate an entry.
   - **One `ArrayRef` per scan.** `ChargedValues::held` is
     `Arc::strong_count > 1` (`batch.rs:424`). A scan that stored the memo's
     own `ArrayRef` would look held for good, and a threshold of 2 fails
     when two scans read one block. Each scan wraps the memo in a new `Arc`
     around a `StringArray` clone that shares the buffers, so `held`,
     `owns` and the `ptr_eq` checks work unchanged.

2. **A served block that no filter narrowed skips the per-row loop.** The
   fast path runs only when all of these hold. Each is a precondition of
   today's loop, so the arrays are byte-identical:
   - `single_matching`;
   - a `Text` buffer;
   - `surviving_count == record_count`, which means identity rows, since
     `rows` is ascending;
   - every row present, by a popcount of the presence bitmap;
   - a last offset at most `i32::MAX`.

   The keys are then `0..n`, built in one pass, and the values are the
   memo. Any other block, a narrowed one or one with absent rows, takes
   today's loop unchanged. The output type stays `Dictionary(Int32, Utf8)`.

   The second pull request extends this to dictionary keys. On an
   unnarrowed block whose column is fully present and `all_valid()`, the
   keys are the cached `Arc<[i32]>` (`block.rs:1351`), shared zero-copy,
   instead of one `dict_key` call per row. `all_valid()` means no entry is
   NULL, so no valid key points at a NULL entry (#3535).

3. **No cycle.** Every owner behind an Arrow buffer holds an `Arc` to an
   inner buffer (the values, the offsets, the keys), never to the
   `PlainColumn` or the `DictValues`. The memo lives inside the column, so
   an owner holding the column would make the memo keep its own column
   alive and leak the entry's bytes. The column's buffers therefore move
   behind `Arc`s of their own.

4. **`unsafe` stays denied.** Every step uses a safe constructor:
   `arrow_buffer::ToByteSlice` for the `u32` offsets' bytes,
   `bytes::Bytes::from_owner` (bytes 1.12.1), `Buffer::from(bytes::Bytes)`
   (arrow-buffer 59.3.0), `ScalarBuffer<i32>`, and `StringArray::try_new`.
   `try_new` validates the buffer: one `from_utf8` and a boundary check
   per offset. `new_unchecked` is `unsafe` and is not used.
   `DictionaryArray::try_new` still checks every key.

5. **The reservation moves onto the shared buffers.** Today it lives in
   `DecodedEntry` (`crates/ravel-logseg/src/decoded_cache.rs:60-64`). It
   moves into a cell that the entry and every Arrow buffer owner over the
   entry's buffers hold. The cell holds the reservation and nothing else,
   so no owner reaches the column through it. `offer` fills the cell, and
   the reservation drops with the last holder: entry, block or array.
   - **Why not an exception.** Once batches hold buffers over an entry,
     two kinds of holder escape both the entry and the scan's charge. A
     scan's `held` test counts its own `ArrayRef`, not the buffers. And
     Arrow's dictionary-to-view cast, which GROUP BY keys go through
     (`crates/ravel-sql/src/group_keys.rs:240`), appends the values
     `Buffer` itself to the views it builds (arrow-cast 59.3.0,
     `cast/dictionary.rs:136`). Under an exception, `evict_for_pressure`
     counts an entry as held only while `Arc::strong_count(&slot.entry) > 1`
     (`decoded_cache.rs:361`). It would report those bytes as freed while
     the host still holds them. ADR decision 4 forbids that false free,
     because it would admit a reservation the host has no room for. The
     only bound an exception could state is whatever downstream operators
     keep, which no counter reports.
     Moving the reservation keeps ADR decision 4's sentence true as written.
   - **The pressure pass asks the memo.** The cell's own count does not
     move when a batch takes the array: a clone of the array, a batch
     holding it, and the view cast each clone a `Buffer`, which shares the
     `Bytes` and not its owner. `Buffer::strong_count` (arrow-buffer
     59.3.0, `buffer/immutable.rs:124`) does move. `ravel-sql`'s
     `held_outside` returns true when any of the memo's buffers (values,
     offsets, nulls) has a count above 1, the memo's own reference.
     `evict_for_pressure` counts an entry as held while its entry `Arc` is
     shared, as today, or while its column's memo, if filled, says
     `held_outside`. An evicted entry whose buffers a batch still holds
     frees nothing until that batch drops. Once a memo also holds views,
     its own views array is one more holder of the values buffer, and the
     view memo amendment below raises that threshold by one and adds the
     views buffer's own count.
   - **The test moves with it.**
     `the_reservation_is_released_by_the_last_handle_not_by_eviction`
     (`decoded_cache.rs:870`) moves to the cell. It gains a case where an
     Arrow array, not a scan, is the last holder.
   - **The scan's own charge stays.** While it holds a memo array, the scan
     charges the array's layout bytes, as it charges its copy today
     (`batch.rs:424`, `:568`). ADR-1170 pool accounting and the
     tenant-ceiling amendment do not move. Those bytes are then counted
     twice on the process budget while a scan holds the array: by the
     entry and by the scan. This narrows ADR decision 4's "a hit is charged
     once" for the values array only. It errs high, and the total is
     today's: today the scan holds a copy of the same size beside the
     entry.

6. **Building the memo counts as validation.** `try_new` is UTF-8
   validation that the statement does, and `str_cells_validated` counts
   validation work done by this statement (ADR decision 5). A plain build
   adds the block's rows, which are all present on the fast path. A
   dictionary build adds the entries it validates. Each entry builds once.
   The build normally lands on the call that admits the entry, the same
   call whose step 4 first reads it, so later calls count 0, as a hit does
   today. Two things change from the validation-state amendment's text,
   which now points here:
   - the admitting call validates each admitted plain column twice, once
     in `PlainColumn::validate_text` and once in `try_new`;
   - a hit can count, once, when the admitting call never built the memo:
     a scan whose block a filter narrowed takes the loop, so the entry's
     first unnarrowed hit builds it.

   Not counting it would need ADR decision 5 narrowed, and the counter
   would then hide CPU the statement spends.

**Memory.** The memo shares the entry's buffers. Its own cost is the array
struct and the `Buffer` and `Bytes` headers, about 200 to 500 B per entry
(inference), or 3 to 7 MB for a column of 13,141 blocks. Measured through
ravel-sql's own build: 432 B for a plain column and for a text dictionary,
568 B for a text dictionary with its keys buffer built, 560 B for a mixed
one, whose keys buffer is never built
(`values_memo_charge_covers_the_measured_memo_and_no_more`); the charge is
576 B. The inference's upper end was low. `offer` adds that
constant to the column's `heap_bytes` when it takes the reservation, since
the memo is filled after `offer` fixes the charge. `heap_bytes` and
`decoded_heap_bytes` stay unchanged for their other callers
(`crates/ravel-maintain/src/rlog.rs`, `crates/ravel-logseg/src/ranged.rs`).
A copying memo is not an option: it would take URL's dictionaries, most of
its 5.295 GB entry set, a second time, and push q28, q34 and q35 from
6.89 GB to about 11 to 12 GB, over the 8 GB cap (inference).

**What it saves.** In hot-sum seconds on the prof028 basis, with CPU
geomeans over 43 statements from `predict.out` (predicted). The hot-wall
estimate assumes wall tracks CPU for statements at or above 0.3 s and
gains half as much below that (inference).
- The whole lever, both pull requests: 2.02 to 2.41 s; CPU geomean 0.923
  to 0.937 on ClickBench's hit pattern, 0.928 to 0.941 on the `cpuab`
  loop's; hot-wall geomean 0.932 to 0.944 and 0.937 to 0.948 on the same
  two bases (the whole-lever table below shows the arithmetic). The rule
  is judged on the `cpuab` basis, since that is what the paired run
  measures. Its upper end, 0.948, meets the rule with little margin.
- The first pull request alone: 1.71 to 2.10 s; CPU geomean 0.934 to
  0.948 on ClickBench's hit pattern, 0.939 to 0.952 on the `cpuab` loop's;
  hot-wall geomean 0.943 to 0.955 and 0.948 to 0.959 on the same two
  bases. The first pull request is at the edge of the rule. The rule is
  met by the lever as a whole, not by the first pull request.
- The plain memo alone: 1.03 to 1.42 s, CPU geomean 0.952 to 0.966, which
  fails the rule.

**Delivery.** Two pull requests, in order, each with its own paired A/B.
1. **The memo**, for plain and dictionary values: the slot on
   `PlainColumn` and `DictValues`, the reservation cell, and the plain
   identity-key fast path. Its tests:
   - byte-identical arrays against today's loop: a proptest over plain and
     dictionary blocks, with absent rows, non-UTF-8 cells, narrowed blocks
     and multi-typed keys falling back;
   - no leak: an evicted entry's bytes are freed once the last batch
     drops, and a pressure pass counts nothing a batch still holds, in two
     cases: a batch holding a clone of the memo array, and a view array
     from the dictionary-to-view cast;
   - the entry's charge includes the memo constant;
   - `StrValuesCache` releases a memo array's charge once no batch holds
     it, also when two concurrent scans read one block;
   - `str_cells_validated` counts the build once per entry, on the call
     that builds it.
2. **Dictionary keys without the per-row loop**, stacked on the first.

**Measurement.** Paired `cpuab` (A B B A B A A B) on one c6a.4xlarge at an
8 GB cap. For the first pull request, A is current main and B is A with
it. The rows below use three statement sets from the loop's hit pattern
(measured 2026-10-31, abe2a B):
- **H, fully hit:** q11 to q19, q25 to q28, q32, q34, q35 and q37 to q40.
  Every timed call hits every cached column it reads. q16 reads no string
  column, so the lever cannot move it.
- **P, partly hit:** q29 and q31.
- **q06:** never hits SearchPhrase.

The bands are copied to #3326 before launch. A miss on any row stops that
pull request, except the q06 row, which does not gate.

| First pull request figure, B/A unless stated | Band | Miss | Basis |
|---|---|---|---|
| Same-binary stamp, A{4,6}/A{1,7} non-target median | 0.98 to 1.02 | outside | `cpuab` stage, #3231 comment 6433600863 |
| q13 server CPU | 0.80 to 0.88 | above 0.93 | predicted 0.816 to 0.861, #3231 comment 6548679399 |
| q14 server CPU | 0.84 to 0.92 | above 0.95 | predicted 0.859 to 0.900 |
| q15 server CPU | 0.79 to 0.89 | above 0.94 | predicted 0.807 to 0.875 |
| q17, q18 server CPU | 0.89 to 0.95 | above 0.97 | predicted 0.908 to 0.938 |
| q19 server CPU | 0.93 to 0.97 | above 0.985 | predicted 0.943 to 0.959 |
| q26 server CPU | 0.65 to 0.75 | above 0.82 | predicted 0.677 to 0.716 |
| q32 server CPU | 0.79 to 0.89 | above 0.94 | predicted 0.812 to 0.869 |
| q25, q27 server CPU (each about 0.24 CPU-s) | 0.75 to 0.92 | above 0.97 | predicted 0.78 to 0.88 |
| q31 server CPU (about 45% of its SearchPhrase accesses miss in the loop) | 0.86 to 0.96 | above 0.99 | predicted 0.903 to 0.928: the saving times 0.55 hits |
| q06 server CPU, not gating (SearchPhrase never hits in the loop) | 0.95 to 1.05 | outside 0.90 to 1.10 | predicted 1.00; abe2a B misses all 13,141 blocks on every call, yet abe2a's B/A was an unexplained 0.915 on that path, measured 2026-10-31 |
| q28 server CPU | 0.77 to 0.86 | above 0.92 | predicted 0.800 (dictionary values are 19.0% of its CPU) |
| q34, q35 server CPU | 0.93 to 0.97 | above 0.99 | predicted 0.949 to 0.950 |
| q37 to q40 server CPU geomean | 0.88 to 0.96 | above 0.99 | predicted 0.869 to 0.961 each |
| q11, q12, q29 server CPU | 0.96 to 1.01 | above 1.03 | predicted 0.978 to 0.986 |
| H less q16, server CPU geomean | 0.86 to 0.91 | above 0.94 | predicted 0.873 to 0.900 |
| CPU geomean, all 43 | 0.935 to 0.960 | above 0.975 | predicted 0.939 to 0.952, `cpuab` hit pattern |
| Hot wall geomean, all 43 | 0.94 to 0.965 | above 0.98 | predicted 0.948 to 0.959, `cpuab` hit pattern; the band reaches past 0.95 |
| Every other statement, hot wall | 0.95 to 1.05 | above 1.10 | predicted 1.00; a statement under 0.3 s whose server CPU B/A is within 1.03 is read as noise (q20 read 1.095 in abe1, measured 2026-10-31) |
| `strDictValuesBuilt` per timed call, the statements of H that A builds about once per block (q13 to q15, q17 to q19, q26, q32, q34, q35; q16 reads no string column) | at most 1% of A | above 10% of A | predicted about 0; A is 13,086 to 13,132, measured 2026-10-31 |
| `strCellsValidated` per timed call, H | equal to A per statement (0 on q13 to q19, q25 to q27, q32) | any other value | predicted: each memo builds once, on the call that admits its entry (this amendment's decision 6), which in the loop is the untimed warm call |
| `strCellsValidated` per timed call, P | at least A, and B minus A at most the cells of the entries that call admits | under A, or above that bound | predicted: a missed block is admitted and its memo built on the same call, so it counts twice there, as on try 1 under the restart protocol |
| Decoded-cache hits and misses per call | within 1% of A per statement | outside 2% | predicted: the memo changes no admission |
| Decoded-cache `residentBytes` at the end of the loop | 1.000 to 1.01 | above 1.02 | predicted: a constant per entry; higher means the memo copied |
| `peakIntermediateBytes` per statement | at most 1.05 | above 1.10 | predicted: higher means a memo array stayed charged until the scan ended |
| Cold (try 1) sum, where the run records both arms | 0.98 to 1.03 | above 1.05 | predicted: one more whole validation per admitted entry |
| Answers | equal except q18 and q25 | any other difference | q18 and q25 differ between arms on main today, measured 2026-10-31 (abe2a, abe1) |
| Errors | none | any | predicted |

A statement whose entries an earlier, narrowed scan admitted builds each
memo on its first unnarrowed hit (this amendment's decision 6). Its first
such call counts B minus A equal to the cells of those memos. Its later
calls count as A. In the loop that first call is the untimed warm call, so
its timed rows are H's.

Passing the first pull request's hot-wall row does not meet the program's
0.95 rule, since that band reaches past it. The rule is judged on the whole lever, the product
of the two pull requests' hot-wall B/A, on the `cpuab` basis:

| Whole lever figure, product of the two B/A readouts | Band | Miss | Basis |
|---|---|---|---|
| Hot wall geomean, all 43, `cpuab` hit pattern (the 0.95 rule) | 0.93 to 0.95 | above 0.95 | predicted 0.937 to 0.948: the first pull request's 0.948 x 0.9889 = 0.937 and 0.959 x 0.9889 = 0.948, where 0.9889 is the second's CPU geomean on this hit pattern (`predict.out`) |
| Hot wall geomean, all 43, ClickBench hit pattern | not judged | none: the paired run does not measure this pattern | predicted 0.932 to 0.944: 0.943 x 0.9884 = 0.932 and 0.955 x 0.9884 = 0.944, with the second's CPU geomean on this hit pattern |

Both hot-wall rows take the second pull request's CPU geomean as its
hot-wall ratio. Its statements, q11, q12 and q28, run at 0.33 s or more,
where the estimate takes wall to track CPU (inference). If the `cpuab`
product is above 0.95, the lever has missed the rule, and the second
readout says so.

The q06 row is wide on purpose. abe2a validated the same 64,681,096 cells
in both arms and missed SearchPhrase on every call, so this lever has no
mechanism to move it. A reading outside its miss line is reported with
those counters and is not a reason to stop.

For the second pull request, A is main with the first. The rows below are
the investigation's predictions. Their miss lines, and the same-binary
stamp, other-statement, answers and errors rows, go on #3326 before it
launches.

| Second pull request figure, B/A | Band | Basis |
|---|---|---|
| q11, q12 server CPU | 0.88 to 0.92 | predicted; `dict_key` is 13.2% and 10.9% of their CPU |
| q28 server CPU | 0.95 to 0.98 | predicted |

The investigation also predicts the 43-statement CPU geomean 0.012 lower
than A (predicted, `predict.out`).

The second pull request's paired run also carried a decoded-cache hits and
misses row, within 1% of A per statement. It missed: q34 read 283 misses
per call in A and 788 in B, and all misses read 1.019 of A, while no speed
row moved (measured 2026-11-04, #3326 comment 6624033130). The row is noise
at that grain: a later run whose arms differ only in the memo charge moved
the same counters as much, in both directions (q34 1,395 in A, 672 in B),
and q34's misses vary from 57 to 1,731 per round within one arm (measured
2026-11-04, #3326 comment 6626899753). Whole-loop misses per round stay
within about 1.5% within one arm.

**Out of scope.**
- **A view memo for GROUP BY.** The dictionary-to-view cast costs 1.07 s
  of hot wall and is rebuilt per batch even over a shared values array
  (measured 2026-10-30, prof028). Once the first pull request makes those
  arrays stable across calls, a memo kept beside the values array could keep
  the views. Its memory is not sized here; the view memo amendment below
  sizes it, gives it a budget of its own, keys it on the memo's offsets
  buffer rather than the values buffer, and takes the plain-page part.
- **Building the array per call without a memo.** A safe constructor
  validates the whole buffer on every call. It saves about 0.4 to 0.65 s
  (inference) and needs no amendment. It is the fallback if this one is
  refused.
- **`Utf8View` output.** `StringViewArray::try_new` validates every view,
  which brings per-cell validation back, and it changes the declared `Str`
  schema. Rejected.

## Amendment (2026-10-31): LIKE-deferred columns are served only when the scan fits the cache

<!-- amendment-applies: sections="1. The cache holds step 2's output, per (object, block, column)|3. Admission lets a statement's later tries hit, and a one-pass scan does not displace a working set|How big the working set is|Consequences|Amendment (2026-10-31): LIKE-deferred columns become cacheable, behind frequency-aware admission" pointer="serve-if-fits amendment" -->
<!-- amendment-supersedes: phrase="An admission that would evict an entry accessed at least as often as the newcomer is refused" pointer="serve-if-fits amendment" -->
<!-- amendment-supersedes: phrase="with a rule that weighs decode cost" pointer="serve-if-fits amendment" -->

The LIKE-deferred amendment's frequency gate was reverted after it missed
its hot bands (#3326 comment 6546999545, and that amendment's status note).
This amendment replaces that amendment's decision 1 and says how its
decisions 2 to 4 apply with no gate. The evidence is a model of both
admission rules, calibrated against the paired and restart runs (#3326
comment 6548679123, "the model" below). Every figure in this section comes
from that comment unless it cites another.

**What the model predicts.**
- **No frequency gate wins on the paired protocol.** Every variant tried
  costs 0.8% to 5.6% of hot CPU geomean on `cpuab` and is neutral on the
  restart protocol. The variants are the reverted gate, the gate with ties
  admitting, counts weighted by decode cost per byte, and the gate on
  bulk-scan statements only. Held out against the measured paired run, with
  its high cost case built from arm A's costs only, the reverted gate
  predicts a CPU geomean of 1.0653 against 1.0628 measured.
- **Why.** On restart the gate acts only inside `evict_until`, and no
  restart try is cap-bound. On `cpuab` one server runs every statement.
  The base columns' counts (re-decoded at 1.7 ns per byte) outrank a
  count-1 URL newcomer (2.7 ns per byte), even with cost weighting. The
  paired run rewards recency, which CLOCK already gives.
- **Serving every deferred column is unsafe.** q22's set is just over the
  cap: 2.4 MB over in the LIKE-deferred amendment's decision 5 table, about
  12 MB over in the model. Either way it is within 0.2% of the cap. Served,
  52,322 of its 52,564 lookups miss on restart try 3, and `cpuab` rep 2 has
  13,731 misses. q23's base columns start to miss as well. Hot CPU on
  restart try 3 alone, B/A: q22 1.681, q23 1.141.
- **Serving only a scan that fits** is predicted at 0.9591 `cpuab` CPU
  geomean, 0.9587 hot CPU in all three cost cases, and 0.9586 on restart.
  Per statement, hot CPU: q21 0.393, q24 0.414, every other at most 1.003.
  The model's rule was "at most the cap". At 8 GB that serves the same
  statements as decision 2's 0.95 rule, so the figures carry over. At any
  other cap they must be re-run.
- **The gate on bulk scans plus serving when it fits** gives hot CPU
  0.958, but its CPU geomean, 0.9625, is worse than 0.9591, it costs q30,
  and it adds a mechanism. Not adopted.

**How far the model holds.**
- **CLOCK (arm A) fails two eviction rows** of its tolerance rule, written
  before comparing: q29 (model 4,321, measured 6,454 to 6,518) and q31
  (17,422 against 19,406 to 19,557). Every misses row passes, and so do the
  round totals and the cumulative counters (within 2% through q33). A
  32-round out-of-sample check passes every misses row and fails only q29's
  evictions. The cost predictions use misses only.
- **The gate (arm B) reproduces in aggregate only.** Its round totals pass
  the 15% rule. Its per-statement rows fail on q30 to q35, q39 and q41, and
  are good to about 30%. The cause is unexplained. The withdrawal rests on
  the measured paired run, not on these rows.

**Decisions.**

1. **The frequency gate is withdrawn.** Admission stays as on main: CLOCK
   over admitted entries, weighted by bytes, after decision 3's intent rule
   (`Inner::intent_admits` and `evict_until`,
   `crates/ravel-logseg/src/decoded_cache.rs:180`, `:597`). The gate's
   counts, aging, ghost-record changes and `frequency_refusals` counter do
   not return. The LIKE-deferred amendment's two pull requests become one:
   the serving pull request, built on main.
2. **A deferred column is served and admitted only when the scan's whole
   decoded set is at most 0.95 of the cap.**
   - The set is every entry the scan would hold: each projected column the
     cache holds, deferred or not, over every block the plan keeps. The cap
     is `--decoded-cache-max-bytes`.
   - When the scan fits, the LIKE-deferred amendment's decisions 2 to 4
     apply as written. A hit serves the column. A miss the cache will admit
     is decoded validated and offered. `offer` refuses an unvalidated
     dictionary.
   - When it does not fit, its deferred columns take main's path: skipped
     before the lookup (`crates/ravel-logseg/src/reader.rs:1554`), decoded
     unvalidated, narrowed, and never offered. Its lookups equal main's.
   - At 8 GB this serves q21 (0.86 of the cap) and q24 (0.64), and not q22
     or q23.
3. **q22 and q23 stay deferred** until the owner decides on a larger cap
   or a second tier for these columns. q23's set is about 12.5 GB with
   Title at 3.7 GB (the LIKE-deferred amendment, decision 5). The model
   allows Title anywhere from about 2 to 3.7 GB, and q23 is over the cap at
   either end. This reverses
   the LIKE-deferred amendment's open question on q22, which proposed
   banding it as fitting.

**The plan-time estimate.** No code on main computes the set. The inputs
exist before any block is decoded, so the serving pull request adds the
estimate and pins its error with a test.
- **When.** The plan pass decodes each planned segment's directories and
  keeps its surviving block indices (`PlanSegmentResult` and `CarriedDirs`,
  `crates/ravel-sql/src/logs_scan/plan.rs:238-250`, `:101-111`). Every
  partition awaits that pass before it decodes (`plan.rs:307`). The verdict
  is therefore made once per scan, and every partition takes the same path.
  Only a scan with a `Contains` arm (`reader.rs:2132`) needs one.
- **Inputs.** PAGE_DIR (`SegmentDirectories`, `reader.rs:192-209`) gives
  each page's encoding and its length before compression (`PageEntry`,
  `crates/ravel-logseg/src/page_dir.rs:42-55`). SKIP_IDX gives each block's
  row count (`Level0Entry::record_count`,
  `crates/ravel-logseg/src/skip_index.rs:40`).
- **Target.** The figure is what `offer` charges: `CachedColumn::heap_bytes`
  (`decoded_cache.rs:460`, `crates/ravel-logseg/src/block.rs:1825`), which
  counts buffer capacities.
  - Fixed-width columns: rows times width plus validity, exact.
  - Plain strings and per-block dictionaries: from the pages' lengths and
    the row count. Close, not exact.
  - A row group dictionary: each block is charged the share its keys
    reference (`block.rs:1513-1526`), which no directory records. The
    estimate charges each block the whole dictionary, an upper bound, so it
    can only withhold serving. URL takes the per-block path in ClickBench
    (the LIKE-deferred amendment, decision 2).
- **Unplanned segments.** A segment at or under `plan_whole_object_bound`
  can open unplanned (`may_skip_plan`, `plan.rs:290-292`;
  `crates/ravel-query/src/log_fetcher.rs:1582-1585`, `:1602-1604`), and the
  plan pass never reads its directories. Whether the scan actually leaves
  any segment unplanned is the scan-level `skips_sub_bound_plans`
  (`plan.rs:253-268`): with fewer such segments than partitions, every
  segment is planned (except under a small limit: see the limited-scan
  amendment below). A scan for which `skips_sub_bound_plans` is true does
  not fit; one for which it is false is estimated normally. The q21 and
  q24 lookup bands below miss if this withholds them.
- **TopK.** The plan keeps blocks a TopK filter later skips (q24's restart
  try 3 scans 9,613 to 11,022 of 13,141 blocks), so q24's estimate runs
  high, the safe side.
- **Error budget.** q22 sits within 0.2% over the cap, so an estimate more
  than about 5% low would serve it. q21 sits at 0.8625 of the cap, so an
  estimate more than 1.1014 times its set would withhold it. The 0.95
  headroom covers the estimate's error only inside those limits. The test
  decodes a fixture holding every column kind the cache keeps, including a
  per-block string dictionary shaped like q21's URL. It asserts the
  estimate per kind is equal to the summed `heap_bytes` for fixed-width
  kinds, at least 1.0 for a row group dictionary, and 0.96 to 1.08 for the
  others, which leaves q21 a 2% margin below its withholding point. The
  scan reports its estimate and its verdict in its statistics. The band
  row on q21's estimate against its resident bytes decides: if the test
  passes and that row misses, the pull request stops.

**Implementation note (2026-11-01).** The whole-segment fast path, which
runs no plan pass and takes q21, computes the same estimate and verdict
for a `Contains` scan with a decoded cache attached
(`compute_fast_path_verdict`, `crates/ravel-sql/src/logs_scan/plan.rs:338`,
awaited by every partition before its first open from
`crates/ravel-sql/src/logs_scan/mod.rs:3213`), reading each relevant
segment's directories once through the plan pass's cached directory read
(`plan.rs:362`). It costs at most one directory read per relevant segment
cold, charged to the plan phase, and no object-store request hot, since the
memo below answers a hot verdict before any directory read
(`the_fast_path_verdict_reads_directories_once_per_segment_cold_and_nothing_hot`).

Each segment's estimate is memoised on the decoded cache per (tenant,
object, projection) (`DecodedColumnCache::memoised_estimate`), bounded at
65,536 entries and 4 MiB of projection keys, cleared whole when a new entry
would pass either bound, and not charged to the cap; a projection larger than
4 MiB is not memoised. A hot verdict therefore reads and decodes nothing:
no plan-phase request, read-cache hit or decompressed byte
(`the_fast_path_verdict_reads_directories_once_per_segment_cold_and_nothing_hot`).
Before the memo every hot q21 to q24 run spent about 150 ms in
`planInitMs` re-reading and decoding every segment's directories (#3326
comment 6571977317). The measured q22 plan-time estimate is 8,167,435,851
bytes against the 8,000,000,000-byte cap, 2.1% over. That figure is the
estimate, not the set: against the set the decision 5 table puts 2.4 MB
over the cap it runs 2.06% high, the safe side of the error budget below,
and q22 is over the cap on both, so it is not served.

The fast-path verdict stops reading once its running sum fails the 0.95
rule of `deferred_verdict`: the sum only grows, so the verdict is then
final, and the reads not yet consumed are dropped and not memoised. The
scan then reports the sum read so far as `deferredSetEstimateBytes`, a lower
bound of its decoded set, with `deferredSetEstimatePartial` true
(`an_over_cap_fast_path_verdict_stops_reading_once_past_the_threshold`,
whose estimate is 10 segments' where a stop at the bare cap reads 11; over
HTTP, `an_over_cap_fast_path_statement_reports_a_partial_estimate`). A scan
that fits reads and sums every segment as before
(`a_fitting_fast_path_verdict_reads_and_sums_every_segment`). A `LIMIT`
with no `ORDER BY` made the verdict until issue #3740: the `LIKE` filter
stays a residual above the scan (`filter_is_exact`,
`crates/ravel-sql/src/logs_pushdown.rs`), so DataFusion's limit pushdown
stops at the filter and the scan never carries a fetch. Such a scan now
carries a separate, non-truncating limit hint instead, and with no TopK
above it skips the verdict and reports no `deferredSetEstimateBytes`
(`a_like_limit_scan_skips_the_verdict_and_a_topk_keeps_it`).

**When the estimate is wrong.** Answers do not depend on it, since a served
and a decoded deferred column yield the same rows (the LIKE-deferred
amendment, decision 2). Memory stays bounded by the cap and decision 4.
- **Too high:** a scan that fits runs as on main. Nothing regresses, and
  its gain is lost. The q21 and q24 lookup bands catch it.
- **Too low, with the set still under the cap:** no effect.
- **Too low, with the set over the cap:** that scan serves and admits its
  deferred columns, the thrash above, up to 1.681 B/A on q22's restart
  try 3. The verdict is not revisited during the scan. The q22 and q23
  lookup bands catch it.
- The verdict is per scan and ignores what else is resident. Two fitting
  scans running at once can exceed the cap together, and CLOCK then evicts
  between them as it does for any column on main.

**What the serving pull request also changes.** Three doc comments, one
test and two passages of `docs/query-engine.md` that the LIKE-deferred
amendment's decisions 2 and 3 falsify were missing from its list:
- `crates/ravel-logseg/src/decoded_cache.rs:4-8`, the module doc: "never
  with a column a Contains arm defers (its dictionary is narrowed to
  survivors after decode)". For a fitting scan such a column is read from
  and filled into the cache, and narrowed into the block's own copy, not
  the entry.
- `reader.rs:1504-1514`, on `decode_block`: "an eligible column
  (projected, not deferred by a Contains arm)" and "Only a missed plain
  `Str` attribute column the cache would admit ... is UTF-8 validated at
  decode". Both hold only for a scan that does not fit.
- `reader.rs:1779-1783`, on `DictCache`: "its dictionary is never in
  `entries`". A fitting scan's admitted deferred dictionary is in
  `entries`.
- `decoded_cache_serves_identical_rows_and_never_caches_contains_column`
  in `crates/ravel-sql/tests/logs_decoded_cache.rs` (its assertion at
  `:359-364`). Its fixture is far under any cap, so the scan fits and the
  deferred column is served. The test is split in two: one run on that
  fixture asserts the column is served with identical rows, and one run
  with a cap below the fixture's set asserts it is never served.
- `docs/query-engine.md:5261-5262`, the decoded cache section: "A column
  deferred for a `Contains` arm is never looked up or offered." It holds
  only for a scan that does not fit, and the sentence says so.
- `docs/query-engine.md:5294-5296`, which lists every field of the
  `decodedCache` stats object. The estimate and verdict this amendment
  reports become two fields: `deferredSetEstimateBytes`, the plan-time
  estimate, present only for a scan with a `Contains` arm, and
  `deferredServed`, true when that scan serves its deferred columns. The
  list names both, and the test that pins the object's fields on the SQL
  response is updated with them.

It also adds a test that a scan over 0.95 of the cap looks up and offers
no deferred column, and it runs
`a_column_cached_by_a_contains_scan_serves_a_later_scan_exactly` on a
fixture that fits.

**Measurement.** These bands replace the LIKE-deferred amendment's
decision 6 tables. One `cpuab` box: A is main, B is the change, rounds
A B B A B A A B, 8 GB cap, the ClickBench entry at 637aaa80a. Each
statement takes one untimed warm call before its reps, and rep 1 is the
second call. One restart-protocol box per arm. The bands are copied to
#3326 before launch, and a miss on any row stops the pull request.

| Serving pull request | Band | Miss | Basis |
|---|---|---|---|
| `cpuab` CPU geomean B/A (`readout_pair.py`) | 0.945 to 0.970 | above 0.980 | predicted 0.9591, `evaluate_central.out`, #3326 comment 6548679123 |
| `cpuab` hot wall geomean B/A | 0.945 to 0.975 | above 0.985 | predicted from the CPU ratio, comment 6548679123 |
| q21 CPU B/A | 0.35 to 0.50 | above 0.60 | predicted 0.393, comment 6548679123; per-hit saving from #3326 comment 6542227753 |
| q24 CPU B/A | 0.37 to 0.52 | above 0.62 | predicted 0.414, same basis |
| q21 rep-1 lookups, B | exactly 39,423 | any other | predicted; A 26,282, measured 2026-10-30 |
| q24 rep-1 lookups, B | 3 x `blocksScanned` | any other | predicted, comment 6548679123 |
| q22 and q23 rep-1 lookups, B | 39,423 and 52,564, unchanged | any other | predicted, not served, comment 6548679123 |
| q21 and q24 rep-1 misses, B | at most 1% of lookups | above 2% | predicted, comment 6548679123 |
| Every other statement, hot wall B/A | 0.95 to 1.05 | outside | predicted 1.000, comment 6548679123 |
| Restart hot wall geomean B/A, min of tries 2 and 3 | 0.945 to 0.975 | above 0.985 | predicted from CPU 0.9586, `tryonly.out`, comment 6548679123 |
| Restart q21 try 3 | 0 misses, 39,423 hits | any miss | predicted, comment 6548679123 |
| Restart q21 try-1 wall, B minus A (`result.csv`) | 0 to +0.5 s | above +0.6 s | predicted: 0.5 to 1 CPU-s (#3326 comment 6542227753) against 4.3 CPU-s (the model's cost table) |
| Restart q21, B: plan-time estimate / resident bytes after try 1 | 0.96 to 1.08 | outside | predicted, the test bound above |
| Restart q24, q25, q27 try 3, B: evictions, and misses against admissions | 0 evictions; misses equal admissions | any eviction, or misses not equal to admissions | measured 2026-10-31: held in 13 of 13 restart runs from 2026-10-29, `spread.out`, comment 6548679123 |
| Answers equal between arms, q18 and q25 excepted | yes | any other difference | measured 2026-10-31 on the abgate run, comment 6548679123 |
| Same-binary stamp, A{4,6}/A{1,7} non-target median | 0.98 to 1.02 | outside: the box is invalid | measured 2026-10-31: 0.9997 on the abgate run; `cpuab` stage, #3231 comment 6433600863 |

The q24, q25 and q27 row bands an invariant, not a count. Their try-3
misses come from TopK block sets that change per try, not from policy, and
cost about 25 CPU-ms. Over the 13 runs their means are 76 to 81 with
standard deviations of 32 to 83. A 20% band at 2 SD would need 18 boxes
per side for q25, 21 for q27 and about 108 for q24. If a count is needed,
use 0 to 300 on one box (measured 2026-10-31, n = 13).

## Amendment (2026-11-07): a plain-page memo keeps the GROUP BY views, on a view budget of its own

<!-- amendment-applies: sections="4. Entries are charged to the shared memory budget and give way to queries|Amendment (2026-10-31): each cached string column keeps a zero-copy Arrow values array" pointer="view memo amendment" -->
<!-- amendment-supersedes: phrase="Its memory is not sized" pointer="view memo amendment" -->

Status: Accepted (2026-11-07); dropped (2026-11-08). Pull request 1 (the view budget in the
decoded cache) landed and has no caller. Pull request 2 landed and was reverted after pull request
3's paired run missed, so the view memo design below is not in the tree; see the 2026-11-08 note
"view memo dropped" at the end of this amendment.

This takes the "A view memo for GROUP BY" item of the zero-copy values amendment's out-of-scope
list.

### Evidence

**Runs:**
- The investigation is #3231 comment 6655737907 (profile `profvm-20261105T0851Z`, main 5a71c86b3).
- It is rechecked on the B arm of the ADR-0093 exact not-equal readout (#3231 comment 6669915906):
  - profiled run `profneqB-20261105T2001Z`, 9b61011bf;
  - paired run `abneq-20261105T2001Z`.
- Hot walls come from `abq26-20261106T0050Z` B, 7e7609191 (#3231 comment 6674886547).
- Statement numbers are 1-based, as in `ravel/queries.sql` at 637aaa80a.

**The cast.**
- The GROUP BY rule casts each dictionary-string group key as
  `CastExpr(NullEntriesAsNullKeys(key), Utf8View)` (`crates/ravel-sql/src/group_keys.rs:827-830`).
- arrow-cast 59.3.0 builds one 16 B view per row, reading each row's offsets and string prefix in
  key order (`src/cast/dictionary.rs:129-161`), on every batch.

**What the exact not-equal amendment changed.**
- q11 to q15 no longer have a `FilterExec`.
- Arrow's `filter` on a dictionary filters the keys and keeps the values `ArrayRef`
  (arrow-select 59.3.0 `filter.rs:983-991`). So a narrowed batch reaches the cast over the memo's
  values buffer. `a_row_filter_keeps_the_served_plain_blocks_memo_values` (`batch.rs:5963`) pins
  this, and q26's readout measured 965 MB of full values arrays on narrowed batches.
- The narrowed keys are a new buffer on every call.

**Cast seconds on main** (profB share x abq26 B hot wall), in s:

| Statements | Cast |
|---|---|
| q06 | 0.057 |
| q13, q14, q15 | 0.025, 0.027, 0.028 |
| q17, q18, q19 | 0.079, 0.080, 0.082 |
| q34, q35 (URL) | 0.252, 0.290 |

- The SearchPhrase statements total 0.378 s.
- q11 and q12 rest on 24 and 52 samples. That is noise.

**Why the views cannot share the data cap** (measured, abneq B per-call JSON, rounds 2, 3, 5 and 8).
- The cache's residentBytes is 7.14 GB at q12 to q14 and 7.94 GB at q15 to q19. That leaves
  0.86 GB and 0.06 GB below the 8 GB cap.
- A capped view memo would keep views for only 4 to 5% of q15 to q19's blocks. Its predicted
  `cpuab` saving, 0.04 to 0.09 s, is inside the run's same-binary spread: A{4,6} against A{1,7}
  reads -0.035 s in abq26 and -0.044 s in abneq.
- See "Alternatives considered".

**Page shapes.**
- **URL and MobilePhoneModel are dictionary-page columns.**
  - The zero-copy amendment measured `dict_key` at 13.2% and 10.9% of q11 and q12's CPU
    (`:1511`), and dictionary values at 19.0% of q28's CPU (`:1460`).
  - In profB q34 and q35 the plain loop does not show (0 to 13 `build_str_block` samples).
- **SearchPhrase is mostly plain** (inference). In profB q06, 55 of its 63 memo-build samples are
  plain.

**The process around the cache** (measured, scraped `ravel_*` gauges of every round's server in
abneq and abq26).
- The memory budget is 20,487,102,875 B (`ravel_memory_budget_bytes`).
- Each round's server peaks at 29.05 to 29.76 GB of jemalloc resident, at q33.
- The host memory gate's available reading falls to 1.40 to 1.83 GB, against a floor of 0.66 GB.
- q33's aggregate pressure-evicts the cache to 0.43 GB each round (57,273 entries, 3.52 GB, abneq
  B2 q33 JSON).

### Decisions

1. **One shape: per-entry views of the memo values array.**
   - The memo holds one view per entry of the memo array. Decision 6 builds it. Each view is the
     u128 `GenericByteViewArray::from(&StringArray)` would write (arrow-array 59.3.0
     `byte_view_array.rs:1022-1058`) and the u128 arrow's dictionary cast writes for that entry.
   - On a plain page an entry is a row, so these are exactly the per-row views of the unnarrowed
     block.
   - A batch whose keys are the identity over the whole memo, with no NULL, gets the memo's views
     array itself, shared. Any other batch gets `arrow_select::take(views, keys)`: a 16 B gather per row,
     with no string read.
   - A per-row memo keyed on the keys buffer is rejected. It cannot serve a narrowed batch, since
     `filter_primitive` allocates new keys on every call (`filter.rs:989`).

2. **Which blocks.** Only blocks whose values reach the aggregate as a plain memo array: the plain
   fast path (`crates/ravel-sql/src/logs_scan/batch.rs:1776-1790`), narrowed or not.
   - Dictionary blocks keep arrow's cast. That covers the key path, the loop and row group
     dictionaries.
   - Any array the registry (decision 5) does not recognise keeps arrow's cast.
   - The scope is a block shape, not a column. A URL or MobilePhoneModel block that took a plain
     page is served too. The writer keeps whichever page is smaller (`PageChoice::Exhaustive`,
     `crates/ravel-logseg/src/block.rs:183-192`).

3. **The view budget.**
   - **Where it lives.** The counter and the ceiling live where their data counterparts do:
     `view_resident` in `Inner`, beside `resident` (`crates/ravel-logseg/src/decoded_cache.rs:496`),
     behind the same mutex, and `view_max_bytes` on `DecodedColumnCache`, beside `max_bytes`
     (`decoded_cache.rs:573`). So `Inner::remove` and the release-and-sweep pass in
     `evict_for_pressure` update it under the lock that already guards `resident`.
     There are two separate figures:
     - `resident` counts data entries only, against `max_bytes`;
     - `view_resident` counts view memos only, against `view_max_bytes`.
   - **Why inside the cache and not a second consumer.** `MemoryBudget` takes one evictor
     (`crates/ravel-memory/src/lib.rs:172-176`), and the server refuses a second
     (`services/ravel-server/src/lib.rs:3846-3863`). That evictor is the cache's
     `evict_for_pressure`, so that is where views are released first (decision 7).
   - **Configuration.** A flag shaped like `--decoded-cache-max-bytes`
     (`services/ravel-server/src/config.rs:3064-3073`):
     - `--decoded-cache-view-max-bytes BYTES`, carried as
       `QueryBudgets::decoded_cache_view_max_bytes: Option<u64>`, beside
       `decoded_cache_max_bytes` (`config.rs:4278-4280`);
     - it reaches `DecodedColumnCache::new` where the server builds the cache
       (`lib.rs:3818-3823`).
   - **Default.** The view memo is on by default. Unset, the view budget is the smallest of three
     terms, floored at 0:
     - `cap / 4`;
     - 2 GiB;
     - `budget - cap - admission_margin(budget)`.

     Here `cap` is `--decoded-cache-max-bytes`, and `budget` is the process memory budget's limit,
     the figure `DecodedColumnCache` is built against (`lib.rs:3820-3824`). The view budget is 0,
     with no view memo, while the decoded cache is off.
   - **The startup log.** The server logs the resolved view budget once, with the term that bound
     it: `cap_quarter`, `two_gib` or `budget_room`. It logs `floored_at_zero` when the third term is
     negative.
   - **Why the third term.**
     - The decoded cache is not in `memory_hard_caps_bytes`. That sum is the fetch cache, the
       catalog byte cache and the column-statistics cache
       (`services/ravel-server/src/config.rs:5883-5889`). So nothing at startup reserves the cap or
       the views out of the budget.
     - When the cap plus the margin exceeds the budget, the server only warns (`lib.rs:3836-3845`).
     - Without the clamp, a box sized for the old envelope would advertise a view budget that every
       fill is refused, because a fill keeps the margin unreserved (decision 4).
   - **At the ClickBench entry** the budget is 20,487,102,875 B (`ravel_memory_budget_bytes`, abneq)
     and the cap is 8,000,000,000 B.
     - The margin is `max(budget / 20, 1 GiB)` (`decoded_cache.rs:407-409`), which is
       1,073,741,824 B here. `budget / 20` is 1,024,355,143 B, below 1 GiB.
     - The three terms are 2,000,000,000 B (`cap_quarter`), 2,147,483,648 B (`two_gib`) and
       11,413,361,051 B (`budget_room`). The default resolves to 2,000,000,000 B, bound by
       `cap_quarter`.
     - So pull request 3's B arm runs the default, with no flag.
   - **Off switch.** `0` means no view memo: the rule builds today's `CastExpr`, and every plan and
     counter is main's. That is the rule-off side of any later paired run.
   - **Why that number.** Plain SearchPhrase views are at most 16 B x 99,997,497 rows = 1.60 GB, and
     1.36 GB at an 85% plain fraction (inference). 2.0 GB holds them with about 0.4 GB to spare, for
     plain blocks of other columns.
     - URL's views would need up to another 1.6 GB if URL were plain. It is a dictionary-page
       column (Evidence), so this amendment builds no URL views beyond its plain blocks. The
       default is not sized for it.
     - The total the cache can hold becomes 10.0 GB. With the margin, that is 11.07 GB of a
       20.49 GB budget.
   - **Startup warnings.** The existing cap warning (`lib.rs:3836-3845`) stays. An explicit
     `--decoded-cache-view-max-bytes` above the third term gets a warning of its own, naming the
     room it exceeds. The explicit value is still used.
   - **Which ledger is charged.** Views are charged on the process `MemoryBudget` only (the ADR-1170
     shared budget, behind the host memory gate). They are not charged to the per-query or
     per-tenant ceilings, as served columns are not (tenant-ceiling amendment, `:681-713`).

4. **When it fills.**
   - On the first evaluation over a memo whose block was served from the cache on that call, never
     on the call that admits the entry. A one-pass scan therefore builds no views it never reuses.
     The scan marks the `StrMemo` served on a hit.
   - A fill is refused, and the batch takes arrow's cast, when either of these holds:
     - `view_resident + bytes > view_max_bytes`;
     - the budget refuses `reserve_best_effort_keeping(bytes, admission_margin(limit))`
       (`crates/ravel-memory/src/lib.rs:653-667`). That call never runs the evictor.
   - A fill never evicts anything: no data entry and no other view memo.

5. **How the cast reaches it.**
   - `group_key_as_view` builds `GroupKeyViews(NullEntriesAsNullKeys(key))` in place of the
     `CastExpr` when the view budget is nonzero. Its type is `Utf8View`, and it displays as the
     cast it replaces.
   - ravel-sql keeps a registry from a plain memo's **offsets**-buffer data address to
     `Weak<StrMemo>`:
     - an entry is added when `memo_array` builds the memo (`batch.rs:590-608`);
     - it is removed when the `StrMemo` drops.
   - It is not keyed on the values buffer. A block whose every row is `''` has an empty `String`,
     and every empty `String` has the same dangling address. The offsets hold n + 1 entries, so
     they are always a real allocation.
   - On each batch, `GroupKeyViews` serves from the memo only when all of these hold after
     `upgrade`:
     - the offsets pointer and length equal the memo's;
     - the values pointer and length equal the memo's;
     - both sides have no null buffer.

     Otherwise it calls arrow's cast.
   - **Why the match is exact.** The batch and the memo each hold a strong reference to their
     offsets, and two live non-empty allocations cannot share an address. Equal offsets are
     therefore the same offsets, which excludes a sliced values array. Equal values pointers and
     lengths make the bytes the same.
   - **The identity test.** The key count equals the memo's length, the keys have no null, and an
     ordered compare against `0..n` passes.
   - **How the fill reaches the budget.** The `StrMemo` gets a handle from `MemoSource` at its
     build: `Weak<DecodedColumnCache>`, the entry's key, and its cell pointer. The cache checks that
     the key's entry still holds that cell before it grows `view_resident`.

6. **Where it lives and how it is built.**
   - A `Mutex<Option<ViewMemo>>` on `StrMemo` (`batch.rs:445-452`), beside `keys`. It is not a
     `OnceLock`, because decision 7 must be able to empty it on its own.
   - `ViewMemo` holds the views array.
   - A memo with NULL entries is never filled. The fill applies the serve rule's null check
     (decision 5) before it builds anything, so such a memo keeps no views and `viewMemoFills` does
     not count it.
   - The views buffer is a `Vec<u128>`, built with `make_view` (arrow-array 59.3.0
     `generic_bytes_view_builder.rs:676`), behind an owner that holds the views' `Reservation`.
     Block 0 is the memo's values `Buffer`.
   - The array is made with `StringViewArray::try_new`. That validates once per fill
     (arrow-data 59.3.0 `byte_view.rs:153-161`). It counts in `str_cells_validated` under the
     zero-copy amendment's decision 6, and it keeps `unsafe` denied.

7. **Lifetime, release and held.**
   - **With the entry.** A view memo is dropped with its data entry. `Inner::remove`
     (`decoded_cache.rs:521-527`) subtracts the entry's `ValuesMemo::extra_bytes()` from
     `view_resident`, as it subtracts the entry's bytes from `resident`. The views' reservation
     goes when the last holder of the views buffer drops.
   - **On its own, under pressure.** `evict_for_pressure` (`decoded_cache.rs:789-848`) first
     releases unheld view memos through `ValuesMemo::release_extra()`, and counts their bytes
     toward `want`. Only then does it sweep data entries.
     - That pass runs for both refusal causes, the ledger and the host memory gate
       (`crates/ravel-memory/src/lib.rs:363-394`).
     - A held view memo frees nothing and is skipped.
   - **On a data admission.** `evict_until` (`:1075-1093`) never touches views. Views are not in
     `resident`, so a data admission needs no room from them.
   - **held_outside.** `GenericByteViewArray` keeps its buffers in one `Arc<[Buffer]>`, and its
     `Clone` shares that `Arc` (`byte_view_array.rs:165-183`). A clone of the views array therefore
     moves the views buffer's count, not the values buffer's. While views are filled, the memo is
     held outside when any of these holds:
     - the values count is above 2: the memo array plus the views array's one clone;
     - the views buffer's count is above 1;
     - the offsets, nulls or keys count is above 1, as today (`batch.rs:461-470`).

     `take_byte_view` clones the values buffer (`take.rs:640`), so a gathered batch shows through
     the values count.
   - **q33.** q33's aggregate pushes the budget past its limit, and the evictor runs.
     - In B the budget also holds the views, so a ledger shortfall is larger by the view bytes.
       The pass frees those views first, and then the same data bytes as in A (inference).
     - So q33's data evictions, and the next statements' misses, match A's for a ledger refusal.
     - A host-gate refusal can differ; see "Risks".
   - **Counters.** These counters, each per call (`stats.decodedCache`) and per process (a
     `ravel_decoded_cache_view_*` gauge and counters, beside `metrics.rs:4400-4412`):
     - `viewMemoBytes`;
     - `viewMemoFills`;
     - `viewMemoRefusals`;
     - `viewMemoReleases`, which counts releases under pressure.

8. **Answers do not change.**
   - **Schema.** The aggregate still groups on `Utf8View`. The restore projection still casts back
     to `Dictionary(Int32, Utf8)` (`group_keys.rs:965-997`), and `schema_check` stays true.
   - **Byte-identical on the blocks in scope.** A plain memo has no null buffer (`build_str_memo`,
     `batch.rs:557-562`), so `NullEntriesAsNullKeys` passes it through. Fast-path keys have no
     null buffer, and `filter` adds none. So the shared memo and the gathered array have the same
     views, buffers and null buffer (`None`) as arrow's cast output.
   - **A NULL key over a recognised memo.** This can happen only when the same values reach the
     aggregate through another operator. `take` sets the NULL bit from the key nulls (`take_nulls`,
     arrow-select 59.3.0 `take.rs:421-433`). The raw view
     under it can differ from arrow's cast, which writes 0. Arrow leaves a NULL slot's view
     unspecified. Tests on NULL rows compare values and null bits.
   - **A memo with NULL entries is not served.** The serve rule (decision 5) requires both sides to
     have no null buffer, so a null-bearing memo always takes arrow's cast, and
     `NullEntriesAsNullKeys` keeps the #3521 rule there. Every block in scope has a plain memo,
     which has no null buffer (`batch.rs:557-562`).

### Scope by statement on current main

| Statement | Status | Why |
|---|---|---|
| q06 | in | unnarrowed. Its row is report only (owner decision); its loop hit pattern is not established (see "Not established") |
| q13, q14, q15 | in | narrowed, by gather |
| q17, q18, q19 | in | unnarrowed, shared memo |
| q34, q35 | out, except any plain URL blocks | dictionary-page column |
| q11, q12 | out, except any plain blocks | dictionary-page column (`dict_key` frames, `:1511`) |

The 2 GB default would hold plain URL views too, but URL takes dictionary pages. Taking q34 and q35
needs dictionary-block views, with the entries per block measured first. That is a later amendment.

### Out of scope

- **Dictionary-page blocks**, and so most of q11, q12, q34 and q35.
- **q22, q23, q37, q38 and q40.** Their `FilterExec` coalescer merges into new values (ADR-0093
  exact not-equal amendment, decision 5).
- **q29.** The view cast there is inside `regexp_replace`'s input, not the rule's cast.
- **Plain blocks with absent rows or fallback values.** The plain loop builds per-scan values
  (`batch.rs:1881`), which are not a memo.
- **A per-row memo for narrowed batches.** Its keys are a new buffer per call, so it would need a
  content check and one memo per predicate.

### Alternatives considered

- **Views inside the 8 GB data cap.** Rejected, on the measured occupancy of the `cpuab` loop.
  - The loop leaves 0.86 GB free at q13 and q14 and 0.06 GB at q15 to q19. That is abneq B
    residentBytes of 7,136,901,349 and 7,936,881,325 B, measured 2026-11-05.
  - Its predicted saving, 0.04 to 0.09 s with a geomean of 0.9973 to 0.9987, is inside the run's
    same-binary spread: A{4,6} against A{1,7} reads -0.035 s and 1.0002 in abq26, and -0.044 s and
    0.9946 in abneq.
  - The full draft is `amendment-draft-capped.md`.
- **A smaller default, `min(cap / 8, 1 GiB)`.** Rejected.
  - At the 8 GB cap it is 1.0 GB, which holds 62 to 74% of the 1.36 to 1.60 GB of SearchPhrase
    views. Every SearchPhrase statement then keeps views on only that share of its blocks.
  - Predicted q17 0.957 to 0.980, q18 0.956 to 0.980, q19 0.971 to 0.987 and q15 0.977 to 0.992.
    Each upper end is outside its band below (q17 0.941 to 0.969, q18 0.940 to 0.968, q19 0.960 to
    0.979, q15 0.969 to 0.987).
  - The arithmetic is research.md section 6's, with availability 0.625 to 0.735 (inference).
- **Views that live and die with the entry only** (a `OnceLock`, never released on their own).
  Rejected.
  - Under pressure, the evictor could then free view bytes only by evicting their data entries.
    That breaks "views go first".
- **A second evictor for the view budget.** Not possible: `register_evictor` takes one
  (`ravel-memory/src/lib.rs:172-176`).
- **The views built per batch without a memo.** On a plain page, entries are rows, so this saves
  nothing.

### Pull requests

One behaviour change per pull request.

1. **The decoded cache carries a view budget** (ravel-logseg).
   - Contents:
     - `view_max_bytes` and `view_resident`;
     - a reservation method that never evicts and keeps the admission margin;
     - `ValuesMemo::extra_bytes` and `release_extra`;
     - `remove` subtracting the extra bytes;
     - views released first in `evict_for_pressure`;
     - the per-call and process counters.
   - No production memo fills, and `view_max_bytes` is 0 at every call site, so no statement
     changes.
   - Tests: T3, T4, T5, T6, T7, with a test `ValuesMemo`.
   - Gate: `scripts/gates.sh -p ravel-logseg`.
2. **GROUP BY keys over a plain memo use the memo's views** (ravel-sql, ravel-server).
   - Contents:
     - `GroupKeyViews` and the registry;
     - the `ViewMemo` slot, its fill and its owner reservation;
     - the served mark;
     - the `held_outside` change;
     - `--decoded-cache-view-max-bytes` with its derived default, the startup log line naming the bound term, the warning and the
       metrics.
   - The production site is `rewrite_aggregate` (`group_keys.rs:761`), which builds the cast at
     `group_keys.rs:827-830` and now builds `GroupKeyViews`. The rule's tests use a test helper,
     `casts_to` (`group_keys.rs:1252`, inside `mod tests`), which is updated to accept it.
   - The same commit updates `docs/reference/ravel-server-flags.md:65` (a new row),
     `docs/guides/operations/configuration.md` and `docs/query-engine.md:6113`.
   - Tests: T1, T2, T8, T9, T10, T11, and T3 to T7 again with the real memo.
   - Gate: `scripts/gates.sh -p ravel-sql`. Its closure includes ravel-server and the feature
     lanes.
3. **The paired run.** No code.
   - Pre-register the bands below on #3326 before launch.
   - A is main at PR 2's merge base. B is PR 2's merge commit with the view budget at its default:
     the flag unset, so 2.0 GB at the 8 GB cap.
   - Same box, entry 637aaa80a, rounds A B B A B A A B.
   - Also one profiled run per arm with **three** warm calls before the profiled call. q06 is a
     bulk scan: it records its ghost on try 1, admits on try 2 and first fills on try 3.
   - Record the readout as an amendment of its own.

### Tests and the wrong implementations each must catch

Every test below must be shown failing against each wrong implementation named under it before
its pull request merges.

- **T1, byte identity** (proptest; served plain blocks; narrowing filter on and off; 1 to 8,192
  rows).
  - The check: `GroupKeyViews` equals `cast(NullEntriesAsNullKeys(dict), Utf8View)` on views,
    buffers and null buffer.
  - Wrong implementations:
    - (a) recognising the memo by the values pointer alone, caught with a values array sliced from
      the memo;
    - (b) sharing the memo whenever the key count equals its length, caught with permuted
      full-length keys;
    - (c) a gather that ignores the key nulls, caught by T2.
- **T2, NULL semantics over a recognised memo.**
  - The fixture: NULL keys over a registered plain memo, and a memo with NULL entries (a mixed
    memo in a unit fixture).
  - The checks: values and null bits equal arrow's cast; a session `GROUP BY` puts NULL rows in
    the NULL group; and the null-bearing memo is not served (the cast runs, and `viewMemoFills`
    stays 0 for it).
  - Wrong implementations:
    - (a) a serve rule that skips the null-buffer condition, so the null-bearing memo is served and
      a NULL entry groups as `''` (#3521);
    - (b) a gather that drops the key nulls.
- **T3, the views are charged to the view budget, not to the data cap.**
  - The checks:
    - after a fill, `view_resident` and the budget's reserved total each grow by exactly the
      views' bytes;
    - `resident` and every data counter are unchanged;
    - with the data cache at its cap, the next data admission evicts the same entries it evicts
      with no view memo present;
    - with a budget that refuses, no view memo exists, `viewMemoRefusals` is 1, and the output
      equals arrow's cast.
  - Wrong implementations:
    - (a) views added to `resident`, which is the capped design: `resident` grows by the views,
      and the next admission evicts a data entry;
    - (b) fill first, reserve second: a refused reservation leaves unpaid views;
    - (c) the reservation held on `ViewMemo` instead of the views buffer's owner: dropping the
      entry while a batch holds a views clone returns the reservation early.
- **T4, held** (test memo in ravel-logseg, real memo in ravel-sql).
  - The checks:
    - an entry whose views a batch holds, as a clone of the views array, counts held in
      `evict_for_pressure`;
    - with no holder, it is evictable.
  - Wrong implementations:
    - (a) the values threshold left at 1, so a filled entry reads held forever;
    - (b) only the values count checked, at threshold 2, so a views clone goes unseen and the pass
      reports a false free.
- **T5, a view fill never evicts a data entry.**
  - The fixture: a budget whose free bytes, beyond the admission margin, are fewer than the views
    need, and a registered evictor over a cache holding unheld data entries.
  - The checks: the fill is refused, `evictions` and `pressureEvictions` stay 0, and every data
    entry still hits.
  - Wrong implementations:
    - (a) the fill reserving through `MemoryBudget::reserve` or `try_reserve`, which run the
      registered evictor (`ravel-memory/src/lib.rs:363-394`), so the fill evicts a data entry to
      make room for its own views;
    - (b) a full view budget making room by evicting the data entry that owns the oldest views.
- **T6, views go first under pressure.**
  - The fixture: another consumer's reservation is refused, once by the ledger and once by a
    closed host memory gate (`set_host_memory_gate`). The shortfall is no larger than the unheld
    views.
  - The checks: the pass releases the views (`viewMemoReleases` 1), and `pressureEvictions` is 0.
  - **A shortfall above the views, under each cause.** Run the same refusal against two caches:
    - A, with no view memo;
    - B, the same data entries plus unheld view memos.

    The host-gate case sets the same `floor` on both, and sets B's `available` lower than A's by the
    view bytes, since the views are resident memory. Under that formula
    (`crates/ravel-memory/src/lib.rs:374-379`), B's shortfall is then A's plus the views.

    The check: B releases every view memo, and B's data bytes freed equal A's for the same request,
    under the ledger cause and under the host-gate cause.
  - Wrong implementations:
    - (a) `evict_for_pressure` sweeping data entries before views;
    - (b) releasing a held view memo and counting its bytes as freed;
    - (c) releasing views only for the ledger cause, not the host gate;
    - (d) on the host-gate cause, not counting the released views toward `want`. B frees the views
      and then its whole shortfall from data: A's data plus the view bytes, more than A;
    - (e) releasing a view memo without lowering `view_resident`, so the counter and the view
      budget stay full after the views are gone.
  - **The counter falls with the release.** After the pass releases a view memo whose entry stays
    resident, `view_resident` and the budget's reserved total each fall by exactly that memo's
    bytes, and reach 0 once every view memo is released; `resident` is unchanged.
- **T7, lifetime.**
  - The checks:
    - evicting a data entry, by CLOCK or by pressure, drops its view memo, and `view_resident`
      falls by its bytes;
    - once every batch drops, the budget's reserved total is back to its starting value;
    - after the cache empties, `view_resident` is 0 and a new fill is admitted.
  - Wrong implementations:
    - (a) `remove` not subtracting the memo's extra bytes, so the view budget fills with evicted
      entries' views and refuses every later fill;
    - (b) the view memo held by the cache rather than the column, so it outlives its entry.
- **T8, configuration.**
  - The checks:
    - unset at the entry's figures (budget 20,487,102,875, cap 8,000,000,000) gives 2,000,000,000,
      bound by `cap_quarter`;
    - unset with a 40 GB cap and an 80 GB budget gives 2 GiB, bound by `two_gib`;
    - unset with a budget of 9,500,000,000 and an 8 GB cap gives 426,258,176 B (9.5e9 - 8e9 -
      1 GiB), bound by `budget_room`;
    - unset with a budget of 8,500,000,000 and an 8 GB cap gives 0, `floored_at_zero`, and builds
      `CastExpr`;
    - each case's startup log line carries the resolved bytes and that term's name;
    - unset with the decoded cache off gives 0;
    - `0` gives the plan main gives, with `CastExpr` and the same EXPLAIN text, and
      `viewMemoFills` 0;
    - an explicit value is used as given, with the warning when it is above the third term.
  - Wrong implementations:
    - (a) `0` read as unlimited;
    - (b) a default that ignores the budget, `min(cap / 4, 2 GiB)` only: the 9.5 GB and 8.5 GB cases
      advertise 2.0 GB that every fill is refused;
    - (c) the third term computed without the margin, which gives 1.5 GB and 0.5 GB in those two
      cases;
    - (d) a subtraction that wraps instead of flooring, which gives a huge budget in the 8.5 GB case;
    - (e) views enabled while the decoded cache is off.
- **T9, fill only on a served block.**
  - The checks: `viewMemoFills` is 0 on the admitting call, 1 on the first hit, and 0 after that.
  - Wrong implementations:
    - (a) a fill on the admitting call;
    - (b) a fill on every call.
- **T10, the registry.**
  - The checks:
    - a per-scan values array whose bytes equal a memo's is not served from it;
    - two all-`''` plain blocks each fill and serve their own memo;
    - after the cache and every batch drop, the registry is empty.
  - Wrong implementations:
    - (a) keyed on the values address: the two empty blocks collide, and one falls back to the
      cast;
    - (b) holding `Arc<StrMemo>`, so entries are never freed;
    - (c) no removal on drop.
- **T11, plan and schema.**
  - The checks: `results_and_types_match_the_unrewritten_plan` and
    `a_null_dictionary_entry_groups_with_null` pass, the restored column is
    `Dictionary(Int32, Utf8)`, and the q13 shape's EXPLAIN text is unchanged.
  - Wrong implementations:
    - (a) `GroupKeyViews` typed `Dictionary`, which `schema_check` refuses;
    - (b) `GroupKeyViews` placed above `NullEntriesAsNullKeys` instead of over it, which T2
      catches.

### Bands

These are the figures for PR 3. Every ratio is B / A. Each figure must be present exactly once and
inside its band.

**The runs.**
- The paired `cpuab` run gives every row except the profile rows. A hot figure is, per statement,
  the median over rounds of the minimum over reps 2 and up.
- The profiled runs give the profile rows (three warm calls, then one profiled call,
  `perf -F 99 -g`, otherwise as `profvm-20261105T0851Z`).

**The prediction inputs:**
- profB cast shares times abq26 B hot walls;
- a plain fraction of SearchPhrase blocks of 0.85 to 1.0;
- a removed fraction of 0.9 to 1.0 on a shared memo and 0.45 to 0.65 on a gather;
- 0.7 to 1.0 of the removed time not moving into the aggregate's intern;
- every SearchPhrase block keeping its views from its first served call until q33's pressure pass.

The arithmetic is in `research.md`, section 6 (alternative D).

| Figure | Band | Miss | Basis |
|---|---|---|---|
| Same-binary stamp, A{4,6}/A{1,7} non-target median | 0.98 to 1.02 | outside 0.98 to 1.02 | `cpuab` stage, #3231 comment 6433600863 |
| Cast removed (profiled): `view_from_dict_values` inclusive, hot-wall weighted, A minus B, per statement | q06 0.046 to 0.054 s; q13 0.021 to 0.025; q14 0.023 to 0.027; q15 0.024 to 0.028; q17 0.070 to 0.082; q18 0.071 to 0.083; q19 0.074 to 0.087 | any statement outside its range | predicted; profneqB-20261105T2001Z cast seconds (#3231 comment 6669915906) times plain fraction 0.85 to 1.0 |
| Cast removed (profiled), sum of the seven | 0.33 to 0.39 s | outside 0.33 to 0.39 s | predicted; same basis |
| Fill cost (profiled): B's `make_view` plus `validate_string_view` frames under `GroupKeyViews` on the profiled call | at most 0.01 s | above 0.01 s | predicted: fills land on the warm calls (decision 4) |
| Hot-sum saving, A minus B | 0.18 to 0.35 s | outside 0.18 to 0.35 s | predicted; research.md section 6, alternative D, from abq26-20261106T0050Z B hot walls (#3231 comment 6674886547) |
| 43-statement hot geomean | 0.9925 to 0.9963 | outside 0.9925 to 0.9963 | predicted; same basis |
| q06 hot wall, REPORT ONLY (owner decision) | reported, expected 0.928 to 0.962 | none: not judged | predicted; its loop hit pattern is not established (ADR-3326:1459 against abneq q13's 0 admissions) |
| q13 hot wall | 0.967 to 0.987 | outside 0.96 to 1.00 | predicted; gather on narrowed batches |
| q14 hot wall | 0.978 to 0.991 | outside 0.97 to 1.00 | predicted; same |
| q15 hot wall | 0.969 to 0.987 | outside 0.96 to 1.00 | predicted; same |
| q17 hot wall | 0.941 to 0.969 | outside 0.93 to 0.98 | predicted; shared memo |
| q18 hot wall | 0.940 to 0.968 | outside 0.93 to 0.98 | predicted; same |
| q19 hot wall | 0.960 to 0.979 | outside 0.95 to 0.99 | predicted; same |
| Every other statement's hot wall, q34 and q35 included | 0.98 to 1.02 | outside 0.98 to 1.02, except a statement under 0.3 s whose server CPU B/A is within 1.03, which is read as noise | predicted 1.00; noise rule from #3326 comment 6605917556; width from docs/adrs/3326-decoded-column-block-cache.md:800 |
| Decoded-cache misses per round, whole loop, median of each arm's four rounds | 0.985 to 1.015 | outside 0.97 to 1.03 | owner decision, #3326 comment 6627886977; predicted 1.00: a fill never evicts (decision 4), and views go first under pressure (decision 7). This row shows that views never cost data |
| Decoded-cache evictions and pressure evictions per round, whole loop | 0.985 to 1.015 each | outside 0.97 to 1.03 | predicted 1.00, same reason; A reads 57,273 pressure evictions at q33 (abneq B2) |
| Data `residentBytes` per statement's recorded call | 0.99 to 1.01 | outside 0.98 to 1.02 | predicted 1.00: views are not in `resident` (decision 3) |
| Data `residentBytes` at the end of the loop | 1.000 to 1.01 | above 1.02 | predicted; A reads 7,999,979,446 to 7,999,995,454 B (abneq, measured 2026-11-05) |
| `viewMemoBytes`, B, end of q19's recorded call | 1.29 to 2.0 GB | below 1.29 GB or above 2.0 GB | predicted; plain SearchPhrase rows times 16 B (inference); the floor is 0.95 of the 1.36 GB low end, so a refused or missing fill on more than about a twentieth of the plain blocks misses here |
| `viewMemoBytes`, B, end of q33's recorded call | reported, expected under 0.1 GB | above 0.5 GB | predicted: the pressure pass releases views first |
| `viewMemoBytes`, A | 0 on every call | any other value | predicted: A has no view memo |
| `viewMemoReleases` per round, B | reported, at least 1 at q33 | 0 in every round | predicted |
| `viewMemoRefusals` per round, B | 0 | above 0 | predicted: the 2.0 GB default holds the 1.36 to 1.60 GB of plain SearchPhrase views, so no fill is refused (decision 3) |
| Process peak resident (`ravel_process_allocator_bytes{stat="resident"}`), median over each arm's round servers, B minus A, REPORT ONLY (owner decision) | reported, expected 0 to +1.6 GB | none: not judged | predicted: the views are resident until q33's pass releases them, and jemalloc returns freed pages only on decay (see "Risks"). A reads 29.05 to 29.76 GB per round server (abneq and abq26 metrics, measured 2026-11-05 and 2026-11-06) |
| Host memory gate, minimum available over the run (`ravel_memory_gate_available_bytes`), B against A | B at least A minus 0.5 GB | B below A minus 0.5 GB | measured 2026-11-06: A read 1.83 GB (abneq) and 1.40 GB (abq26), against a 0.66 GB floor (`ravel_memory_gate_available_floor_bytes`) |
| Host OOM kills, either arm (`sampler/cpuab/dmesg-oom.txt`) | the file is empty | any line: a hard miss, whatever the other rows read | predicted: the one OOM path, see "Risks" |
| `strCellsValidated` per call, q06 and q13 to q19, B minus A | at least 0, at most the cells of the views filled on that call | below 0, or above that bound | predicted: a fill validates once (decision 6) |
| Every statement's answer | equal to A's, except q18 and q25 | any other difference | q18 and q25 differ between arms on main, #3231 comment 6674886547 |
| Errors | none | any | predicted |

The peak resident row is report only. An absolute ceiling cannot work here: A's round servers
already peak at 29.05 to 29.76 GB, because the fetch cache and q33's 10.09 GB aggregate share the
process. The gate row and the OOM row are the memory gates.

**How to read a miss.**
- **The decision rows** are saving, geomean, misses per round, the host gate and OOM. The profile
  and `viewMemoBytes` rows say whether the mechanism did what this amendment claims. The peak and
  q06 rows are reported, not judged.
- **Misses or evictions above 1.015** mean the views cost data entries: a fill, a held view memo,
  or a host-gate pass at q33 that freed views the host had not yet seen returned (see "Risks").
  Look first at q33's `pressureFreedBytes` against A's, then at T5's reservation path.
- **A saving under 0.18 s: check `viewMemoRefusals` and q19's `viewMemoBytes` first.** A refused
  or missing fill leaves blocks without views, and the cast runs on them as on main.
- **A saving under 0.18 s with no refusals and the profile rows inside their bands** means removed cast time moved
  into intern or into the gather. Look first at q17's intern share in B's profile.
- **If q06 never fills in the loop**, the saving and geomean move to 0.15 to 0.29 s and 0.9942 to
  0.9972. Judge then against those, and record why.
- None of these bands has had a miss check.

### Not established

- **The plain fraction of SearchPhrase blocks.** It sets the view bytes, 1.36 to 1.60 GB.
- **q06's hit pattern in the loop.** Two readings conflict:
  - abneq's recorded q06 call misses and admits all 13,141 SearchPhrase blocks in every round
    (as ADR-3326:1459 says of abe2a);
  - yet q13 hits SearchPhrase with 0 admissions at the same residentBytes.

  The recorded call is probably rep 1: q34's JSON carries 356.9 MB of S3 GETs, and only its rep 1
  shows object-store CPU. That reading conflicts in turn with q34 hitting every URL block after
  q33 reports 0.43 GB resident.
- **Intern migration.** How much of the removed cast time moves into the aggregate's intern. q13's
  intern share is 45% (profB).
- **The fill's own cost**, and whether `take` costs less per row than `append_view_unchecked`.
- **Freed bytes at q33.** Whether jemalloc returns released view bytes quickly enough to keep the
  host gate's reading where A's is. The evictor's waiver counts freed bytes, not the host reading
  (`ravel-memory/src/lib.rs:160-166`).
- **The URL and MobilePhoneModel plain-page fractions.** They are taken as near 0 from `dict_key`
  frames, not counted.

### Risks

- **The one OOM path is host RSS, not the ledger.**
  - The ledger can never exceed its limit: views take a best-effort reservation that keeps the
    margin (decision 4), and they are released first under pressure (decision 7).
  - The host is the tight part. A's round servers peak at 29.05 to 29.76 GB with 1.40 to 1.83 GB
    available (measured, abneq and abq26).
  - jemalloc returns freed pages to the host only on decay. So the view bytes released at q33 may
    still be resident while q33's aggregate grows, and B can peak at A plus up to 1.6 GB, the view
    bytes (inference).
  - The gate row and the OOM row catch this.
- **The host-gate shortfall can make B evict more data than A.**
  - On a gate refusal the evictor is asked for `floor - available + n`, or the ledger shortfall if
    larger (`crates/ravel-memory/src/lib.rs:374-379`).
  - Releasing views lowers the ledger at once, but the host reading moves only when jemalloc
    returns the pages and the sampler reads again.
  - If RSS lags, the next refusal at q33 sees the same low `available`. Views are already gone, so
    it frees data, and B evicts more data than A (inference).
  - The misses-per-round row detects this.
- **Production differs from the benchmark.**
  - In production a concurrent query can hold a views clone while a pressure pass runs. That view
    memo reads held and is skipped (decision 7), so the pass frees less from views and more from
    data than the sequential benchmark shows.
  - The `cpuab` loop runs one statement at a time and does not exercise this.

### Owner decisions recorded

- The views are charged on a view budget of their own, outside the data cap, and released first
  under memory pressure (alternative D). The capped charge is rejected; see "Alternatives
  considered".
- The view budget is on by default: `min(cap / 4, 2 GiB, budget - cap - admission_margin)`,
  floored at 0, and 0 while the decoded cache is off (decision 3).
- The peak-resident row and the q06 row are report only. The host gate row, the OOM row and the
  misses-per-round row gate.
- Dictionary-block views (URL, q34 and q35) are left to a later amendment, once entries per memo are
  counted (`ValuesLayout::len`).

**Note (2026-11-08): view memo dropped.** The GROUP BY view memo (PR #3966, merge bda687b28) was
reverted after its paired run (abvm-20261108T1756Z, comment 6725892455) missed both decision rows:
hot-sum saving -0.181 s against 0.18-0.35 s, 43-statement hot geomean B/A 1.0036 against
0.9925-0.9963. The investigation (comment 6726313254) measured a plain-page fraction of 0.634 for
SearchPhrase, a gather on narrowed batches that costs what the cast it replaces costs, and the
removed cast CPU reappearing in the aggregate's hash probe, so no budget, lifetime or fill timing
of this mechanism reaches the bands. A wall-time lever on q17 to q19 has to act on the probe, which
is 5 to 10 times the cast. The code is in git history at 0468e647f for reference.

## Amendment (2026-11-09): one pressure evictor covers the decoded cache and the catalog's decoded caches (issue #4015)

<!-- amendment-applies: sections="4. Entries are charged to the shared memory budget and give way to queries" pointer="pressure-evictor amendment" -->
<!-- amendment-supersedes: phrase="which does not exist today" pointer="pressure-evictor amendment" -->
<!-- amendment-supersedes: phrase="is not wired in the server" pointer="pressure-evictor amendment" -->

Decision 4 registered the decoded column-block cache as the process
budget's only evictor, and only when the cache was on. The catalog's part
and postings caches gave memory back only to the catalog's own refused
decode, through `DecodedCaches::evict_until_fits`. A SQL scan, a fetcher or
a live reader refused by the budget therefore failed while the catalog's
caches still held memory that eviction could have returned.

`MemoryBudget` takes one evictor. The server now registers one pressure
evictor (`services/ravel-server/src/pressure_evictor.rs`) whenever the
process budget is bounded, in every mode, whether or not the decoded cache
is on. When the decoded cache is on with an unlimited budget, the cache
block registers the same evictor, so its entries keep giving way as they
did before.

- **Order.** On a refusal the evictor asks the decoded cache first, for
  the shortfall plus the admission margin, exactly as decision 4 and the
  evictor-slack amendment describe. It then asks the catalog's decoded
  caches for whatever the decoded cache did not free, least-recently-used
  across every tenant of both caches (`Catalog::evict_decoded_for_pressure`).
  The evictor is registered with slack 0 and adds the margin inside its
  call to the decoded cache, so the catalog is asked for the shortfall
  alone, never the margin. With no decoded cache attached, the catalog is
  asked for the whole shortfall.
- **Causes.** Both exhaustion causes run it: an accounted refusal and a
  host-memory gate refusal (ADR-2633). The decoded cache keeps its own rule
  for each cause.
- **The catalog's own retry stays.** A refused catalog decode still runs
  `evict_until_fits` and retries once, in addition to the budget's evictor.
  Its eviction-skip test is unchanged.
- **What the catalog counts.** The catalog's pressure pass takes only
  entries no reader holds, as the decoded cache's does. An entry a resolve
  still holds an `Arc` to stays cached and its bytes count for nothing,
  because removing it would not release its reservation. Each entry the
  pass drops is released at once, its reservation bytes count as freed,
  and it is counted in `Catalog::decoded_cache_memory_evictions`; a held
  entry it skips is not counted. This matters most for a host-memory gate
  refusal, which the budget admits on the ledger alone once the evictor
  reports the gate's shortfall freed: counting a held entry's bytes would
  admit it with no byte returned and the host still below the floor. The
  catalog's own `evict_until_fits` retry keeps dropping held entries, as
  ADR-1702 decision 6 describes.
- **The catalog's pass has a ceiling.** Before it drops anything, the
  catalog's pressure pass sums the reservation bytes of every entry no
  reader holds, under both caches' locks, and when the shortfall it is
  asked for exceeds that sum it drops nothing and reports 0. A host-memory
  gate shortfall is `floor - available + n`, which can be gigabytes while
  the caches hold megabytes; without the ceiling every refusal in a
  gate-closed window would empty every tenant's decoded parts and postings
  for a refusal that stands anyway. This is the same rule
  `Catalog::reserve_decoded` applies to its own pass, which it skips for a
  decode that could not fit with the caches empty. The ceiling is
  inclusive: a shortfall equal to the sum drops every unheld entry. A
  shortfall above every cached entry's reservation bytes, held entries
  included, is refused before the pass takes either lock, from a total each
  cache keeps in step under its own lock. That is the gate-closed case, and
  without the check every refusal in the window would lock both caches and
  walk every entry to free nothing, holding off each resolve's cache reads
  and inserts. Any other shortfall gets the exact test under the locks, and
  the candidates are sorted only once it passes. The pass holds both
  caches' locks throughout and walks only the unheld entries present when
  it started, least-recently-used first, each at most once, so a resolve
  inserting concurrently cannot lengthen it; the dropped values are
  released after the locks are.
- **The counter.** `ravel_catalog_decoded_cache_memory_evictions_total`
  now moves for the pressure evictor's refusals of either cause and from
  any consumer, as well as for the catalog's own retry. Its HELP text says
  so, and ADR-1170's pressure-evictor counter amendment supersedes the
  sentences there that said it moves only for a catalog decode and never
  on a host-memory gate refusal.

No metric family is added. The tests that pin this are, in
`services/ravel-server/src/pressure_evictor.rs`,
`with_no_decoded_cache_a_refused_reservation_evicts_the_catalog_cache`,
`a_host_memory_refusal_evicts_the_catalog_cache`,
`an_attached_decoded_cache_is_asked_before_the_catalog` and
`a_second_install_on_one_budget_is_refused`; in
`crates/ravel-catalog/src/catalog.rs`,
`evict_for_pressure_frees_lru_entries_until_want_is_covered`,
`a_held_entry_frees_nothing_for_a_host_memory_refusal`,
`a_held_entry_frees_nothing_for_an_accounted_refusal` and
`a_pressure_pass_skips_a_held_entry_and_takes_the_next_unheld_one`; in
`crates/ravel-catalog/src/cache.rs`,
`a_pressure_shortfall_beyond_every_unheld_entry_evicts_nothing`,
`a_pressure_shortfall_equal_to_the_unheld_entries_evicts_them_all`,
`a_pressure_pass_evicts_only_the_entries_present_when_it_starts` and
`a_pressure_shortfall_beyond_every_cached_entry_takes_no_lock`; and in
`services/ravel-server/tests/catalog_memory_budget_e2e.rs`,
`the_fetch_gauge_counts_the_catalogs_held_decodes`, which pins the
counter's HELP text.

## Amendment (2026-12-25): a limited scan that skips its plans is not served either

<!-- amendment-applies: sections="Amendment (2026-10-31): LIKE-deferred columns are served only when the scan fits the cache" pointer="limited-scan amendment" -->

Refs: #5467.

This is the limited-scan amendment: a scan whose limit is below the rows of
its sub-bound segments leaves them unplanned with fewer of them than
partitions (ADR-2677, limited-scan amendment), and serve-if-fits is withheld
from it as from any other scan for which `skips_sub_bound_plans` is true
(`a_limited_scan_that_skips_sub_bound_plans_is_withheld` in
`crates/ravel-sql/src/logs_scan/plan.rs`).
