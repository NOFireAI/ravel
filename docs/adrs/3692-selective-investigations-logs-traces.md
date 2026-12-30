# ADR-3692: selective investigations across logs and traces, routed before payloads are fetched

Status: Proposed. Issue: #3692 (epic). Stage 1 measured 2026-11-07; the
leaf switch stayed off (Stage 1 amendment) until 2026-11-14, when it
turned on by default (leaf-default amendment).
Date: 2026-11-02
Builds on: ADR-2707 (exact-key index: decisions 4, 5 and 7 and the leaf
build switch amendment), ADR-0849 (snapshot-bound index plane, sections 1
to 3), ADR-0063 (multi-part fold, sealing policy), ADR-2983 (predicate
transfer across signal joins), ADR-2904 (cross-signal SQL statements),
ADR-1199 (bounded query I/O accounting), ADR-2677 (decision 6, the TopK
threshold filter). Amends ADR-2707 (decision 4's tail build and the leaf
build switch amendment; decision 5's ceiling remainder and `P_max`
constants; the spans probe's first read) and nothing in ADR-2983 (its
Stages 0 and 1 are delivered here, its Stage 2 stays gated as written).
Changes no persistent format: the `.kidx` leaf, HEAD field 8, the KEY_IDX
section and the object key layout are read and written as
docs/catalog-and-mvcc.md "Per-part key-index leaves" specifies. The Flight
slice ticket gains a version (12) for the key-set section; versions 8 to
11 are unchanged.

Amends: ADR-2707 (decision 4's tail build, decision 5's ceiling remainder and `P_max`, the leaf build switch amendment, the spans probe's first read), ADR-2983 (the set arm of the receiving scans), ADR-3694 (the leaf switch is on by default)
Amended-by: ADR-3939

## Context

A selective investigation is a query whose answer is a few rows out of a
large retained set: one trace by id, the logs that carry a rare request
id or a rare substring, the failing traces of one service in one hour and
the logs correlated to them. On main today the first tier of the
exact-key index is written into every logs and spans object (ADR-2707
decisions 2 and 3), the second tier is built per snapshot part behind a
switch that is off by default (decision 4 and the leaf build switch
amendment), and the read paths probe the first tier only (T10 #2761, T11
#2762). The consequence is measured: a folded tenant costs what an
unfolded one costs, request for request, and a lookup over a month of
retention probes every object in the month.

### Stage 0: the measured baseline

The baseline for this epic is the T12 Stage 1 measurement of ADR-2707
(#2763 comment 6276877460, 2026-10-19; one c6a.4xlarge, same-region S3,
main 1b4d29809; every call's `stats` at
`s3://ravel-clickbench-5b7101/reports/t12-2763/out/calls.jsonl`), read
again against what has landed since. It is the only per-phase profile of
these journeys on real object storage, and this ADR is aimed by it rather
than by a report. Two things have changed since it was taken and are
stated beside each figure: #3117 (the logs probe now gates on the 512 KiB
block-range threshold, landed 2026-10-21, reproduced in process and not
re-measured on the lane) and #3116 (the `keyIndex` phase now reports
decompressed bytes). The harness that produced T12 (`gen_spans.py`,
`run.sh`, `measure.py`, pinned by digest in #2763 comment 6261119071) is
not in the repository; the first task of this epic puts an equivalent
under `benchmarks/`, so the refresh and every later run are reproducible
from the tree.

| Journey | Figure on main 1b4d29809 | Phase that dominates | Source |
|---|---|---|---|
| spans trace lookup, 1 h window, cold, folded tenant (828 objects, 24 to 40 candidates) | median 0.73 s; 2.70 MB wire; per candidate object: one 65,536 B read in `probe`, 2 GETs in `keyIndex`, then 1 scan GET of 180 KB | `probe`: 24 x 64 KiB = 1.57 MB of 2.70 MB, the first read sized by a constant instead of the footer (#3118) | #2763 comment 6276877460 |
| spans trace lookup, no time range, same tenant (one covering part) | 2,429 data GETs (probe 828, keyIndex 1,600, scan 1), 55.7 MB, 2.7 s folded, 4.5 s unfolded; 827 of 828 objects pruned | `probe` and `keyIndex`: 3 GETs per object because no query reads the part's leaf, so one covering part is probed object by object (#3121) | #2763 comment 6276877460 |
| spans trace lookup, 1 h, warm | 0 data GETs, 1 resolve GET, 0.07 to 0.08 s | none | #2763 comment 6276877460 |
| q20 (`UserID = <one value>` over 398 `hits` objects), cold, unfolded | 1,013 GETs, 907 MB wire, 2.2 s median: resolve 1, plan 320 (83 MB), keyIndex 636 (1.05 MB), scan 56 (823 MB); 317 of 398 objects pruned, 81 survivors read nearly whole | `scan`: 80 objects at or under the whole-object bound were never probed (#3117, fixed 2026-10-21 in process, not re-measured on the lane) | #2763 comment 6276877460 |
| q20, cold, folded | identical to unfolded, 1,013 GETs, 907 MB | by construction: the tier-2 leaf is built and never read (#3121) | #2763 comment 6276877460 |
| spans lookup without a range, month-scale tenant (744 hour-ranged parts) and past `P_max` (2,160 parts) | not measured: a bulk load lands every span in one ingest hour and one part | unknown; the lane cannot produce hour-ranged parts | docs/adrs/2707-exact-key-index-for-spans-and-logs.md:1151 |
| `spans JOIN logs ON trace_id`, build side of 1, k/10, k and 10k traces | not measured: no join baseline exists in this repository | unknown | docs/adrs/2983-predicate-transfer-across-signal-joins.md:304 |
| rare substring over a log body | block survival on LogHub corpora (HDFS, BGL, SSH, Apache): an exact per-block trigram set keeps 1,363 of 1,365 HDFS blocks for a block id; template encoding 0.73 to 0.75 on Apache and SSH, 13 to 16 % on HDFS and BGL | the needle is an id, so every block holds its grams | #2977 comment 6221085174 |

The bottleneck this ADR attacks is the request count of a selective
lookup on a folded tenant: 3 GETs per candidate object on spans and about
1.6 on logs, against the 2 GETs per covering part ADR-2707 decision 5
specifies, plus the whole-object reads of every object a probe never
reached. The number it moves is the folded no-range spans lookup (2,429
GETs, 55.7 MB) and the folded q20 (1,013 GETs, 907 MB), each to the band
ADR-2707's acceptance table already pre-registers for them (2 GETs per
covering part plus the blocks read; under 40 GETs and 20 MB). The
journeys with no baseline (month-scale, past `P_max`, the join, the
correlated journey, the scaling arms) get one in this epic's first wave,
before any code that depends on them is measured against it.

### What exists on main, and what does not

Read from the tree at 50c104c4e on 2026-11-02.

- The leaf probe exists and nothing production calls it.
  `Catalog::probe_key_index_leaf`
  (crates/ravel-catalog/src/snapshot_format/kidx.rs:1134) validates the
  ref copies, the part binding and the tenant and signal, and reads the
  store directly: it takes no `QueryAccounting`, no access intent, no read
  cache and no memory reservation, and its only callers are tests
  (crates/ravel-catalog/src/fold.rs:12031, kidx/tests.rs:295).
- A query cannot get from a leaf match back to a segment. The resolve
  keeps the decoded parts and their `blake3` in `SnapshotWindow`
  (crates/ravel-catalog/src/snapshot_resolve.rs:72) but drops the
  `SnapshotPartRef`s and so field 8's `key_index` refs; `extract_into`
  (snapshot_resolve.rs:115) flattens entries into `SegmentRef`s
  (crates/ravel-catalog/src/snapshot.rs:40) that carry no part identity
  and no entry ordinal. A leaf answers in `(entry ordinal, block set)`.
- `P_max` and `L_point` exist only in ADR-2707's prose
  (docs/adrs/2707-exact-key-index-for-spans-and-logs.md:534); an
  unfiltered search of the crates finds no constant and no test.
- The decoder bounds a bucket frame's declared `uncompressed_len` at the
  256 MiB body ceiling before the zstd buffer is allocated
  (kidx.rs:930) but bounds neither `entry_count` nor the decoded size:
  a one-byte block delta decodes to a `u32`, so a frame at the ceiling can
  decode to about 1 GiB of `Vec<u32>` (the #3024 carry-over).
- The leaf build reads KEY_IDX sections of either RLOG version
  (`decode_key_idx` discards the version, crates/ravel-codec/src/key_idx.rs:1112;
  `section_resolves_like_the_reader` is called only on the tier-1 path,
  crates/ravel-logseg/src/key_index.rs:317), so a leaf can index a version
  1 section the tier-1 probe would decline (the #3039 carry-over on #3024).
- The spans fetcher's first read is `DEFAULT_TRACE_PROBE_BYTES` = 64 KiB
  charged to `probe` (crates/ravel-query/src/span_fetcher.rs:151, :891);
  tier 1 runs only when the caller passed no block set (:983); both
  production callers pass `None` (crates/ravel-sql/src/spans_scan.rs:715,
  :794). Passing `Some(set)` already turns tier 1 off and reads the runs
  of `set` intersected with the SKIP_IDX candidates (:1032).
- The logs keyed plan probes one object at a time above the 512 KiB
  threshold on both routes (crates/ravel-query/src/log_fetcher.rs:2485,
  :2589; crates/ravel-sql/src/logs_scan/plan.rs:535) and copies the
  caller's access intent (log_fetcher.rs:2596; the #3121 comment is
  answered by `the_key_probe_admits_under_the_callers_intent`).
- `LogQuery.key_equals` arms are ANDed and an absent arm drops the object
  (log_fetcher.rs:200), so a key set cannot be spelled as several
  `KeyEquals`; `SpansPushdown.trace_id` holds one id and a disjunction is
  refused (crates/ravel-sql/src/spans_pushdown.rs:61, :110); the planner
  rewrites `=` and `!=` only (crates/ravel-sql/src/trace_id_planner.rs:54);
  `Expr::InList` on a declared column becomes a numeric envelope only
  (crates/ravel-sql/src/logs_pushdown.rs:613). The slice ticket's key
  section is version 11 (crates/ravel-sql/src/flight_ticket.rs:426).
- The logs scan receives DataFusion's join filters at
  `handle_child_pushdown_result` (crates/ravel-sql/src/logs_scan/mod.rs:3002)
  and keeps only a `ts`-leading `DynamicFilterPhysicalExpr` as a TopK
  threshold (ADR-2677 decision 6); the spans scan has no hook
  (crates/ravel-sql/src/spans_scan.rs:416). Nothing named
  `objectsPrunedByTransfer` exists.
- `TenantDelegatingPool::grow` charges all three budgets unconditionally
  and trips `CeilingBreach`, which `PinnedStream::poll_next` turns into the
  typed memory error at the next poll
  (crates/ravel-sql/src/memory.rs:117, :1741;
  crates/ravel-sql/src/executor.rs:5656). The host gate is bypassed on the
  same path (`reserve_unchecked`, crates/ravel-memory/src/lib.rs:490). This
  is #1370 as it stands: an overshoot is detected after the fact and
  bounded by one poll, not prevented.
- Parts are hour-ranged and seal only at an hour boundary once
  `snapshot_part_max_entries` (250,000) would be crossed
  (crates/ravel-catalog/src/fold.rs:855; ADR-0063 "Sealing policy"); a
  sealed part is carried by reference and never re-encoded; the tail part
  is re-encoded by every fold that advances the watermark, and a tenant
  under the cap is one tail part for good.
- Per-query `stats` already carries `phases[]` with the `keyIndex` phase,
  `pruning.segmentsPrunedByKeyIndex` and `blocksPrunedByKeyIndex`,
  `signals[]` per table, and the `io` block of ADR-1199 T1
  (crates/ravel-sql/src/stats_json.rs:37, :121, :145;
  services/ravel-server/src/sql.rs:311); `GET /api/traces/<id>` runs
  through the same executor and returns the same object
  (services/ravel-server/src/traces.rs).

## Decision

```mermaid
flowchart LR
  Q["lookup: field = value,<br/>or field IN (k values)"] --> R["resolve (pinned HEAD):<br/>parts + field 8 refs,<br/>segment -> (part, ordinal)"]
  R --> T2["tier 2 router (decision 2)<br/>per covered part, in the one slice:<br/>GET 1 prefix, GET 2 bucket(s)<br/>under L_max = 2,048, P_max = 1,024<br/>(key-set ceiling amendment)"]
  T2 -->|"absent"| D["segments dropped<br/>(segmentsPrunedByKeyIndex)"]
  T2 -->|"matches"| B["segments with block sets<br/>-> block reads only"]
  T2 -->|"uncovered entry, no leaf,<br/>rejected leaf, over the ceiling,<br/>reservation refused, unsealed tail"| T1["tier 1 per object:<br/>footer, KEY_IDX prefix, bucket(s)"]
  T1 -->|"absent"| D
  T1 -->|"present"| B
  T1 -->|"declined"| S["today's plan or scan<br/>for that object"]
  B --> X["exact residual:<br/>row check, DataFusion filter,<br/>erasure, join re-check"]
  S --> X
```

### 1. The resolve keeps what a leaf match needs: part identity, leaf refs and entry ordinals

The pinned snapshot a statement resolves (ADR-2904 decision 2: one
snapshot per signal, read once) is what every pruning result binds to.
Today it cannot be, because the resolve drops the two facts a leaf answer
is expressed in. This decision adds them to the in-memory snapshot and
changes no stored byte.

- `SnapshotWindow` keeps, per covering part and in part order, the
  `SnapshotPartRef`'s `key_index` refs, the part's `blake3`, its
  `entry_count` and its `watermark_hour`, beside the decoded entries it
  already holds. The refs are read from the same HEAD GET the resolve
  already issues and are charged where the decoded part is charged.
- The per-segment part origin is a sibling of `Snapshot`, not a field on
  `SegmentRef`: `SegmentRef` and `Snapshot` are built by full field
  literal at 248 sites in 83 files outside ravel-catalog (snapshot.rs:156
  records this constraint, and it is why ADR-0073's origin became the
  parallel `SegmentOrigins` vector rather than a field). Decision 1 takes
  the same form: `SnapshotParts { parts: Vec<SnapshotPartHandle>, origin:
  Vec<Option<SegmentPartOrigin>> }`, returned by a new
  `Catalog::resolve_pruned_with_parts` as a third value beside the
  `Snapshot` and `SegmentOrigins` that `resolve_pruned_with_admission`
  returns today. The existing method keeps its two-value signature and
  every caller (ravel-sql's executor, ravel-server's exemplars) stays as
  it is, the way `resolve_pruned_with_generations` was added rather than
  widening a return (catalog.rs:2465); the providers that run the router
  switch to the new method in T4 and T5, whose crate scope includes
  ravel-sql. `origin[i]` is the `(part index, part-local entry ordinal)` of
  `segments[i]` (ADR-0849 section 1, the ordinal the leaf's
  `entry_ordinal` names) and `None` for a `Recent` or `TokenResolved`
  segment (snapshot.rs:166), which is never covered. A
  `SnapshotPartHandle` holds the part's `blake3`, `entry_count`,
  `watermark_hour` and `key_index` refs.
- A segment's `(part, ordinal)` is the only way a leaf match is turned
  into a data object key; the router never reads a part object or HEAD
  again, so a HEAD that moved after the resolve cannot change which
  segments a leaf prunes. The providers that run the router (decisions 3
  and 4) receive `SnapshotParts` the way they receive `SegmentOrigins`
  today, so no `ravel-sql` construction site changes shape.
- The binding check the reader runs (docs/catalog-and-mvcc.md "Binding
  and coverage": header `part_blake3` against the resolved ref, tenant and
  signal as a breach) is unchanged; the part hash it compares against is
  the pinned one.

### 2. One tier-2 router in ravel-query, shared by spans and logs

A new module `crates/ravel-query/src/key_index_route.rs` holds the one
implementation of ADR-2707 decision 5's tier-2 procedure. Both read paths
call it with the same inputs and consume the same answer; neither keeps a
private copy of the ceiling, the slice selection or the fallback rules.

**Input.** The pinned snapshot (decision 1), the signal, the tenant hash,
one `KeySet` (`field`, `key_type`, 1 to k sorted distinct `key8`s with
their full values for the residual; k = 1,024, ADR-2983 decision 5), the
statement's `PhaseAccounting` (the `keyIndex` handle, carrying the
caller's access intent), the read cache the fetcher uses for ranged
extents, and a memory reservation handle (the statement's pool through its
fallible path for SQL; the server's `MemoryBudget::try_reserve` for
`GET /api/traces/<id>`).

**Output.** For every part-sourced segment of the snapshot, one of:
`Pruned` (the index proved every key absent), `Blocks(set)` (the key set's
union of block sets for that segment, to read instead of the object's
SKIP_IDX candidates), or `Uncovered` (tier 1 decides). Plus the figures of
decision 7.

**Procedure**, per ADR-2707 decision 5 and the normative Reader in
docs/catalog-and-mvcc.md, with these choices fixed here:

- Covering parts are the window's parts; a lookup with no time bound
  covers every part. Parts are admitted in descending `entry_count`, ties
  by descending `watermark_hour`, until admitting the next part's worst
  case would exceed `L_max` = 2,048 leaf GETs for the statement or the
  admitted count would exceed `P_max` = 1,024 parts (key-set ceiling amendment:
  the ceiling now scales with the key set, and each part is also tested
  against its tier-1 cost). Both are constants in
  `ravel_catalog::snapshot_format::kidx` (`KEY_INDEX_LEAF_GET_CEILING`,
  `KEY_INDEX_MAX_PROBED_PARTS`), asserted by root validation's shape lint
  as ADR-0849 section 2's part-bound point root amendment requires, and
  named by the tests that pin them. The order puts the parts with the most
  segments inside the ceiling, since a leaf GET pair prunes a part's whole
  segment list at once.
- Per admitted part, per key: `select_key_index_slice` picks the slice;
  GET 1 is `[0, prefix_len)` of that slice, issued once per (part, slice)
  the key set touches; the directory then names the buckets the keys fall
  in. GET 2 reads each distinct non-empty bucket when the key set touches
  at most `B_run` = 64 of them in that leaf. Above `B_run`, the router
  sorts the touched buckets by body offset and reads them as at most
  `B_run` ranged GETs, bridging the smallest gaps between buckets until
  the run count fits (the `bound_runs` shape the metrics path uses);
  bridged gap bytes are read and discarded. It takes that read only when
  the bridged bytes are at most `entry_count x T1_BYTES` for the part,
  with `T1_BYTES` = 11 KiB the predicted per-object cost of the tier-1
  probe the part's segments would otherwise pay (decision 3's figure for
  an absent object: the 8 KiB footer suffix, about 1 KB of prefix and
  about 2 KB of bucket); otherwise the part is `Uncovered` for this
  statement and no
  further leaf byte is read. A leaf body is the whole part's key set
  (about 240 MB for the T12 spans part), so tier 2 has no whole-body
  escape of the kind decision 6 gives tier 1 over a 2 to 6 % section;
  the bridged read is its bounded equivalent. `B_run` and `T1_BYTES` are
  predicted and confirmed or changed by the Stage 1 amendment. A bucket
  the directory says is empty costs no GET. Empty-bucket and
  distinct-bucket counts are known after GET 1, so the per-part GET count
  admitted against `L_max` is the worst case `1 + min(k, 2^bucket_bits,
  B_run)` before GET 1 and the exact count after it; the difference is
  returned to the budget.
- Before a bucket frame is decoded, the router reserves its decoded bound
  through the memory handle and decodes only when the reservation holds.
  The bound is `8 x uncompressed_len + 64` bytes per frame, derived from
  the frame grammar (an entry is at least 10 bytes on the wire and at most
  40 bytes plus a `Vec<u32>` whose length is at most the entry's delta
  bytes); `decode_frame` enforces the same arithmetic before it allocates
  (`entry_count <= uncompressed_len / 10`, the running sum of
  `block_count` at most the bytes remaining), so a frame whose header
  claims more is `Corrupted` before any buffer exists. A refused
  reservation marks the part `Uncovered` and counts it; it never fails the
  statement and never sends the part to a whole scan.
- Reads go through `Catalog::probe_key_index_leaf_with`, a new entry that
  keeps `probe_key_index_leaf`'s tenant and signal breach handling
  (`CatalogError::FieldMismatch`, `ravel_catalog_isolation_breach_total`)
  and takes the reader closure the ranged variant already accepts, so the
  bytes move through the fetcher's cached ranged read under the `keyIndex`
  phase with the caller's intent. The direct-store `probe_key_index_leaf`
  stays for the inspector and tests. A leaf is immutable and content
  addressed, so its extents are cacheable like a data object's; a warm
  lookup issues no leaf GET.
- Answers map through decision 1: `Matches` gives `Blocks(set)` to each
  named ordinal's segment (the union over the key set's matches for that
  ordinal) and `Pruned` to every other covered ordinal of the part;
  `Absent` gives `Pruned` to every covered ordinal; the header's
  `uncovered_entry_ordinals` are `Uncovered`; a `Rejected` leaf
  (`Corrupted`, `UnsupportedVersion`, `PartBindingMismatch`,
  `RequestMismatch`, `Read`) makes the whole part `Uncovered` for the
  field, with a warn log naming the leaf key and the reason and a counter
  (decision 7). A `FieldMismatch` fails the statement as it does today.
- Parts beyond the ceiling, parts without a leaf for the field, the
  unsealed tail and every `Recent` or `TokenResolved` segment are
  `Uncovered`. This amends ADR-2707 decision 5's remainder rule: an
  uncovered segment of a part the ceiling left unprobed goes to tier 1
  like every other uncovered segment, not to a scan. Tier 1 costs at most
  the footer read, one prefix and the buckets per object and drops an
  absent object without a block read; a scan reads blocks. Both are
  per-object, so the ceiling's purpose, bounding leaf GETs, is unchanged,
  and the P_max acceptance row is restated below.
- A `KeySet` with one key is the equality case. The router is the only
  tier-2 code path for both.

### 3. Spans: the router runs before the per-object path, and the first read is the footer

- `SpansTableProvider::pruned_segments`
  (crates/ravel-sql/src/spans_provider.rs:272) prunes by `ts` as today,
  then, when the pushdown holds a trace key or key set, runs the router
  over the pinned snapshot. `Pruned` segments leave the list. The scan
  passes each surviving segment's `Blocks(set)` as the `blocks` argument
  of `fetch_accounted_in_blocks` and
  `fetch_accounted_columnar_in_blocks` (span_fetcher.rs:675, :757), which
  already turns tier 1 off and reads `set` intersected with the SKIP_IDX
  candidates (:1032). `Uncovered` passes `None` and takes tier 1. The
  columnar path's row-path fallback (spans_scan.rs:777) carries the same
  block sets.
- `GET /api/traces/<trace_id>` and MCP `ravel_get_trace` run the same
  provider (services/ravel-server/src/traces.rs), so they get tier 2 with
  no change of their own; the reachability test of decision 9 drives this
  endpoint.
- The first read of `ranged_trace_scan` (span_fetcher.rs:891) is sized
  for the footer, not by `DEFAULT_TRACE_PROBE_BYTES`: a suffix of
  `min(len, KEY_INDEX_FOOTER_SUFFIX_LEN)` = 8 KiB, the length the fold
  already uses for the same footer (fold.rs:1104), chased once when the
  footer is longer. It stays in the `probe` phase, because it is the tail
  probe and not an index read; ADR-2707 decision 7 keeps `keyIndex` for
  leaf and section reads and nothing else. Today the 64 KiB probe was
  sized to cover the footer, SKIP_IDX and BLOOM in one request
  (span_fetcher.rs:147), SKIP_IDX is read unconditionally from it
  (:924), and the tier-1 probe runs only when SKIP_IDX left a candidate
  (:983). With a trace key the order changes: footer, then the KEY_IDX
  prefix and bucket, and SKIP_IDX only for an object the key is present
  in (to intersect the key's block set with the window's blocks, as the
  fetcher does today at :1032), BLOOM only when the statement has
  predicates. An object the key is absent from costs three GETs (footer,
  prefix, bucket; about 11 KB) when its footer fits the 8 KiB suffix (the
  #3702 amendment states the condition) and is dropped without reading SKIP_IDX;
  a holder costs those three plus SKIP_IDX and its block runs, and BLOOM
  with predicates. The cost of the reorder is on an object whose SKIP_IDX
  would have dropped it for free (no block in the window): it now pays
  the prefix and bucket, two small GETs, before being dropped; on the T12
  lane SKIP_IDX kept a candidate in every probed object, and the Stage 1
  run reports the count of objects dropped by SKIP_IDX after a present
  key so the trade is measured. This restates #3118's ask: bytes per
  absent candidate object move from about 66 KB to about 11 KB at the
  same three requests, and a tier-2-covered holder costs the footer,
  SKIP_IDX and its block runs. The ADR-2707 T12 acceptance amendment's
  spans bands are restated below.
- Shard routing (ADR-2707 decision 5, deferred by the spans routing
  deferral amendment, #3034) stays deferred: the lookup is exact without
  it, and with tier 2 its remaining benefit is the tier-1 probes on the
  unsealed tail's other-shard objects. It is dispatched in this epic only
  on the trigger in the Plan, and only on the proof #3034 asks for.

### 4. Logs: the router runs once per scan, before the per-segment loop

- `compute_plan_counts` (crates/ravel-sql/src/logs_scan/plan.rs:506)
  runs the router once over the scan's pinned snapshot when `LogQuery`
  carries a key or key set, before its per-segment loop. `Pruned`
  segments are removed from the scan's list and never opened, whatever
  their size: the 512 KiB block-range threshold (the #3117 amendment)
  gates the per-object tier-1 probe, not a tier-2 answer that cost the
  object nothing. `Blocks(set)` segments go to `plan_segment_keyed` with
  the set already known, which skips the prefix and bucket reads and
  restricts the plan to `set` above the whole-object bound (at or under
  it the object is read whole, as today). `Uncovered` segments take
  today's tier-1 routes unchanged (log_fetcher.rs:2485, :2589).
- The fold's leaf build skips a version 1 RLOG KEY_IDX section and lists
  the entry uncovered (fold.rs:1398 and
  crates/ravel-catalog/src/key_index_rebuild.rs:597 both go through
  `read_entry_key_index_counted`, which gains the
  `section_resolves_like_the_reader` check the tier-1 probe applies).
  The leaf header has no field that could carry the section version, so
  the reader cannot make this distinction; the writer must. The leaf
  switch has been off by default since it shipped, so no leaf in a
  deployment that kept the default holds a version 1 entry (retired by the
  leaf format version 2 amendment: the rebuild writes leaves whatever the
  switch, so a default deployment can hold such a leaf; the leaf header
  now carries format version 2, logs reject version 1, and the rebuild
  replaces those refs); a deployment
  that turned it on before this change repairs with `catalog fold
  --rebuild-key-index`, and the Rollout paragraph of
  docs/catalog-and-mvcc.md says so.

### 5. The tail part's leaves are built incrementally, under a pair budget; the switch defaults on after Stage 1

The leaf build switch amendment left one choice open: an incremental tail
build, smaller tail parts, or a per-(part, field) budget. The measured
shape decides it. Parts are hour-ranged and a sealed part is never
re-encoded (ADR-0063), so a sealed part's leaves are built once and cost
nothing afterwards. The tail part is re-encoded by every fold that adds an
hour, and each such fold today rebuilds its leaves from every entry's
section: `2T` ranged GETs per fold for a tail of `T` entries, up to
250,000 entries, and a tenant under the cap is one tail for good.

- **Incremental.** A fold that re-encodes the tail reads the previous
  HEAD's leaf for each (field, slice) of the previous tail part (one GET
  per leaf, already content addressed and bound to the previous part's
  hash), decodes it against the previous part's entry list (which
  `load_previous_entries` loads anyway), and carries each entry's
  `(key8, block set)` pairs forward by data object key. Sections are read
  only for entries the previous leaf did not cover: new entries, and the
  previous leaf's uncovered entries, which are retried once (read again
  on every advancing fold while they stay uncovered: the #3704 amendment).
  An entry's pairs depend only on its object's bytes, which are immutable,
  so a carried pair is exactly what a re-read would produce. The per-fold
  cost becomes `2 x new entries` section GETs plus one GET per previous
  leaf (plus the still-uncovered entries' reads, the #3704 amendment),
  and the leaf PUT bytes stay `O(T)`. When the tail seals, the sealed
  part's hash equals the last tail's (ADR-0063 content addressing), so its
  refs are carried with it and no build runs.
- **Pair budget.** The build holds every `(key8, entry ordinal)` pair of
  the part in memory (about 68 bytes each, the leaf build switch
  amendment's figure): 20 M distinct trace ids in one spans part is about
  1.4 GB. `CatalogConfig::key_index_build_max_pairs` (default 8,000,000,
  about 550 MB; the pass-end slice amendment replaces this figure with the
  bound a pass holds) bounds it. A (part, field) whose pair count would exceed
  it is built in `ceil(pairs / budget)` passes over disjoint `key8`
  ranges (the #3704 amendment states the exact pass rule, the per-pair
  cost and what the budget does not bound), each pass reading the sections again (a pass costs `2T` GETs and
  about the section bytes, 2 to 6 % of the part) and emitting the slices
  of its range; the slices tile exactly as `split_key_index_entries`
  produces them today (per pass, under the pass-end slice amendment).
  The report names the pass count. A sealed part pays it once (as does
  each advancing fold, see the pass-end slice amendment).
- **Default.** `build_key_index_leaves` defaults to on for both signals
  once the Stage 1 amendment records the per-fold figures inside their
  bands (Acceptance, rows 7 and 8) and the production reader of decisions
  2 to 4 is on main. Until then the default stays off and the flags keep
  their meaning. (The Stage 1 amendment measured rows 7 and 8: the default
  stays off for both signals, and #3927 bounds the advance first.) A logs
  tenant with no key-index declaration reads no section and writes no
  leaf, as today.
- Rejected here, with the reasons in Rejected alternatives: leaves for
  sealed parts only, and smaller tail parts.

### 6. Key sets: the `IN` arm on both signals, k = 1,024

This is ADR-2983 decision 8's receiving arm, delivered as its own feature
(a single-table `IN` list) with no transfer attached, so the join track
can measure it before anything is transferred.

- **Logs.** `LogQuery` gains `key_in: Option<KeyIn>` beside `key_equals`:
  one field, its declared type, 1 to k sorted distinct `key8`s. `AND`
  semantics are unchanged: `key_equals` arms and the `key_in` arm each
  must admit an object; the `key_in` arm admits an object when any of its
  keys is present and names the union of their block sets. Extraction in
  `logs_pushdown.rs`: `column IN (literals of exactly the declared type)`
  on a declared key-index column, and `trace_id IN (<16-byte or 32-hex
  literals>)` when `index_trace_id` is set; more than k distinct values,
  a mixed-type list, a `NOT IN`, or a list under `OR` carries no key (the
  envelope `NumRange` the list already produces stays). The arm stays
  `Inexact`; DataFusion's residual removes prefix collisions.
- **Spans.** `SpansPushdown` gains `trace_ids: Vec<[u8; 16]>` for
  `trace_id IN (...)`, k at most; the equality stays the one-id case. The
  planner's `IN` list reaches the pushdown as `Expr::InList` over the
  binary column; the task finds the hook that lets hex string literals in
  that list be read as 16-byte values the way `TraceIdHexLiteralPlanner`
  reads them for `=` (trace_id_planner.rs:22 says `sql_in_list_to_expr`
  consults no `ExprPlanner`), or accepts binary literals only and says so
  in docs/guides/query.md. A disjunction of equalities stays refused.
- **Tier 1 with a set.** (The read above `B_run` spans the touched
  buckets, and a scan routes only with one key arm; see the key set
  amendment below.) One prefix read, then each distinct bucket when
  the set touches at most `B_run` distinct buckets of the section; above
  that, one ranged GET of the section's bucket area (2 to 6 % of the
  object) decoded for the set. Per uncovered object: at most 2 GETs plus
  the buckets, bytes at most the section. Absent on every key drops the
  object (`segmentsPrunedByKeyIndex`); present names the union of block
  sets.
- **Ticket.** The slice ticket gains version 12: the version 11 layout
  followed, on a logs block, by an optional key-set section (`field`,
  `key_type`, `key_count` up to k, `key8[key_count]`), and, on a spans
  block, by an optional trace-id list (`trace_id_count` up to k,
  `trace_id[trace_id_count]`, 16 bytes each) beside the single optional
  `trace_id` the version 9 block carries (flight_ticket.rs:1957). Versions
  8 to 11 are byte identical and pinned. Without the spans section a
  Flight-served `trace_id IN (...)` would encode as a version 9 ticket
  whose block carries one id and silently lose the list. (Workers re-plan
  from the statement text, so a lost list costs no rows; see the key set
  amendment below.) A multi-table
  statement never produces a slice ticket (ADR-2904 decisions 8 and 10),
  so only a single-table `IN` travels.
- Transfer (ADR-2983 decisions 1 to 7, 10) is not part of this decision.
  Its Sequencing gate 1 (#1370) stands as written; see the Plan.

### 7. What the statistics say, and what the harness asserts

Additive fields, every one rendered by `stats_json.rs` and produced by
both signals' paths; a field this ADR names and the tree does not render
is a defect of the task that owns it.

- `stats.pruning.segmentsPrunedByKeyIndex` counts a segment the index
  proved every key absent from at either tier; its definition in
  `executor.rs` is restated from "opened and then read no block of" to
  "dropped by a KEY_IDX answer before or instead of a read".
  `blocksPrunedByKeyIndex` is unchanged.
- `stats.keyIndex`, a new object: `partsCovered` (parts the router
  probed at tier 2), `partsUncovered` (parts with no leaf for the field),
  `partsBeyondCeiling`, `leavesRejected`, `reservationsRefused`,
  `leafGetRequests` (the `keyIndex` phase's requests that were leaf
  reads, so the phase's total minus it is the tier-1 share),
  `keysProbed` (the key set's size). Per signal, the same object appears
  under `stats.signals[].keyIndex`. As shipped the object carries ten
  fields, not these seven (see the #3702 amendment), and eleven since the
  key-set ceiling amendment added `partsOverTierOne`.
- Metrics: `ravel_query_key_index_parts_total{signal, outcome}` with
  `outcome` in `covered | uncovered | beyond_ceiling | rejected |
  reservation_refused`, and `ravel_query_key_index_leaf_gets_total{signal}`.
  As shipped `outcome` has a sixth value (see the #3702 amendment), and a
  seventh, `over_tier_one`, since the key-set ceiling amendment.
- The fold report and `/metrics` gain `key_index_sections_read`,
  `key_index_entries_carried`, `key_index_build_passes` and
  `key_index_leaf_gets` per fold, beside the existing
  `key_index_uncovered_entries`.
- Every figure the harness of decision 8 reports has a band and is
  asserted present exactly once (CLAUDE.md "Measurement and cost
  discipline"). The per-phase `keyIndex` wire and decompressed bytes
  (#3116) are the bytes the acceptance rows band.

### 8. One harness, two lanes, pre-registered

Work package 1 of #3692 is a harness in the tree, under
`benchmarks/investigations/`, built on the ClickBench kit's box flow
(`benchmarks/clickbench/kit/box/run.sh`: `run_query` with `RQ_STATS=1`,
`calls.jsonl`, stamps) and the kit's band files, with a real-S3 lane the
kit lacks today (the kit's store is RustFS on the box). It replaces the
off-repo T12 scripts.

- **Corpus.** One generator (`gen_corpus.py`, seeded) writes correlated
  spans and logs Parquet: `N` traces x 10 spans, each log line carrying
  the `trace_id` of one of its hour's traces, 20 services, a `status`
  dimension so "failing traces of service X in hour H" selects about 50
  traces, planted rare keys (a `request_id` present in exactly one
  object; one absent) and planted rare substrings with known block
  frequency (1 block, 0.1 % of blocks, 10 % of blocks) in `body` and in a
  declared `Str` column. Seed 2707's spans recipe (200 M spans, 20 M
  traces, uniform over 24 h, pinned in #2763 comment 6261119071) is the
  spans arm at the top scale.
- **State matrix.** Unfolded (tail only); folded without leaves; folded
  with leaves; mixed (folded with leaves plus one unsealed hour); many
  covering parts (the hour-ranged lane below); 10x and 100x irrelevant
  retained data at fixed matching rows; concurrent compaction and an
  erasure in flight. Each state is stamped before the first statement
  (`catalog inspect`, `typed-attr-column show`, `rspan inspect`, `rlog
  inspect`, `inspect kidx`, the fold report) and re-stamped after any
  step that changes it, and the stamp is part of the report
  (CLAUDE.md's rule: a report without the stamp is not a result).
- **Hour-ranged lane.** `ravel-cli load` gains `--ingest-hour-stride
  <hours>`, a bench flag honored only when the signal's HEAD does not
  exist for the tenant (a fresh tenant, no sealed hour) and refused
  otherwise: each successive batch commits under an ingest hour advanced
  by the stride from a start hour the flag's companion
  `--ingest-hour-start <unix hour>` sets in the past, through the loader's
  injected clock. The resulting hours are all behind the seal margin, so
  the first fold seals them into hour-ranged parts under
  `snapshot_part_max_entries`, which `ravel-cli catalog fold` exposes as
  `--snapshot-part-max-entries` for the same lane. The load report names
  both values, and docs/guides/ingest.md says the data's ingest hours are
  synthetic. This is what makes the month-scale (744 parts) and past
  `P_max` (2,160 parts) rows measurable; the T12 lane could not.
- **Statements.** Per state: trace lookup with a 1 h window and without a
  range; the same on logs by `trace_id`; `request_id` present and absent;
  `IN` lists of 1, 10, 100 and 1,000 keys on both tables; rare and common
  substring (`LIKE '%needle%'` on the declared column, `has_word` on
  `body`); narrow and wide ranges; the journey (failing traces by service
  and hour, then their logs by `trace_id IN`, then the correlated rows
  by a `spans JOIN logs ON trace_id` with build sides of 1, k/10, k and
  10k traces, ADR-2983 Stage 0); and a nonselective control (the 43
  ClickBench statements once, cold). Cold runs restart the server and
  drop the page cache; 20 cold runs per selective statement give p50,
  p95 and p99.
- **Figures per call.** The server's `stats` (`phases[]`, `pruning`,
  `signals[]`, `io.dependencyDepth`, `timings`, `keyIndex`), wall time,
  rows, and the oracle's rows (the same statement with the index declared
  off, or against the unfolded tail; exact agreement is a check, not a
  figure). Per run: CPU seconds and peak RSS of the server from
  `/proc`, maintenance cost from the fold reports (section GETs, leaf
  PUTs and bytes, passes) and the object census (leaf bytes per part),
  and the dollar figure below.
- **Lanes.** Local (RustFS or MinIO on the box or a fleet executor):
  counter-only figures, used for development and the correctness matrix.
  Real S3 (one c6a.4xlarge per run in us-east-1, same-region bucket,
  self-terminating, `scripts/bench/fresh-box.sh` or the kit's launcher):
  every timing figure and the acceptance rows. Reports keep the lane in
  their name and are never pooled.
- **Cost per successful investigation.** `requests x $0.0004 / 1,000 +
  CPU seconds x the c6a.4xlarge hourly price / 3,600`, intra-region
  transfer at zero, plus the index's amortised maintenance: `(fold
  section GET and leaf PUT requests, leaf bytes stored for 30 days at
  $0.023 / GB-month) / lookups per month`. The report states the
  break-even lookups per part-month at which the index pays for itself,
  for each corpus, with the query-frequency assumption written beside it.
  Prices are us-east-1 list prices on the run date and are named in the
  report.
- **Pre-registration.** Every run posts its expected figures and bands
  on #3692 before it starts, as the acceptance table below does for the
  epic; a run that measures a row the table does not band pre-registers
  that row in the comment first.

### 9. Tests pin the claims; one of them drives a real entry point

- `key_index_route` carries the router's property test: a generated
  multi-part snapshot with leaves, with random uncovered ordinals,
  rejected leaves, empty buckets and a ceiling smaller than the part
  count, asserts that the router's `Pruned` set never contains a segment
  the oracle (a whole scan of the generated objects) returns a row from,
  for key sets of 1 to k keys and for both signals' key types; and that
  with the ceiling at 2 parts of 5 exactly 2 parts are probed, in the
  stated order, at most `L_max` leaf GETs are issued, and every other
  segment is `Uncovered`, never `Pruned`.
- Negative controls, each a test that fails when the named protection is
  removed: a leaf whose `part_blake3` is the previous HEAD's part
  (`PartBindingMismatch` makes the part `Uncovered`; mutant: skip the
  check, the test sees a pruned segment that holds the key); a leaf for
  another tenant under this tenant's prefix (`FieldMismatch` fails the
  statement and the breach counter moves); a key set whose last key is
  dropped before the probe (the oracle row for that key goes missing);
  a refused reservation (the part is `Uncovered`, the statement answers
  exactly, `reservationsRefused` is 1); a frame whose header claims more
  entries than its bytes allow (`Corrupted` before allocation, asserted
  on the allocator counter the test installs).
- Reachability: `services/ravel-server/tests/trace_by_id_tier2.rs`
  starts the server against a `MemoryStore` tenant whose catalog is
  folded with leaves (the fold in process, `--fold-key-index-leaves`),
  issues `GET /api/traces/<id>` and the SQL lookup, and asserts from the
  response's `stats` that `keyIndex.leafGetRequests` is 2 (the one-part
  figure; see the #3702 amendment), that the `probe` and `keyIndex` phases issued no per-object GET for a pruned
  object, that `segmentsPrunedByKeyIndex` equals the covered segments
  minus the holders, and that the rows equal the unfolded answer. The
  pattern is `spans_trace_key_index_routing.rs` and
  `trace_by_id.rs` in the same directory, which attach the tier-1 probe
  through the same entry points. A logs twin drives `/api/v1/sql` with a
  `UserID = <value>` and a `trace_id IN (...)` statement.
- The fold's incremental build is pinned by a test that folds twice with
  one new hour between, with `FaultStore` counting section GETs: the
  second fold issues exactly `2 x new entries` section GETs plus one leaf
  GET per previous leaf, the carried pairs equal a from-scratch build's
  bit for bit, and the pass count is 1; a second test sets the pair
  budget below the part's pairs and asserts the pass count, the repeated
  section reads and the identical leaf set.

## Rejected alternatives

- **Leaves for sealed parts only; the tail stays tier 1.** Zero rebuild
  cost and the simplest build, but a tenant under 250,000 entries is one
  tail for good and never gets a leaf, and a 100 GB/h tenant's tail is up
  to a day of objects (about 300,000 at 8 MiB) probed one by one on every
  no-range lookup: the shape this epic exists to remove. Lost to the
  incremental build, which covers the tail to within one fold interval
  at `2 x new entries` GETs per fold.
- **Smaller tail parts** (a lower `snapshot_part_max_entries`, or an
  age-based seal). It bounds each rebuild but multiplies parts, and the
  resolve pays one part GET per covering part (ADR-2707's own month-scale
  row counts 744 of them), against ADR-0063's reason for a large tail.
  The pair budget (decision 5) gives the memory bound without changing
  part geometry.
- **A per-(part, field) budget that leaves the field uncovered above
  it.** It bounds memory by dropping coverage exactly where coverage is
  worth most (the biggest parts). Multi-pass building keeps the memory
  bound and the coverage, at the price of repeated section reads on the
  parts that need it.
- **A scan for parts beyond the ceiling** (ADR-2707 decision 5 as
  written). A scan reads blocks; tier 1 drops an absent object at two or
  three small GETs. Both are per object, so the ceiling bounds the same
  thing either way, and tier 1 is strictly cheaper in bytes. Amended.
- **Two routers, one per signal.** The spans and logs fetchers each have
  a tier-1 probe today, written separately, and T12 found the two
  diverging (3 GETs against 1.6 per object, the 64 KiB read). The ceiling,
  the slice selection, the binding check and the fallback rules are
  signal independent; one module is what keeps the P_max test meaning the
  same thing on both paths.
- **Reading leaves through `Catalog::probe_key_index_leaf` as is.** It
  reads the store directly, with no accounting, no intent, no cache and
  no reservation; a lookup over 1,024 parts would issue 2,048 unaccounted
  GETs and a warm lookup would issue them again. The breach handling is
  kept; the reader is the fetcher's.
- **A Bloom or hash-table form for the key set** (ADR-2983 rejected
  alternative D, and the `IN`-list cap). Above k the set is not
  selective at the bucket level either; the `B_run` rule says the same
  thing per leaf after one GET.
- **Fixing #1370 in this epic.** Transfer's key set never touches the
  infallible path (ADR-2983 decision 5), the receiving arm has no join,
  and the join's own overshoot is detected and aborted at the next poll
  (`CeilingBreach`). The remaining guarantee (prevent rather than detect,
  and close the host-gate bypass of `reserve_unchecked`) is a change to
  the memory pool that #3693 owns, and ADR-2983's gate was written with
  `CeilingBreach` already in the tree. This epic consumes that work; it
  does not duplicate it.
- **Shard routing before tier 2.** Routing drops other-shard objects at
  the tail; tier 2 drops whole parts. The proof #3034 asks for covers
  every ingest path and is not written. Deferred behind a measured
  trigger rather than shipped on an unproven rule, since the lookup is
  exact without it.
- **A new persistent index for text** (trigram, n-gram, sidecar) decided
  here. #2977 measured the trigram set keeping 1,363 of 1,365 blocks for
  an id needle; whether a regex-selected n-gram set, a learned string
  summary or a compressed sidecar does better on non-id needles is a
  hypothesis with a pre-registered band (Plan, T11 to T13), and a
  rejected experiment ships nothing.
- **Re-measuring the T12 lane before this ADR.** The T12 profile is
  two weeks old, per phase, on real S3, and the mechanism behind each
  miss is read from the code and unchanged since (#3117 aside, which is
  re-measured first thing). The harness that produced it is off-repo, so
  a re-run first needs the harness this epic's first task builds; running
  it is Wave 0's second half, before any implementation wave is measured.

## Consequences

- A folded tenant's trace lookup costs 2 leaf GETs per covering part
  plus the holders' blocks, whatever the part's object count, and a
  warm lookup costs no leaf GET. The unsealed tail keeps its per-object
  cost, now about 8 KiB per candidate object instead of 64 KiB.
- The fold, with the switch on, reads `2 x new entries` sections per
  advancing fold instead of `2 x tail entries`, holds at most
  `key_index_build_max_pairs` pairs at once, and may read a large part's
  sections more than once. Leaf bytes per part stay at the measured 2 to
  6 % of part bytes. (The Stage 1 amendment: the section reads are per
  pass, and the passes, the previous leaf bytes held and the leaf bytes
  rewritten per advance grow with the tail; a key unique per row has a
  leaf of about 11 B per pair, 28.82 % of part bytes on Stage 1's logs.)
- `IN` lists on indexed columns and on `trace_id` become index-served on
  both tables, bounded by k and `B_run`; above either bound the statement
  runs the plan it runs today.
- `stats` grows a `keyIndex` object, the slice ticket a version, the fold
  report four figures. Readers of `segmentsPrunedByKeyIndex` see tier-2
  prunes counted under the same name; the docs say so.
- Transfer (ADR-2983 Stage 2) is not delivered unless #1370 closes during
  the epic; the join track then closes with its baseline, the receiving
  arm and the recorded figures, and the transfer wave is a follow-up with
  its pre-registration already written.
- Every band below is checked on real S3 with the state stamped; a miss
  is investigated before the epic closes, as ADR-2707's table was.
- The leaf GET ceiling for a key set is `P_max x (1 + min(k, B_run))`,
  and a part is admitted only when its leaf route costs at most its tier-1
  probe; see the key-set ceiling amendment.

## Acceptance (pre-registered; a figure outside its band is a miss, investigated before the epic closes)

Rows 19 to 21 in the key-set ceiling amendment extend this table.

Every arm runs on the harness of decision 8: one c6a.4xlarge, same-region
S3, the build's SHA stamped, state verified and stamped before the first
statement and after any step that changes it, 20 cold runs per selective
statement. "Covering parts" is the stamped part count for the window.

Row 3's three GETs hold for an object whose footer fits the 8 KiB suffix;
the #3702 amendment states the condition and the in-process figures.

The Stage 1 amendment records each row's real-S3 figure and restates
rows 7, 8 and 11. These were not measured:
- row 8's HEAD bytes;
- row 9's 24-part figures;
- row 12;
- row 13's mutant controls and its compaction states (#3829);
- row 16.

Issue #3928 owns every item on that list except the compaction states,
which wait on #3829.

| check | target | miss | source |
|---|---|---|---|
| 1. spans lookup, no time range, folded with leaves, one covering part (the T12 tenant: 828 objects) | leaf GETs = 2; GETs for objects the leaf proves absent = 0; data GETs at most 2 + holders x (footer + SKIP_IDX + block runs), 8 or fewer for a 10-span trace in one object; wire under 300 KB; 10 rows; `partsCovered` 1 | over 20 GETs, over 1 MB, any `probe` GET on a pruned object, or a row count other than the unfolded answer's | predicted from ADR-2707 decision 5 against T12's 2,429 GETs and 55.7 MB, #2763 comment 6276877460 |
| 2. spans lookup, 1 h window, cold, folded with leaves | leaf GETs = 2 x covering parts (1 or 2); data GETs as row 1; wire under 300 KB; median under 1 s | over 1 s, over 1 MB | predicted; T12 measured 2.70 MB and 0.73 s, #2763 comment 6276877460 |
| 3. spans lookup, 1 h window, cold, unfolded tail only | per candidate object the key is absent from: 3 GETs (footer at most 8 KiB in `probe`, prefix and one bucket in `keyIndex`) and at most 16 KB, no SKIP_IDX read; per holder: those plus SKIP_IDX and its block runs; `probe` wire at most 8,192 B per absent object; the count of objects SKIP_IDX dropped after a present key is reported; rows exact | over 3 GETs on an absent object, `probe` over 16 KiB per object (the old 64 KiB read), or any `keyIndex` GET on an object whose footer names no KEY_IDX | predicted; T12 measured 65,536 B per object, #2763 comment 6276877460; restates the T12 acceptance amendment's spans rows |
| 4. spans lookup, warm (second run), folded with leaves | 0 data GETs, 0 leaf GETs, 1 resolve GET | any data or leaf GET | predicted; T12 measured 0 data GETs, #2763 comment 6276877460 |
| 5. q20, cold, folded with leaves (398 `hits` objects) | leaf GETs = 2 x covering parts; objects opened = holders (1); total GETs under 40; wire under 20 MB; under 1 s; 4 rows | over 100 GETs or over 100 MB | predicted; ADR-2707's band, unreachable until the leaf is read; T12 measured 1,013 GETs and 907 MB, #2763 comment 6276877460 |
| 6. q20, cold, unfolded, post-#3117 | every object above 512 KiB probed: `keyIndex` GETs = prefix + bucket per probed object (2 x 398 minus empty buckets); objects read past the probe = holders (1); scan wire under 20 MB; 4 rows | any object above 512 KiB read whole for an absent key; over 100 GETs beyond the probe; over 100 MB | predicted from the #3117 amendment, docs/adrs/2707-exact-key-index-for-spans-and-logs.md:1229; T12 measured 81 survivors and 823 MB before the fix, #2763 comment 6276877460 |
| 7. fold with the switch on, advancing fold over an unchanged tail plus one new hour | section GETs = 2 x new entries (plus one per entry whose footer exceeds 8 KiB) plus one GET per previous leaf; `key_index_build_passes` 1 (`G` and a pass factor on the section GETs: the pass-end slice amendment); peak fold RSS under 1.5 GB at the T12 spans corpus (20 M distinct keys, budget 8 M pairs, so 3 passes on the from-scratch build of the sealed part and the report says 3) | section GETs over 2 x tail entries (a from-scratch rebuild), passes other than `ceil(pairs / budget)` (the #3704 amendment replaces this miss and the section GETs target), RSS over 2 GB | predicted; the from-scratch cost is the leaf build switch amendment's `2T`, measured by T12 as 1,656 = 2 x 828 on spans and 796 = 2 x 398 on logs, #2763 comment 6276877460 |
| 8. leaf bytes | spans at most 6 % and logs at most 2.5 % of part bytes (the logs target sits above the one measurement, 2.06 %), slices x 194 B of HEAD per (part, field) | over 2x either | predicted; T12 measured 4.40 % and 2.06 %, 194 B and 192 B, #2763 comment 6276877460 |
| 9. month-scale lane: spans lookup without a range over 744 hour-ranged parts (`--ingest-hour-stride 1`, a month) | resolve: 1 part GET per covering part; leaf GETs = 2 x 744 = 1,488; 0 tier-1 GETs on covered objects; `partsBeyondCeiling` 0; `keyIndex` decompressed bytes per part at most `8 x sqrt(body)` as ADR-2707's row states; rows exact | more than 2 leaf GETs per part, any leaf GET outside `keyIndex`, any tier-1 GET on a covered object | predicted; the ADR-2707 month-scale row, docs/adrs/2707-exact-key-index-for-spans-and-logs.md:877, unmeasured there |
| 10. past `P_max` lane: 2,160 hour-ranged parts | leaf GETs = 2 x 1,024 = 2,048 exactly; `partsBeyondCeiling` 1,136, the 1,136 smallest parts by entry count; those parts' objects probed at tier 1 (3 GETs, under 16 KB each, in `probe` and `keyIndex`), 0 leaf GETs for them; rows exact | any leaf GET for a part beyond the ceiling, more than 2,048 leaf GETs, a beyond-ceiling object read whole for an absent key | predicted; restates the ADR-2707 `P_max` row (scan remainder) per decision 2's amendment, docs/adrs/2707-exact-key-index-for-spans-and-logs.md:878 |
| 11. `IN` lists of 1, 10, 100 and 1,000 keys, folded with leaves, logs and spans | rows equal the union of the per-key equality answers (the oracle), every list size, both tables; per covered part leaf GETs at most `1 + min(distinct buckets, 64)` (per (part, slice) under the Stage 1 amendment); `keysProbed` equals the list size; the 1,000-key list on a 13-bit leaf (8,192 buckets) is read as at most 64 bridged ranged GETs whose bytes are at most `entry_count x 11 KiB` for the part, else the part is `Uncovered` with no further leaf read, and the report says which | any row difference; over 65 leaf GETs on one part; leaf bytes over `entry_count x 11 KiB` on one part; a 1,001-key list served by the index (the control is a 1,025-key list, and the 65 is per slice, under the Stage 1 amendment) | predicted; k and `B_run` are decision 6's constants, confirmed or changed by the Stage 1 amendment |
| 12. scaling: matching rows fixed, irrelevant retained data 10x and 100x (objects and covering parts both grow) | folded with leaves: GETs grow by at most 2 per added covering part and wire by at most the added leaf prefixes and buckets; the unfolded control grows per object | GET growth proportional to objects on the folded arm | predicted from decision 2 |
| 13. correctness matrix | exact agreement with the oracle on every statement of every state, including mixed sealed plus unsealed, concurrent compaction and an erasure in flight; the five negative controls of decision 9 each fail on their mutant | any disagreement, any control passing on its mutant | predicted; the mutants are run and quoted in the report |
| 14. join baseline (ADR-2983 Stage 0): `spans JOIN logs ON trace_id`, build sides of 1, k/10, k and 10k traces, transfer absent | per scan: objects and blocks opened, requests and wire bytes per phase, recorded as the Stage 0 figures ADR-2983 defers; no band on this first measurement; both sides' `signals[]` entries present | a scan without its `signals[]` entry, or a figure missing | predicted; ADR-2983 Sequencing, docs/adrs/2983-predicate-transfer-across-signal-joins.md:325 |
| 15. the journey: failing traces of one service in 1 h (about 50), their logs by `trace_id IN`, their rows | total GETs at most resolve + 2 x covering parts on spans for the cell's traces + `1 + min(distinct buckets, 64)` per covering part on logs for the 50-key list (about 51 on a 13-bit leaf) + 50 x (footer + SKIP_IDX + block runs) on spans + the logs holders' block reads; under 5 s cold end to end; rows exact | over 20 s, or any whole-object read of a non-holder | predicted from decisions 2 to 6 |
| 16. nonselective control: the 43 ClickBench statements, cold, this build against the build before Wave 1 on one box, paired | no statement over 5 % slower outside the lane's noise, and no GET or byte increase on any statement without a key | over 5 % on any statement, or any added request | predicted; the ADR-3072 decision 4 contract |
| 17. cost per successful investigation and break-even | the dollar figure per statement of decision 8, folded against unfolded, with the index's amortised maintenance and the break-even lookups per part-month, each named with its price basis and query-frequency assumption | a figure without its basis, or a break-even stated without the frequency it assumes | predicted; the formula is decision 8's |
| 18. key-set lookup time: `IN` lists of 10 and 100 keys on logs request_id, logs trace_id and spans trace_id, folded with leaves after one fold advance (`advanced_leaves`), against the same statement unfolded (row 18 amendment) | p50 at most the unfolded p50 of the same statement on the same box plus its noise, the larger of 5 % of that p50 and half the unfolded statement's interquartile range over its cold calls, for every field and list size, with no covering part `Uncovered` | over that bound for any field and list size; a cell whose part went `Uncovered` is not measured, not a hold, since its time is the tier-1 probe's | predicted; comment 6703881894; box C before #3917: logs request_id at 100 keys 7.64 s against 3.01 s (s3://ravel-inv-3692-d-runs/investigations/runs/investigations-20261106T154511Z-47463-23195/out/calls.jsonl) |

## Plan

| task | decision | crates | depends on | risk |
|---|---|---|---|---|
| T1 harness and correlated corpus under `benchmarks/investigations/`, local and real-S3 lanes, the cost formula | 8 | benchmarks (shell, python), ravel-bench (a `--stats` passthrough if needed) | none | low |
| T2 hour-ranged load lane: `--ingest-hour-stride`, `--ingest-hour-start`, `catalog fold --snapshot-part-max-entries`, refused on a tenant with a HEAD | 8 | ravel-cli | none | medium |
| T3 part identity and refs in the snapshot; the router; `P_max`, `L_max`, `B_run` constants and root lint; decoded bound in `decode_frame`; `probe_key_index_leaf_with` | 1, 2 | ravel-catalog, ravel-query | none | high |
| T4 spans wiring, the footer-sized first read, reachability test on `/api/traces` | 3, 9 | ravel-query (span_fetcher), ravel-sql (spans_provider, spans_scan), ravel-server (tests) | T3 | medium |
| T5 logs wiring, version 1 skip at leaf build, reachability test on `/api/v1/sql` | 4, 9 | ravel-query (log_fetcher), ravel-sql (logs_scan), ravel-catalog (fold read_entry_key_index_counted), ravel-server (tests) | T3 | medium |
| T6 incremental tail build, pair budget and passes, fold report figures | 5, 7 | ravel-catalog (fold, key_index_rebuild, config), ravel-server and ravel-cli flags | T3 | high |
| T7 key sets: `KeyIn` on logs, `trace_ids` on spans, ticket version 12, tier-1 set probe | 6 | ravel-sql, ravel-query | T4, T5 | medium |
| T8 inspectors validate block ordinals (`rspan inspect`, `rlog inspect`, `key_idx_summary`) | the #3024 carry-over | ravel-rspan, ravel-logseg, ravel-cli | none (not with T2: same crate) | low |
| T9 Stage 1 run on real S3: rows 1 to 13 and 15 to 17; acceptance amendment; switch default on (decision 5) | all | docs, ravel-catalog config default | T4, T5, T6, T7 | low |
| T10 join baseline (row 14) in the same run; ADR-2983 citation fixes | 6, 8 | docs | T1, T7 | low |
| T11 experiment: REI regex n-gram selection against the trigram control on LogHub, non-id needles; go if block survival at most 10 % on 3 of 5 pre-registered needles at index bytes at most 5 % and build CPU at most 2x zstd | WP4 | ravel-bench (`logbody_report`) | T1 | low |
| T12 experiment: instance-optimised string fingerprints as a per-block conservative summary for `=` and `LIKE` on a declared `Str` column; go if unseen-predicate false-positive blocks at most 10 % at summary bytes at most 1 % of the column, including the long-body saturation arm | WP4 | ravel-bench | T11 (same crate) | low |
| T13 experiment: selective structural decoding (Lance) for the journey's row fetch with coalesced ranges, and a LogCloud-style compressed full-text sidecar for cold logs against bloom and postings; go if bytes at most 0.25x at GETs at most 1.5x for the fetch, and for the sidecar rare-token bytes at most 0.1x at index bytes at most 1.2x with the row mapping and deletion lifecycle costed | WP4 | ravel-bench, ravel-logseg and ravel-rspan readers (report-only) | T12 (same crate) | low |
| T14 transfer (ADR-2983 Stage 2, decisions 1 to 7 and 10, behind the session switch), then its Stage 3 run | ADR-2983 | ravel-sql, ravel-query | T7, and issue #1370 closed; not dispatched otherwise | high |
| T15 spans shard routing (#3034 proof, then wiring with `segmentsPrunedByRouting`) | 3 | ravel-ingest (tests), ravel-query, ravel-sql, ravel-types | T9 shows tail tier-1 GETs at or above 30 % of a 1 h folded lookup's GETs; not dispatched otherwise | high |
| final: reachable-feature and defaults matrix, cost breakdown, operational requirements and rollback in docs/guides/traces.md, docs/query-engine.md, docs/guides/cost-model.md and README | all | docs | T9, T10 | low |

Waves: 0 is T1 and T2 (disjoint crates), followed by the baseline run
on real S3 against main (rows 3, 6 and the unfolded halves of 1, 2, 5,
12, 14 and 15, pre-registered on #3692 first). 1 is T3 alone. 2 is T4
with T8 and T11 (three disjoint crate sets). 3 is T6 alone. 4 is T5 with
T12. 5 is T7 with T13. 6 is T9 and T10 (the run, then the amendment).
T14 and T15 dispatch only on their triggers, after wave 6. Each wave's
checkpoint review runs before its pull requests open; every acceptance
test above is named in its task's spec and re-run at the checkpoint.

## Amendment (issue #3702): what T4 shipped, and the figures its tests pin

<!-- amendment-applies: sections="3. Spans: the router runs before the per-object path, and the first read is the footer|7. What the statistics say, and what the harness asserts|9. Tests pin the claims; one of them drives a real entry point|Acceptance (pre-registered; a figure outside its band is a miss, investigated before the epic closes)" pointer="#3702 amendment" -->
<!-- amendment-supersedes: phrase="`keyIndex.leafGetRequests` is 2" pointer="#3702 amendment" -->

Task T4 wired the router into the spans `trace_id =` lookup. Its review
found the decisions above describing a smaller surface than the one that
shipped, and one figure stated without the fixture it holds for. What
changes:

- **Six outcomes, not five (decision 7; seven since the key-set ceiling amendment).**
  `ravel_query_key_index_parts_total{signal, outcome}` has `outcome` in
  `covered | uncovered | beyond_ceiling | rejected | reservation_refused |
  skipped_by_budget`. `skipped_by_budget` is a part whose key set's bridged
  read would exceed the part's allowance (`entry_count x KEY_INDEX_T1_BYTES`),
  declined by the leaf reader and left to tier 1. Both families render for
  `signal` `spans` and `logs` and every outcome, zeros included, in every
  mode; docs/guides/observability.md lists them with their HELP text.
- **Ten statistics fields, not seven (decision 7; eleven since the key-set ceiling amendment).** `stats.keyIndex` and
  the spans entry of `stats.signals[].keyIndex` carry, in render order,
  `partsCovered`, `partsUncovered`, `partsBeyondCeiling`, `leavesRejected`,
  `reservationsRefused`, `leafGetRequests`, `leafWireBytes`, `keysProbed`,
  `skippedByBudget` and `skipIdxDropped`. `partsCovered` is a part the router
  answered from its leaves, not one it probed: a probed part can end
  rejected, refused or skipped by budget. `leavesRejected` counts a leaf that
  failed validation, a failed leaf GET, and leaf refs whose slices do not
  tile the key space. The object is present, zeros included, whenever a spans
  scan carried a pushed `trace_id`, and absent otherwise.
- **`leafGetRequests` is 2 per covering part (decision 9).** The 2 decision 9
  quotes is the one-part figure. The reachability test's fixture folds two
  parts, each covering, and reads 4: two leaf GETs per part.
- **The absent-object figure is three requests (decision 3, Acceptance
  row 3).** An uncovered object the trace is absent from costs the 8 KiB
  footer suffix in `probe` and the KEY_IDX prefix and bucket in `keyIndex`:
  three requests, the first at most 8,192 B, under 16 KiB in sum, and no
  SKIP_IDX read. Over three is a miss. The three hold when the footer fits
  the suffix; a footer longer than 8 KiB is chased once, a fourth request in
  `probe`, and the count falls when the suffix already holds KEY_IDX or the
  trace's bucket is empty. The two-request figure quoted against this row in
  review is ADR-2707's #3118 prediction ("two once #3118 sizes the first
  read"), which that ADR's tier-2 trace lookup amendment retired: sizing the
  first read cut its bytes, not its request count.
- **A refused parts charge degrades to tier 1.** The parts the router needs
  are charged to the catalog's memory budget with the snapshot; that budget
  is the process-wide one (`--memory-budget-bytes`), so the refusal comes
  under process-wide memory pressure, not from a per-statement limit.
  When the budget refuses that charge, the spans lane resolves again without
  parts, paying that resolve's requests a second time, and every segment
  takes the tier-1 probe; the statement answers exactly, `stats.keyIndex`
  reads 0 in every field including `keysProbed`, and the process counters do
  not move. docs/query-engine.md, "Tier-2 router", says so.

The figures below are pinned in process against `MemoryStore` with an exact
GET recorder.

| check | band | miss | source |
|---|---|---|---|
| uncovered object without the trace, footer within the 8 KiB suffix | 3 requests, the first at most 8,192 B, under 16 KiB in sum, no SKIP_IDX read | over 3 requests, or any SKIP_IDX read | services/ravel-server/tests/trace_by_id_tier2.rs:948 |
| two-part folded fixture, row path | `leafGetRequests` 4, 2 per covering part | other than 2 per covering part | services/ravel-server/tests/trace_by_id_tier2.rs:815 |
| two-part folded fixture, cold columnar path | holders read the suffix, SKIP_IDX and the routed run only; `leafGetRequests` 4 | any KEY_IDX read on a holder a leaf names | services/ravel-server/tests/trace_by_id_tier2.rs:1261 |
| refused parts charge | every `stats.keyIndex` field 0, `keysProbed` 0, rows exact | a failed statement, or a moved process counter | services/ravel-server/tests/trace_by_id_tier2.rs:1606 |

Refs: #3702, #3692, #3118

## Amendment (issue #3704): the pass rule, what the pair budget bounds, and uncovered entries

<!-- amendment-applies: sections="5. The tail part's leaves are built incrementally, under a pair budget; the switch defaults on after Stage 1|Acceptance (pre-registered; a figure outside its band is a miss, investigated before the epic closes)" pointer="#3704 amendment" -->
<!-- amendment-supersedes: phrase="which are retried once" pointer="#3704 amendment" -->
<!-- amendment-supersedes: phrase="passes other than `ceil(pairs / budget)`" pointer="#3704 amendment" -->
<!-- amendment-supersedes: phrase="built in `ceil(pairs / budget)` passes" pointer="#3704 amendment" -->

Task T6's checkpoint review found three statements in decision 5 and
Acceptance row 7 that the build does not hold. docs/catalog-and-mvcc.md,
"Incremental tail build" and "Pair budget", is normative; ADR-2707's
incremental tail build amendment records the mechanism. What changes:

- **An uncovered entry is read on every advancing fold.** The carry
  covers only what the previous leaves covered, so an entry they list as
  uncovered (no section, a failed read, a key8 over the body ceiling) is
  read again by each fold that re-encodes the tail, for as long as it stays
  uncovered, not once. The advancing fold's section GETs are
  2 x (new entries + entries still uncovered), plus one per such entry
  whose footer exceeds 8 KiB, on each build pass, plus one GET per
  previous leaf per fold. Row 7's
  target reads that way; its miss, over 2 x tail entries, stands.
- **The pass count is a greedy partition, not `ceil(pairs / budget)`.**
  Every field the build indexes gets a fixed share of the budget for the
  whole build, `max(1, budget / F)` for `F` fields, and each pass holds,
  per field, the longest run of whole key8s from where its last pass
  ended whose pairs fit the share, or that one key8 when its own pairs
  exceed it. A field's passes are the greedy partition `G` of its
  ascending key8 runs into groups of at most its share, which is
  `ceil(pairs / share)` only when no key8 is shared between entries: 17
  pairs over two key8s shared by four entries each take 4 passes at
  budget 6, where the ceiling is 3. A part takes as many passes as its
  slowest field. A field that a later pass finds a new uncovered entry
  for, after an earlier pass ended holding pairs, finishes its passes to
  collect every such entry and is rebuilt once, adding `G` again. Row 7's
  passes miss becomes: passes other than `G` on a build with no rebuild,
  or over `2G` on one with a rebuild. On the T12 spans corpus, where a
  trace id rarely spans two objects, `G` is about the 3 that row 7
  predicts.
- **What the budget bounds.** Every pass encodes its pairs and closes
  every slice it opened before the next pass starts, so nothing a pass
  read outlives it. On every pass, for each field, the heap's pairs at
  their peak plus the pairs of a slice left open across the pass end are
  at most `max(share, R) + 1`, `R` the field's largest key8 run and the
  `+ 1` the pair placed before a cut, and the open slice, measured as the
  pairs the field still holds once its pass has ended, is 0; summed over
  the fields, at most `F x (max(share, R_max) + 1)` pairs, which is at
  most `budget + F` when no key8 run exceeds a share. The catalog test
  `every_pass_holds_at_most_its_share_open_slice_included` pins it. A held
  one-block pair costs about 88 B as an upper-bound estimate: a 40-byte
  entry counted twice, since its buffer grows to at most twice the pairs
  it held, and a block list of exactly its blocks, 8 B under jemalloc's
  smallest size class; the entry size, the buffer factor and the exact
  block list are pinned by tests, the size class is not. The open slice
  is not among what the budget leaves out. The budget does not bound
  these, which add to it:
  - the previous tail's leaf bytes as stored, read by one GET per leaf
    per fold and kept for the whole build so each pass can decode the
    leaves its range overlaps without a second GET (the previous fold's
    leaf bytes for that part);
  - one decoded frame of one previous leaf at a time: a frame is one
    bucket, near `4 x 2^bucket_bits` bytes decompressed for keys whose
    key8 spreads evenly (trace ids, strings, bytes), and up to the whole
    leaf body, at most the 256 MiB body ceiling, for I64 keys that share
    their high bits;
  - the KEY_IDX sections in flight, up to `fold_bucket_concurrency`
    (default 8) entries' decoded sections;
  - the encoded leaves of one pass until their PUTs, at most the leaf
    bytes of that pass's pairs, and while a slice is encoded its
    uncompressed per-bucket buffers (kidx.rs `encode_prepared`), up to the
    leaf body ceiling per slice, alongside that slice's decoded pairs;
  - on the first pass only, when a section names a field the tenant did
    not declare, the pairs a field already held under the share before
    that field lowered it (about one pair per field declared earlier);
  - per-entry bookkeeping (ordinal maps, coverage flags), linear in the
    part's entries, not its pairs;
  - a single key8 over its share, held whole, as decision 5 already says;
  - the `--rebuild-key-index` repair, which builds in one pass with no
    budget (no longer so: the repair builds under the pair budget, see the
    pair-budget repair amendment below).

The figures below are pinned in process against `MemoryStore`; the real-S3
and RSS figures stay predicted until the harness measures them.

| amendment check | target | miss | source |
|---|---|---|---|
| row 7, section GETs on an advancing fold | 2 x (new entries + entries still uncovered) per pass, plus one per previous leaf per fold | over 2 x tail entries per pass | crates/ravel-catalog/src/fold.rs:14070 |
| row 7, passes | `G`, the greedy partition per field under its share; up to `2G` with a rebuild | other than `G` without a rebuild, over `2G` with one | crates/ravel-catalog/src/fold.rs:14381; crates/ravel-catalog/src/fold.rs:14723 |
| pairs one pass holds, open slice included | at most `max(share, R) + 1` per field, open slice 0 | any pass over it | crates/ravel-catalog/src/fold.rs:14536 |
| one rebuild sees every uncovered entry | every leaf lists every uncovered entry; leaves equal to from-scratch at the same budget | a budget whose leaves differ | crates/ravel-catalog/src/fold.rs:14349; crates/ravel-catalog/src/fold.rs:14594 |
| build memory at the default budget, T12 spans corpus | held pairs at most `F x (max(share, R_max) + 1)`; peak fold RSS under 1.5 GB as row 7 | RSS over 2 GB | predicted |

Refs: #3704, #3692

## Amendment (issue #3704, fix round 2): every pass closes its slices, and row 7 counts the passes

<!-- amendment-applies: sections="5. The tail part's leaves are built incrementally, under a pair budget; the switch defaults on after Stage 1|Acceptance (pre-registered; a figure outside its band is a miss, investigated before the epic closes)" pointer="pass-end slice amendment" -->
<!-- amendment-supersedes: phrase="about 550 MB" pointer="pass-end slice amendment" -->
<!-- amendment-supersedes: phrase="pays it once" pointer="pass-end slice amendment" -->
<!-- amendment-supersedes: phrase="`key_index_build_passes` 1" pointer="pass-end slice amendment" -->
<!-- amendment-supersedes: phrase="the slices tile exactly as `split_key_index_entries`" pointer="pass-end slice amendment" -->

This amendment changes a pre-registered band, row 7, after a measurement.
Box B of this epic, on real S3 with 20 M traces, measured the logs fold at
9.06 GB peak RSS and the spans fold at 2.30 GB (#3692 comment 6646584150),
so the pair budget has to bound everything a pass holds, and the #3704
amendment's first build did not: a leaf slice stayed open across pass ends
until the body ceiling cut it, holding every earlier pass's pairs decoded.
The build now closes every slice at the end of the pass that opened it
(docs/catalog-and-mvcc.md, "Pair budget"; ADR-2707's incremental tail
build amendment, "Slice rule"). The leaf layout needs a slice's whole
body before it is written, since the bucket count is chosen from the
final body size and the frames are laid out per hash bucket, not in key8
order, so a slice cannot be streamed out as its pairs arrive. What
changes:

- **The leaves depend on the budget.** A field built in passes writes a
  slice end at every pass end, so its leaves equal a build from scratch at
  the same budget, carried or read, and after a restart; they equal a
  one-pass build only when the field fits its share. Lookups stay
  correct: the router and ADR-2707's slice rule need only that the slices
  tile the key space. Their cost does not stay the same: the router
  charges `1 + min(k, 2^bits, B_run)` GETs per slice a key set touches,
  so more slices cost a multi-key probe more GETs, reach the leaf GET
  ceiling sooner and send more parts to tier 1, and row 8's HEAD bytes per
  (part, field) grow with the slice count; both are predicted, not
  measured, until T9.
- **Row 7, passes.** The target "`key_index_build_passes` 1" becomes the
  greedy pass count `G` of the #3704 amendment, computed over the tail's
  carried and read pairs together: for each field, the number of groups
  of whole ascending key8 runs, each group at most the field's share
  `max(1, floor(budget / F))` or one run over it, and the part's count is
  its slowest field's. A tail takes 1 pass only when every field fits its
  share, which is the budget divided by the fields the build indexes, not
  the whole budget: two fields of 16 and 8 pairs at a budget of 24 take 2.
  The miss
  is the #3704 amendment's: other than `G` without a rebuild, over `2G`
  with one.
- **Row 7, section GETs.** The target gains the pass factor:
  2 x (new entries + entries still uncovered) x `G` ranged GETs, plus one
  per such entry and pass whose footer exceeds 8 KiB, plus one GET per
  previous leaf, issued once per fold whatever `G` is, since the build
  keeps the leaf bytes and decodes them again in each pass (narrowed by
  ADR-3939's decision 5, which windows the previous leaf bytes to at most
  two slices per field per source instead of holding the whole previous
  leaf set; see docs/adrs/3939-key-index-day-seal.md, "Decision 5. The
  carry source is every overlapping previous part, held per pass"). The
  miss is over 2 x tail entries x `G`.
- **Decision 5's cost.** "A sealed part pays it once" holds for the
  sealed part's own build; the tail pays the passes on every advancing
  fold while its pairs exceed the budget, carried pairs included, so a
  tail over the budget re-reads its new and uncovered entries' sections
  `G` times per fold. "About 550 MB" is replaced by the bound the #3704
  amendment states, at most `F x (max(share, R_max) + 1)` held pairs per
  pass, about 88 B each as an upper-bound estimate.

| amendment check | target | miss | source |
|---|---|---|---|
| what a pass holds, open slice included | at most `max(share, R) + 1` per field (above it on the first pass only when a section names an undeclared field), and no pair kept past its pass | any pass over it; it failed on the #3704 amendment's first build with a held peak of 4 and an open slice of 3 at share 1; the no-carry-over half is the pairs the field still holds once each pass has ended, measured on every pass and asserted 0 | crates/ravel-catalog/src/fold.rs:14536; crates/ravel-catalog/src/fold.rs:14594 |
| advancing fold at budget 5, 9 carried and 6 read pairs | 3 passes, 6 section reads, 12 ranged GETs, 1 previous leaf GET, 3 leaves | any other figure | crates/ravel-catalog/src/fold.rs:14451 |
| advancing fold at budget 1 | 11 passes, one per key8 run | any other count | crates/ravel-catalog/src/fold.rs:14536 |
| leaves at the same budget | equal to from-scratch, carried and after a restart | a budget whose leaves differ | crates/ravel-catalog/src/fold.rs:14594 |
| row 7 at the T12 spans corpus, real S3 | `G` passes, 2 x (new + still uncovered) x `G` section GETs plus one per previous leaf | as row 7 above | predicted |

Refs: #3704, #3692

## Amendment (issue #3703): leaf format version 2

<!-- amendment-applies: sections="4. Logs: the router runs once per scan, before the per-segment loop" pointer="leaf format version 2 amendment" -->
<!-- amendment-supersedes: phrase="no leaf in a deployment that kept the default holds a version 1 entry" pointer="leaf format version 2 amendment" -->

Decision 4 made the writer list a version 1 RLOG KEY_IDX section as
uncovered and left the reader unable to tell a leaf built before that
change from one built after, on the ground that a deployment that kept
the leaf switch at its default holds no such leaf. That ground is false:
`catalog fold --rebuild-key-index` writes leaves whatever
`build_key_index_leaves` says, so any deployment that ran the repair holds
logs leaves that can prove absent a key a version 1 entry holds, and the
rebuild, which reads only parts lacking a ref, never replaced them. This
amendment gives the reader the distinction decision 4 said it could not
make.

- **Version.** The writer writes `KeyIndexLeafHeader.format_version` 2
  (`KEY_INDEX_LEAF_FORMAT_VERSION`,
  crates/ravel-catalog/src/snapshot_format/kidx.rs:30). The decoder
  accepts 1 and 2; the accept rule is per signal
  (`key_index_leaf_version_accepted`, kidx.rs:43): version 2 for every
  signal, version 1 for every signal except logs. A refused leaf is
  `KeyIndexLeafRejection::UnsupportedVersion`, counted under
  `leavesRejected`, and its part reads uncovered for the field
  (kidx.rs:865).
- **Why logs only.** The gap is RLOG's: RLOG KEY_IDX version 1 left hidden
  scalars unindexed, and RLOG writes version 2 sections since #3039
  (crates/ravel-logseg/src/key_index.rs:37-53). RSPAN still writes
  section version 1 and keys the fixed 16-byte `trace_id` column
  (crates/ravel-rspan/src/writer.rs:220-227 through `key8_id16`,
  crates/ravel-rspan/src/key_index.rs:65); the reader probes the same key
  (crates/ravel-query/src/span_fetcher.rs:1261 and :2199). `trace_id` is
  not a merged-attribute view, so no resource or scope entry can claim
  it, and a spans leaf at version 1 has no gap. A bump refused on every
  signal would leave every sealed spans part uncovered until someone ran
  the rebuild, a regression with no correctness gain.
- **Carry.** The incremental tail build treats a previous logs leaf at
  version 1 like one that does not verify: the carry is refused and every
  entry's section is read (crates/ravel-catalog/src/fold.rs:1886). A
  version 1 leaf is therefore never copied into a version 2 one.
- **Rebuild.** On logs, before any batch, the rebuild reads each ref of a
  requested field with one ranged GET of `[0, prefix_len)`, counted when
  issued (`leaf_prefix_gets`, `leaf_prefix_bytes_read`;
  crates/ravel-catalog/src/key_index_rebuild.rs:479). That GET is paid on
  every run, by a tenant with no version 1 leaf too. A field one of whose
  refs is version 1 is built again from the sections, and the publish
  replaces every ref of that field on the part. The new leaf is
  content-addressed, so it lands at a new key. The old leaf is neither
  overwritten nor deleted by the rebuild; once HEAD no longer names it,
  the catalog sweep deletes it like any unreferenced leaf
  (`deleted_kidx`), measuring `protection_horizon_ns` from the leaf's own
  `last_modified`. A query pinned to an earlier HEAD can therefore find
  it gone; it counts the leaf as rejected and reads the part from tier 1. A prefix GET that fails with a store
  error defers the part, which keeps its refs this run. A spans ref costs
  no GET.
- **Migration class.** The leaf stays a Class B derived catalog object
  (ADR-2707 decision 4, ADR-0066 decision 4): no data object, commit
  record or HEAD field changes, and every leaf can be rebuilt from the
  sections. Readers: spans read 1 and 2, logs read 2.
- **Rollback.** A binary older than this one accepts only version 1. It
  rejects a version 2 leaf and reads that part uncovered, which costs the
  tier-1 route but stays exact, and its carry falls back to section reads.
  Its rebuild sees the ref present and leaves it alone.

| amendment check | target | miss | source |
|---|---|---|---|
| accept rule | logs accept 2 only; spans accept 1 and 2 | any other pair | crates/ravel-catalog/src/snapshot_format/kidx/tests.rs:452 |
| logs query over a version 1 leaf | rows equal the unfolded answer; 1 leaf GET (the prefix), `leavesRejected` 1, `partsCovered` 0 | a missing row, or a covered part | services/ravel-server/tests/sql_logs_key_index_tier2.rs:974 |
| advancing fold over a version 1 logs tail leaf | 1 previous leaf GET, 0 entries carried, every section read (24 of 24), the version 1 section's entry uncovered in a version 2 leaf, rows equal the unfolded answer | a carried entry, or a missing row | services/ravel-server/tests/sql_logs_key_index_tier2.rs:1016 |
| rebuild over one logs part holding a version 1 ref | 1 part refused, 1 prefix GET of `prefix_len` bytes, 1 part rebuilt, 1 leaf written at a new key, the old leaf kept byte-equal | any other figure, or an overwritten or deleted leaf | crates/ravel-catalog/src/key_index_rebuild.rs:2251; crates/ravel-catalog/src/key_index_rebuild.rs:2300 |
| rebuild over a spans part holding a version 1 ref | 0 parts, 0 prefix GETs, HEAD unchanged | any GET of a leaf | crates/ravel-catalog/src/key_index_rebuild.rs:2312 |
| spans lookup over a version 1 leaf | prunes and opens only the holder | a rejected leaf | services/ravel-server/tests/spans_trace_key_index_routing.rs:921 |

Refs: #3703, #3692

## Amendment (issue #3705): the key set as shipped, the one-arm routing rule, the guard allowance and ticket version 12

<!-- amendment-applies: sections="6. Key sets: the `IN` arm on both signals, k = 1,024" pointer="key set amendment" -->

Task T7 shipped decision 6. What it settles, and where it differs from the
decision's text:

- **One key arm routes; two or more stay on tier 1.** A logs scan goes
  through the tier-2 router only when it carries exactly one key arm: one
  declared-key equality or one `IN` set
  (`LogsTableProvider::scan_key_index_route`). Two or more arms, an `IN` set
  beside an equality included, stay on the tier-1 probe, which intersects
  every arm's block set where a route answered from one arm would skip the
  intersection. `keysProbed` is the routed set's distinct `key8` count,
  and 0 for a scan that did not route. On spans a
  `trace_id =` equality governs a statement that also carries a
  `trace_id IN` list: the equality alone pins the rows, so the scan routes
  and reads that one id.
- **Tier 1 above `B_run`.** The one ranged GET spans the touched buckets,
  from the first one's start to the last one's end, rather than the whole
  bucket area: it is the same single request and never more bytes than the
  section's bucket area. Each touched bucket is decoded from it.
- **What carries a key.** The first `IN` list of a conjunction is the set; a
  second carries nothing. DataFusion's simplifier rewrites a list of at most
  three values into `=` disjuncts before the scan sees it (one value into a
  plain `=`, which is an equality arm), and a disjunction carries no key, so
  a two- or three-value list reads like an unkeyed scan. On spans the set is
  `SpansPushdown::trace_ids`, and its rows are filtered by the window alone,
  the residual being the list's exact evaluator.

  Note (2026-11-08, #3913): a disjunction of two or three equalities on one
  key column, the form DataFusion rewrites a short IN list into, now carries
  the same key set as the IN list. A disjunction across two key columns, or
  with a non-key or non-equality arm, still carries no key, and the residual
  filter stays inexact.
- **Hex trace ids in a list.** `trace_id IN ('<32-hex>', ...)` plans: the
  `trace_id_hex_in_list` analyzer rule rewrites a list whose every element is
  a 32-character hex string into the column's `FixedSizeBinary(16)` literals
  before DataFusion's type coercion, which has no common type for the two.
  It is the `IN` counterpart of `TraceIdHexLiteralPlanner`, which
  `sql_in_list_to_expr` never consults.
- **The SQL complexity guard prices a flat literal list.** It used to charge
  one unit per literal and comma, so a 1,000-key list scored about 2,000
  against the 1,000-token bound and every such lookup was refused. A flat
  `IN` list whose every element is a literal (a bare `'...'` string, an
  `X'...'` hex string, or a signed or unsigned number) now costs one unit
  plus one per 64 literals, rounded up: 17 for 1,000 keys. It is safe because
  the walks the guard protects recurse per tree level and the parser holds
  the list as one `Vec` of leaves under one `InList` node, so its length adds
  width, not depth; the guard's sound invariant (no more tree levels than
  counted tokens) still holds: the list adds at most two levels, the
  `InList` node and a unary minus over a signed literal, and is charged at
  least two units, one for the list and one for its first 64 literals.
  Anything else between the parentheses declines
  the allowance. A flat list of more than 4,096 literals is refused with the
  existing typed error, whose message names the list cap. Every other
  token's cost and the global bound are unchanged. k stays 1,024: a list of
  1,025 to 4,096 literals passes the guard, carries no key and is answered by
  the residual filter.
- **Slice ticket version 12.** Version 11's layout plus, on a logs block,
  the equalities' count (0 allowed) and the key-set section (field, key
  type, a count of 1 to 1,024, the `key8`s strictly ascending), and, on a
  spans block, a trace-id list (a count of 1 to 1,024, the 16-byte ids
  strictly ascending) after the version 9 block's single optional trace id.
  It is written only when a block carries a set; versions 8 to 11 encode
  byte for byte as before, each pinned by golden bytes. Version 12 is a
  slice-surface version: the client surface refuses it, at mint as
  `KeySetOnClient`. The ticket is an ephemeral MAC'd wire format, not a
  persistent one: every byte is under the keyed MAC, a worker on version 11
  refuses a version 12 ticket on its version byte after the MAC verifies,
  and no migration class applies. Decision 6 says a spans list without the
  bump would be lost and the read widened; it would not change rows either
  way, because production workers decode a slice ticket with
  `SqlTicketKeys::decode` (flight/service.rs:632, flight/slice.rs:150),
  which drops the pushdown block and re-plans the fragment from the
  statement text. What version 12 changes in practice is the mixed-version
  rollout: a worker on version 11 refuses these tickets, an error rather
  than wrong rows.

| amendment check | target | miss | source |
|---|---|---|---|
| `IN` rows, logs and spans, 1, 10, 100 and 1,000 keys | rows equal the union of the per-key equality answers; `keysProbed` equal to the list's distinct key count | a missing or extra row, or another count | services/ravel-server/tests/sql_key_in.rs:567 |
| 1,000-key list on a 13-bit leaf | the part uncovered (`skippedByBudget` 1, `partsCovered` 0) after 1 leaf GET, rows exact | a second leaf GET, or a covered part | services/ravel-server/tests/sql_key_in.rs:567 |
| 1,025-key list, and a list beside an equality | no route (`keysProbed` 0, 0 leaf GETs), rows exact; the 1,025-key list carries no key set, the list beside an equality carries its set to tier 1 | a routed set, or a wrong row | services/ravel-server/tests/sql_key_in.rs:567 |
| logs set every key of which an object lacks, routed and on a 13-bit leaf | that object pruned: `segmentsPrunedByKeyIndex` 3 for ten keys of one object (routed), 2 for 1,000 keys of two objects (tier 1), rows exact | a kept object, or a wrong row | services/ravel-server/tests/sql_key_in.rs:730 |
| tier-1 set probe above `B_run`, logs and spans | the prefix and 1 ranged read, 2 KEY_IDX GETs | 1 + the distinct touched buckets | crates/ravel-query/src/log_fetcher.rs:17915; crates/ravel-query/src/span_fetcher.rs:3745 |
| tier-1 set mixing present and absent keys, below and above `B_run`, logs and spans | exactly the union of the present keys' blocks, absent keys in empty and in occupied buckets | `Absent`, a dropped object, or another block set | crates/ravel-query/src/log_fetcher.rs:17998; crates/ravel-query/src/span_fetcher.rs:3745 |
| ticket versions | 8 to 11 byte identical; 12 round-trips both sections; a spans `IN` never encodes as 9 | any byte change, or a version 9 spans `IN` | crates/ravel-sql/src/flight_ticket.rs:2707 |
| version 12 decoder | a property round trip of 1 to 1,024 keys on both blocks at the version chosen; a malformed logs or spans set section a typed error | a lost section, another version, or an accepted malformed section | crates/ravel-sql/src/flight_ticket.rs:4971; crates/ravel-sql/src/flight_ticket.rs:2790; crates/ravel-sql/src/flight_ticket.rs:2857 |
| complexity guard | a 1,000-literal list passes at 17 units, 4,097 literals refused naming the cap, a deep statement of the same token count refused | any other outcome | crates/ravel-sql/src/complexity_guard.rs:1627; crates/ravel-sql/src/complexity_guard.rs:1651; crates/ravel-sql/src/complexity_guard.rs:1677 |

Refs: #3705, #3692

## Amendment (issue #3707): Stage 1 on real S3, and the leaf switch stays off

<!-- amendment-applies: sections="5. The tail part's leaves are built incrementally, under a pair budget; the switch defaults on after Stage 1|Consequences|Acceptance (pre-registered; a figure outside its band is a miss, investigated before the epic closes)" pointer="Stage 1 amendment" -->
<!-- amendment-supersedes: phrase="a 1,001-key list served by the index" pointer="Stage 1 amendment" -->

Stage 1 ran on two boxes. Both were c6a.4xlarge in us-east-1 against
same-region S3, on the correlated corpus of 20,000,000 traces over 24 hours
(seed 3692), with a 16 GiB process budget and a SQL pool of 4 GiB per query:

- Box C ran build b54ecc52a. It skipped the 24-part state (row 9's
  24-part figures) and the row 12 scale states, and both compaction states
  failed or did not run (#3829).
  It was pre-registered in issue #3692 comment 6688876402 and reported in
  comment 6698223574. Every fold that did work stamped a null report, a
  harness defect (#3918, fixed by #3919), so row 7 was lost.
- Box D ran build af3986e92 over the fold states only, to measure row 7.
  It was pre-registered in comment 6699464859 and reported in comment
  6700944105.

The evaluator's verdict is `fail` on both runs, and it stands. Each
figure below that is in its miss band, or that Stage 1 did not measure,
names the issue that owns it. A figure short of its target but clear of
its miss line is recorded, with its cause where Stage 1 established one:
- rows 1 and 2's wire bytes;
- row 6's objects past the probe, owned by #3918 because the figure's
  basis is the harness's;
- rows 9 and 10's leaf GETs.

### What each row measured

| row | Stage 1 figure | reading | source |
|---|---|---|---|
| 1, 2 | 1 covering part, 2 leaf GETs, 2 data GETs, 8 GETs in all, rows exact; wire 325,437 B; 1 h window p50 0.86 s | over the 300 KB target, well under the 1 MB miss line; box B measured 325,395 B before T5 | comment 6698223574 |
| 3 | first read 8,192 B per candidate object, rows exact | holds | comment 6698223574 |
| 4 | warm: 0 data GETs, 0 leaf GETs, 1 resolve GET | holds | s3://ravel-inv-3692-d-runs/investigations/runs/investigations-20261106T154511Z-47463-23195/out/summary.s3.txt |
| 5 | q20 on leaves: 1 object opened, 6 GETs, 407,161 B, p50 0.68 s, 4 rows exact | holds; box B, before T5, opened 497 objects with 1,470 GETs | comment 6698223574 |
| 6 | q20 unfolded: 970 `keyIndex` GETs, 6 GETs past the probe, scan wire 989,537 B, rows exact; `objects_past_probe` 497 against the target's holders (1); 523 `hits` objects in this load against the band's 398 | under the miss lines on GETs and wire; the objects-past-probe target misses, as on box B; the cause is not established, and #3918 checks the figure's basis; whole reads of absent-key objects cannot be counted, since the stats carry no per-object breakdown | comment 6698223574 |
| 7 | spans: 240 ranged section GETs (2 x 40 new entries x 3 passes) and 1 previous-leaf GET, 3 passes, peak RSS 1,079,029,760 B; logs: 1,188 (2 x 22 x 27) and 6, 27 passes, peak RSS 1,990,848,512 B; uncovered entries 0 | inside the pass-end slice amendment's rule at `G` = 3 and 27, and not a rebuild (only new entries' sections were read on each pass); the pass counts and the logs section GETs miss their pre-registered values (below); #3918 reads the row per pass, and #3927 owns the advance's cost | comment 6700944105 |
| 8 | spans trace_id 4.38 %; logs trace_id 5.87 %, request_id 28.82 %; HEAD bytes per (part, field) not reported on this build | spans' leaf share holds; **logs trace_id misses** (over 5.0 %): a leaf costs about 11 B per pair on every field, so the share is this corpus's pair density (below), and #3927 carries the miss into the logs switch decision; request_id is restated below; the HEAD half is not measured (#3928) | comment 6698223574 |
| 9 | 744 parts: 744 covering, 747 resolve GETs, 1,451 leaf GETs, 0 past the ceiling, rows exact | under the target's exact 2 x 744 = 1,488, so the target misses; under the miss line of 2 per part; consistent with decision 2's rule that a bucket the directory says is empty costs no GET, not checked per part | comment 6698223574 |
| 10 | 2,160 parts: 1,994 leaf GETs, 1,136 past the ceiling, rows exact | under the exact 2,048 leaf GETs, so the target misses; not over 2,048, the miss line; read as row 9; 1,136 past the ceiling as predicted | comment 6698223574 |
| 11 | rows exact and `keysProbed` equal to the list size at every size on both tables; logs request_id at 100 keys: 105 leaf GETs on its one covering part; spans and logs trace_id at 100 and 1,000 keys: the part `Uncovered` (`skippedByBudget` 1) after 1 leaf GET; the 1,001-key controls routed as key sets (`keysProbed` 1,001, `partsCovered` 0) | rows hold; **105 is over the 65 miss line** (below; #3917 owns the cost); the 1,001-key control was stale, and it becomes 1,025 keys (#3918) | comment 6698223574; s3://ravel-inv-3692-d-runs/investigations/runs/investigations-20261106T154511Z-47463-23195/out/calls.jsonl |
| 12 | not run: the 10x and 100x arms were in neither run | not measured; #3928 | comment 6698223574 |
| 13 | 0 rows differ from the oracle in any state run, erasure in flight included; 8 typed 422 refusals of ClickBench q19, q33, q34 and q35 under the 4 GiB pool; the compaction states failed on #3829; the five mutant controls were not run | holds on agreement; the mutant half and the compaction states are not measured (#3928, #3829) | comment 6698223574 |
| 14 | the logs probe side opens 548 of 548 objects at every build-side size | recorded as ADR-2983's Stage 0 baseline (its Stage 0 amendment) | comment 6698223574 |
| 15 | p50 12.45 s, 649 GETs against a formula budget of 466; the logs leg opens every object and reads 12,511 of 12,511 blocks, all dropped by the predicate | **in its miss band**: whole-object reads of non-holders (the pre-registration's "logs leg probing every object"), though under the 20 s line; `journey_b` is a semi-join, `trace_id IN (SELECT ...)`, which carries no literal key until ADR-2983 Stage 2 (#1370) | comment 6698223574 |
| 16 | not run (`baseline = false` on both boxes) | not measured; #3928 | comment 6698223574 |
| 17 | 188 costed statements, 0 without a price basis or a frequency | holds | comment 6698223574 |

### Row 7: the advance is incremental in sections, not in leaf bytes

The passes are `G` over the whole tail's pairs, carried pairs included,
as the pass-end slice amendment states. They are not a count over the new
hour's pairs:

- spans holds 20,833,333 trace_id pairs at one field and share 8,000,000,
  so `G` = 3;
- logs request_id holds 104,166,665 pairs at share 4,000,000, so `G` = 27,
  and trace_id holds 20,833,333, so `G` = 6;
- a part takes its slowest field's count, so logs takes 27 passes and
  writes 27 + 6 = 33 leaves.

The pre-registration predicted 1 or 2 passes for spans and 1 to 3 for
logs. Those figures came from leaf sizes, not pair counts, so both
missed. Its logs miss line for section GETs, 1,140 (2 x tail entries,
a total), assumed one pass. The 1,188 measured is over it because of the
27 passes, not because the fold rebuilt: it read 22 sections per pass
(594 = 22 x 27) where a rebuild reads 570, carried 548 entries, and read
each previous leaf once. The pass-end slice amendment's miss is over
2 x tail entries x `G`, and both signals are inside it.

The run also shows what that amendment's rule costs. Every advance
re-reads the new sections once per pass. It also reads every previous
leaf, keeps those bytes for the whole build outside the pair budget (the
#3704 amendment), and rewrites the whole leaf set. Measured with a 25-hour
tail:

- spans read 25,444,908 section bytes and wrote 227,528,100 leaf bytes in
  182.7 s;
- logs read 1,301,909,733 section bytes and wrote 1,365,715,342 leaf
  bytes in 305.8 s.

At the same rate per hour, and about 10.9 B per pair as measured, both
tails stay under the 250,000-entry seal threshold for 30 days, and the
cost per advance grows with them. The table is arithmetic on the rule and
these stamps, not a measurement:

| tail age | spans: passes, section GETs, leaf bytes per advance | logs: passes, section GETs, section bytes, leaf bytes per advance |
|---|---|---|
| 25 h (measured) | 3, 240, 0.23 GB | 27, 1,188, 1.30 GB, 1.37 GB |
| 7 days | 18, 1,440, 1.53 GB | 175, 7,700, 8.44 GB, 9.18 GB |
| 30 days | 75, 6,000, 6.55 GB | 750, 33,000, 36.2 GB, 39.3 GB |

Because the previous leaf bytes are held in memory, spans' fold RSS would
pass row 7's 2 GB miss within about a week of tail. Logs is within
9,151,488 B of that line with one day of tail. Each pass also ends a
slice, so the slice count grows with `G`: 27 request_id slices after one
advance, where the repair's one-pass build wrote 5. By the pass-end slice
amendment, a multi-key probe pays per slice it touches. Issue #3927 owns
bounding the advance by the new hour, and it is a precondition for the
switch.

### Row 11: the leaf GET bound is per slice

The pass-end slice amendment already charges `1 + min(k, 2^bits, B_run)`
GETs per slice a key set touches, and Stage 1 measured that charge. The
logs request_id field of the `folded_leaves` part has 5 slices. A 100-key
list touches all 5, about 20 keys each, so it costs 105 leaf GETs on one
part (5 x (1 + about 20)), over the row's 65: 5 prefix GETs and 100
bucket GETs. The 10-key list cost 15 (5 + 10) against a per-part target
of 11. The 15 misses the target; the 105 is over the miss line. Both
stand for this run, and #3917 owns the cost. This amendment changes the
band after a measurement crossed it: from here on, row 11's leaf GET
target is at most
`1 + min(distinct buckets, 64)` GETs per (part, slice) touched, and the
miss is over 65 on one slice. The basis for the change is the pass-end
slice amendment's per-slice charge, written before Stage 1, together
with the router's per-slice plan (`plan_part`, key_index_route.rs). Two
things are not a basis: the measurement, and an argument that a per-part
bound was never meant. The 105 GETs ran serially, about 70 ms each
(planInit 7,419 ms), so this 100-key list took a p50 of 7.64 s on leaves
against 3.01 s unfolded. Issue #3917 owns reading the runs concurrently.

On the single-slice 13-bit leaves (spans, and logs trace_id), lists of 100
and 1,000 keys touch more than `B_run` = 64 buckets, and the bridged read
exceeds `entry_count x T1_BYTES`. Those parts are `Uncovered` after the
prefix GET, which is the rule as written. Lists of 10 keys are covered.
The constants k = 1,024, `B_run` = 64 and `T1_BYTES` = 11 KiB stand:
nothing Stage 1 measured argues for other values while bucket reads stay
serial. #3917 is the change that would make a larger `B_run` cheaper than
bridging.

Row 11's over-cap control is a list of 1,025 keys, one over k
(decision 6 and the key set amendment), not 1,001. A 1,001-key list is
within k: Stage 1 routed it as a key set (`keysProbed` 1,001), and the
router left the part unread past the prefix (`skippedByBudget` 1,
`partsCovered` 0), rows exact. #3918 changes the harness
control.

### Row 8: request_id by key cardinality

A leaf costs about 11 B per (key, entry) pair for every field Stage 1
measured:
- spans trace_id, 10.9 to 11.2 B;
- logs trace_id, 11.2 B (224,560,177 B over 20,000,000 pairs);
- logs request_id, 11.0 B.

A field's leaf share of part bytes is therefore set by its pairs per part
byte, which its cardinality sets. Row 8's 2.5 % logs target came from
T12's one logs measurement, and it bounds that pair density, not the
leaf's cost per pair. request_id carries one key per row: 100,000,000
pairs in box C's `folded_leaves` part against trace_id's 20,000,000. So
its share there, 28.82 %, is about five times trace_id's 5.87 %.

As the Stage 1 pre-registration said it would, this amendment restates
row 8 for request_id only:
- **A field with one key per row:** the row reports leaf bytes per pair,
  with a target of about 11 B and a miss over 22 B (2x, the row's own miss
  factor).
- **Every other logs field, trace_id included:** the 2.5 % target and its
  5.0 % miss stand.

Logs trace_id misses at 5.87 %. The other half of row 8, HEAD bytes per
(part, field) at slices x 194 B, was not measured. The fold report on
this build carries no `head_bytes_per_part_field`, so that half stays
predicted, and it grows with the slice count (row 7 above).

### The switch

Decision 5 defaults `build_key_index_leaves` on, for both signals, once
rows 7 and 8 hold. It stays off for both:

- **Logs** misses row 8 on trace_id.
- **Spans** holds row 8's leaf share (4.38 %), but not its HEAD bytes,
  which were not measured. On row 7 it is inside the `G` rule, and its
  pass count missed the pre-registered value. The row 7 projection above
  shows that an advance's cost and held memory grow with the tail.
- **The switch is one bool.** It is `CatalogConfig::build_key_index_leaves`,
  the server's `--fold-key-index-leaves`, and `FoldTaskConfig`. A
  spans-only default needs a per-signal flag, which is not a change this
  ADR makes.

#3927 holds both items: bounding the advance, and then the per-signal
switch, with a figure at 7 days of tail pre-registered. Until it closes,
the flags keep their meaning, and an operator who turns the switch on
pays the per-advance cost above. (Superseded: the leaf-default amendment
below turns the switch on by default for every signal, after ADR-3939's
Stage 2.)

### Follow-ups

- #3913: carry two- and three-value key `IN` lists, which DataFusion
  rewrites into disjunctions, as key sets.
- #3917: read a key set's leaf bucket runs concurrently.
- #3918: the harness items, which are the 1,025-key control, the row 7
  `miss_if` read per pass, the basis of row 6's `objects_past_probe`, and
  the FLIPS entry. Its fold report and error-count parts landed as #3919
  and #3922.
- #3927: bound the advancing fold's leaf build by the new hour, then the
  per-signal switch.
- #3928: measure what Stage 1 did not on the shipped build, which is row
  8's HEAD bytes, row 9's 24-part figures, row 12, row 13's mutant
  controls and row 16.
- #3812 (the unfolded spans `IN` death) did not reproduce after T7, and
  #3829 (compaction L1 PUTs) still fails. Both stay open.

| amendment check | target | miss | source |
|---|---|---|---|
| row 7, section GETs per advance | 2 x (new + still uncovered) x `G` ranged GETs, plus one GET per previous leaf | over 2 x tail entries x `G`, or sections read per pass over the new and uncovered entries | measured 2026-11-07, comment 6700944105 |
| row 7, passes | `G`, the greedy partition of each field's pairs over the whole tail under its share, the part's slowest field | other than `G` without a rebuild | measured 2026-11-07, comment 6700944105 |
| row 8, logs, every field except a field with one key per row | at most 2.5 % of part bytes | over 5.0 % | measured 2026-11-06, comment 6698223574 |
| row 8, logs, a field with one key per row | leaf bytes per (key, entry) pair at most about 11 B | over 22 B per pair | measured 2026-11-06, comment 6698223574 |
| row 11, leaf GETs | at most `1 + min(distinct buckets, 64)` per (part, slice) touched | over 65 on one slice | measured 2026-11-06, comment 6698223574 |
| row 11, over-cap control | a 1,025-key list is not routed (`keysProbed` 0, 0 leaf GETs), rows exact | a routed 1,025-key list | predicted; services/ravel-server/tests/sql_key_in.rs:567 |
| advance cost at 7 days of tail | section GETs, leaf bytes and held memory per advance bounded by the new hour's pairs | the 7-day projection above | predicted; #3927 |

Refs: #3707, #3692

## Amendment (issue #3918): row 18, key-set lookup time

<!-- amendment-applies: sections="Acceptance (pre-registered; a figure outside its band is a miss, investigated before the epic closes)" pointer="row 18 amendment" -->

Rows 7 and 8 judge what the leaf build costs the fold: its section reads,
its memory and its leaf bytes. No row judges how long a lookup routed
through the leaves takes. Box C measured that cost. Its logs request_id
`IN` list of 100 keys took a p50 of 7.64 s through the leaves against
3.01 s unfolded, because the router read 105 leaf GETs one after another
(the Stage 1 amendment, row 11; #3917). Comment 6703881894 on #3927 makes a
lookup time no higher than the unfolded one a precondition for the switch.
Row 18 is that precondition. It is pre-registered here, before the run
that measures it.

The harness measures it in a state of its own, `advanced_leaves`, which
runs after `mixed` and that state's fold advance and folds nothing itself.
It sends the `IN` lists of 10 and 100 keys on logs request_id, logs
trace_id and spans trace_id, 20 cold calls each, against the catalog the
advance left. The state fails, and the row is not run, unless the advance
ran with the leaf switch on and the logs request_id leaves carry more
slices per part than the leaf rebuild wrote. Each cell of the row is one
field and list size. It compares the cell's p50 with the p50 of the same
statement in the same run's `unfolded` state.

The row is measured after an advance because each advance adds slices,
and a lookup pays per slice it touches (the pass-end slice amendment).
Box D's logs request_id field went from 5 slices after the leaf rebuild to
27 after one advance (the Stage 1 amendment, row 7). A lookup measured on
the rebuild's leaves alone would understate the cost the switch turns on.

The bound allows for noise, because 20 cold calls on real S3 vary. Box C's
logs trace_id list of 100 keys read a p50 of 2.73 s folded against 2.78 s
unfolded, and both were answered by the tier-1 probe, since the folded part
was `Uncovered`. The interquartile range of that statement's 20 unfolded
cold calls was 0.149 s: 2.706 s at the 25th percentile and 2.855 s at the
75th, recomputed from the calls.jsonl that row 18's source names. So "no
higher than the unfolded p50" in comment 6703881894 is read here as no
higher beyond that noise. The noise is the larger of 5 % of the unfolded
p50 and half the unfolded statement's interquartile range over its cold
calls, and the bound is the unfolded p50 plus that noise. For that
statement the bound would be 2.914 s: 5 % is 0.139 s and half the range is
0.074 s. For logs request_id at 100 keys it is 3.197 s, where half the
range, 0.186 s, is the larger term. Box C's 7.64 s is far over it.

A cell whose covering part went `Uncovered` in any of its cold calls is not
measured. That covers a part with no leaf for the field, one skipped by
budget, one past the ceiling, a rejected leaf and a refused reservation.
Its time is the tier-1 probe's, not the leaves', so it is neither a hold nor
a miss, and the run's verdict is at best incomplete. The switch does not
turn on for a field while any of its cells is not measured or misses.

The unfolded baseline holds the base data only, while `advanced_leaves`
holds the base plus the tail hour. The comparison is against a state with
fewer objects, which makes the bar harder for the leaves, not easier.

The row is predicted to hold only after #3917 lands, which reads a key
set's leaf bucket runs concurrently. On the build Stage 1 measured, logs
request_id at 100 keys took 7.64 s on the leaf rebuild's 5 slices, already
over its bound before any advance added slices. The switch does not turn
on for a signal while this row misses for that signal.

Refs: #3918, #3692

## Amendment (issue #3939, key-set ceiling): the leaf GET ceiling scales with the key set, and a part is admitted against its own tier-1 cost

<!-- amendment-applies: sections="2. One tier-2 router in ravel-query, shared by spans and logs|7. What the statistics say, and what the harness asserts|Consequences|Acceptance (pre-registered; a figure outside its band is a miss, investigated before the epic closes)" pointer="key-set ceiling amendment" -->
<!-- amendment-supersedes: phrase="Six outcomes, not five" pointer="key-set ceiling amendment" -->
<!-- amendment-supersedes: phrase="Ten statistics fields, not seven" pointer="key-set ceiling amendment" -->
<!-- amendment-supersedes: phrase="`L_max` = 2,048 leaf GETs for the statement" pointer="key-set ceiling amendment" -->

Date: 2026-11-08. Owner decision of the same day, under ADR-3939's
multi-day amendment.

**Why.** `L_max` = 2,048 is ADR-2707 decision 5's point-lookup budget, two
GETs for each of `P_max` = 1,024 parts. Decision 2 applied the same constant
to key sets, whose per-part charge is `1 + min(k, 2^bucket_bits, B_run)`.
With ADR-3939's day parts a 100-key `request_id IN` list over 30 days
charges 30 x 126 = 3,780, so the ceiling admits 16 of 30 days and sends 14
days of 552 entries each to the tier-1 probe at 2 x 552 = 1,104 ranged GETs
a day: the ceiling refuses 126 leaf GETs to spend 1,104 on the same part.
A ceiling meant to bound cost was inverting it.

**The rule.**

- The per-statement ceiling is `P_max x (1 + min(k, B_run))` leaf GETs for
  a set of `k` keys: 1,024 x 2 = 2,048 at k = 1, exactly ADR-2707's budget,
  and 1,024 x 65 = 66,560 at k >= 64. It is an absolute cap on the
  statement, not a per-part budget: it charges each part as if the set sat
  in one slice, while a part's real worst case (next bullet) is up to
  `S + k` over its `S` touched slices. The per-part tier-1 test is the
  bound that keeps the leaf route no dearer than tier 1; the cap only
  bounds how many leaf GETs one statement may issue. Admission charges each
  part's worst case against the cap in order, and after each wave it
  refunds a probed part's charge down to the GETs it actually issued, so
  the worst-case division is the guaranteed minimum it admits:
  floor(66,560 / 126) = 528 logs day parts at k = 100 and
  floor(66,560 / 1,050) = 63 at k = 1,024 (a day part's 26 + 1,024). Keys
  that share bucket runs, or a slice that stops early, leave headroom that
  admits more. Parts past the cap fall to tier 1, as today. A single-key lookup touches one
  slice per part, so its charge is 2 and its behaviour is unchanged.
- A part is admitted only when its worst case, `sum over touched slices of
  (1 + min(k_s, 2^bits, B_run))`, is at most 2 x the part's segments in
  the routed snapshot, the tier-1 probe's cost for those segments (ADR-2707
  decision 5: two ranged GETs per object; three as measured on spans, two
  being the conservative value). The per-segment tier-1 cost amendment
  below charges a segment that tier 1 reads whole in one GET at 1, not 2. The routed snapshot is already narrowed
  to the statement's time window, so this is the part's segments in that
  window, not its `entry_count`: a one-hour window over a logs day part
  holds about 23 of its 552 segments, a tier-1 cost of about 46. A part
  over that is left to tier 1 with 0 leaf GETs, never scanned, and counted
  in `parts_over_tier_one` (stats `partsOverTierOne`, outcome
  `over_tier_one`), not in `parts_uncovered`. For a logs day part wholly
  in the window at 100 keys this is 126 against 1,104. The charge uses each slice's own key count `k_s`, so a set of
  `k` keys costs at most `S + k` over a part's `S` touched slices: at
  k = 1,024 (`KEY_SET_MAX_KEYS`) a logs day part costs at most 26 + 1,024
  = 1,050 against 1,104 and is admitted at tier 2 when the whole day is
  in the window. Reaching 65 GETs in
  every one of 26 slices would take at least 1,664 keys.
- `P_max`, `B_run`, `T1_BYTES` and the admission order (descending
  `entry_count`, ties by descending `watermark_hour`) are unchanged. The
  returned-budget rule after GET 1 is unchanged. `KEY_INDEX_LEAF_GET_CEILING`
  becomes the k = 1 value and the router computes the statement's ceiling
  from `k`; `key_index_root_shape` returns the pair unchanged, since no root
  lint consumes it yet.

**Statistics and outcomes.** A part left to tier 1 by this test is its own
outcome. `stats.keyIndex` and the spans entry of `stats.signals[].keyIndex`
carry eleven fields: the ten the #3702 amendment lists, with
`partsOverTierOne` rendered third, after `partsUncovered`.
`ravel_query_key_index_parts_total{signal, outcome}` takes seven `outcome`
values, the six the #3702 amendment lists and `over_tier_one`.
`partsUncovered` keeps meaning a part with no leaf for the field.

**Cost.** No persistent format changes. Bytes stay bounded by the per-part
test: at about 11 KB a leaf GET a statement admitted up to its tier-1 cost
moves fewer bytes than the probe it replaces (a tier-1 probe of one absent
object is `T1_BYTES` = 11 KiB plus its footer). The memory reservation per
decoded frame (`decoded_bound`) is unchanged; with 16 parts in flight and
16 bucket reads each after #3917, at most 256 frames are reserved at once.

**Predicted figures (ADR-3939 day parts, logs request_id, box D rates).**

| lookup | leaf GETs | covered | basis |
|---|---|---|---|
| 30 days, no range, 100 keys | 30 x 126 = 3,780 of a 66,560 ceiling | 30 of 30 (16 of 30 under the old constant) | predicted; comment 6700944105 |
| 30 days, no range, 1 key | 60 of 2,048 | 30 of 30 | predicted |
| 30 days, no range, 1,024 keys, logs | at most 30 x 1,050 = 31,500 of a 66,560 ceiling; each day part at most 1,050 <= 1,104 | 30 of 30 at tier 2 | predicted |
| 64 or more day parts, no range, 1,024 keys, logs | the cap admits at least 63 parts (63 x 1,050 = 66,150 <= 66,560), more as refunds free headroom | at least 63 at tier 2, the rest at tier 1 | predicted |

**Acceptance (added rows; predicted, a figure outside its band is a miss).**

| row | target | miss | source |
|---|---|---|---|
| 19 key-set ceiling: a 100-key logs request_id list over 30 day parts | 30 of 30 parts covered, `parts_beyond_ceiling` 0, leaf GETs at most 3,780, 0 tier-1 probes on covered parts | any part beyond the ceiling | predicted; services/ravel-server/tests/sql_key_in.rs |
| 21 the cap at the largest set: a 1,024-key logs request_id list over 64 day parts | at least 63 parts covered at tier 2, covered plus `parts_beyond_ceiling` equal to 64, rows exact | fewer than 63 covered, or any wrong row | predicted; the admission loop in key_index_route.rs `route_parts` |
| 20 per-part tier-1 test: a part whose worst case exceeds 2 x its segments in the routed snapshot (its tier-1 cost since the per-segment tier-1 cost amendment) | left to tier 1 after 0 leaf GETs, counted in `parts_over_tier_one` and not in `parts_uncovered`, rows exact | the part probed at tier 2 | predicted; the admission loop in key_index_route.rs `route_parts` |
| 11 (restated) single-key ceiling | a 1-key lookup over 1,025 parts admits 1,024 and leaves 1 beyond the ceiling, as before | any change | predicted; key_index_route.rs `ADR_CEILING` |

Tests the implementing task names, each with the mutant it fails on:
`a_key_set_ceiling_scales_with_the_set_size` (mutant: the constant
ceiling; fails on `parts_beyond_ceiling` > 0 at 30 parts x 100 keys),
`a_single_key_ceiling_is_unchanged_at_2048` (mutant: `k` applied at k = 1;
fails on the 1,025-part control), `a_part_costing_more_than_its_tier_one_probe_is_left_to_tier_one`
(mutant: the test dropped; fails on a leaf GET against a 2-entry part
probed with 100 keys). The row 18 time bound and the harness's
`advanced_leaves` state are unchanged.

## Amendment (issues #3927 and #3939): the leaf switch is on by default

<!-- amendment-applies: sections="Amendment (issue #3707): Stage 1 on real S3, and the leaf switch stays off" pointer="leaf-default amendment" -->

Date: 2026-11-14. The Stage 1 amendment kept `build_key_index_leaves` off
for both signals until the advance was bounded and a per-signal decision
was made. Epic #3939 did both. ADR-3939 seals the tail at the UTC day, so
an advance rebuilds one day's leaves rather than the whole tail's. Its
Stage 2 ran on real S3, and the figures are in ADR-3939's D3' results
amendment. #3927's precondition (comment 6703881894) was a leaf-routed
key-set p50 no higher than the unfolded p50 at 10 and 100 keys, on a tail
that has advanced at least once. Run D measured it for every key field:

| key field | 10 keys, leaf / unfolded | 100 keys, leaf / unfolded | source |
|---|---|---|---|
| logs request_id | 1.28 / 16.85 s | 3.02 / 11.88 s | comment 6847040976 |
| logs trace_id | 1.12 / 17.29 s | 2.19 / 7.92 s | comment 6847040976 |
| spans trace_id | 1.10 / 15.06 s | 1.81 / 5.51 s | comment 6847040976 |

So the owner decided on 2026-11-13 to turn the switch on, and on
2026-11-14 to keep it one switch rather than split it per signal. It is on
for logs, spans and metrics:

- `ravel-server` builds leaves in every fold it runs unless
  `--no-fold-key-index-leaves` is passed. `ravel-cli catalog fold` builds
  them unless `--no-key-index-leaves` is passed. The old opt-in flags
  (`--fold-key-index-leaves`, `--key-index-leaves`) are still accepted and
  conflict with their opt-outs. A mode that runs no fold starts with no
  flag, and refuses a leaf flag only when it is passed.
- `CatalogConfig::default` keeps `build_key_index_leaves` false, so the
  library stays opt-in and the binaries decide.
- Metrics follows the same switch: a metrics fold now builds the
  `label_value` leaf and seals at UTC days by default. ADR-3694's
  leaf-default amendment records that, and `--no-fold-metrics-label-index`
  still turns off the metrics leaf alone.
- The first fold with the switch on re-partitions a tenant's history into
  UTC-day parts and builds every day's leaves once (ADR-3939 decision 4).
  Every folder of a tenant must run this version and agree on the switch.
  docs/catalog-and-mvcc.md carries the upgrade note.

Not measured, and accepted with the decision: ADR-3939's F3 (per-part
leaf GETs and `SlowDown` responses), and A1, W1 and A2, which read one
build pass over their band on a fold that also sealed a day.

Refs: #3927, #3939

## Amendment (issues #4018 and #4297): the key-index repair builds under the pair budget

<!-- amendment-applies: sections="Amendment (issue #3704): the pass rule, what the pair budget bounds, and uncovered entries" pointer="pair-budget repair amendment" -->

Date: 2026-11-16. The #3704 amendment lists the `--rebuild-key-index`
repair among what the pair budget does not bound, as a build in one pass
with no budget. That is retired. `Catalog::rebuild_key_index` builds each
part it visits with the fold's own build, in the same passes, under
`key_index_build_max_pairs` from its catalog config, and `ravel-cli catalog
fold --rebuild-key-index` sets that from `--key-index-build-max-pairs`
(default 8,000,000; the flag no longer conflicts with the repair).

The bound is the #3704 amendment's pass rule. A repaired part has no
previous leaf to carry and holds no LABEL_DICT pairs, so the pairs it holds
are at most `max(share, R) + 1` per field, `share = max(1, budget / F)` and
`F` the fields the repair builds for that part, and at most `budget + F`
for the part when no key8 run exceeds a share. For a logs day at the
default budget, two fields at a share of 4,000,000, that is at most
8,000,002 pairs, 8,000,002 x 88 B = 704,000,176 B, about 0.70 GB at the
88 B upper-bound estimate, where the one-pass build held about 6.8 GB
(predicted, never measured: see the measured repair amendment at the end;
ADR-3939, "Decision 2, clarified"). The rest of the list above still adds
to it: sections in flight, the encoded leaves of one pass, per-entry
bookkeeping, and a key8 run over its share. Parts are built one at a time,
so a batch of parts holds no more than its largest part.

The price is reads. Every pass reads every section of the part again (no
longer so for a section the repair holds, see the section hold amendment
below): two ranged GETs per entry per pass while the footer fits the
8 KiB suffix.
100,000,000 `request_id` pairs at a share of 4,000,000 take at least
`ceil(100,000,000 / 4,000,000) = 25` passes, so a logs day of 552 entries
costs at least 2 x 552 x 25 = 27,600 ranged GETs and 25 x 552 x 2.19 MB,
about 30.2 GB of section bytes (ADR-3939, "Two costs the decision did not
count", for the entry count and the per-read size). A lower
`--key-index-build-max-pairs` lowers the held pairs and raises the passes
in proportion. These figures are predicted from the pass rule and pinned
in process (`the_repair_holds_at_most_the_pair_budget_and_matches_the_fold_at_that_budget`
in crates/ravel-catalog/src/key_index_rebuild.rs and
`the_pair_budget_reaches_the_rebuild` in services/ravel-cli/src/catalog.rs);
no repair over a real logs day has measured them. See the measured
repair amendment at the end for the real-S3 figures these predicted.

Refs: #4018, #4297

## Amendment (issue #4350): the pair-budget repair measured

<!-- amendment-applies: sections="Amendment (issues #4018 and #4297): the key-index repair builds under the pair budget" pointer="measured repair amendment" -->
<!-- amendment-supersedes: phrase="the one-pass build held about 6.8 GB" pointer="measured repair amendment" -->

Date: 2026-11-17. Real S3, c6a.4xlarge, main a8a3be09d. One sealed logs
part, E = 548 entries, request_id 100,000,000 and trace_id 20,000,000
pairs, both fields missing (#4347 comment 6942022692). This measures
the pair-budget repair amendment's predicted 25 passes, 27,600 GETs and
30.2 GB of section bytes at E = 552; the measured entry count and
per-read size differ slightly from that prediction's basis.

At the default budget (8,000,000): 25 passes (request_id 25, trace_id
5), 27,400 ranged GETs (13,700 footer + 13,700 section), 28,820,377,200 B
of section reads (2,103,677 B a read), 30 leaf PUTs, 1,309,552,455 B of
leaves, peak RSS 664,260,608 B, wall 589.4 s. At 16,000,000: 13 passes,
14,248 GETs, 14,986,596,144 B, 16 leaf PUTs, peak RSS 1,238,745,088 B,
wall 426.4 s. Spans, E = 800, trace_id only: 3 passes at 8,000,000
(581,789,508 B, peak RSS 864,022,528 B, wall 70.4 s) and 2 at 16,000,000
(387,859,672 B, peak RSS 1,685,831,680 B, wall 52.5 s). ADR-3939 carries
the same figures in its own measured repair amendment.

The pair-budget repair amendment's "the one-pass build held about 6.8 GB"
is a prediction of held pairs from ADR-3939's "Decision 2, clarified", and
no run measured the pairs that build held. What was measured is the
one-pass repair's peak RSS on box D: 8,831,176,704 B for logs and
2,214,277,120 B for spans (#3692 comment 6700944105). RSS also counts the
sections in flight, the encoded leaves and allocator overhead, so it
neither confirms nor refutes the 6.8 GB pairs figure.

Refs: #4350, #4347

## Amendment (issue #4376): the key-index repair holds sections across passes

<!-- amendment-applies: sections="Amendment (issues #4018 and #4297): the key-index repair builds under the pair budget" pointer="section hold amendment" -->

Date: 2026-11-17. The pair-budget repair amendment's "every pass reads
every section of the part again" is narrowed for the repair alone; the
fold's own build is unchanged. `Catalog::rebuild_key_index` keeps each
entry's KEY_IDX section from its first read for the part's later passes,
decoded from memory at no GET, in part order while the bytes held for the
part stay at or under a cap; the first entry that would pass it and every
later entry of the part are read in every pass. Each held section is
reserved against the catalog's memory budget (a refusal ends the holding,
not the repair), and the part's held sections are released when its build
ends, on success and on error. The leaves are byte for byte the same
(test `a_cap_for_every_section_reads_each_section_once` in
crates/ravel-catalog/src/key_index_rebuild.rs).

The held bytes join decision 5's list of what the pair budget does not
bound, under their own cap, `key_index_repair_hold_bytes`, which defaults
to `max(0, 2,000,000,000 - 88 x key_index_build_max_pairs)` bytes: the
2 GB RSS band less the 88 B upper-bound estimate for each pair. That is
1,296,000,000 B at the default 8,000,000 pairs and 592,000,000 B at
16,000,000. `ravel-cli catalog fold --rebuild-key-index
--key-index-repair-hold-bytes` sets it; 0 is the repair as measured.

Measured basis: the measured repair amendment above (#4347 comment
6942022692), whose logs day read 28,820,377,200 B of sections over 25
passes, 1,152,815,088 B for one read of each of its 548 sections, under
the default cap. Predicted, not measured: at the default budget that day
costs 1,096 ranged GETs and about 1.15 GB of section bytes, one read per
section, instead of 27,400 GETs and 28.8 GB; ADR-3939's section hold
amendment carries the same figures and the predicted peak RSS.

Refs: #4376, #4347

## Amendment (issue #4027): a part's tier-1 cost is charged per segment

<!-- amendment-applies: sections="Amendment (issue #3939, key-set ceiling): the leaf GET ceiling scales with the key set, and a part is admitted against its own tier-1 cost" pointer="per-segment tier-1 cost amendment" -->

Date: 2026-11-18.

**Why.** The key-set ceiling amendment admits a part at tier 2 only when its
worst case is at most 2 x its segments in the routed snapshot. Tier 1 does
not spend 2 GETs on every segment. A logs segment at or under the logs
fetcher's `block_range_threshold` (524,288 bytes by default) is read whole
in one GET with no KEY_IDX probe, and a spans segment at or under the spans
fetcher's `trace_probe_bytes` (8 KiB by default) is covered by the tail
probe's first read. For a part made mostly of such segments the old rule
overstated tier 1's cost by up to 2x and kept leaf routes dearer than the
probe.

**The rule.** A part is admitted only when its worst case is at most the
sum of its segments' tier-1 costs in the routed snapshot. A segment costs 1
GET at or under the caller's whole-read bound and 2 otherwise, the ADR-2707
decision 5 value. The router reads the bound from the fetcher it routes
for: `block_range_threshold` for logs, not `plan_whole_object_bound`,
because a keyed segment between the two is still probed; and
`trace_probe_bytes` for spans. The logs bound is capped at
`DEFAULT_LOG_WHOLE_OBJECT_THRESHOLD` (524,288 bytes): `block_range_threshold`
is not pinned there, since `resolve_logs_fetch` sets it to `u64::MAX` when
routing saturates and an operator can set it, and a multi-megabyte whole
read charged 1 would undercharge tier 1 without bound. A logs segment read
whole above the cap is charged 2 (`tier_one_cost_caps_the_logs_whole_read_bound`). `TierOneCost` in
`crates/ravel-query/src/key_index_route.rs` holds the per-band table, with
the code and the test behind each row. The metrics series route keeps the
flat 2 per segment; its fetcher has the same whole-read rule, and charging
it per segment is a separate change.

**What stays.** A probed segment is still charged 2. The probe chain is
longer than 2 reads: `keyed_objects_the_scan_skips_are_probed_not_planned`
lists the reads ahead of the whole-object GET as the tail probe and its
chase, the KEY_IDX prefix and a bucket, so a probed segment can cost more
than 2 and the comparison still leans toward tier 1 there. Raising that
charge would change ADR-2707 decision 5 and is not done here. Outcomes,
statistics fields and `parts_over_tier_one` are unchanged.

The charge still counts GETs, not bytes. `DEFAULT_LOG_REQUEST_COST_BYTES`
prices one request at 1,887,437 bytes (about 1.8 MiB; `log_fetcher.rs`: `b`
extra bytes for `k` saved requests win when `b < k x request_cost`). A
whole read of at most 524,288 bytes therefore costs tier 1 between 1.0 and
about 1.28 request-equivalents, never 2, and a leaf GET of `T1_BYTES`
(11 KiB) about 1.006. A flat 2 overcharges that band by at least 0.72 a
segment; 1 undercharges it by at most 0.28, and the cap is what keeps the
undercharge there. A tier-2 block answer opens the object whole too, so on
a KEY_IDX hit the whole read cancels; but tier 2 never opens a segment its
leaves prune, so each whole-read segment sent to tier 1 trades up to
524,288 bytes for the leaf GETs it saves. A part with `n` whole-read
segments is misrouted to tier 1 when its worst case falls in
`n < worst <= ~1.28 n`. The worst example is 30 segments just under 512 KiB
and a 30-key set on one slice: a worst case of 31 leaf GETs against a tier-1
cost of 30, so the part goes to tier 1 and reads about 15 MiB whole, where
the flat 2 admitted it at 60. A byte-aware comparison is a separate change.

**Figures.** A logs day part of 552 segments now has a tier-1 cost of 1,104
less one for each segment at or under the threshold. The key-set ceiling
amendment's 1,050 at k = 1,024 is admitted while at most 54 of the 552 are.
On run C's investigations corpus 28 of 1,908 logs L0 segments and none of
2,152 spans L0 segments sit at or under the default bounds (#4027 comment
6961331747), so that amendment's predicted figures stand for that corpus.

Refs: #4027, #3939
