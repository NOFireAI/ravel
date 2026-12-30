# ADR-2707: an exact-key index for spans and logs on object storage

Status: Proposed (2026-10-10). Issue #2707 (epic). Stage 0 is measured on
#2707 (release v0.23.0, one c6a.4xlarge in us-east-1, same-region S3).
Persistent format changes: a new KEY_IDX section grammar shared by RLOG and
RSPAN (decision 1), RSPAN trailer version 5 (decision 2), an optional RLOG
section kind (decision 3), a new `.kidx` catalog object and an additive
`SnapshotPartRef` field (decision 4), and an additive tenant-config field
(decision 3). The proto changes land with their implementing tasks, not
with this document. This ADR is the first delivery of ADR-0849's
point-postings item and binds to that ADR's two-level binding (section 1),
routing budget (section 2) and safety lemma (section 3).

Amends: ADR-0064 (`.kidx` leaves carry subject values), ADR-0066 (`TenantConfigRecord` version 4), ADR-0807 (the derived pipeline depth), ADR-0849 (a part-bound point root), ADR-2614 (decision 6)
Amended-by: ADR-3217, ADR-3692, ADR-3694, ADR-3939

## Context

An exact-equality lookup on a high-cardinality key (`trace_id = X` on
spans; `trace_id`, `request_id` or a typed I64 attribute column such as
ClickBench `UserID = N` on logs) should answer in about a second on one
query node, with or without a time range, at a trillion stored rows. Today
its cost grows with the bytes in the time window, not with the matches:

| step | spans | logs |
|---|---|---|
| shard | ingest routes by `blake3(trace_id)` (`crates/ravel-ingest/src/span_router.rs`, `shard_for_span`), but no read path routes by it | sharded by stream, not by any lookup key |
| resolve | reads each commit record twice (a 128-way prewarm, then a sequential include pass, `Catalog::prewarm_commit_records` and `include_l0_if_overlaps` in `crates/ravel-catalog/src/catalog.rs`); the record cache caps at `MAX_CACHE_CAPACITY_PER_TENANT` = 25,000 entries (`crates/ravel-catalog/src/config.rs`), so above that both passes miss | same |
| objects | time only; `SegmentRef` has no key summary (`SpansTableProvider::pruned_segments`, `crates/ravel-sql/src/spans_provider.rs`) | the typed attribute column stamp (min/max), which excludes nothing for a key spread across every object |
| fetch | one whole-object GET per candidate (`GetRange::Full` in `crates/ravel-query/src/span_fetcher.rs`) | whole object, or ranged by policy |
| inside | per-block `[min_trace_id, max_trace_id]` in SKIP_IDX after the GET; BLOOM covers only `service.name` and span name | block `NumRange` (`crates/ravel-sql/src/logs_pushdown.rs`) and POSTINGS, which is capped to low-cardinality fields (ADR-0049 decision 4) |
| entry points | SQL only, with the request's one-hour default window; MCP `ravel_get_trace` takes a required window; no trace HTTP endpoint (#1869, #1987); the distributed coordinator fans out with no pushdown (`distributed_spans_plan`, `crates/ravel-sql/src/distributed_rlog.rs`) | SQL; distributed workers get the default pushdown |

### Stage 0, spans (200 M spans, 20 M traces x 10, 24 h of event time, 4 shards)

Lookups are `SELECT trace_id, span_id, start_ts FROM spans WHERE trace_id =
'<hex>'` over HTTP SQL; A = a 1 h window around the trace, cold; B = the 24 h
window, cold; A-warm = A without a restart. Figures are medians.

| state | objects | load | A cold | B cold | A warm | GETs (A) | bytes (A) |
|---|---|---|---|---|---|---|---|
| default `ravel-cli load` (`--batch-rows 10000`, `--target-bytes 1`) | 80,000 L0 objects of about 52 KB, 4.17 GB (about 21 B/span) | 597 s | 566 s | timed out at 660 s | 552 s | resolve 160,003 | 222 MB |
| the same, compacted and folded | 56 L1 segments, 4.35 GB | compaction 92 min for one shard at defaults, the rest at `--bucket-concurrency 3 --input-read-concurrency 64`; fold 2,411 s | 3.26 s | 3.22 s | 3.08 s | 60 (resolve 4) | 4.35 GB (every segment) |
| 1 M-row batches, unfolded | 800 L0, median 5.4 MB | 110 s | 0.68 s | 3.50 s | 0.35 s | 839 (resolve 803) | 194 MB (36-40 objects) |
| merging path (`--batch-rows 50000 --target-bytes 75000000 --max-flush-delay 60s --pipeline-depth 20`) | 5.39 MB objects, 4 every 60 s | about 3.3 h projected, stopped | (geometry as the 1 M arm) | | | | |

Every completed lookup returned the trace's 10 spans (149 of 149).

What it shows:

1. **Resolve dominates a freshly loaded tenant only when objects are
   small.** At 80,000 objects every lookup reads every commit record twice:
   160,003 GETs, which is 2 per record plus 3, because the 80,000 records
   are above the 25,000-entry cache cap and the two passes evict each other.
   At 800 objects it is 803 GETs: records plus 3, because the second pass
   hits the cache. A tenant with weeks of unfolded hours crosses the cliff
   again, so the double read is fixed regardless (decision 8).
2. **The loader's default object size is the first-order problem.** The
   same data loads 5.4x faster with 1 M-row batches (597 s to 110 s,
   derived), the fresh 1 h lookup goes from 566 s to 0.68 s, and neither the
   3.5 h compaction nor the 40 min fold exists at 800 objects.
3. **The merging path works and is age-paced.** 20 batches of 50,000 rows
   became one 5.39 MB object per shard, so merging is real. The size trigger
   never fired: 250,000 spans per shard were estimated under the 75,000,000
   target, so the estimate is under about 300 B/span against 21.5 B/span
   stored, a ratio under about 14x (derived). Every object waited out the
   60 s age trigger, projecting about 3.3 h. The derived target must make the
   size trigger fire as the last in-flight batch lands (decision 9;
   superseded: see the depth margin amendment below).
4. **Once objects are large or folded, every lookup reads the window
   whole.** Folded: 4.35 GB per lookup for 10 spans, at 1 h and at 24 h,
   because compaction groups by ingest hour and this bulk load put 24 h of
   event time into one ingest hour. Large objects: about 194 MB per 1 h
   lookup. There is no read cache on the spans fetcher
   (`services/ravel-server/src/query.rs` wires none, though
   `SpanSegmentFetcher::with_cache` exists), so warm reads the same bytes
   from S3.
5. **Extrapolation to 1e12 spans** (5,000x; derived, not measured): folded
   with no time range, about 22 TB per lookup, about 4.5 h on one node at the
   measured 1.35 GB/s; a 1 h window in steady state about 1/720 of that,
   about 30 GB, about 22 s.

### Stage 0, logs (ClickBench q20, `SELECT "UserID" FROM logs WHERE "UserID" = 435090932899640449`)

99,997,497 rows, 17,630,976 distinct `UserID`, objects of about 25 MB (the
v0.23 entry recipe), unfolded tenant, stock server.

| figure | measured |
|---|---|
| distinct (UserID, 8,192-row block) pairs per object (offline, 410 objects of about 243,896 rows) | p50 49,899, max 165,431 |
| implied tier-1 KEY_IDX size at 12 B per entry (`key8` plus a `u32` block ordinal, before directories and header) | about 0.6 MB per 25 MB object (49,899 x 12 B), about 2.4%, cited as about 2% elsewhere in this ADR |
| objects per UserID, p50 / p99 / max | 1 / 3 / 213 |
| the q20 key | 4 rows, 1 object, 1 block |
| cold wall (3 passes) | 3.23, 3.27, 5.21 s |
| cold S3 GETs | 2,359: resolve 1, plan 1,133, scan 1,225 |
| cold wire bytes | 1.48 GB (plan 602 MB, scan 877 MB) |
| candidate segments | 410 of 410: the stamp excludes none |
| hot wall | 0.54-0.61 s, 1 GET, cache-served |

The key is extremely selective (4 rows in one block of one object), yet a
cold q20 opens all 410 objects. Hot is already fast, so the index's value for
logs is the cold and larger-than-cache case, which is the production case.

### What ADR-0849 already settles

ADR-0849 built the plane this index lives in: immutable, content-addressed
packs under `catalog/<signal>/idx/`, bound per part to the part's exact
`blake3` (never its `watermark_hour`), a routing budget stated per index type
with a finite ceiling, and the safety lemma under which a missing, stale,
corrupt or version-mismatched pack makes a query slower and never wrong. It
also records that the fold reads commit records and not rows, so a pack
needs a carrier from the stage that can see values to the stage that
publishes packs, and it left that carrier to the first implementing ADR. This
ADR picks the carrier: a per-object section inside the data object, read by
the fold with ranged GETs. The fold already reads data objects to build
column statistics (`crates/ravel-catalog/src/column_stats_build.rs`), but
whole; this reads the section alone: about 2% of each logs object (Stage
0, measured from the distinct pair counts) and about 6% of each spans
object (one 12 B entry per trace per object against 21 B/span stored,
derived; the measured section size is a T7 acceptance figure).

## Decision

```mermaid
flowchart TD
  Q["lookup: field = value<br/>(trace_id, request_id, UserID)"] --> R["resolve: HEAD + parts + tail LIST<br/>each commit record read once (D8)"]
  R --> S["shard routing (spans): shard_for_span per generation<br/>drops every other shard's tail objects and leaf entries<br/>(deferred: see the spans routing deferral amendment)"]
  S --> L2["tier 2, per covering part with a leaf:<br/>GET 1 [0, prefix_len): header + bucket directory<br/>GET 2 one bucket: (key8, entry ordinal, block set)"]
  S --> T["uncovered: tail hours above the watermark,<br/>token-resolved, de-declared, failed leaf"]
  L2 --> C["candidates = leaf matches over covered parts<br/>+ every uncovered segment (ADR-0849 lemma)"]
  T --> C
  C --> L1["tier 1, per candidate without a block set:<br/>footer, KEY_IDX directory, one bucket"]
  L1 --> B["ranged block read: RSPAN block_run_span / decode_trace,<br/>RLOG page ranges for the named blocks"]
  C -->|block set known| B
  B --> X["exact row check: trace_id / column equality,<br/>pending-erasure predicates, time bounds"]
```

### 1. One KEY_IDX section grammar, shared by RLOG and RSPAN, with its own version byte

A new section kind holds, per indexed field, every distinct `(key8, block
ordinal)` pair in the object, sorted, in buckets addressed by a directory.
The grammar is defined once (normative text in docs/log-segment-format.md,
"KEY_IDX"; docs/span-segment-format.md refers to it) and implemented once,
in `ravel-codec`, the crate the two formats already share for codecs and
BLOOM (ADR-0045 decision 1, ADR-0054). Its `version` byte is the section's
own grammar version, separate from either trailer version, exactly as
POSTINGS carries one.

- **Entries.** `key8` is 8 bytes; `block` is the object's block ordinal (the
  SKIP_IDX level-0 block in RLOG, 8,192 rows by default; the SKIP_IDX block
  in RSPAN). One entry per distinct pair; a row whose field is NULL, absent,
  or stored under a type other than the declared one contributes none. For
  logs the indexed value is the one the SQL column reads for the row (the
  merged view, ADR-0049 amendment), so a key held only at resource or scope
  level indexes every block of that stream. What "the value the SQL column
  reads" means for nested and wrong-typed stream entries, and the `version`
  2 an RLOG writer now stamps to say its keys follow it, are in the RLOG
  reader-rule amendment below.
- **Key types** (`key_type` byte): `Id16` (1; a 16-byte id, `key8` = its
  first 8 bytes), `I64` (2; `key8` = the big-endian bytes of the sign-flipped
  bit pattern `(v as u64) ^ (1 << 63)`, the `NumRange` ordering convention),
  `Str` (3; `key8` = the first 8 bytes of the unkeyed blake3 of the UTF-8
  bytes) and `Bytes` (4; `key8` = the first 8 bytes of the unkeyed blake3
  of the value), each as docs/log-segment-format.md's key table defines it.
  `Bool` is never indexed: two values prune nothing.
- **Buckets.** A field's entries are split into `2^bucket_bits` buckets by
  `(u64::from_be_bytes(key8) * 0x9E3779B97F4A7C15) >> (64 - bucket_bits)`,
  a fixed multiplicative mix. The top bits of the key itself (the advisory
  design) are not uniform for an auto-increment or timestamp-shaped I64 key,
  which would put a whole object's keys in one bucket; the mix costs nothing
  and makes the bucket size a function of entry count alone. Entries inside a
  bucket stay sorted by `(key8, block)`, so a probe is a binary search.
- **Directory.** Per field, `2^bucket_bits` cumulative `u32` bucket end
  offsets under their own crc32c. The writer uses `bucket_bits = 8` (256
  buckets, a 1 KB directory); the reader accepts 1 to 16. At Stage 0's
  tier-1 sizes (p50 49,899 entries per logs object; 25,000 to 50,000 per
  250,000-span object, derived) a bucket is 100 to 650 entries (100 to 200
  for spans, 200 to 650 for logs), 1 to 8 KB before compression (derived).
  The advisory 4,096 buckets would make the
  directory 16 KB against sections of 250 to 500 KB and buy nothing at this
  grain; 4,096 is the right count one tier up (decision 4).
- **Bucket frames.** Each bucket is `u32 entry_count`, `u32 crc32c` over the
  stored bytes, then zstd bytes that decompress to exactly `entry_count x 12`
  bytes. An empty bucket occupies zero bytes: its directory end equals the
  previous bucket's end and a zero-length range carries no frame, so a
  declared field with no matching rows has `buckets_len = 0` and an
  all-zero directory. The section is a container, uncompressed as a whole,
  so one bucket is readable alone.
- **Header.** `version` (1), `bucket_bits`, a reserved u16, a fixed-width
  `prefix_len`, then per field its name, key type, entry count, directory
  offset and bucket area, all under a header crc32c. The writer lays every
  field's directory directly after the header in field order and every
  bucket area after them, and `prefix_len` names the end of the last
  directory. The same value is carried on the footer's `Section` entry for
  the KEY_IDX kind as an additive `uint32 prefix_len = 7`, in both
  `ravel.logseg.v1.Section` and `ravel.rspan.v1.Section` (fields 1 to 6 are
  frozen and unchanged; a reader that does not know field 7 ignores it,
  as the format-change procedure allows for additive proto fields). The
  footer is already under `footer_crc32c` and already in the tail probe, so
  a probe's first ranged GET, `[0, prefix_len)`, is sized exactly before
  any section byte is read and holds the header and every directory: two
  GETs per probe for every conformant writer, about 1 KB per field at 8
  bits for the first (the spans read path measured three per object, its
  first read 64 KiB rather than `prefix_len`: see the T12 acceptance
  amendment below). A header `prefix_len` that differs from the footer
  entry's, a zero or out-of-range footer `prefix_len`, or a directory or
  bucket area on the wrong side of it, is `Corrupted`. Readers still
  address by the header's offsets, never by adjacency. **The indexed set is written here and never
  inferred from live config at read time** (ADR-0849 section 3): a field the
  header does not name is uncovered in this object for that field.

The layout, in full in docs/log-segment-format.md:

```
key_idx (stored uncompressed; bucket payloads zstd):
  u8       version            (= 1)
  u8       bucket_bits        (writer 8; reader accepts 1..=16)
  u16 LE   reserved           (= 0)
  u32 LE   prefix_len         (through the last directory's crc; sizes GET 1)
  uvarint  field_count        (1..=64; ascending by name, unique)
  fields[field_count]:
    uvarint name_len; name; u8 key_type; uvarint entry_count;
    uvarint dir_offset; uvarint buckets_offset; uvarint buckets_len
  u32 LE   header_crc32c
  per field, at dir_offset:
    u32 LE ends[2^bucket_bits]; u32 LE dir_crc32c
  per field, at buckets_offset, frames tiling [0, buckets_len):
    u32 LE entry_count; u32 LE frame_crc32c;
    zstd entries[entry_count]: key8 [8], block u32 LE
```

A `KEY_IDX` probe is the last pruning step inside an opened object, after
SKIP_IDX and before any block is read, and it is exact: an absent key is proof
of absence for every block, and a present key names the blocks. Both are
widen-only in the sense ADR-0013 and ADR-0049 use: a prefix collision is a
false positive removed by the row check, and a corrupt section is a typed
`Corrupted` error that disables the probe for the object and reads it as
today.

### 2. RSPAN carries KEY_IDX as a mandatory section: trailer version 5

Every RSPAN object indexes `trace_id` (`Id16`) implicitly; no declaration
exists for spans. The section is kind 4 beside BLOCKS (1), SKIP_IDX (2) and
BLOOM (3), mandatory like them, and a v5 reader rejects an object missing it
as `Corrupted`. Making a kind mandatory changes what a valid object is, which
is the case RLOG's versioning rule reserves the trailer bump for, so the
trailer goes from 4 to 5 under the pre-v1.0 single-version regime (ADR-0027,
ADR-0045 decision 4, ADR-0054 decision 1): `ravel_rspan::footer::VERSION`
becomes 5, the v4 reader is deleted in the same change, and a v4 object is
refused with `UnsupportedVersion` from the trailer alone. Development stores
holding v4 objects are wiped or re-ingested; outside development buckets an
object that must stay queryable is re-ingested from source, Ravel's accepted
pre-release posture (docs/span-segment-format.md). The compactor's
`OUTPUT_FORMAT_VERSION` and `audit-versions` read the one constant.

One correction to the advisory input: `validate_sections` in
`crates/ravel-rspan/src/footer.rs` checks presence and uniqueness of the
three known kinds and the range of every section, and does not refuse an
unknown kind. The bump is for the new mandatory kind, not for an unknown-kind
refusal.

Why spans need tier 1 at all, when SKIP_IDX already holds per-block
`[min_trace_id, max_trace_id]` and records sort by `trace_id`: the range test
is an interval, not membership. Trace ids are random, so every object's range
spans nearly the whole id space and every tail object reads as a candidate
whose block run must be fetched to learn the trace is absent. KEY_IDX turns
that into a bucket read of a few KB, and it is the only source the fold can
build the tier-2 leaf from without decoding rows: SKIP_IDX has no per-trace
entries.

### 3. RLOG carries KEY_IDX as an optional section, declared per tenant

KEY_IDX is RLOG section kind 9 (6 is POSTINGS, 7 is reserved for GRAM_IDX,
8 is PAGE_DIR; 9 is the next free number). It is optional: a new kind that
old readers skip and whose absence is legal is exactly what ADR-0029's
versioning carve-out excepts from a trailer bump, as POSTINGS was. The
trailer stays at 5. A writer emits it when the tenant's indexed set is
non-empty, physically between BLOCKS and SKIP_IDX so the 256 KiB tail probe
(`DEFAULT_LOG_SUFFIX_LEN`, ADR-0699 decision 5) keeps covering the footer,
SKIP_IDX, PAGE_DIR and BLOOM.

The indexed set is declared on the tenant's typed attribute columns:
`TypedAttrColumn` (proto/ravel/sys.proto) gains `bool key_index = 3`, and
`TenantConfigRecord` gains `bool index_trace_id = 15` for the fixed
`trace_id` column, which is not a typed attribute column. It does not go on
`TypedAttrColumnConfig`, whose presence already carries meaning (absent is
the deployment default, present and empty is an override to no declared
columns), so materialising that sub-message for a flag would drop a
tenant's default typed columns. Eligible types are
`I64`, `STR` and `BYTES`; `BOOL` is refused by the config write gate. The
record is CAS-mutable, so the change follows ADR-0066's R1 amendment: the
record's `format_version` bumps, the reader that accepts the new version
ships and rolls first, and the writer that stamps it ships after. What a
query may prune on is read from the section and leaf headers (decision 1),
so de-declaring a column or declaring it after a flush opened leaves those
objects uncovered for it, never wrongly covered.

A `request_id` is a declared `STR` column with `key_index`; a logs
`trace_id` lookup uses `index_trace_id`; ClickBench `UserID` is a declared
`I64` column with `key_index`.

An RLOG writer resolves each declared field exactly as the SQL reader does
and writes its KEY_IDX at `version` 2; a section at `version` 1 from an RLOG
writer does not prove a key absent (RLOG reader-rule amendment below).

### 4. Tier 2: one `.kidx` leaf per (snapshot part, field, key slice), built at fold from the sections

```mermaid
flowchart LR
  W["writer (flush or compaction)<br/>decodes rows anyway<br/>emits KEY_IDX per object"] --> O["data object<br/>RSPAN v5 / RLOG kind 9"]
  O --> CR["commit record<br/>(unchanged)"]
  CR --> F["fold: re-encodes a part"]
  F -->|"per entry, per field:<br/>suffix GET (footer),<br/>ranged GET (KEY_IDX section)"| O
  F --> M["merge (key8, entry ordinal, block set)<br/>sort, bucket, slice under the ceiling"]
  M --> K["idx/&lt;watermark&gt;.&lt;hash16&gt;.kidx<br/>CreateIfAbsent, content-addressed,<br/>bound to the part's blake3"]
  K --> H["SnapshotPartRef.key_index = 8<br/>written before the part PUT<br/>HEAD CAS"]
  H --> G["sweep: parts[].key_index[].key<br/>joins the reference set"]
```

- **Object.** `t/<tenant_hash>/catalog/<signal>/idx/<watermark>.<hash16>.kidx`,
  immutable, `CreateIfAbsent`, `hash16` = the blake3 of the leaf's own
  bytes (the `.cstat` rule: keying by the part's hash would let two folds
  that degraded differently collide under `AlreadyExists`). The envelope is
  magic `RKI1`, a `KeyIndexLeafHeader` protobuf under a header crc32c, a
  bucket directory under its own crc32c, then bucket frames framed as in
  tier 1, holding `(key8, entry ordinal, block set)` entries: the
  part-local `SnapshotEntry` ordinal (ADR-0849 section 1) and a delta-coded
  block list, the block bitmap ADR-0849 section 1b requires in the encoding
  that is small for the sets measured (p50 one object per key). **The
  byte layout, the header fields, the corruption list, the binding and
  coverage rules, the reader procedure, the fold build and the rollout
  guard are normative in docs/catalog-and-mvcc.md, "Per-part key-index
  leaves", and are not restated here**; the same convention decision 1
  uses for the section grammar, so a later correction lands in one place.
  What this decision fixes, and that document carries:
  - **Binding** to the part's exact `blake3`, never its `watermark_hour`.
    A `tenant_hash` mismatch is the hard `CatalogError::FieldMismatch` of
    ADR-0050 decision 2, counted in `ravel_catalog_isolation_breach_total`,
    no fallback. A `part_blake3` mismatch or an unsupported version rejects
    the leaf and the part reads as uncovered for that field only. The
    header lists `uncovered_entry_ordinals`, the entries the fold could not
    index, identical on every key slice of the (part, field) since an
    uncovered entry has no key to slice by (the ref's `uncovered_count`
    checks the opened slice's list), and a reader subtracts exactly those
    from coverage (ADR-0849 section 3). Same `watermark_hour`, different
    part bytes, leaf rejected:
    the regression test ADR-0849 names.
  - **Reference.** `SnapshotPartRef` gains `repeated SnapshotKeyIndexLeafRef
    key_index = 8` beside `column_stats = 7`, carrying the header's slice
    and sizing fields plus `key`, `blake3`, `size` and `prefix_len`, so a
    reader picks the slice and sizes its first GET without opening the
    leaf. The header is authoritative (it is under the leaf's blake3; the
    ref is not): after GET 1 the reader compares the duplicated fields and
    any disagreement rejects the leaf as `Corrupted`, never a wrong-slot
    lookup. Absent means uncovered and is never an error.
    `HEAD_FORMAT_VERSION` (1) is not bumped, by the field 6 and field 7
    precedent (ADR-0063, ADR-1413): an older reader ignores the field and
    scans. `SnapshotKeyIndexLeafRef` and `KeyIndexLeafHeader` are added to
    proto/ravel/catalog.proto by the implementing task.
  - **Build.** The fold builds leaves for exactly the parts it re-encodes
    this fold, from the tier-1 sections by ranged GET (about 2% of a logs
    object, about 6% of a spans object), never from rows and never
    whole-object, written before the part PUT so a refusal writes no object
    (the ADR-1413 order). `bucket_bits` balances the directory against the
    mean bucket, both in decompressed bytes (the directory is stored
    uncompressed, the bucket's wire bytes are at most its decompressed
    bytes): the writer takes the rule's value, `b` with `4 x 2^(2b)`
    nearest the decompressed body, with no floor (a 1.2 MB hour-sized
    part balances at 9 bits, a 2 KB directory against 2.3 KB buckets; a
    floor of 12 would make that a 16 KB directory against 293 B buckets,
    the same mistake the tier-1 section rejects for 4,096 buckets) and a
    sanity bound of 1..=13, 13 being the largest value the rule reaches
    under the 256 MiB ceiling (13 at the Stage 0 day as one part, derived:
    a 32 KB directory and a 29 KB mean bucket at that body; the reader
    accepts 1..=16). A probe's bytes per part are therefore about
    `4 x sqrt(body)` in decompressed bytes, within the power-of-two
    rounding: about 4.4 KB at a 1.2 MB body, 16 KB at 16 MiB, 64 KB at
    the ceiling. The body ceiling is `DEFAULT_MAX_COLUMN_STATS_BYTES`
    (256 MiB) in that constant's own meaning, a cap on the declared
    decompressed body: every bucket frame declares its `uncompressed_len`,
    the reader checks it against the ceiling before it allocates (per
    frame, the only bound one probe can check; the whole-leaf sum is the
    writer's obligation, kept by the slice split) and requires the
    decompressed length to equal it, and a (part, field)
    whose decompressed body would exceed the ceiling is sliced by key
    range, one leaf per slice (and, by the incremental tail build amendment
    below, at every pass end of a build that runs in passes), so a lookup
    opens exactly one leaf per (part, field), and depends only on the
    slices tiling the key space. The build ships off by default behind a switch, for the
    cost the leaf build switch amendment below sets out; the tail's build
    carries its previous leaves and runs under a pair budget (see the
    incremental tail build amendment below).
  - **Lifecycle.** `sweep_unreferenced_catalog_objects` names
    `parts[].key_index[].key` in its reference set in the same change as
    the first leaf writer (ADR-0849 section 1a). With the switch off, a
    part the fold re-encodes is written without refs and a part carried
    forward keeps its own (see the leaf build switch amendment below). A fold process that
    predates this change strips field 8 from every part it carries
    forward; no HEAD field can constrain it (it predates every field here,
    and the fold rebuilds HEAD as a fresh prost struct, so a stamp would
    not survive its CAS), and the sweeper does not special-case the
    leaves it strips: with no re-attach, a kept leaf buys nothing a reader
    can use and costs its bytes for the life of the part, so the sweeper
    treats a `.kidx` exactly as it treats a `.cstat`, deleting what HEAD
    does not name past the protection horizon. After such a folder runs,
    every affected part reads as uncovered for that field and is scanned,
    which is the safety lemma's outcome. A part is re-indexed by the next
    fold that re-encodes it, and a sealed, compacted historical part with
    no erasure pending is never re-encoded by the regular fold, so the
    regular fold alone would leave such parts unindexed for the life of
    the part. The repair is therefore explicit and operator-driven, and it
    is not a fold: `ravel-cli catalog fold --rebuild-key-index
    [--field <name>]` attaches leaves to parts it leaves unchanged. For
    every part in HEAD that lacks a `key_index` ref for a declared field
    (every part, for spans) it reads the part object once, reads each
    entry's footer suffix and KEY_IDX section (the two ranged GETs per
    entry of decision 4's leaf build; no longer one pass only, the repair
    now runs under the pair budget in as many passes as the field needs,
    see ADR-3692's pair-budget repair amendment), writes the leaves, and
    publishes a
    HEAD whose part refs are the current ones with `key_index` attached
    (`SnapshotHead.parts` carries the refs inline, so the publish is the
    HEAD CAS and nothing else). The part objects, their blake3 and their
    `.csnap` baselines are untouched, so none of the fold's per-part
    machinery is on this path: no content-hash carry-forward, no
    dirty-hour reconcile, no column-stats baseline, no part or `.csnap`
    PUT, no window LIST. It publishes in batches bounded in the unit the
    cost has: a batch is the longest run of the remaining unindexed parts
    whose entry total stays at or below `--batch-entries`, and at least
    one part, so an attempt costs at most `2 x max(batch_entries, largest
    part's entries)` ranged GETs. The default is 250,000, the fold's
    `DEFAULT_SNAPSHOT_PART_MAX_ENTRIES`, and that is a seal threshold, not
    a cap: `partition_parts` splits only at hour boundaries, so one ingest
    hour larger than it yields one part above it (the Stage 0 load, at
    80,000 entries in one ingest hour, stays under it; a bulk load whose
    single ingest hour exceeds 250,000 objects, more than 3.125x the
    Stage 0 load with the pre-decision 9 loader defaults, would not).
    The ceiling is therefore `2 x batch_entries` only while no unindexed
    part exceeds the setting, and `2 x` the largest part otherwise; the
    report states the largest unindexed part's entries up front so the
    operator can compute the ceiling before the run. Each batch is one
    HEAD CAS, bounded like the fold's at `MAX_HEAD_CAS_ATTEMPTS`; on a
    lost CAS the attempt re-reads HEAD, keeps the refs for the batch parts
    whose blake3 the new HEAD still names (a leaf is keyed by `part_blake3`,
    so it is still that part's) and drops the rest, whose leaves the catalog
    sweep deletes. The report carries the largest unindexed part's entries,
    parts rebuilt, leaves written, section bytes read, ranged GETs issued
    (footer suffix and section together, the figure the acceptance band
    counts), the attempt count, and per attempt the part GETs, leaf PUTs
    and HEAD CAS. That is what makes it restartable: a run that
    stops, or exhausts the CAS retries on one batch, has published every
    earlier batch, loses at most `2 x` the entries in that batch, and
    leaves that batch's leaves unreferenced for the sweep; the rerun skips
    every part whose ref an earlier batch published. The bound is honest
    about small tenants: the Stage 0 load is one part of 80,000 entries,
    so there the run is a single batch and an interruption loses all
    160,000 GETs; the batch bounds a month-scale tenant with hour-ranged
    parts, not a one-part one. Like the CLI fold it sits beside, it holds
    no claim and keeps no cursor (`services/ravel-cli/src/catalog.rs` has
    neither; HEAD is the cursor), and it takes `--writers-stopped` as the
    same assertion the plain fold takes, since nothing in the CLI can
    detect a live writer. Detection: the unreferenced-catalog-object
    sweep reports `CatalogSweepOutcome { deleted, kept }` with no per-kind
    split today and no metric of its own
    (`ravel_maintain_objects_deleted_total` counts the per-shard data
    sweep's four `SweepReport` fields and nothing under `catalog/`), so T9
    adds `deleted_kidx` to the outcome and renders it as
    `ravel_maintain_catalog_objects_deleted_total{kind="kidx"}`; that
    series rising while HEAD carries no `key_index` refs is the signature
    the operator acts on. The cost of a bad rollout is one rebuild run over
    the affected parts: per part entry, one footer suffix GET and one
    section range GET, so `2 x entries` ranged GETs in total (plus one per
    entry whose footer exceeds the 8 KiB suffix, as the T12 acceptance
    amendment measured and restated), at most
    `2 x max(batch_entries, largest part's entries)` per attempt, which
    is 500,000 at the default while no part exceeds the seal threshold
    and `2 x` the largest part otherwise (about 160,000 on the Stage 0
    spans load as written, about 1,600 at the decision 9 geometry, one
    batch in either case) and the sections' bytes (about 2% of logs
    bytes, about 6% of span bytes); the request figure is the one that
    decides viability, as the Context's 566 s resolve shows, and both
    figures are banded in the acceptance table. That run scans until it
    has run; nothing is retained and nothing is silent. The mixed-version
    combinations (old folder then new sweeper, old sweeper against a new
    HEAD, new folder after an old folder, then the rebuild) are a required
    test, not an intention.
- **Class.** The leaf is a Class B derived catalog object (ADR-0066
  decision 4): rebuilt by the fold, superseded leaves swept, a reader meeting
  an unsupported version treating the leaf as absent (ADR-0849 section 4).

### 5. Lookup: route, probe tier 2, probe tier 1, read blocks; exact by the safety lemma

- **Routing (spans).** For each hour in the window the lookup computes
  `shard_for_span(trace_id, count)` for the generation active at that hour
  (`scan_count` over the provisioning history, ADR-0052; both counts inside
  the decrease slack window), and drops every other shard's tail objects
  before any GET and every other shard's leaf entries after the bucket read
  (the part's decoded entries give each ordinal's shard). Logs are not
  routable by key and probe every shard. Spans routing is not wired yet; see
  the spans routing deferral amendment below.
- **Tier 2.** For each covering part that carries a leaf for the field:
  GET 1 is `[0, prefix_len)` (header plus directory), GET 2 is one bucket.
  The result is a set of `(entry ordinal, block set)`. Two ranged GETs per
  covering part, issued concurrently across parts.
- **Candidates.** `candidates = leaf matches over covered entries + every
  uncovered segment`, where uncovered means: an entry the leaf lists as
  uncovered, a part with no leaf for the field, a leaf that failed
  validation, every segment above the watermark (the unsealed tail), and
  every token-resolved segment (ADR-0849 section 3); plus, scan-only and
  never tier-1 probed, every segment of a part the per-query ceiling left
  unprobed, which goes straight to the scan path (retired: such a part is
  probed at tier 1, see the tier-2 trace lookup amendment below). No false
  negatives.
- **Tier 1.** A candidate with no block set (an uncovered segment, other
  than a ceiling remainder) is
  probed in the object: the footer, the KEY_IDX directory, one bucket. A
  present key names the blocks; an absent key drops the object without a
  block read. The probe is exactly two ranged GETs on either format (on
  spans, three as measured; see the T12 acceptance amendment below), both
  addressed and sized from the footer's section entry (decision 1): the
  first is `[0, prefix_len)` of the section, the header and every
  directory, about 1 KB per field at 8 bits; the second is one bucket,
  1 to 8 KB at the Stage 0 entry counts (1.2 to 2.4 KB for spans, 2 to
  8 KB for logs). A tail object in RLOG pays those
  two on top of the tail probe it already pays; in RSPAN the fetcher's
  suffix covers the footer, BLOOM and SKIP_IDX (a reader choice, as RLOG's
  probe length is) and stops there, since KEY_IDX sits below SKIP_IDX and
  its bucket frames lie between its directory and the tail, and the suffix
  is never sized to reach the directory. The spans suffix is now the fold's
  8 KiB and KEY_IDX is read before SKIP_IDX: see the tier-2 trace lookup
  amendment below.
- **Blocks.** Spans read the trace's block run by range: the new
  `RspanRangeReader::block_run_span(trace_id, blocks)` per contiguous run
  of the intersected block set, then `decode_trace`
  (`crates/ravel-rspan/src/ranged.rs`; the existing `trace_block_span`
  derives its own SKIP_IDX candidates and refuses a non-contiguous set, so
  it stays the SKIP_IDX-only convenience and cannot take the
  intersection), never `GetRange::Full`. Logs read the
  named blocks' page ranges through PAGE_DIR
  (`PageDir::projected_page_ranges`).
- **Exactness.** The existing row check removes prefix collisions
  (`trace_id` equality per row in the RSPAN reader; the declared comparison
  re-applied by DataFusion's residual, since the logs provider reports the
  arm `Inexact`). Pending-erasure predicates still filter after the index.
  Among 20 M random 16-byte ids, 8-byte prefix collisions are about
  1 in 10^5 per corpus; at 10^11 traces about 270 pairs, each costing one
  extra block read (derived).
- **Budget.** `L_point` is `2 x min(p, P_max)` leaf GETs for `p` covering
  parts, with `P_max` = 1,024 a constant of the layout fixed in root
  validation (a ceiling of 2,048 leaf GETs, not a measurement; for a key
  set it scales with the set size under ADR-3692's key-set ceiling
  amendment). Beyond
  `P_max` the remaining parts are scanned, not probed (retired by the
  tier-2 trace lookup amendment below: they go to tier 1), and the shape lint
  reports it. A probe count that follows the covering part count is a
  second root shape under ADR-0849 section 2, which this ADR amends (the
  part-bound point root amendment there): root validation requires
  `parallelism >= 2 x P_window` with `P_window` = 32 parts by default, so
  the two-round-trip bound holds for any lookup covering up to a day of
  hour-ranged parts, and a lookup over more parts runs
  `ceil(2p / parallelism)` leaf waves, reported by the lint. A
  windowed lookup covers one or a few parts, so cold routing is the two
  sequential round trips ADR-0849 states; a no-range lookup over `p` parts
  costs `1 + ceil(2p / parallelism)` rounds at the probe concurrency the
  implementing task sets and measures. Leaf and section probes are their own
  cost phase (decision 7). On logs, the tier-1 probe skips objects at or
  under the whole-object bound (at or under the block-range threshold, per
  the probe threshold amendment below) and declines rather than prunes on
  any section it cannot read as its own: see the logs probe amendment below.

### 6. Erasure, compaction and resharding

- **Erasure.** A leaf holds `key8` values: an `I64` subject value verbatim,
  an 8-byte hash prefix of a `Str` or `Bytes` one, and trace ids. ADR-0064's
  Context and its F3 amendment state that index objects carry no label or
  attribute values; that stops being true for `.kidx` as it already has for
  `.cstat` (issue #1848). The leaf task amends ADR-0064 to say so and
  extends #1848's resolution to `.kidx`: an erasure rewrite supersedes the
  inputs, the next fold re-encodes the part and writes a new leaf without
  the subject, the stale leaf is unreferenced and swept, and the `.done`
  completion is settled by #1848 for both object kinds. Until a rewrite
  lands, the pending-erasure predicate filters rows after the index, so the
  index never surfaces an erased subject in a result.
- **Compaction.** Every object carries KEY_IDX, L0 and L1 alike, except an
  RLOG object all of whose fields were left out under the T8 compaction
  amendment below, which carries none and is read as unindexed. For RSPAN
  that follows from the shared flush pipeline (`RspanWriter::finish_compacted`
  builds `trace_id` from rows), and the compactor cuts an L1 part before
  one of its KEY_IDX buckets could pass the codec's cap (see the RSPAN
  bucket cap amendment below). For RLOG the indexed set is a builder input
  (`RlogWriter::with_key_index_fields`), so the compactor recovers it the
  way it recovers the POSTINGS names today: the union of its inputs' KEY_IDX
  headers (`crates/ravel-maintain/src/rlog.rs`, the `input_indexed_fields`
  path), handed to the fresh writer, and the erasure rewrite passes the same
  recovered set, since an index over the surviving rows is still exact and
  an unstamped rewrite would leave the part uncovered for good. T8 owns
  both paths in `ravel-maintain`, with a test that a compacted and an
  erasure-rewritten object each carry every input's fields that can be
  merged (a field the inputs name under different key types, or one past
  the field cap, is left uncovered: see the T8 compaction amendment
  below). When the
  compaction record lands, the fold
  re-encodes the part and rebuilds its leaves from the new entry set.
  Rebuilding reads the sections again (about 2% of a logs part's bytes and
  about 6% of a spans part's per rebuild, derived); merging the previous
  leaf incrementally is left to the
  implementing task if measured necessary, since ordinals shift on every
  re-encode (known necessary before the switch defaults on: see the leaf
  build switch amendment below).
- **Resharding.** A trace whose spans straddle an activation sits in two
  shards (docs/guides/traces.md). Routing per hour per generation, with the
  slack window on a decrease, keeps both in the scan set; the leaf is
  shard-agnostic and needs no change.

### 7. Read-path wiring and statistics

- **Spans.** `SpansTableProvider::pruned_segments` gains shard routing
  (deferred; see the spans routing deferral amendment below),
  then the tier-2 probe, then the tier-1 probe for uncovered candidates;
  `SpanSegmentFetcher` reads a trace by `block_run_span`/`decode_trace`
  (`trace_block_span` only when no block set is known) instead of
  `GetRange::Full`; the resolve window widens for a `trace_id`
  lookup that pins no time bound (decision 12).
- **Logs.** `declared_comparison_predicate` gains a `KeyEquals` arm for an
  equality on an indexed `I64`, `Str` or `Bytes` column (and `trace_id`);
  `prune_segments_by_key_index` runs after `prune_segments_by_stats` in
  `crates/ravel-sql/src/logs_provider.rs`; block sets flow into
  `LogsScanExec` and `crates/ravel-query/src/log_fetcher.rs` as the block
  list `projected_page_ranges` already takes. Every arm stays `Inexact`.
  T11 landed this wiring inside the fetcher's plan rather than in
  `logs_provider.rs`: see the logs probe amendment below.
- **Statistics.** `stats.pruning` gains `segmentsPrunedByKeyIndex` and
  `blocksPrunedByKeyIndex` beside the #2680 fields (on spans, `stats.keyIndex`
  joins them; see the tier-2 trace lookup amendment below); `stats.phases` gains a
  `keyIndex` phase whose requests and wire bytes (as transferred, ranged
  reads and retries included, the `stats.phases` convention) cover leaf and
  section probes and nothing else. An index that removes data GETs and adds
  index GETs must show as exactly that.

### 8. Catalog resolve reads each commit record once

`Catalog::prewarm_commit_records` hands its decoded records to the include
pass instead of relying on the cache to carry them across the two passes, so
a resolve issues records plus 3 GETs whatever the cache capacity. The cache
keeps its derivation (`derive_cache_capacity_per_tenant`, floor 10,000,
cap 25,000); the cap stops deciding whether the second pass pays again. The
Stage 0 figures are the band: 80,003 GETs at 80,000 records, 803 at 800.

### 9. `ravel-cli load` defaults for every signal (ADR-2614 decision 6's default is retired)

- **Object size in rows.** A shard-object targets about 250,000 rows
  (`DEFAULT_OBJECT_ROWS`), the geometry of the 1 M-row arm (1 M rows over
  4 shards). `--target-bytes` is derived from the first batch: `target =
  DEFAULT_OBJECT_ROWS x est_bytes_per_row`, where `est_bytes_per_row` is the
  shard buffer's own size-trigger estimate for that batch (the `flush_est`
  rule in `crates/ravel-ingest/src/span_shard.rs` and its logs and metrics
  equivalents), so the trigger and the target use one ruler and the size
  trigger fires at about 250,000 rows. This is what the merging arm lacked:
  a target in stored bytes against an estimate in buffered bytes, off by
  under about 14x, never fired.
- **Pipeline depth from host memory.** `--pipeline-depth` defaults to
  `ceil(DEFAULT_OBJECT_ROWS x shards / batch_rows)`, so the size trigger
  fires as the last in-flight batch lands (superseded: see the depth margin amendment below), bounded above by
  `--load-memory-bytes / (batch_rows x est_bytes_per_row)`. When the bound
  binds, objects close smaller and the report says which trigger closed
  them.
- **Age.** The default `--max-flush-delay` is 60 s on every signal. A load
  paced by the age trigger is a defect the report makes visible.
- **Report.** The flush-trigger mix (size, age, depth, manual) and the
  no-effect warning (`target_bytes_no_effect_warning`,
  `services/ravel-cli/src/load/cli.rs`) go on every signal's report, with
  an exact-object-count test per signal. The span load report carries no
  trigger mix today.
- **Overrides.** `--target-bytes 1` and an explicit `--batch-rows` restore
  today's layout. ADR-2614 decision 6's "the default object size is
  unchanged" is retired by an amendment in that ADR, in the same commit as
  this document, using the marker syntax docs/adrs/README.md describes.

### 10. A read cache on the spans fetcher

`services/ravel-server/src/query.rs` wires the process read cache
(ADR-0046) into the metrics and logs fetchers and not into
`SpanSegmentFetcher`, whose `with_cache` exists unused. The server wires it,
keyed by the same `(tenant_hash, content_hash, range)` scheme the logs
fetcher uses, so a warm lookup serves the block run from the cache. Stage 0's
A-warm (194 MB from S3 on the 1 M-row arm) becomes the band.

### 11. Distributed worker fragments carry the coordinator's pushdown

`distributed_spans_plan` and `distributed_logs_plan` fan out with no
predicate (`crates/ravel-sql/src/distributed_rlog.rs`), so a worker scans
its slice whole. The Flight ticket (`crates/ravel-sql/src/flight_ticket.rs`,
which already carries segment pins and pending-erasure predicates) gains
the extracted pushdown for spans and logs: the trace id, time bounds, the
declared comparisons and the `KeyEquals` arm. A worker then routes, probes
and reads blocks exactly as the coordinator would. The provider keeps
reporting `Inexact` so the coordinator's residual still applies.

### 12. `GET /api/traces/<trace_id>` and MCP `ravel_get_trace` without a time range

Both entry points accept an optional window. Without one the resolve covers
the whole tenant: every folded part in HEAD plus the unsealed tail (hours
above the watermark, listed), bounded by retention. Cost is 1 part GET plus
2 leaf GETs per covering part up to decision 5's ceiling, a segment scan of
every covering part beyond it, plus tail probes, and the answer is
the spans in view, with docs/guides/traces.md's incomplete-trace semantics
unchanged: no waiting for a missing root or sibling. `ravel_get_trace`'s
`time_range` (`GetTraceInput.time_range`, `crates/ravel-mcp/src/catalog.rs`,
required today) becomes optional; the HTTP endpoint returns the SQL row
shape as JSON. A SQL statement that pins `trace_id = X` and whose
request gave no explicit window resolves the same way instead of the
one-hour request default; a statement with time bounds keeps them.
(T5 deferred that SQL-endpoint half, see the T5 delivery amendment below;
#5709 delivered it, see the SQL window rule amendment below.)

### 13. Metrics are out of scope, with a named follow-up

RSEG locates samples by `series_id`, and an equality on a high-cardinality
label is an in-memory filter after a whole-object decode
(`crates/ravel-query/src/fetcher.rs`). ADR-0020 rejected a label-pair
inverted index on cardinality grounds, and nothing here reopens that. The
one exact-key use on metrics is the exemplar `trace_id` (ADR-0047), to which
the section grammar would apply unchanged; its value ("which samples carry
this trace") is narrow, and it is filed as a follow-up once spans ship.
(ADR-3694 has since given metrics a leaf, see the metrics leaf amendment
below.)

### The format-change procedure, answered

- **Migration classes (ADR-0066 decision 4).** RSPAN v5 and the RLOG
  section: Class A, converged by retention, rewrite-on-touch (compaction
  re-encodes every input), and `maintain migrate` once a reader window
  exists. The `.kidx` leaf and the `SnapshotPartRef` field: Class B, rebuilt
  by the fold. `Section.prefix_len = 7` on both footers: an additive field
  on a Class A object's footer, set only on a KEY_IDX entry, read by the
  KEY_IDX probe only, ignored by any reader that does not know it, bumping
  no trailer version (the footer protos take additive fields without one,
  by the frozen-field rule), and converging with the object it sits in.
  `TypedAttrColumn.key_index` and
  `TenantConfigRecord.index_trace_id`: Class C under the R1 amendment,
  additive with a `format_version` bump, readers first.
- **Version regime.** Pre-v1.0 single version (ADR-0027, dated to v1.0 by
  ADR-0531): RSPAN's reader accepts exactly 5 after this change; RLOG stays
  at 5 with an optional kind. The N/N-1 window is staged for v1.0 and not
  opened here.
- **Dual reader.** None for RSPAN, by the regime above; the first v5 write
  is the irreversible step and a rollback before it is safe. RLOG needs none:
  a reader that does not know kind 9 skips it. The `.kidx` reader treats an
  unknown envelope version as absent. The KEY_IDX `version` byte selects the
  grammar; a reader refuses a version above the one it knows with a typed
  error and the probe is disabled for that object.
- **Checksum coverage.** Every byte a reader interprets is under a checksum
  it verifies on its access path (ADR-0010 section 4): the section header
  under `header_crc32c`, each directory under `dir_crc32c`, each bucket
  frame under its `crc32c` (a ranged read cannot verify a whole-section
  crc, the POSTINGS reasoning), the `Section` entry's offsets and
  `uncompressed_len` under `footer_crc32c`, the leaf header and directory
  under their crcs with the leaf's whole-object blake3 in the HEAD ref, and
  the new proto fields inside messages that are already crc- or
  blake3-bound (`footer_crc32c`, the `.csnap` and HEAD discipline, the
  tenant-config record's own guard).
- **Fuzz and property tests.** In `ravel-codec`: a decode fuzz target over
  arbitrary bytes (never panics, never wrong data), a round-trip property
  test over random key sets per key type, and corrupt and truncated inputs
  (a flipped byte in the header, the directory, a frame; a bucket whose keys
  do not mix to that bucket; unsorted or duplicate entries; a frame whose
  `entry_count` is over `KEY_IDX_BUCKET_MAX_ENTRIES` (2^20) or over the
  field's total, refused before the buffer is allocated; a decompressed
  length that is not `entry_count x 12`), each a typed `Corrupted`.
  The RSPAN v5 and RLOG object fuzz harnesses are extended to the new
  section; the `.kidx` decoder gets its own fuzz target and a part-binding
  test (same watermark, different part bytes, leaf rejected). Proptest seed
  files are checked in where proptest writes them.
- **Inspectors.** `ravel-cli rspan inspect` and `rlog inspect` print the
  section's version, `bucket_bits`, fields, key types, entry counts and
  bucket size distribution; a new `ravel-cli inspect kidx <key>` prints the
  leaf header, slice, `bucket_bits`, entry and uncovered counts;
  `catalog inspect` lists each part's `key_index` refs.
  docs/guides/inspecting-data.md is updated by the same tasks.

## Rejected alternatives

1. **A bloom filter per object or per part.** A filter with false-positive
   rate `f` over `n` candidates still opens about `f x n` objects, and at a
   trillion rows `n` is every object in the window; lowering `f` costs bits
   geometrically and never reaches zero (ADR-0049 rejection 3, ADR-0849
   rejection 5). The exact section costs about 2% of object bytes (Stage 0)
   and prunes to the block.
2. **Trace-id ranges on objects or parts.** Ids are random, so every
   object's `[min, max]` covers nearly the whole space (the SKIP_IDX
   behaviour decision 2 explains); a range summary prunes nothing.
3. **One unbucketed per-day filter.** A single sorted file per day is read
   whole or binary-searched with a log-depth chain of GETs; the Stage 0 day
   is about 240 MB of entries (derived), so a lookup would read that or pay
   about 25 sequential round trips. Buckets make it two GETs of tens of KB.
4. **Widening POSTINGS to I64 keys.** POSTINGS is capped per field by a
   distinct-value cap that drops a high-cardinality field outright (ADR-0049
   decision 4), and its term dictionary is sized for a few hundred terms,
   not 17.6 M. KEY_IDX is a different structure for a different cardinality.
5. **Key sets on the commit record.** A commit record is immutable, Class
   C and read on every resolve; a key set of 25,000 to 165,000 entries per
   object (Stage 0) would multiply resolve bytes by orders of magnitude and
   put values on a record that today holds none (ADR-0064 section 7).
6. **Building the leaf from rows at fold.** The fold reads commit records
   and, for column statistics, whole objects; decoding every row of every
   re-encoded part per fold is the cost ADR-0849 section 1a forbids assuming
   away. The tier-1 section is the carrier: about 2% of a logs object and
   about 6% of a spans object, by ranged GET.
7. **Per-object index sidecars.** Rejected by construction in ADR-0849
   section 2: a probe per object relocates the floor instead of removing
   it. Tier 1 is probed only for uncovered candidates, a set bounded by the
   fold lag, by shard routing and by `P_max`: the parts a rangeless lookup's
   ceiling leaves unprobed are scanned, never tier-1 probed, so the probe
   count has no term that grows with the tenant's part count.
8. **One leaf per (part, field, shard).** It would let a routed lookup read a
   4x smaller bucket at the Stage 0 geometry's 4 shards, at 4 refs per
   (part, field) in HEAD and 4 leaf objects per (part, field) per fold,
   both growing with the shard count. Shard filtering after the bucket
   read costs bytes
   proportional to one bucket and nothing more in HEAD than the one ref per
   (part, field, slice) the Consequences price; the balance rule keeps the
   bucket at tens of KB.

## Consequences

- **A windowed lookup reads bytes proportional to its matches**, not to
  its window: index buckets plus one or two blocks. The folded Stage 0
  tenant goes from 4.35 GB and 60 GETs per lookup to a few hundred KB
  (target, below). A lookup with no range still grows with the number of
  covering parts, by one part GET in the resolve (the entry list lives in
  the part object and shard routing reads it) plus one directory and one
  bucket per part up to `P_max` = 1,024 parts, the index share about
  `4 x sqrt(body)` decompressed bytes (about 4.4 KB for a 1.2 MB
  hour-sized part, 64 KB only for a part at the 256 MiB ceiling), and by a
  segment scan of each part past `P_max` (decision 5: the remainder is
  scanned, never probed, so a lookup over more than 1,024 covering parts
  is a bounded probe plus a scan of the rest): the
  trillion-span extrapolation goes from 22 TB of data to a few KB of
  index per covering part, and the acceptance table bands that function
  of the part's body rather than the count alone.
- **Storage.** Tier 1 holds one `(key8, block)` entry per distinct pair,
  about 12 B before the bucket's zstd. On the Stage 0 spans corpus that is
  one entry per trace per object: 20 M entries, about 240 MB raw against
  4.17 GB of span data, about 6% before compression (derived; the
  measured section size is a T7 acceptance figure, pre-registered below).
  On logs it is about 2% of object bytes, 2.4% derived from the measured
  pair count (p50 49,899 pairs per 25 MB object). Tier 2 holds one
  `(key8, entry ordinal, block set)` entry
  per (key, object) pair, about 12 B each: for the Stage 0 spans corpus
  that is again about 20 M entries and about 240 MB, about 6% of the span
  data, and about 2% for the logs corpus (derived). Both tiers therefore
  cost about the same order as each other, and an operator sizes the
  catalog prefix at about 6% of span data and 2% of logs data, not the
  1% an earlier draft of this document stated. Leaves are protected by the
  same 25 h 05 m horizon as parts and inherit the delayed-reclamation
  behaviour.
- **Fold cost grows** by the section reads: about 2% of the bytes of every
  logs part and about 6% of every spans part re-encoded in that fold, as
  ranged GETs. The fold report carries the count and bytes per fold,
  asserted in the acceptance run.
- **Writers pay the section:** one sorted pass over keys per object at
  flush and at compaction, measured in the loader's report.
- **A new failure mode, bounded by construction.** A corrupt or stale leaf
  or section makes the lookup slower, never wrong; each failure path has a
  test that asserts the scope is scanned and the leaf is counted absent.
- **Erasure semantics widen** to a catalog object that holds subject values
  (decision 6); the ADR-0064 amendment lands with the leaf writer.
- **Loader geometry changes for every signal** (decision 9): about 800
  objects for the Stage 0 spans load instead of 80,000, 160 k fewer PUTs,
  and no 3.5 h compaction of small objects. Operators who want today's
  layout pass the overrides.
- **HEAD grows.** `SnapshotHead.parts` is inline, and field 8 adds one
  `SnapshotKeyIndexLeafRef` per (part, declared field, key slice): a key,
  two blake3s, the slice bounds and six scalars, about 200 B, against
  about 250 B for the `SnapshotPartRef` it hangs off. One-field spans
  with one slice per part therefore grow HEAD by about 80%, four
  declared logs fields by about 3x, read in the one HEAD GET every
  resolve already issues (the `records + 3` band); no second GET and no
  new object. That is the price of decision 4's "the publish is the HEAD
  CAS alone" and of rejected alternative 8's "nothing more in HEAD" (one
  ref per shard would be 4x this at the Stage 0 geometry's 4 shards, for
  any field count, and more at more shards). The acceptance table bands
  the bytes per (part, field, slice).
- **Cost accounting** gains a phase; the per-phase rule holds: an index GET
  never lands in a scan counter.

## Acceptance (pre-registered; a figure outside its band is a miss, investigated before the epic closes)

Every arm runs the Stage 0 setup (one c6a.4xlarge, same-region S3, the
200 M-span corpus from seed 2707, the ClickBench `hits` corpus at the v0.23
recipe), one build per arm with its SHA stamped, state verified before the
first statement (fold watermark, declared columns, format version audited,
cache state) and stamped into the report.

| check | target | miss | source |
|---|---|---|---|
| spans 1 h lookup, cold, folded tenant | under 1 s; bytes read = index buckets + 1-2 blocks, about 200 KB (the bytes half is restated by the T12 acceptance amendment below) | over 1 s, or over 1 MB | predicted |
| spans lookup without a range, month-scale tenant (hour-ranged parts) | 1 part GET per covering part in the `resolve` phase (the entry list lives in the part object, and shard routing reads it), resolve bytes = the covering parts' object sizes, both reported beside the part count; then 2 leaf GETs per covering part, `keyIndex` phase only (at most 744 covering parts, under `P_max`); `keyIndex` bytes per covering part, counted as decompressed bytes (the uncompressed directory plus one bucket's declared `uncompressed_len`; wire bytes are at most this, since the directory is stored as is and the bucket frame is zstd), = `4 x 2^bucket_bits` plus one bucket, at what the balance rule produces for the part's own body: about `4 x sqrt(body)` within the power-of-two rounding (about 4.4 KB at a 1.2 MB hour-sized part, 16 KB at 16 MiB, about 3.3 MB over 744 hour-sized parts); only a part at the 256 MiB ceiling (a one-part day) reaches 13 bits and 64 KB; the per-part figure is reported beside the count, with the part's body size and the wire bytes beside it | more than 1 part GET per covering part, a part GET outside `resolve`, resolve bytes over the parts' summed sizes, more than 2 leaf GETs per part, index GETs in any other phase, or `keyIndex` decompressed bytes over `8 x sqrt(body)` for the part's own body (128 KB at the ceiling) | predicted |
| spans lookup without a range, tenant past `P_max` (90 days of hour-ranged parts, 2,160 covering parts) | 1 part GET per covering part in `resolve`; exactly `2 x P_max` = 2,048 leaf GETs in `keyIndex`; 0 index GETs of either tier for the 1,136 parts beyond `P_max`, whose segments are scanned with their scan bytes reported under `scan`; rows exact | any index GET for a part beyond `P_max`, more than 2,048 leaf GETs, a scanned part missing from the scan report, or any other count | predicted |
| spans 1 h lookup, warm | served from the read cache: 0 data GETs after the first run | any data GET | predicted |
| q20, cold, folded | under 40 GETs, under 20 MB wire, under 1 s | over 100 GETs or over 100 MB | predicted; Stage 0's cold q20 (2,359 GETs, 1.48 GB) is at docs/adrs/2707-exact-key-index-for-spans-and-logs.md:91 and :92 |
| q20, cold, unfolded tail only | per candidate object: 2 ranged GETs plus the named block's pages; `keyIndex` decompressed bytes per probed object = `prefix_len` (stored as is, about 1 KB per field at 8 bits) plus one bucket's `uncompressed_len` (2 to 8 KB at Stage 0 entry counts; the frame on the wire is zstd and at most that), expected 3 to 9 KB per object (one declared field) and 1.2 to 3.7 MB over the 410-object corpus, bounded at 16 KB per object with up to four declared fields (6.5 MB), with wire bytes reported beside | a whole-object GET, or `keyIndex` decompressed bytes over 32 KB per probed object | predicted; Stage 0's per-object entry counts are at docs/adrs/2707-exact-key-index-for-spans-and-logs.md:86 |
| default `ravel-cli load` of the 200 M spans | about 800 objects; load time within 1.5x of the 110 s large-batch arm; the report names the size trigger for the majority of objects | under 600 or over 1,200 objects, over 165 s, or age-paced | predicted; the 110 s large-batch arm is Stage 0 at docs/adrs/2707-exact-key-index-for-spans-and-logs.md:41 |
| resolve GETs above 25,000 records | records + 3 | anything else | predicted; Stage 0 measured records + 3 (803 resolve GETs) at docs/adrs/2707-exact-key-index-for-spans-and-logs.md:41 |
| tier-1 section size | spans about 6% of object bytes (about 1.2 B/span against 21 B/span stored); logs about 2% of object bytes | over 2x either | predicted; 21 B/span stored is Stage 0 at docs/adrs/2707-exact-key-index-for-spans-and-logs.md:39, the logs share at docs/adrs/2707-exact-key-index-for-spans-and-logs.md:87 |
| fold section reads | spans about 6% and logs about 2% of re-encoded part bytes per fold, the tier-1 size plus one footer per entry; `2 x entries` ranged GETs (footer suffix plus section per entry; the request count is restated by the T12 acceptance amendment below); a rebuild reports the largest unindexed part's entries, its attempt count (at least `ceil(entries / max(batch_entries, largest part's entries))`, at most the unindexed part count) and per attempt one GET per batch part, the batch's leaf PUTs and its HEAD CAS tries (one, plus one HEAD re-read and CAS per lost CAS, at most `MAX_HEAD_CAS_ATTEMPTS`; an attempt is one batch's publish including its retries, so retries never add attempts); no LIST, no part or `.csnap` PUT, no whole-object data GET; every figure on the report | over 2x the signal's tier-1 figure, over `2 x entries + 3` section GETs, an attempt count outside that range, any LIST, part PUT, `.csnap` PUT or whole-object data GET, or any figure missing from the report | predicted |
| HEAD bytes added by field 8 | at most 256 B per (covering part, declared field, key slice), where the ceiling bounds the (part, field)'s declared decompressed body (the sum of its frames' `uncompressed_len`, the quantity `DEFAULT_MAX_COLUMN_STATS_BYTES` = 256 MiB caps for `.cstat` too), so slices per (part, field) = `ceil(decompressed body bytes / 256 MiB)` over the (part, field)'s entries before slicing: one for a Stage 0-sized spans part (about 20 M entries at about 12 B each with one block per trace per object, about 240 MB, under the ceiling), and decision 4's 13-bit sizing of that part as one body agrees; at most 256 KiB over 1,024 one-field, one-slice parts at the band, about 200 KiB at the predicted 200 B per ref, read in the one HEAD GET the resolve already issues; HEAD bytes and leaf-ref count on the resolve report | over 512 B per (part, field, slice), more than one HEAD GET per resolve, or either figure missing | predicted |
| rows | exact on every lookup, the row check removing every prefix collision | any other count | predicted; every Stage 0 lookup returned the trace's 10 spans (149 of 149), docs/adrs/2707-exact-key-index-for-spans-and-logs.md:44 |
| every other statement and load | no regression over 5% | over 5% | predicted |

## Plan

| task | decision | crates | format change |
|---|---|---|---|
| T1 resolve reads each record once | 8 | ravel-catalog | no |
| T2 loader defaults for every signal, trigger mix and warning on every report, ADR-2614 amendment | 9 | ravel-cli, ravel-ingest (visibility) | no |
| T3 ranged trace reads (`block_run_span` on the range reader) and the spans read cache | 7, 10 | ravel-rspan, ravel-query, ravel-server | no |
| T4 fragments carry the pushdown: the ticket plumbing for the trace id, time bounds and declared comparisons (the `KeyEquals` arm does not exist yet; its ticket field and the worker's probe path ride T11) | 11 | ravel-sql | no |
| T5 `GET /api/traces/<id>`, `ravel_get_trace` without a range, the SQL window rule (deferred by T5, see the T5 delivery amendment below; delivered by #5709, see the SQL window rule amendment below) | 12 | ravel-server, ravel-sql | no |
| T6 KEY_IDX grammar in ravel-codec, fuzz and property tests; `Section.prefix_len = 7` on logseg.proto and rspan.proto (additive) | 1 | ravel-codec, proto | yes (grammar, additive footer field) |
| T7 RSPAN v5: mandatory kind 4, reader, writer, compactor constant, inspector, doc marker flip | 2 | ravel-rspan, ravel-maintain, ravel-cli | yes |
| T8 RLOG kind 9, tenant declaration (sys.proto, R1 readers first), compactor and erasure rewrite carry the recovered field set, inspector | 3, 6 | ravel-logseg, ravel-catalog (config), ravel-maintain, ravel-cli | yes |
| T9 `.kidx` leaf, fold build, HEAD ref (catalog.proto), sweep reference set, `CatalogSweepOutcome.deleted_kidx` rendered as `ravel_maintain_catalog_objects_deleted_total{kind="kidx"}`, `catalog fold --rebuild-key-index [--batch-entries N]` (not a fold: attaches refs to unchanged parts, one HEAD CAS per batch), `inspect kidx`, ADR-0064 amendment and #1848 | 4, 6 | ravel-catalog, ravel-maintain, ravel-cli, ravel-server (metrics) | yes |
| T10 spans read path: routing, tier 2, tier 1, statistics | 5, 7 | ravel-sql, ravel-query | no |
| T11 logs read path: `KeyEquals`, `prune_segments_by_key_index`, block sets, statistics | 5, 7 | ravel-sql, ravel-query | no |
| T12 Stage 1: the Stage 0 arms re-run against the table above, acceptance amendment (done: see the T12 acceptance amendment below) | all | docs | no |

Wave 0 is T1 to T5, no format change, dispatchable now (T4 carries only the
ticket plumbing that exists today; the `KeyEquals` field and the worker's
probe path land with T11). Wave 1 is T6, then
T7 and T8 concurrently (both consume T6). Wave 2 is T9. Wave 3 is T10 and
T11 (both consume T9; T11 also consumes T8). T12 closes the epic. The
first v5 write (T7) is the irreversible step for spans data and is
sequenced after T6's fuzz targets are green on the grammar.

## Amendment (issue #2756): T5 delivered the endpoint and the tool, not the SQL window rule

<!-- amendment-applies: sections="12. `GET /api/traces/<trace_id>` and MCP `ravel_get_trace` without a time range" pointer="T5 delivery amendment" -->

T5 shipped `GET /api/traces/<trace_id>` and the MCP tool `ravel_get_trace`
with the no-window semantic of decision 12: without a window the lookup
resolves from time zero, so every folded part and the unsealed tail are in
view; explicit bounds are kept. Both build one fixed `spans` statement and
run it through the SQL endpoint's own execution path. The other half of
decision 12, a statement sent to `POST /api/v1/sql` that pins
`trace_id = X` with no explicit window, is not delivered: that endpoint
still applies its one-hour request default to every statement. Delivering
it needs the SQL request to carry whether its window was given explicitly
and the trace-id equality to be read from the extracted spans pushdown
before the resolve picks its window, both in `crates/ravel-sql`, which T5's
scope excluded. Issue #2934 carries it; until it lands, a caller of the SQL
endpoint passes `start: 0`, as the traces guide says. Two behaviours
decision 12 left open are now fixed by the shipped code: on the HTTP route
`start` and `end` choose which objects are read and filter no rows, as on
the SQL endpoint, while the MCP tool's time range also filters rows.
(#5709 has since delivered the SQL half, so a trace lookup no longer needs
`start: 0`: see the SQL window rule amendment below.)

## Amendment (issue #2759): T8 leaves an unmergeable field uncovered instead of refusing the merge

<!-- amendment-applies: sections="6. Erasure, compaction and resharding" pointer="T8 compaction amendment" -->

Decision 6 has the RLOG compactor and the erasure rewrite carry the union
of their inputs' KEY_IDX fields. Two cases cannot be carried, and refusing
the merge in either would wedge that bucket for good, because the inputs
are immutable and the refusal repeats on every retry, and the erasure
rewrite would never complete a physical deletion. A field the inputs name
under different key types (a column retyped while a bucket was open) is
left out of the output's index. A union over the writer's field cap (a
column swapped at the cap) keeps `trace_id` first, then names in ascending
byte order up to the cap. The RLOG writer likewise leaves out of an
object's index a field one of whose buckets would exceed
`KEY_IDX_BUCKET_MAX_ENTRIES`, since the bucket mix is invertible for
`I64` keys and a sender can choose values that fill one bucket. Each
dropped field is logged. All three are exact under decision 1: a field an
object's header does not name is uncovered there, the probe declines, and
the object is read as unindexed for that field. RSPAN cannot drop its one
mandatory field, so the compactor bounds the same bucket overflow there
instead (see the RSPAN bucket cap amendment below).

Refs: #2707, #849, #2680, #1848, #1869, #1987, #1382

## Amendment (issue #2994): the leaf build ships off by default behind a switch

<!-- amendment-applies: sections="4. Tier 2: one `.kidx` leaf per (snapshot part, field, key slice), built at fold from the sections|6. Erasure, compaction and resharding" pointer="leaf build switch amendment" -->

Decision 4's leaf build is implemented and ships off by default, behind
`CatalogConfig::build_key_index_leaves`, exposed as `ravel-server
--fold-key-index-leaves` and `ravel-cli catalog fold --key-index-leaves`.
(Since the leaf-default amendment at the end of this ADR, both binaries
build leaves by default, and the opt-outs are `--no-fold-key-index-leaves`
and `--no-key-index-leaves`. `CatalogConfig::default` stays off.)
With it off, the fold issues no footer or KEY_IDX read, writes no leaf, and
writes a re-encoded part without `key_index` refs (dropping any it had); a
part carried forward by reference keeps its refs unchanged, and the sweep
does not read the switch. No query reads a leaf yet. A part sealed while
the switch is off is carried forward without leaves after it is turned
on: it gets them only when a later fold re-encodes it or from the repair
command (`ravel-cli catalog fold --rebuild-key-index`, issue #2995).

It is off because of what the build costs on the tail. The fold re-encodes
the tail part on every fold that advances the watermark, and a leaf binds
the part's exact `part_blake3`, so the tail's leaves are rebuilt on each
such fold from the section of every entry in the tail, not only the new
ones (the incremental tail build amendment below reads the new ones only).
A tenant under the seal threshold stays one tail part for good, so
it pays that rebuild on every advancing fold for as long as it exists. The
build holds every (key8, entry ordinal) pair of the part in memory at
once (the incremental tail build amendment below bounds that by a pair
budget), so memory grows with the part, and the reads of every part a fold
re-encodes are kept for the whole fold so a lost HEAD CAS does not repeat
them. A fold that rebuilds HEAD re-encodes every part, so in that case
the kept reads cover the whole (tenant, signal) at once.

The review's figures, which are estimates from reading the code and have
not been measured: a fold that advances the watermark issues about `2T`
ranged GETs (a footer suffix and a section per entry, plus one per entry
whose footer exceeds the 8 KiB suffix: the T12 acceptance amendment
measured exactly `2T` with no such entry), where `T` is the
tail's entry count and reaches `DEFAULT_SNAPSHOT_PART_MAX_ENTRIES`
(250,000) before the tail seals, so up to about 500,000 GETs on one fold;
with the tail averaging half the threshold over its life and one
advancing fold an hour, that is about 250,000 GETs an hour per (tenant,
signal) in steady state. Each (key8, ordinal) pair costs about 68 bytes
of memory during the build (a `KeyIndexLeafEntry` is 40 bytes inline,
before its block list's allocation). The 256 MiB body ceiling bounds the
encoded body of one key slice, not the memory or the reads of the build.

The query work does not wait on this. T10 and T11 wire the tier-1
per-object probe first, which reads only the KEY_IDX sections already in
every data object and does not depend on leaves. How tier 2 is bounded is
decided after T12 measures: an incremental tail build, smaller tail parts
through partitioning, or a per-(part, field) budget. The incremental merge
decision 6 left to the implementing task "if measured necessary" is
therefore known to be necessary, in one of those forms, before the switch
defaults on. ADR-3692 decision 5 chose the incremental tail build and the
budget together (the incremental tail build amendment below).

Refs: #2707, #2961, #2994

## Amendment (issue #2761): spans shard routing is deferred

<!-- amendment-applies: sections="5. Lookup: route, probe tier 2, probe tier 1, read blocks; exact by the safety lemma|7. Read-path wiring and statistics" pointer="spans routing deferral amendment" -->

Decision 5's spans routing drops an object unless the trace routes to its
shard under a count in its hour's scan set. Ingest does not keep to that
rule: its in-place span paths in `crates/ravel-ingest/src/span_shard.rs`
(a failed hand-off, the deferral cap, a dead target, unenforced lag, and
`mismatch_in_place`) write a span under the count it arrived with, so an
object on a shard below the hour's scan count can hold a trace routed by a
count that hour no longer admits. The catalog lists that object, and a
lookup that routed would drop it and return fewer rows with no error.

The tier-1 probe ships without routing and stays exact: every object the
catalog lists is a candidate, and an object is dropped only when its own
KEY_IDX says the trace is absent. The cost is the probe on every object of
another shard that the skip index keeps a block in: at most two small
ranged reads of its KEY_IDX section (one when the trace's bucket is empty,
none when the fetcher's tail probe already holds the section), and no
block read. Issue #3034 derives the routing
rule from every ingest path that writes spans before routing is wired.

Refs: #2707, #2761, #3034

## Amendment (issue #3039): RLOG declared fields resolve like the reader, and RLOG KEY_IDX is versioned

<!-- amendment-applies: sections="1. One KEY_IDX section grammar, shared by RLOG and RSPAN, with its own version byte|3. RLOG carries KEY_IDX as an optional section, declared per tenant" pointer="RLOG reader-rule amendment" -->

Decision 1 says an RLOG KEY_IDX entry indexes the value the SQL column
reads for the row. The first writer did not resolve a declared field the
way the reader does. It took the first resource or scope entry with the
field's name, nested or not, so a top-level Map or List resource entry
claimed the name and a scalar scope entry under it was never keyed, while
the reader skips the nested entry and returns the scope scalar. Under a
`BYTES` field it keyed that nested entry's canonical bytes, a value the
reader drops. The probe then said the key was absent from a block whose
rows SQL returns it for. A
writer that skipped nested entries but let a later scalar of the declared
type win over an earlier one of another type would fail the other way: the
reader returns nothing for that row, so the key names a block no row
materializes it in. The numeric stats (the SKIP_IDX `NumStat` of every
`I64`, `F64` and `Bool` attribute column, declared or not) were built from
the same resolution and miss the same rows.

The rule, for every declared field, is the reader's
(`find_attr` in `crates/ravel-sql/src/rlog_attrs.rs`, over the merged
view):

1. a record-level entry with the name wins, whatever its type;
2. otherwise top-level Map and List resource and scope entries are
   skipped;
3. of what remains, the first entry wins, resource before scope;
4. a winning entry whose type is not the declared one yields no value, and
   it still shadows every later entry.

The writer keys KEY_IDX and stamps those numeric stats from that one
resolution. POSTINGS keeps its own projection, unchanged.

An RLOG writer that follows the rule writes its KEY_IDX section at
`version` 2. Version 2 has the same grammar as version 1 and differs only
in the version byte and so in the header crc; RSPAN keeps writing 1 and its
sections are byte-identical to before. The marker is the only way to tell
the two apart: a version 1 RLOG section and a version 2 one decode to the
same shape, and only the writer that produced them knows which rule chose
the keys. Decision 1's version byte is the field the grammar already
reserves for that, so no footer or trailer field is added.
`ravel_logseg::key_index::section_resolves_like_the_reader(version)` is
true only for 2. Every reader accepts both versions. The logs probe
(`probe_ranged` and `probe_source`) declines on an RLOG section that is not
marked and reads that object as unindexed for the field, because a version
1 section does not prove a key absent. No logs query prunes on it yet
(issue #2762; retired by the logs probe amendment below, which landed the
probe).

The section is Class A. Compaction and the erasure rewrite rebuild KEY_IDX
from the records they re-encode and write version 2 whatever their inputs
carried, so retention, rewrite on touch and `maintain migrate` converge a
bucket to version 2. A binary from before this change refuses a version 2
section as corrupt: its probe and `rlog inspect` fail on such an object,
and its compactor and erasure rewrite fail the bucket and retry until they
are rolled forward. Roll compactors and maintenance before ingest writes
version 2. The reverse holds on rollback: once ingest writes version 2, a
compactor or maintenance process rolled back to a binary that refuses
version 2 fails those buckets, which retry, so roll ingest back first.

Numeric stats already stamped into version 1 objects carry the
old resolution and stay exposed to any reader that prunes or answers from
them until those objects are rewritten. The section marker does not cover
them; issue #3040 tracks that.

Refs: #2707, #3039, #3040, #2961, #2762

## Amendment (issue #2762): the logs probe runs inside the fetcher's plan

<!-- amendment-applies: sections="5. Lookup: route, probe tier 2, probe tier 1, read blocks; exact by the safety lemma|7. Read-path wiring and statistics" pointer="logs probe amendment" -->
<!-- amendment-supersedes: phrase="No logs query prunes on it yet" pointer="logs probe amendment" -->

T11 (#2762) landed the logs tier-1 probe, and three things differ from the
wording of decisions 5 and 7.

Where it runs. The probe is not a `KeyEquals` arm of
`declared_comparison_predicate` and there is no `prune_segments_by_key_index`
in `crates/ravel-sql/src/logs_provider.rs`. `crates/ravel-sql/src/logs_pushdown.rs`
extracts a `KeyEquals` per equality through its own `key_equality`
function, gated on the tenant's key-index declaration (a declared but
unindexed column, or `trace_id` without `index_trace_id`, gets no arm and
pays no prefix read), and the keys ride on `LogQuery` into the fetcher,
where `plan_segment_keyed` and `fetch_keyed_plan` in
`crates/ravel-query/src/log_fetcher.rs` probe each object's section during
its plan and hand the surviving block set to the existing planned-block
path. The distributed logs slice ticket carries the keys as ticket version
11, a slice-surface version: version 10 is the multi-signal client ticket of
ADR-2904, which the slice surface refuses, and the client surface refuses
version 11 in turn. Versions 8, 9 and 10 are byte-identical to before.

What is probed. An object at or under `plan_whole_object_bound()` (512 KiB)
is read whole and not probed, so decision 5's "every uncovered candidate"
reads "every uncovered candidate above the whole-object bound" for logs
(the probe threshold amendment below moves that gate to the block-range
threshold).

What never prunes. A key declines, and a declined key prunes nothing in any
`AND` order, when the object has no KEY_IDX section, carries a version 1
section (the #3039 amendment above), does not carry the field, or carries
it under another key type; a corrupt prefix or bucket sends the object to
the unkeyed route; an empty `AND` intersection prunes the object and counts
under `segmentsPrunedByKeyIndex`. Every keyed leaf stays `Inexact`, so the
residual predicate re-checks the original value on every route. The
read-count rule is one prefix read plus at most one bucket per key, stopping
at the first absent key.

One route change is a cost, not a correctness, consequence: a `trace_id`-only
query on a tenant that indexes `trace_id` no longer takes the scan-level
whole-segment fast path, so objects written before the index pay one footer
probe each above the bound (the block-range threshold, per the probe
threshold amendment below); #3090 tracks it, and T12 (#2763) measures it.

Refs: #2762, #3090, #2961, #3072

## Amendment (issue #2763): T12 Stage 1 measured the acceptance table

<!-- amendment-applies: sections="Acceptance (pre-registered; a figure outside its band is a miss, investigated before the epic closes)|Plan|1. One KEY_IDX section grammar, shared by RLOG and RSPAN, with its own version byte|5. Lookup: route, probe tier 2, probe tier 1, read blocks; exact by the safety lemma" pointer="T12 acceptance amendment" -->
<!-- amendment-supersedes: phrase="about 200 KB" pointer="T12 acceptance amendment" -->
<!-- amendment-supersedes: phrase="exactly two ranged GETs" pointer="T12 acceptance amendment" -->
<!-- amendment-supersedes: phrase="footer suffix plus section per entry" pointer="T12 acceptance amendment" -->

T12 ran the Stage 1 arms against the pre-registered acceptance table on
2026-10-19 (#2763 comment 6276877460). The T12 row of the Plan is done.

Setup, as stamped: one c6a.4xlarge in us-east-1 against same-region S3;
main 1b4d29809 built on the box; stock `ravel-server --shards 4`; the
200 M-span corpus from seed 2707 loaded as 828 objects with
`index_trace_id` on; the same corpus loaded a second time as a separate
tenant at the pre-decision 9 geometry (`--batch-rows 10000 --target-bytes
1`, 80,000 objects, the same declaration), used only for the resolve row
above 25,000 records; ClickBench `hits` at the v0.23 recipe loaded as 398
objects with `UserID` declared as the key-index column; every object of
all three tenants carries KEY_IDX. The reports are results.json, summary.txt
and calls.jsonl under `s3://ravel-clickbench-5b7101/reports/t12-2763/out/`.

| check | pre-registered band | measured figure | verdict | source |
|---|---|---|---|---|
| spans 1 h lookup, cold, folded: time | under 1 s | median 0.73 s, max 1.02 s, over 40 lookups | HIT | #2763 comment 6276877460 |
| spans 1 h lookup, cold, folded: bytes | about 200 KB, miss over 1 MB | data wire bytes median 2.70 MB over 40 lookups whose windows hold 24 to about 40 candidate objects (the median lookup's `keyIndex` GET count is 72, so about 36 objects: 36 x 65,536 B of `probe` reads plus about 72 KB of `keyIndex` buckets plus one 180 KB scan GET, about 2.6 MB); one 24-object lookup, for the per-phase shape: a 65,536-byte read per candidate object charged to `probe` (24 GETs, 1.57 MB), 2 `keyIndex` GETs per object (48 GETs, 48 KB), 1 scan GET (180 KB), resolve 4 GETs; 10 rows on all 40 lookups | MISS: the first read is 64 KiB per object, not the footer's `prefix_len` (#3118) | #2763 comment 6276877460; s3://ravel-clickbench-5b7101/reports/t12-2763/out/ calls.jsonl |
| spans lookup without a range, this tenant (one ingest hour, one covering part) | 2 ranged GETs per object | `GET /api/traces/<id>` issued 2,429 data GETs: `probe` 828 at 64 KiB each (54.1 MB), `keyIndex` 1,600 (1.6 MB), scan 1; 827 of 828 objects pruned; 10 rows; 2.7 s folded, 4.5 s unfolded | MISS: three requests per object, not two (#3118) | #2763 comment 6276877460; s3://ravel-clickbench-5b7101/reports/t12-2763/out/ calls.jsonl |
| spans lookup without a range, month-scale tenant (hour-ranged parts) | as pre-registered | not measured: a bulk load puts every span in one ingest hour and one covering part, so hour-ranged parts cannot be produced on this lane | stays predicted | predicted |
| spans lookup without a range, tenant past `P_max` | as pre-registered | not measured, for the same reason | stays predicted | predicted |
| spans 1 h lookup, warm | 0 data GETs after the first run | 0 data GETs, 1 resolve GET, 0.07 to 0.08 s | HIT | #2763 comment 6276877460; s3://ravel-clickbench-5b7101/reports/t12-2763/out/ calls.jsonl |
| q20, cold, unfolded tail only | 2 ranged GETs plus the named block's pages per candidate object; `keyIndex` under 32 KB per probed object | resolve 1 GET; plan 320 GETs (83.4 MB); `keyIndex` 636 GETs (1.05 MB wire; decompressed bytes reported 0, the counter is not wired, #3116); scan 56 GETs (823.1 MB wire, 71.5 MB decompressed); 1,013 GETs in all; wall median 2.2 s (2.06 to 3.46 s over 7 cold passes), hot 0.10 to 0.14 s; 4 rows on every pass; pruning: segments 398, segmentsPrunedByKeyIndex 317, blocksPrunedByKeyIndex 28, blocksScanned 904 | MISS: 81 objects survive the probe for a key that lives in one object and are scanned nearly whole, about 10 MB each (#3117, the named bottleneck); the probe side is not adjudicated: its band is in decompressed bytes per probed object and the counter reads 0 (#3116), so only the wire half is known (1.6 GETs and 2.6 KB of wire per object, which bounds the decompressed figure from below and says nothing about the 32 KB miss line) | #2763 comment 6276877460; s3://ravel-clickbench-5b7101/reports/t12-2763/out/ calls.jsonl |
| q20, cold, folded | under 40 GETs, under 20 MB wire, under 1 s | the same requests as unfolded, resolve included (1 GET, against the part instead of the records): 1,013 GETs = resolve 1 + plan 320 + `keyIndex` 636 + scan 56, 907.5 MB wire, 2.2 s median | MISS: by construction, since no query reads a tier-2 leaf yet (the leaf build switch amendment, #2994), and by #3117 | #2763 comment 6276877460; s3://ravel-clickbench-5b7101/reports/t12-2763/out/ calls.jsonl |
| default `ravel-cli load` of the 200 M spans: objects | 600 to 1,200 objects | 828 objects | HIT | #2763 comment 6276877460 |
| default `ravel-cli load` of the 200 M spans: time | at most 165 s | 283 s wall, peak RSS 774 MB | MISS (#3119) | #2763 comment 6276877460 |
| default `ravel-cli load` of the 200 M spans: trigger mix | size trigger names the majority | depth 438, size 390, age 0 | MISS: the size trigger does not close the majority (#3119) | #2763 comment 6276877460 |
| resolve GETs above 25,000 records | records + 3 | 80,003 on each of the 3 cold lookups of the 80,000-record tenant; 831 on each of the 120 cold lookups of the unfolded 828-record tenant (folded, the resolve reads the part: 4 GETs; warm: 1) | HIT | #2763 comment 6276877460; s3://ravel-clickbench-5b7101/reports/t12-2763/out/ calls.jsonl |
| tier-1 section size | spans about 6%, logs about 2% of object bytes; miss over 2x either | spans 4.24%, logs 2.26% | HIT | #2763 comment 6276877460 |
| fold section reads | `2 x entries` ranged GETs; bytes within 2x of the tier-1 figure | spans fold 1,656 ranged GETs = 2 x 828 entries, 200.8 MB = 4.40% of re-encoded part bytes; logs fold 796 = 2 x 398, 217.1 MB = 2.06%; no entry's footer exceeded 8 KiB on either corpus, so the carry-over term below was 0 | HIT | #2763 comment 6276877460; s3://ravel-clickbench-5b7101/reports/t12-2763/out/ calls.jsonl |
| HEAD bytes added by field 8 | at most 256 B per (part, field, slice) | spans 194 B, logs 192 B, one slice each | HIT | #2763 comment 6276877460 |
| rows | exact on every lookup | 10 on every spans lookup (480 calls), 4 on every q20 pass | HIT | #2763 comment 6276877460; s3://ravel-clickbench-5b7101/reports/t12-2763/out/ calls.jsonl |
| every other statement and load | no regression over 5% | 43 of 43 answered; cold sum 158.6 s against the 2026-10-14 real-S3 pair candidate's 188.7 s, one pass on one build, which cannot decide a per-statement 5% band in either direction; the load half is adjudicated in its own rows above (time and trigger mix MISS, #3119) | statements not adjudicated: it needs a paired run of this build against v0.24.0 on one box with a per-statement split, the ADR-3072 decision 4 rebaseline, tracked on #3072; the epic does not close on this row until that run or an explicit waiver | #2763 comment 6276877460 |

Three bands were mis-specified, and this amendment restates them. The q20
bands are not restated: both q20 rows stay a MISS, with #3117 as the
bottleneck.

- **Spans per-object request count.** Decisions 1 and 5 said a tier-1
  probe is exactly two ranged GETs on either format. On spans the measured
  read path issues three requests per object: a first read of 64 KiB
  charged to `probe`, then the KEY_IDX prefix and a bucket under
  `keyIndex` (828 `probe` and 1,600 `keyIndex` GETs over 828 objects, in
  the no-range row above). The restated band is three requests per spans
  object today (the tier-2 trace lookup amendment below restates the rest),
  and two once #3118 sizes the first read from the footer's
  `prefix_len` and charges it to `keyIndex`. The logs probe is not
  restated: q20 measured 1.6 GETs per object.
- **Spans 1 h lookup bytes.** "About 200 KB" assumed the first read was
  the prefix. The restated band is the per-object first read times the
  candidate object count, plus the buckets and the blocks read; the first
  read is 64 KiB per object today (24 to about 40 candidate objects in
  the measured 1 h windows), and `prefix_len` once #3118 lands. The
  "under 1 s" half stands, measured as a HIT.
- **Fold section reads.** The row's `2 x entries` omitted the second
  footer GET that `read_entry_key_index` issues for an entry whose footer
  is longer than the 8 KiB suffix (`KEY_INDEX_FOOTER_SUFFIX_LEN`,
  crates/ravel-catalog/src/fold.rs:1086; the read is described at
  crates/ravel-catalog/src/fold.rs:1284). The restated band is
  `2 x entries` ranged GETs plus one per entry whose footer exceeds the
  8 KiB suffix read, as #2763 comment 6195750492 asked. That term was 0 on
  both measured corpora.

The month-scale and `P_max` rows stay predicted and are not evidenced by a
test: a search of crates/ravel-query and crates/ravel-catalog for a
`P_max` or `MAX_COVERING_PARTS` test finds none, since no query reads a
tier-2 leaf yet (the leaf build switch amendment above), so nothing in the
tree applies the ceiling. They are measured when the leaf read lands, on a
lane that produces hour-ranged parts.

Refs: #2763, #2961, #3072, #3116, #3117, #3118, #3119, #2994

## Amendment (issue #3117): the logs probe gates on the block-range threshold

<!-- amendment-applies: sections="5. Lookup: route, probe tier 2, probe tier 1, read blocks; exact by the safety lemma|Amendment (issue #2762): the logs probe runs inside the fetcher's plan" pointer="probe threshold amendment" -->
<!-- amendment-supersedes: phrase="every uncovered candidate above the whole-object bound" pointer="probe threshold amendment" -->
<!-- amendment-supersedes: phrase="skips objects at or under the whole-object bound" pointer="probe threshold amendment" -->

The logs probe amendment above gated the tier-1 probe on
`plan_whole_object_bound()`, the larger of the block-range threshold and the
projection break-even. Under `cost-based` the break-even is three request
costs, so every object between the threshold and the break-even was read
whole without a probe, on two routes: `plan_segment_keyed` returned the
unkeyed plan for it, and when the scan held at least as many such segments
as target partitions (ADR-2677 decision 2) the scan opened them unplanned.
This is #3117, the q20 bottleneck the T12 acceptance amendment names.

For logs, decision 5's "every uncovered candidate" now reads "every
uncovered candidate above the block-range threshold", whatever the
break-even. `plan_segment_keyed` in `crates/ravel-query/src/log_fetcher.rs`
gates the probe on `block_range_threshold`. On the unplanned route,
`compute_plan_counts` in `crates/ravel-sql/src/logs_scan/plan.rs` probes each
segment the scan may open unplanned that lies above the threshold, through
`probe_segment_keyed`, which shares the tail read and KEY_IDX probe with
`plan_segment_keyed` and reads nothing else, and plans none of them. The cost
is exact: one probe per keyed object above the threshold (its tail read, the
KEY_IDX prefix, and at most one bucket per key). An object the probe proves
the key absent from is dropped with no other read. An object between the
threshold and the whole-object bound that holds the key, or whose keys all
decline, is then read whole once, with no second read: on the planned route
where the unkeyed plan reads it (by the scan when the skip index alone decides
the survivor count, #761), and by the scan on the unplanned route. Only above the bound does a present key restrict the read to
the KEY_IDX block set. An object at or under the threshold is read whole and
not probed. `services/ravel-server/tests/sql_logs_key_index_probe_bound.rs`
pins both routes, the single whole read, and the threshold.

Refs: #3117, #2961, #2762

## Amendment (issue #3119): the derived depth runs a quarter past the rows bound

<!-- amendment-applies: sections="9. `ravel-cli load` defaults for every signal (ADR-2614 decision 6's default is retired)" pointer="depth margin amendment" -->
<!-- amendment-supersedes: phrase="as the last in-flight batch lands" pointer="depth margin amendment" -->

T12 measured the default spans load at 828 objects with depth 438 and
size 390 in the trigger mix (the T12 acceptance amendment above). The
cause is the depth rule, not the target or the estimate. A window of
exactly `ceil(DEFAULT_OBJECT_ROWS x shards / batch_rows)` batches holds
`shards x DEFAULT_OBJECT_ROWS` rows, one target per shard on average, so
every shard that drew less than its share of a window is still short of
the target when the depth flush closes it: about half the shards on each
window, and the size trigger cannot fire as the last in-flight batch
lands on more than `shards - 1` of them. Each such depth flush also
leaves a fragment on the shards that were just past a size flush, which
is where the 28 objects above 800 come from.

Reproduced in process on 4 shards (10 M spans, 1 M traces of 10 spans,
random trace ids, uniform estimate; 40 objects of 250,000 spans is the
ideal), varying one knob at a time from the default geometry:

| arm | depth | objects | size | depth flushes | end of input |
|---|---|---|---|---|---|
| default (rows bound) | 100 | 41 | 21 | 20 | 0 |
| rows bound + 1 | 101 | 45 | 34 | 7 | 4 |
| rows bound x 1.25 | 125 | 40 | 36 | 0 | 4 |
| rows bound x 2 | 200 | 40 | 36 | 0 | 4 |
| `--batch-rows 100000` | 10 | 40 | 21 | 19 | 0 |
| `--batch-rows 1000000` | 1 | 40 | 21 | 19 | 0 |
| target x 0.95 | 100 | 44 | 40 | 0 | 4 |

The depth margin moves the trigger mix and `--batch-rows` moves only the
write count. A depth between the rows bound and the full quarter closes
most objects on size but not all of them: at 101 the shards that drew
less than their share of a window still close on depth, and that share
falls as the depth approaches the quarter. Lowering the target also hands the mix to the size trigger,
but it moves every object 5% below 250,000 rows and wrote 10% more
objects. The load time did not follow the write count: on 20 M spans in
an optimised build, 10,000-, 100,000- and 1,000,000-row batches took
28.9, 28.9 and 32.0 s, so the default `--batch-rows` stays 10,000.

The rows bound of decision 9 is now `ceil(DEFAULT_OBJECT_ROWS x shards /
batch_rows)` plus a quarter of it, rounded up
(`services/ravel-cli/src/load/geometry.rs`, `rows_bound_depth`), still
lowered to the memory bound and capped at 1,024. At the defaults that is
125 batches on 4 shards and 32 on one. The margin rounds up, so a rows
bound of 1 gives a depth of 2 and a rows bound of 2 gives 3. The margin
applies only while the depth flush runs (a derived target,
`LoadGeometry::depth_flush_enabled`): with an explicit `--target-bytes`,
`1` included, the depth flush is off, the margin would only add in-flight
memory, and the derived depth stays the plain rows bound. Since PR #3282
only `--target-bytes 1` turns the depth flush off, and an explicit target
above it gets the margin as a derived one does (ADR-3217's decision 6 ack
deadline amendment).

A shard of evenly spread rows reaches the target before its window comes
due, so the size trigger closes every object but the end-of-input tails.
A window of the derived depth holds `depth x batch_rows / shards` rows
per shard on an even spread: 312,500 at the defaults on 4 shards and
320,000 on one. Rows narrower than the first batch's need more than
250,000 rows to reach the target; while they reach it inside one window
(on 4 shards at the defaults, rows whose estimate per row is at least
about 80% of the first batch's) the size trigger still closes them,
between 250,000 and 312,500 rows. Only rows narrower than that close on
depth, at the window's 312,500 rows (4 shards) or 320,000 (one shard),
where the old rule closed them at 250,000. In-process, the margin also took 16% off
the load time (29.1 and 29.4 s against 24.4 and 24.9 s on 20 M spans),
because a depth flush blocks the loader until every shard has published.
`spans_default_geometry_closes_the_majority_by_size` pins the mix on a
2.1 M-span corpus: 8 size and 4 end-of-input objects, against 5 size,
4 depth and 4 end-of-input at the old rule.

Above the default batch the margin costs object size: when one shard's
slice is close to the target, a slice that falls just short now waits
for the next one instead of being closed by the depth flush, so an
object holds up to two slices. On 20 M spans in 1,000,000-row batches
(4 shards, one slice about one target, a rows bound of 1 and so a depth
of 2) the load wrote 54 objects
against 80 at the old rule, 52 closed by size and 2 at the end of the
input.

For the 200 M-span lane at the defaults this predicts 20,000 writes of
10,000 spans, a derived depth of 125 (rows bound 100), about 800 objects
with the size trigger naming at least 80% of them, and a load time near
240 s. That is still over the 165 s band: the remaining time is the
loader's serial decode and its per-batch wait for the shards to merge,
which this amendment does not change.

Refs: #2961, #3072, #3119

## Amendment (issue #2985): RSPAN L1 parts are cut before a KEY_IDX bucket passes its cap

<!-- amendment-applies: sections="6. Erasure, compaction and resharding|Amendment (issue #2759): T8 leaves an unmergeable field uncovered instead of refusing the merge" pointer="RSPAN bucket cap amendment" -->
<!-- amendment-supersedes: phrase="tracked separately as issue #2985" pointer="RSPAN bucket cap amendment" -->

The KEY_IDX codec refuses an object one of whose buckets holds more than
`KEY_IDX_BUCKET_MAX_ENTRIES` (2^20) entries, an entry being a distinct
`(key8, block)` pair. RSPAN indexes `trace_id`, a key the sender chooses,
and its one field cannot be dropped the way the T8 compaction amendment
drops an RLOG field. Before this amendment the RSPAN writer did not check
the cap, the codec refused the encode, and a compaction whose inputs held
more than 2^20 entries in one bucket failed on every retry over the same
immutable inputs, so a sender could wedge that compaction bucket for good.

Raising the writer's bucket bits does not close this. The bucket mix
(multiply by `0x9E3779B97F4A7C15`, keep the top bits) is a bijection on
`u64`, so a sender can invert it and choose `key8` values whose mixed form
shares its top 16 bits, which puts them in one bucket at every bucket width
up to 16 bits, the codec's maximum.

What this amendment decides, with no format change:

- **The compactor cuts at a trace boundary.** `rspan_codec::merge` in
  `ravel-maintain` keeps, per L1 part, a running load for each of the 256
  writer buckets (`TRACE_KEY_IDX_BUCKET_BITS`, computed with the writer's
  own bucket function through `ravel_rspan::trace_key_idx_bucket`), reset
  when the part closes. A trace is admitted whole once its last surviving
  span is read. Its charge is its surviving span count, billed to its
  `trace_id`'s bucket: every entry has at least one row behind it, so the
  summed charges bound the bucket's entries from above whatever blocks the
  writer later cuts. When the part is non-empty and the charge would take
  the bucket past `PART_KEY_IDX_BUCKET_CAP` (equal to
  `KEY_IDX_BUCKET_MAX_ENTRIES`), the part closes first and the trace opens
  the next one. The existing estimate cut still applies after admission.
  Both cuts depend only on the merged record order, so the part layout is
  the same on every run and for any split of the same records into inputs.
- **A trace over the cap on its own is not an error.** It opens a fresh
  part. Its own entries are one per block it occupies, about its span count
  over `block_target_records` (8192 by default), so it reaches the cap only
  past 2^20 x 8192 (about 8.6 x 10^9) spans in one trace, a trace the merge
  could not hold in memory, since it buffers the pending trace whole.
- **The writer refuses with a typed error.** `RspanWriter::finish` and
  `finish_compacted` count distinct entries per bucket before encoding and
  return `SpanSegError::KeyIdxBucketOverflow { bucket, entries, cap }`
  naming the lowest overflowing bucket. With the compactor's cut this is a
  backstop the merge never reaches.
- **The ingest flush keeps its byte trigger.** It closes an object on an
  estimate of encoded bytes, not on a span count, and
  `IngestConfig::target_bytes` has no upper bound (`ravel-cli` accepts up
  to 360,000,000,000), so an L0 object can hold more than 2^20 spans and a
  sender can fill one bucket in it. Bounding the shared `target_bytes`
  would change the metrics and logs loaders and still leave the batch
  overshoot and the hand-back paths, so the flush is not bounded here. An
  L0 overflow fails that one flush: the waiters receive
  `SpanWriteError::SegmentBuild` carrying the typed message, the
  `abandoned_input_rejected` counter moves, and nothing is written, so no
  object exists for a later compaction to wedge on.

Refs: #2707, #2759, #2985

## Amendment (issue #3702): the tier-2 trace lookup and the 8 KiB footer suffix

<!-- amendment-applies: sections="5. Lookup: route, probe tier 2, probe tier 1, read blocks; exact by the safety lemma|7. Read-path wiring and statistics|Amendment (issue #2763): T12 Stage 1 measured the acceptance table" pointer="tier-2 trace lookup amendment" -->
<!-- amendment-supersedes: phrase="which goes straight to the scan path" pointer="tier-2 trace lookup amendment" -->
<!-- amendment-supersedes: phrase="the remaining parts are scanned, not probed" pointer="tier-2 trace lookup amendment" -->
<!-- amendment-supersedes: phrase="and two once #3118 sizes the first read" pointer="tier-2 trace lookup amendment" -->

ADR-3692 task T4 (decisions 3 and 9) wires the tier-2 router into the spans
`trace_id =` lookup and fixes #3118's bytes at the same request count. What
changes here:

- **Tier 2 runs for spans.** `SpansTableProvider` resolves the window with
  `Catalog::resolve_pruned_with_parts` and routes the trace's `key8` through
  `ravel_query::key_index_route`, reading leaves through the span fetcher's
  read path and read cache. A covering part costs two leaf GETs, the prefix
  and one bucket, and its segments the leaves prove absent are never read.
  A segment the leaves name is fetched with its block set and reads no
  KEY_IDX.
- **The ceiling remainder goes to tier 1.** A part past `L_max` or `P_max`
  is uncovered and its segments are probed at tier 1 like every other
  uncovered segment, never scanned (ADR-3692 decision 2), so decision 5's
  "Candidates" and "Budget" remainder rule is retired.
- **The first read is the fold's 8 KiB suffix.** The spans fetcher's first
  read of an object is `min(object length, 8 KiB)`
  (`KEY_INDEX_FOOTER_SUFFIX_LEN`, the same suffix the fold reads), on the
  `probe` phase, chased once when the footer is longer. With no block set
  the KEY_IDX prefix and bucket follow, on `keyIndex`, before SKIP_IDX is
  read, so an uncovered object without the trace costs three requests, at
  most about 11 KB, and no SKIP_IDX read; a holder then reads SKIP_IDX,
  BLOOM only with predicates, and its block runs. The T12 restatement's
  "two once #3118 sizes the first read" is replaced by this: the request
  count stays three, the bytes fall from 65,536 B to at most 8,192 B for
  the first read.
- **Statistics.** `stats.keyIndex` and the spans entry of
  `stats.signals[].keyIndex` carry `partsCovered`, `partsUncovered`,
  `partsBeyondCeiling`, `leavesRejected`, `reservationsRefused`,
  `leafGetRequests`, `leafWireBytes`, `keysProbed`, `skippedByBudget` and
  `skipIdxDropped` (and `partsOverTierOne`, since ADR-3692's key-set ceiling
  amendment) whenever a spans scan carried a pushed `trace_id`, and
  are absent otherwise; the process exports
  `ravel_query_key_index_parts_total{signal,outcome}` and
  `ravel_query_key_index_leaf_gets_total{signal}`. A tier-2 prune counts in
  `segmentsPrunedByKeyIndex`, one tier per segment.

The bands below are pinned in process against `MemoryStore` with an exact
GET recorder; the real-S3 figure stays predicted until a lane measures it.

| check | band | figure | source |
|---|---|---|---|
| first read per object | at most 8,192 B | the 8 KiB suffix, or the whole object when shorter | services/ravel-server/tests/trace_by_id_tier2.rs:949; crates/ravel-query/src/span_fetcher.rs:4846 |
| uncovered object without the trace | 3 requests, under 16 KiB, no SKIP_IDX or block read | 3 requests, under 16 KiB, no SKIP_IDX read | services/ravel-server/tests/trace_by_id_tier2.rs:948 |
| covering part | 2 leaf GETs | 2 per part, `leafGetRequests` 4 over 2 parts | services/ravel-server/tests/trace_by_id_tier2.rs:803 |
| object a covering part's leaves prune | 0 GETs | 0 | services/ravel-server/tests/trace_by_id_tier2.rs:794 |
| part past the ceiling | tier-1 probe, never a scan | the suffix and KEY_IDX reads, no block of a non-holder | services/ravel-server/tests/trace_by_id_tier2.rs:1072 |
| spans 1 h lookup, cold, folded, real S3: bytes | 2 leaf GETs per covering part plus the holders' reads | not measured | predicted |

Refs: #3702, #3692, #3118

## Amendment (issue #3704): the tail's leaf build is incremental and runs under a pair budget

<!-- amendment-applies: sections="4. Tier 2: one `.kidx` leaf per (snapshot part, field, key slice), built at fold from the sections|Amendment (issue #2994): the leaf build ships off by default behind a switch" pointer="incremental tail build amendment" -->
<!-- amendment-supersedes: phrase="from the section of every entry in the tail" pointer="incremental tail build amendment" -->
<!-- amendment-supersedes: phrase="holds every (key8, entry ordinal) pair of the part in memory" pointer="incremental tail build amendment" -->
<!-- amendment-supersedes: phrase="whose decompressed body would exceed the ceiling is sliced by key range" pointer="incremental tail build amendment" -->

ADR-3692 task T6 (decisions 5 and 7) answers the leaf build switch
amendment's open question with two of its three forms, an incremental tail
build and a budget, and leaves the switch off by default. The normative
rules are in docs/catalog-and-mvcc.md, "Per-part key-index leaves", under
"Incremental tail build" and "Pair budget". What changes here:

- **The tail carries its previous leaves.** When a part the fold
  re-encodes shares a data object with the previous HEAD's tail part, the
  build GETs each of that tail's leaves once and verifies it against its
  ref and the tail's tenant, signal, `part_blake3` and entry count, then
  takes every entry those leaves cover for every declared field from them.
  Entries are matched by data object key, never by ordinal, because a late
  entry sorting into the middle of the part shifts every ordinal after it.
  Only new entries and entries the previous leaves list as uncovered have
  their sections read, and an entry that stays uncovered is read again on
  every advancing fold, not once. The leaves are byte-identical to a build
  that reads every section at the same pair budget. A leaf that cannot be read or verified, a
  declared field with no previous leaf, a previous leaf under another key
  type, and a section naming a field the tenant does not declare each drop
  the carry for that part, and every entry is read, as before this
  amendment. A sealed part carried forward by reference keeps its refs and
  costs nothing. The advancing fold's section reads fall from `2T` ranged
  GETs, `T` the tail's entry count, to 2 x (new entries + entries still
  uncovered) per build pass, plus one leaf GET per (field, slice) of the
  previous tail, issued once per fold whatever the pass count.
- **The build runs under a pair budget.** `key_index_build_max_pairs`
  (default 8,000,000) bounds the (entry, key8) pairs one pass holds for a
  part, read and carried together. Every field the build indexes gets a
  share, `max(1, budget / F)` for `F` fields, fixed once the first pass
  has read every section (a section naming an undeclared field during that
  pass lowers it, and a field already over the new share keeps its pairs
  until the pass ends). A
  field gives up its highest key8 run whenever its pairs pass its share,
  so a pass holds the longest run of whole key8s from where the field's
  last pass ended that fits, and each later pass re-reads the sections and
  decodes the carried leaves its range overlaps. The pass count of a field
  is the greedy partition of its ascending key8 runs into groups of at
  most its share: `ceil(P / share)` for `P` pairs only when no key8 is
  shared between entries (17 pairs at budget 6 over two shared key8s take
  4 passes, not 3), and a part takes as many passes as its slowest field.
  One key8's pairs are never split, so a single key8 over its share is
  held whole. **Slice rule:** a pass encodes its pairs and closes every
  slice it opened before the next pass starts, so beyond the ceiling's
  cuts a slice also ends at every pass end, and the leaves of a part
  built in passes are those of a build from scratch at the same budget,
  not of a one-pass build. Section 4's routing needs only that the slices
  of a (part, field) tile the key space, which they still do. A field a
  later pass finds a new uncovered entry for after an earlier pass ended
  holding pairs keeps passing to the end of the key space and is then
  rebuilt once with every uncovered entry the passes found, so one
  rebuild sees them all; a rebuild adds that field's greedy count once
  more. **Bound:** on every pass, for each field, the heap's pairs at
  their peak plus the pairs of a slice left open across the pass end are
  at most `max(share, R) + 1`, `R` the field's largest key8 run, and the
  open slice, measured as the pairs the field still holds once its pass
  has ended, is 0; `every_pass_holds_at_most_its_share_open_slice_included`
  pins it. A held one-block pair costs about 88 B as an upper-bound
  estimate: a 40-byte entry counted twice, since its buffer grows to at
  most twice the pairs it held, and a block list of exactly its blocks,
  which jemalloc's smallest size class makes 8 B; the first three terms
  are pinned by tests, the size class is not. What the budget does not
  bound is listed in ADR-3692's #3704 amendment. The `--rebuild-key-index`
  repair is unchanged: one pass, no budget, no carry, so its leaves equal
  a fold's only where the fold built the field in one pass (no longer so:
  the repair now runs under the pair budget, in the fold's own passes,
  see ADR-3692's pair-budget repair amendment).
- **Reporting.** `FoldReport` gains `key_index_sections_read`,
  `key_index_entries_carried`, `key_index_build_passes` and
  `key_index_leaf_gets`, printed by `ravel-cli catalog fold` and exported
  as `ravel_catalog_fold_key_index_*_total` counters on `/metrics`, summed
  over every fold that returned a report, a no-op included.
  `key_index_leaves_written` and `key_index_leaf_bytes_written` count the
  published leaf set, not the leaves an abandoned pass PUT.

The bands below are pinned in process against `MemoryStore` with an exact
GET recorder; the real-S3 figures stay predicted until a lane measures them.

| check | band | figure | source |
|---|---|---|---|
| advancing fold, 3 carried and 2 new entries: section GETs | 2 per new entry, none for a carried one | 4 ranged GETs, `key_index_sections_read` 2, `key_index_entries_carried` 3 | crates/ravel-catalog/src/fold.rs:14070 |
| advancing fold: previous leaf GETs | 1 per (field, slice) of the previous tail, once per fold whatever the pass count | 1 | crates/ravel-catalog/src/fold.rs:14077 |
| carried build against a from-scratch build | byte-identical leaves at the same budget | identical at budgets 1, 2, 3, 5, 6, 7, 15 and `u64::MAX`, and after a restart at the budgets that take 2 passes or more | crates/ravel-catalog/src/fold.rs:14089; crates/ravel-catalog/src/fold.rs:14594 |
| failed or corrupt previous leaf | every entry read, nothing carried | 5 sections, 10 GETs, 0 carried | crates/ravel-catalog/src/fold.rs:14110; crates/ravel-catalog/src/fold.rs:14141 |
| field declared, or retyped, between folds | no previous leaf GET, every entry read, leaves equal to from-scratch | 0 leaf GETs, 5 sections | crates/ravel-catalog/src/fold.rs:14877; crates/ravel-catalog/src/fold.rs:14926 |
| section naming an undeclared field, carry active | carry dropped, leaves equal to from-scratch | 0 carried, 1 + 5 sections, 2 passes | crates/ravel-catalog/src/fold.rs:14966 |
| 12 pairs under a budget of 5 | 3 passes, slices tiling the key space, a slice end at every pass end | passes of 5, 5 and 2, 9 section reads, 5 slices where one pass writes 4 | crates/ravel-catalog/src/fold.rs:15005 |
| 17 pairs over shared key8s, budgets 1 to 20 | the greedy partition count | 4 passes at budget 6; a rebuild 8 | crates/ravel-catalog/src/fold.rs:14381 |
| two fields of 16 and 8 pairs, fixed shares | the slowest field's greedy count under its share | 8 passes at budget 4 | crates/ravel-catalog/src/fold.rs:14723 |
| two over-ceiling key8s in different ranges, budgets 1 to 20 and `u64::MAX` | every leaf lists every uncovered entry, leaves equal to from-scratch at the same budget | 5 uncovered on every leaf; 1 leaf at `u64::MAX` | crates/ravel-catalog/src/fold.rs:14349 |
| carried pairs against the budget | read plus carried at most the share per pass | 9 carried and 6 read pairs, 3 passes of 5, 3 leaves | crates/ravel-catalog/src/fold.rs:14451 |
| what one pass holds, open slice included | at most `max(share, R) + 1` per field, except the first-pass case of a section naming an undeclared field | a held peak over it, or a pair the field still holds once its pass has ended (measured on every pass, asserted 0), on any pass, three fixtures at budgets 1, 2, 3, 5, 6 and `u64::MAX` | crates/ravel-catalog/src/fold.rs:14536; crates/ravel-catalog/src/fold.rs:14594 |
| sealed part carried by reference | 0 GETs | 0 | crates/ravel-catalog/src/fold.rs:15079 |
| held pair, in memory | upper-bound estimate of 88 B for one block: a 40 B entry counted twice and an 8 B block list | 40 B entry, buffer at most twice its peak, block list exact; jemalloc's 8 B class not pinned | crates/ravel-catalog/src/fold.rs:14215 |
| advancing fold on a 250,000-entry tail, real S3 | about 2 x (new + still uncovered) x passes section GETs plus one leaf GET per slice | not measured | predicted |
| build memory at the default budget | at most `F x (max(share, R_max) + 1)` held pairs at about 88 B each, plus what ADR-3692's #3704 amendment lists | not measured | predicted |

Refs: #3704, #3692

## Amendment (issues #3927 and #3939): the leaf build is on by default

<!-- amendment-applies: sections="Amendment (issue #2994): the leaf build ships off by default behind a switch" pointer="leaf-default amendment" -->

Date: 2026-11-14. `ravel-server` and `ravel-cli catalog fold` now build
key-index leaves by default for every signal, and
`CatalogConfig::default` stays off. The cost that kept the build off was a
tail rebuilt on every advancing fold. That cost is bounded now: ADR-3692's
pair budget caps the memory, and ADR-3939's UTC-day seal rebuilds one day's
leaves per advance. The decision, its measured basis and what it leaves
unmeasured are in ADR-3692's leaf-default amendment.

Refs: #3927, #3939

## Amendment (issue #5709): the SQL endpoint resolves a trace lookup without the one-hour default

<!-- amendment-applies: sections="12. `GET /api/traces/<trace_id>` and MCP `ravel_get_trace` without a time range|Plan|Amendment (issue #2756): T5 delivered the endpoint and the tool, not the SQL window rule" pointer="SQL window rule amendment" -->

Date: 2026-12-30. The half of decision 12 that T5 deferred is delivered. A
statement sent to `POST /api/v1/sql` with neither `start` nor `end` no
longer takes the one-hour request default when `spans` is the only table it
names and every scan of it in the optimized plan pins `trace_id` to one id.
`SqlExecutor::settle_window` picks its window before the resolve:

- The start is the smallest lower time bound over the scans, no lower than
  time zero and no higher than the window's end. The bound is the one the
  spans pushdown extracts from `start_ts` and `end_ts` conjuncts.
- The start is time zero when any scan has no such bound.
- The end stays the request's end. An upper bound in the statement does not
  move it.

Starting at the bound drops no segment that holds a matching span: ingest
rejects a span that ends before it starts, so a lower bound on either column
is a lower bound on `end_ts`, and a span segment's `max_event_ts_ns` is its
largest `end_ts`.

A request that gives either bound keeps its window. A `trace_id` list of two
or more distinct ids, and a statement that names a second table, keep the
one-hour default. Flight SQL keeps it for every statement.

Refs: #5709, #2934

## Amendment (2026-12-30, #5701): ADR-3694 gives metrics a `.kidx` leaf

<!-- amendment-applies: sections="13. Metrics are out of scope, with a named follow-up" pointer="metrics leaf amendment" -->

This is the metrics leaf amendment. Decision 13 says metrics are out of
scope and that nothing here reopens ADR-0020's rejection of a label index.
ADR-3694 (Accepted 2026-11-13) amends both: its decision 2 has the fold build
a `label_value` leaf for metrics parts in this ADR's `.kidx` leaf object, and
its Consequences say this section gains a pointer there. The leaf indexes the
strings of an object's LABEL_DICT. It is not the exemplar `trace_id` index
decision 13 names as the follow-up, which this amendment leaves as it was.

Refs: #5701, #3694
