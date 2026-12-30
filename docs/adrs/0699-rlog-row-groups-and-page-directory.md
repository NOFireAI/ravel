# ADR-0699: RLOG row groups with column-major pages and a page directory

Status: Accepted (2026-10-14).
Partly implemented: decisions 1, 2, 4 and 5 are in
`crates/ravel-logseg/src/writer.rs`, `crates/ravel-logseg/src/page_dir.rs`
and `crates/ravel-query/src/log_fetcher.rs`; decision 3's version-4 trailer
and version-3 reader are no longer current
(`crates/ravel-logseg/src/footer.rs` reads version 5 only, after ADR-0892
and ADR-2135).

Amends: none
Amended-by: ADR-2135, ADR-3217

Issue: #699. Refs #680, #693, #698, ADR-0087, ADR-0102, ADR-0107, ADR-0029,
ADR-0066, ADR-0010.

## Context

On the full ClickBench tenant (100M rows, 8424 RLOG objects of ~1.3 MB,
issue #680) every full-window statement moves the same 23 GB from the
object store and issues the same 47,113 GETs whether it projects zero
columns or five: `SELECT COUNT(*)` and `SELECT SUM(AdvEngineID), COUNT(*),
AVG(ResolutionWidth)` cost the same 83-115 s cold at 32-way fetch
concurrency. ClickHouse reads ~100 MB for the second statement on the same
instance type. Two properties of the format cause the gap, and neither is a
tuning matter.

**A page's location is only known after its block's bytes arrive.** A block
(docs/log-segment-format.md, "BLOCKS") is `header || pages`, and the header
holds the page descriptors: `column_id`, `enc`, `comp`, `len`,
`uncomp_len`. The reader can already *decode* a column subset
(`read_block_columns`, ADR-0087) and the SQL scan uses that to decode only
the projected columns. But the fetcher cannot *fetch* a subset: SKIP_IDX
level 0 carries `block_offset` and `block_len`, nothing finer, so
ADR-0107's block-range fetcher reads whole blocks and the projection saves
decode time on bytes that were already paid for on the wire. ADR-0107's
own scope section says this in as many words: "column-level fetch savings
are not available today" without a frozen-format change.

**Blocks are small and block-major.** A block targets 8192 records, so the
tenant has 17,731 blocks across 8424 objects (12,207 blocks minimum for
100M rows at the target). Within a block the pages are laid out one per
column, in column order, and consecutive blocks follow each other. A
column's pages are therefore scattered at ~600 KB intervals across the
object. Even with page offsets known, reading one column of one object is
one ranged GET per block, ~6 KB each; across the tenant that is 12,000+
GETs per column, and at the ~5 MB/s per connection the sweep on #680
measured (latency-bound, ~240 KB per GET) the request count, not the byte
count, would again set the floor. The query flamegraph confirms the per-byte
CPU (crc32c, memcpy, TLS, memset) is what the 16 cores spend at the 75 s
plateau, and the same accounting says that at ~6 KB per request the
per-request cost dominates instead.

So the two changes have to land together: page addressing without larger
I/O units moves the bound from bytes to requests; larger I/O units without
page addressing keep reading every column. Parquet's shape (row group,
column chunk, page) is the known answer to exactly this pair, and it is the
shape ClickHouse's mark files plus column files also reduce to.

What stays true: the writer's block-level pruning structures (SKIP_IDX
level 0 min/max and null counts, per-block BLOOM, POSTINGS block lists) are
what make point and range predicates cheap, and they are keyed to the
8192-record block. Making the block itself 32x larger to get bigger I/O
units would coarsen every prune by 32x. The row group has to be a new
level above the block, not a bigger block.

## Decision

### 1. A row group is a run of consecutive blocks whose pages are stored column-major

A row group is `group_target_blocks` consecutive blocks (default 32, so
262,144 records at the block target). Within a row group, the BLOCKS
section stores the pages **grouped by column, then by block**: all of
column `c`'s pages for blocks `g*32 .. g*32+31` are contiguous (a *column
chunk*), and the column chunks of one row group follow each other in
`column_id` order. A block is no longer a contiguous byte range; it is a
logical unit that exists in SKIP_IDX (level 0, unchanged: min/max ts,
min/max stream_ref, `record_count`, per-column stats), in BLOOM (per
block, unchanged), and in POSTINGS (block lists, unchanged). Level 0's
`block_offset`/`block_len` are retained but stop being exact here: the
2026-08-26 amendment below states what they describe under version 4.

Consequences for the reader:
- A projection of `k` columns over a row group is `k` contiguous ranges
  (one per column chunk), each ~`32 x page_size`, instead of 32 whole
  blocks. For a 105-column tenant and a 2-column statement that is 2
  ranges of ~200 KB per row group instead of 32 x 600 KB.
- Block-level pruning is unchanged in granularity: a pruned block's pages
  are skipped *within* the column chunk read (the reader has the page
  table, decision 2, so it walks past them without decoding) or, when a
  whole row group is pruned, the chunk is not fetched at all. Skipping a
  pruned block's bytes on the wire inside a chunk is left to the
  coalescing fetcher: adjacent surviving pages coalesce into one range,
  a gap larger than the coalescing threshold splits it, the same policy
  ADR-0107 already applies across blocks.
- Page compression, encodings, and the per-column presence bitmap page are
  unchanged; a page is a page.

Consequences for the writer: it buffers `group_target_blocks` blocks'
worth of encoded pages before writing a row group (~30-40 MB compressed at
the tenant's page sizes; the #682 fix made the pre-encoding working set
one block, and this adds one row group of *encoded* pages on top, which is
bounded and stated). The last row group of an object is short. An object
with fewer blocks than `group_target_blocks` has one row group; the layout
is identical, so small L0 flush objects pay nothing for the level.

### 2. A PAGE_DIR section, with per-page checksums

A new mandatory section `PAGE_DIR` (kind 8, the next free RLOG kind; ADR-0029's rule makes an
additive section kind free of a version bump, but decision 3 bumps anyway)
lists, per row group, per column chunk, per page:

```
PAGE_DIR (uncompressed form):
  group_count: varint
  group_count groups:
    first_block: varint            index of the group's first block
    block_count: varint
    chunk_count: varint
    chunk_count chunks:
      column_id:   varint
      offset:      varint          absolute offset of the chunk's first page, into BLOCKS
      page_count:  varint          == number of blocks in this group that carry the column
      page_count pages:
        block:       varint        block index within the group (ascending)
        enc:         u8
        comp:        u8
        len:         varint        stored page bytes
        uncomp_len:  varint
        crc32c:      u32           over the page's stored bytes
```

Page offsets are derived: a chunk's pages are contiguous from `offset` in
listed order. The `page_count` annotation above holds only for a fully
present column; the 2026-08-26 amendment below gives the bound the decoder
actually enforces, and names the order the retained block crc folds pages
in. The block header goes away in the new layout: its fields all
live here now, and a page that a query does not want is never read, so
nothing is lost by not having them inline.

Integrity, the question #699 named. Today one crc covers a whole block and
sits in SKIP_IDX level 0; a page-subset read could not verify it without
fetching the whole block, which defeats the point (the same reason BLOCKS
has no whole-section crc, "Checksum coverage map"). Under this ADR every
byte a reader interprets is still covered by a checksum it can verify on
its access path (ADR-0010 section 4):

| bytes | checksum | where | when verified |
|---|---|---|---|
| PAGE_DIR stored bytes | `Section.crc32c` | footer section entry | before decoding the section |
| one page's stored bytes | that page's `crc32c` | PAGE_DIR | before decompressing the page |

The block crc in SKIP_IDX level 0 is retained and is now defined as
crc32c over the concatenation of the block's pages in `column_id` order
(what a whole-block read assembles). A whole-block reader verifies it; a
page-subset reader verifies per page. The `enc`/`comp` bytes now sit under
the PAGE_DIR section crc rather than the block crc; a flipped tag still
fails a checksum before it can cause a misdecode. PAGE_DIR is read whole
on every open, the way SKIP_IDX is, and is sized by the page count: ~14
bytes per page, so ~3 KB for a two-block L0 object and ~1.5 MB for a
10M-row L1 part with 105 columns, read once per object per query.

A corrupt or undecodable PAGE_DIR is a loud `Corrupted` error, like
SKIP_IDX: without it pages cannot be located at all.

### 3. RLOG trailer version 4; the version-3 reader stays until the format floor passes it

The BLOCKS layout and the block header change, so this is a versioned
change, not an additive one, whatever PAGE_DIR's kind number implies.
`footer::VERSION` becomes 4 and `SUPPORTED_VERSIONS` becomes `{3, 4}`.

Migration class A (ADR-0066 decision 4): bulk data objects, converged by
retention, rewrite-on-touch, and `maintain migrate`; compaction (L0 to L1)
always emits version 4, so a compacted tenant converges in one pass. The
version-3 reader (block-major, header-in-block, block crc over the
contiguous block) remains as the N-1 reader per ADR-0066 decision 1 and is
deleted only by its own reviewed change once every bucket's recorded
format floor is at 4 (decision 3). ADR-0027's single-version regime, if
still in force at implementation time, allows the shortcut of wiping and
re-ingesting instead; the ADR does not depend on which regime applies,
because the reader keeps both paths either way and the cost of the second
path is a `match` on the version byte plus the existing block reader.

`SUPPORTED_VERSIONS`, the writer, the reader gate, `audit-versions`,
`migrate`, and the compactor's `OUTPUT_FORMAT_VERSION` all read the one
constant (the format-change skill's single-source rule), so the bump is
one edit.

### 4. Row group size and the block target are writer configuration; the defaults are the numbers above

`RlogConfig` gains `group_target_blocks` (default 32). `block_target_records`
stays 8192 and the block-level caps are untouched (`MAX_RECORDS`,
`MAX_PAGES`, the 64 MiB per-page uncompressed cap). The doc's "cap 8 MiB
uncompressed" per block is a writer target and stays. Nothing in this ADR
changes how big a block is; it changes how blocks are placed.

The bulk loader and the ingest router hand the writer whatever they flush;
a flush smaller than a row group produces a one-group object. Compaction
is where full row groups arise for the ClickBench shape, and the
`--compaction post` measurement on #680 is where the number is produced.

### 5. The fetcher reads column chunks; the plan phase reads PAGE_DIR, not pages

`LogSegmentFetcher`'s block-range path (ADR-0107) gains the version-4
shape: the suffix probe brings footer plus SKIP_IDX plus PAGE_DIR (three
small sections; the probe length is raised to cover a typical PAGE_DIR, and
falls back to a second ranged GET when it does not), then one coalesced
range per surviving `(row group, projected column)`, with pruned blocks'
pages skipped inside the range by the coalescing rule. The
`ColumnSelection` the scan already passes to decode becomes the fetch
selection too.

`plan_segment` (#691, #693) needs only survivor counts, and under this ADR
no plan ever touches a page. What it reads is scope-specific, and the
as-built half of the 2026-08-26 amendment below is normative: it settles
five points left open here. The predicate-free branch reads the
footer alone, and the skip-decidable branch reads footer, SKIP_IDX and
FIELD_DIR, bringing PAGE_DIR alongside for the scan phase.

The RSEG format (metrics) is out of scope; it already has per-series
ranges and its own fetcher.

## Rejected alternatives

1. **Bigger blocks alone** (raise `block_target_records` to 262,144). One
   change, no new level. Rejected because every block-keyed prune coarsens
   32x: SKIP_IDX min/max, per-block bloom sizing (a bloom over 262k
   records' tokens is either huge or useless), POSTINGS block lists.
   ClickBench's `WHERE` statements and every logs point query would pay
   for the full-scan statements' gain.

2. **A page directory alone, block-major layout kept** (the #699 issue
   text's first proposal). Gets the byte reduction (10-100x on narrow
   projections) and needs no version bump. Rejected as the whole answer
   because it moves the bound from bytes to requests: ~6 KB pages at ~240
   KB per GET of effective size means one column costs the same 12,000+
   round trips the whole object costs today. It is, however, exactly
   decision 2's section, and an implementation may land decision 2 on the
   version-3 layout first as a stepping stone if the reviewers prefer two
   smaller changes; the fetcher gains nothing measurable until decision 1
   follows.

3. **A separate object per column** (column files, the ClickHouse
   MergeTree shape). Maximal locality, but it multiplies commit records and
   object-store keys by the column count (105x on this tenant), breaks the
   one-object-one-commit-record contract of docs/catalog-and-mvcc.md, and
   makes the object-count-proportional plan phase 105x worse. The row group
   gets the locality within one object.

4. **Keep the block crc as the only integrity check and accept
   unverifiable page reads**. Rejected: ADR-0010 section 4 is a rule, not
   a preference, and a page-subset read that cannot verify what it decoded
   is the case it exists to forbid.

5. **Store the page table inside each row group instead of one PAGE_DIR
   section.** Saves a section but means a row group's table is at a
   position the reader has to find first, which is the header-in-block
   problem one level up. A single section under one crc, read whole with
   the footer, is what SKIP_IDX already does and what the probe already
   fetches.

## Consequences

- Bytes per statement on a compacted ClickBench tenant drop from the
  whole dataset to the projected columns: `q2`-class statements from ~23 GB
  to a few hundred MB; `COUNT(*)`-class to PAGE_DIR plus SKIP_IDX only
  (and to nothing at all once #698 answers them from catalog stats).
- Requests per statement drop from ~47,000 to roughly `row_groups x
  projected_columns`: ~400 row groups on a compacted 100M-row tenant, so
  ~800 ranges for a two-column statement, which at 32-way fetch
  concurrency is seconds, not minutes. The plan phase becomes three small
  reads per object.
- The writer holds one row group of encoded pages in addition to #682's
  one block of cells; the number is stated per configuration, not
  unbounded, and the memory test from #682 is extended to pin it.
- Version-3 objects stay readable through the N-1 reader; compaction
  rewrites them to version 4; `audit-versions` reports the mix. A tenant
  that is never compacted keeps paying version-3 costs, which the `post`
  versus `pre` compaction rows of the bench report will show.
- The acceptance anchor is the existing columnar-versus-row differential
  proptest plus a new one: an object written at version 4 and read through
  the page-subset path yields byte-identical decoded columns to the same
  object read whole, for every projection, at every row-group boundary
  case (one block, `group_target_blocks - 1`, exactly one group, one over).
  Corrupt-input tests cover a flipped page byte (fails the page crc, never
  a misdecode), a flipped PAGE_DIR byte (fails the section crc), and a
  truncated last row group.
- Not decided here: the request coalescing threshold across pruned blocks
  inside a chunk (ADR-0107's existing gap policy applies until measured),
  and whether SKIP_IDX level 1 (per 64 blocks) should be realigned to row
  groups; both are tunings on top of this layout, not part of it.

## Diagram

```
version 3 (block-major)                 version 4 (row groups, column-major)

BLOCKS:                                 BLOCKS:
  block 0: hdr | c0 | c1 | ... | c104     row group 0 (blocks 0..31):
  block 1: hdr | c0 | c1 | ... | c104       chunk c0:   b0 b1 b2 ... b31
  block 2: hdr | c0 | c1 | ... | c104       chunk c1:   b0 b1 b2 ... b31
  ...                                       ...
                                            chunk c104: b0 b1 b2 ... b31
                                          row group 1 (blocks 32..63): ...
SKIP_IDX L0: per block, block range+crc  SKIP_IDX L0: per block, stats + crc (pages in column order)
(page offsets: inside each block header) PAGE_DIR: per group, per chunk, per page: offset/len/enc/comp/crc

read 2 columns of 32 blocks:            read 2 columns of 32 blocks:
  32 GETs x whole block (~600 KB each)    2 GETs x one chunk (~200 KB each)
```

## Amendment (2026-08-26, as implemented)

<!-- amendment-applies: sections="1. A row group is a run of consecutive blocks whose pages are stored column-major|2. A PAGE_DIR section, with per-page checksums|5. The fetcher reads column chunks; the plan phase reads PAGE_DIR, not pages" pointer="2026-08-26 amendment" -->

The writer, PAGE_DIR codec, and dual reader landed as decisions 1-4 describe.
Four points the decision text under-specified were resolved during
implementation; this section records them against the code that shipped, and
`docs/log-segment-format.md` is the normative statement of each. It amends, it
does not supersede.

1. **Block crc folding order vs page staging order.** Decision 2 defines the
   retained SKIP_IDX level-0 block crc as crc32c over the block's pages
   concatenated in `column_id` order. That is the order a whole-block reader
   assembles and it is what shipped, but it is *not* the order the block
   encoder stages pages in: the fixed columns are staged in field order, so
   `flags` (column 8) is staged before `severity_text` (column 4). The crc is
   therefore accumulated while the row group is placed -- folding each block's
   pages in the `column_id` order PAGE_DIR lists its chunks in, not over the
   encoder's field-order payload buffer -- and the reader verifies it the same
   way (`decode_v4_block`). The block crc is a check on PAGE_DIR's placement
   claim (right bytes, right order), never taken over a contiguous block extent,
   which under version 4 no longer exists.

2. **Page count per chunk is bounded by 2 x blocks, not 1 x blocks.** Decision
   2's PAGE_DIR schema annotates `page_count` as "the number of blocks in this
   group that carry the column". A partially present column carries a presence
   bitmap page in addition to its value page, so a chunk holds up to two pages
   per block. PAGE_DIR's decode enforces the real bound, `2 * block_count`, and
   the format doc states it.

3. **SKIP_IDX level-0 `block_offset`/`block_len` are a superset page span under
   version 4.** Decision 1 says a block is no longer a contiguous byte range.
   The level-0 fields are retained, but under version 4 they describe the
   block's page span -- from its first page's offset to the end of its last --
   which overlaps its neighbours' spans and is a superset of the block's actual
   bytes. Nothing locates a version-4 page through them; PAGE_DIR does that.
   They remain exact under version 3.

4. **The compaction merge fetches a row group and decodes a block.** Because a
   version-4 block is no longer a contiguous range (point 3), the compactor's
   per-input cursor takes one ranged GET per row group per input: the group is
   the smallest contiguous range that holds any one of its blocks, and a merge
   reads every column anyway. It then keeps only those raw, still compressed
   group bytes and decodes the group's blocks one at a time out of them
   (`RlogRangeReader::decode_block_in_group`), releasing each decoded block
   before the next. Its transient is therefore one decoded block plus one raw
   row group per input, not one decoded row group; at the default
   `group_target_blocks = 32` the difference is 32x on the decoded term, and a
   small L0 input whose whole stream is a single row group would otherwise put
   the entire input in the decoded term. That is what the issue #711 memory
   tests pin, and since issue #748 they are written with default-sized row
   groups so they pin it at the setting production runs with. Version 3 is
   unaffected: its group is one block, and it is the same code path.

### Decision 5 as built (2026-08-26): the ravel-query column-chunk fetcher

Decision 5 landed in `crates/ravel-query/src/log_fetcher.rs`, replacing the
interim guard that read a version-4 object whole. Five points the decision text
left open were settled by the implementation; `docs/query-engine.md` states the
resulting request law.

5.1 **Where the version dispatch sits.** One branch in
`BlockRangeFetcher::fetch_object_with_footer`, on `footer.section(PAGE_DIR)`,
placed after the footer is resolved so it covers both the suffix-probe path and
the plan-carried footer path (#693 part 3). PAGE_DIR's presence is only knowable
from the footer, so no earlier placement is possible.

5.2 **What the probe carries, and what a miss costs.**
`DEFAULT_LOG_SUFFIX_LEN` rose from 64 KiB to 256 KiB (issue #766). The plan
phase needs SKIP_IDX and the fetch phase needs PAGE_DIR, and both sit *before*
BLOOM in the object, so a suffix probe reaches them only by spanning BLOOM too
(objects written before the 2026-10-24 amendment; it moved BLOOM ahead of
SKIP_IDX).
Measured on a 32-block-group, 105-column object (7,168 pages, two full row
groups): SKIP_IDX 31,082 B, PAGE_DIR 29,853 B, BLOOM 5,124 B, footer and trailer
200 B, giving a 66,259 B tail -- 723 bytes past the old 64 KiB probe. On the
reference ClickBench tenant BLOOM alone averages 86 KB, which is why that probe
missed SKIP_IDX on 68.8% of above-threshold objects and cost 4,415 extra GETs
per predicated statement. 256 KiB covers both shapes with headroom.

A probe that still falls short costs ONE extra GET, not one per section: the
writer emits PAGE_DIR immediately after SKIP_IDX, so the two are fetched as one
coalesced range. `BlockRangeStats::probe_misses` counts, per object, how many of
those tail sections the probe *window* failed to cover, so a report can show the
residual miss rate. It is measured against the window rather than against cache
residency, and it deliberately excludes STREAM_DIR and FIELD_DIR: those sit at
the object's front, where no suffix probe of any length reaches them, so
counting them would put a floor under the metric (2026-10-24 amendment:
new objects carry them after PAGE_DIR, inside the probe; the exclusion
stays for objects of the earlier order).

The probe is a fixed per-object read that a narrow projection does not shrink.
On a small object it can exceed the column chunks themselves; on the reference
tenant's 1.3 MB objects it is 20%. It is cache-routed and shared by every
partition and by both phases of one statement, so it is paid once per object per
query, not once per read.

5.3 **The coalescing rule for chunks, and the gap threshold this ADR left
open.** The extents are per page, not per chunk: for each row group holding a
surviving block, for each projected column's chunk, the pages the surviving
blocks contribute. They are then merged by the same rule and the same
`coalesce_gap` the version-3 block path uses (`coalesce_byte_extents` is the one
implementation of the policy). A pruned block's pages are the holes in those
runs. No separate whole-group case is needed: when the projection keeps every
column and every block of a group survives, that group's pages are one
contiguous span and coalesce into exactly one range.

The "Consequences" section left the threshold across pruned blocks inside a
chunk undecided until measured. The measurement, from the #761 fixture
(`crates/ravel-sql/tests/logs_selective_scan_amplification.rs`): the hole
between two wanted pages of one column is `(pruned blocks) x (page size)`, so
the threshold's effect is a function of row-group geometry, not of object size.
At the production shape -- 32-block groups, ~6 KB pages -- one surviving block
in 32 leaves ~186 KB holes and the 64 KiB default splits them, which is the
intended behaviour. At that fixture's shape -- one row group of six blocks,
`body` pages of ~12.4 KB -- the hole between `body`'s surviving page and the
next wanted chunk is ~61.8 KB, just under the default, so the default fuses the
whole BLOCKS section into one range and returns the amplification #761 removed.
The default is unchanged here (this ADR's rule is "ADR-0107's existing gap
policy applies"), the fixture pins `with_coalesce_gap(0)` and says why, and the
open question is now a measured one: a gap threshold expressed as an absolute
byte count behaves differently at every row-group geometry, and the middle
region (groups of roughly 4 to 10 blocks with pages of 6 to 16 KB) reads through
every pruned page. Deciding a scale-relative rule is left to its own change.

5.4 **The checksum rule for a projected read.** A projected fetch cannot verify
the block crc and does not try: that crc covers the block's pages in `column_id`
order (point 1 of the 2026-08-26 amendment), which a reader holding two of a
hundred columns does not have. `decode_v4_block` verifies each page it reads
against that page's own PAGE_DIR `crc32c` before decompressing it, and verifies
the block crc as well exactly when the selection kept every one of the block's
pages. Every byte the fetch brings and the reader interprets is therefore
checksum-covered on its access path (ADR-0010 §4), and the holes inside a
coalesced range are never interpreted at all. This is also what makes the
coalesced range a legitimate cache unit despite spanning pruned pages: a corrupt
cache hit fails at the first page crc the decode checks, exactly as a corrupt
live fetch does. `docs/log-segment-format.md` ("BLOCKS") is the normative
statement.

5.5 **The crossover, and what the plan phase reads.** The coverage crossover is
unchanged at 75%, but its numerator is now the projected page bytes rather than
whole candidate blocks, still measured against the BLOCKS section's own size. A
narrow projection therefore stays far below it even when every block survives,
and an all-columns read of every block reaches ~1.0 and takes the single
whole-object GET. On that branch no per-block cache entries are admitted, unlike
the version-3 path: a version-4 block is not a contiguous extent, so there is no
block-keyed entry a later ranged read would look for.

`plan_segment` fetches no page on either of its version-4 branches. The
predicate-free branch reads the footer alone; the skip-decidable branch reads
footer, SKIP_IDX and FIELD_DIR, and brings PAGE_DIR alongside SKIP_IDX under the
extent key the scan phase will use, so the scan finds it cached rather than
paying a second round trip. A scan that carries a plan footer asks the cache for
the probe extent itself (as a `Range` GET of the same bytes, so it keys
identically), which places the footer, the trailer and every tail section at
once for no GET; that is done only when a read cache is wired, because without
one it would re-read the tail on the wire instead of the individual sections.

## Amendment (2026-09-29, ADR-2135): row-group string dictionaries

<!-- amendment-applies: none reason="adds a v5 chunk-level dictionary page that ADR-2135 decision 6 defines, including its PAGE_DIR entry and checksum; the row group and column chunk decisions here stand, and every page other than that one keeps the per-block PAGE_DIR entry described here" -->

ADR-2135 decision 6 lets a string column chunk start with one dictionary
page shared by the chunk's blocks. It is the one page that belongs to a chunk
rather than a block: PAGE_DIR lists it first in the chunk under a block index
one past the group's last block, it sits outside every block's level-0 crc,
and every reader verifies its own crc32c before using it. For that page only,
PAGE_DIR's decoder accepts a block index equal to the group's block count, an
entry ahead of block 0 in an otherwise ascending chunk, and one page beyond
two per block; the ranged fetch adds its extent to every kept chunk.

## Amendment (2026-10-24): STREAM_DIR and FIELD_DIR follow PAGE_DIR, BLOOM and POSTINGS precede SKIP_IDX

<!-- amendment-applies: sections="Amendment (2026-08-26, as implemented)" pointer="2026-10-24 amendment" -->
<!-- amendment-supersedes: phrase="where no suffix probe of any length reaches them" pointer="2026-10-24 amendment" -->

ADR-3217 decision 4 changes the order in which the writer emits sections.
Both writer paths (columnar and row) now emit BLOCKS, KEY_IDX, POSTINGS,
BLOOM, SKIP_IDX, PAGE_DIR, STREAM_DIR, FIELD_DIR, then the footer and
trailer. Before this amendment they emitted STREAM_DIR and FIELD_DIR at
offset 0, ahead of BLOCKS, and BLOOM and POSTINGS after PAGE_DIR, which is
the order section 5.2 above describes.

The four directories now sit next to the footer, and the two large optional
indexes sit ahead of them, so a tail probe long enough for the directories
and the footer carries all four whatever BLOOM and POSTINGS weigh. A narrow
projection on the fast path no longer pays a GET for STREAM_DIR and
FIELD_DIR: the probe already holds them, and `place_front_sections` skips a
section the probe covers, so the fetcher needed no code change. A one-row-
group narrow read drops from three GETs to two (the probe and one chunk run,
`metadata_gets` 0), and SKIP_IDX and PAGE_DIR no longer fall out of the
probe when BLOOM is larger than it.

The reorder trades one read for another. BLOOM now sits ahead of SKIP_IDX,
PAGE_DIR and the directory pair, so a declared-Str equality that places BLOOM
during planning can find it outside the tail probe on an object where the old
order had it inside, and that costs one extra GET there. Where BLOOM is larger
than the probe it was a separate read in either order.

`BlockRangeStats::probe_misses` still excludes STREAM_DIR and FIELD_DIR.
Objects written before this amendment keep them at the front, outside any
suffix probe, and counting them there would still put a floor under the
metric.

No trailer version bump. The bump rule under "Version" in
`docs/log-segment-format.md` covers a change to an existing section's grammar
or to a kind's legality, and this changes neither. Readers locate every
section by the footer's offsets, never by adjacency or kind order (the same
document, under the section figure), so objects of the old and the new order
coexist and both open. The golden v5 fixture was regenerated for the new
order, and the old-order bytes are kept as a second fixture that the reader
tests open.

