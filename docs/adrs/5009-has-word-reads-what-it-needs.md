# ADR-5009: has_word reads directories and blooms to plan, and tokenizes once

Status: Accepted (2026-12-10). Epic #5009, from finding #5005. The number is
the epic issue number. This ADR changes no persistent format. It changes
which bytes a logs scan reads for a `has_word` predicate, how a body is
matched against it, and which `has_word` shapes are pushed down.

Amends: none
Amended-by: ADR-5060

## Context

The searchbench 1B run (#4994) and a Stage 0 profile on the same tenant
(epic #5009 body; box `i-0012c6f122ba66b8a`, main 560809fee) measured
`has_word` statements on a 1,000,000,000-row logs tenant on S3. Caches were
off, and the server was restarted and the page cache dropped before each
statement.

The live tenant is 280 L1 RLOG objects, 14,065,350,175 bytes
(`ravel-cli rlog footprint`). Stored bytes by column: body 5.79 GB,
trace_id 3.55 GB, span_id 2.01 GB, ts 1.97 GB, BLOOM 0.44 GB, PAGE_DIR and
SKIP_IDX 10.3 MB together.

| statement | class | wall s | plan GB | scan GB | blocks scanned of 122,241 | CPU busy | rx MB/s |
|---|---|---|---|---|---|---|---|
| Q01 `has_word(body,'error')` count | term | 20.3 to 20.9 | 14.13 | 9.83 (a) | 53,445 | 44% | 1,310 |
| Q03 | AND | 16.8 | 14.13 | | 39,144 | 42% | 1,061 |
| Q10 | phrase | 12.9 | 14.13 | | 35,895 | 30% | 1,321 |
| Q07 4-term OR | OR | 93.7 | 0 | 14.13 | 122,241 | 91% | 159 |
| Q16 | regexp | 23.2 | 0 | 14.13 | 122,241 | 88% | 632 |

(a) Q01's byte figures are from the run with `--store-get-concurrency 64`. The default run's figures match the 1B benchmark's (`round-1.stats.jsonl`: 23.96 GB in 1,420 GETs).

Two costs dominate.

**1. Bytes: a pushed `has_word` reads every object in full, then reads most
of it again.** A count needs body plus BLOOM, 6.2 GB. Q01 reads 24.0 GB.
- **The plan pass.** It reads whole objects (14.13 GB in 574 GETs, against
  an estimate of exactly 14,065,350,175 bytes). That is the documented rule:
  "A predicate the skip index cannot decide (a `has_word`/text arm, which
  bloom prunes only at decode ...) still reads the whole object in the plan
  phase" (docs/query-engine.md:1011-1014).
- **The fallback.** It asks `tenant_bytes_with_footer` for
  `ColumnSelection::all()` (crates/ravel-query/src/log_fetcher.rs:2581-2609).
  With every column and every block wanted, the ranged read crosses the
  0.75 coverage threshold into `read_v4_whole` (log_fetcher.rs:8467-8551).
- **The hand-off to the scan.** Only the first `plan_concurrency` segments'
  whole objects are carried to the scan (crates/ravel-sql/src/logs_scan/plan.rs:838-856;
  docs/query-engine.md:1076-1084). The rest are read again: Q01 reused
  1.4 GB and re-read 9.83 GB.
- **What already exists.** A bloom-guided plan path places only the tail
  sections a predicate's prune needs, BLOOM included for `HasWord`, and
  carries the footer and directories forward
  (`BlockRangeFetcher::fetch_keyed_plan`, log_fetcher.rs:6929, with
  `FilterSections::for_query` at :5012-5039). Today it is gated to key arms
  (log_fetcher.rs:2828-2834).
- **Not the cause.** `--store-get-concurrency 64` moved Q01 from 20.94 s to
  20.34 s, so GET concurrency is not the limit.

**2. CPU: every row is tokenized into owned vectors, once per term.**
- `phrase_match` (crates/ravel-logseg/src/reader.rs) calls `tokens(word)` and
  `tokens(text)`, which return `Vec<Vec<u8>>`, then compares windows.
- An OR of `has_word` has no pushdown form (crates/ravel-sql/src/logs_pushdown.rs:111-113,
  :444-460). It is evaluated as a DataFusion filter, one UDF call per term
  per row, and so a fresh tokenization per term.
- Q07's CPU profile (perf, self time):

  | symbol | self |
  |---|---|
  | `ravel_codec::tokenizer::tokens` | 34.5% |
  | jemalloc malloc, sdallocx and ralloc | about 34% |
  | memcpy | 6.2% |
  | `phrase_match` | 4.9% |
  | `from_utf8` | 4.8% |

- An allocation-free tokenizer, `for_each_token`, already sits beside
  `tokens` in crates/ravel-codec/src/tokenizer.rs.
- With no pushdown there is no bloom pruning either: Q07 scans all 122,241
  blocks.

## Decision

1. **A content-only plan reads directories and blooms, not objects.** A
   statement whose block predicate is `has_word` arms only (decision 3 adds
   the OR form) plans each segment above the whole-object bound through the
   bloom-guided keyed plan path:
   - It reads the suffix, FOOTER, FIELD_DIR, PAGE_DIR, SKIP_IDX and BLOOM.
   - It runs the reader's own block prune on them, and reads no BLOCKS bytes.
   - It carries the footer and directories to that segment's scan open, so
     the scan neither probes again nor re-reads them.
   - The scan reads the projected pages of the surviving blocks, under the
     active fetch policy's coalescing.
   - `plan_full_reads` counts zero for these statements.

   docs/query-engine.md:1011-1014 is amended to say so, in the same change.
   The 2026-12-13 tail-plan amendment below widens this decision to
   `has_word` beside arms the tail sections decide, and the 2026-12-14
   amendment below to those arms with no `has_word` arm.
2. **A body is matched in one pass with no per-row allocation.**
   - The query's tokens are computed once per predicate per batch, not per
     row.
   - The body is tokenized with `for_each_token` into a fixed-size rolling
     window that is compared to the query's token sequence, with early exit
     on the first match.
   - `phrase_match` keeps its signature and its results: a differential test
     over ASCII, non-ASCII and invalid-UTF-8 inputs pins it to today's
     implementation.
   - The pushed filter and the UDF keep calling the one shared function.
   - The 2026-12-15 word pre-check amendment below lets the reader reject an
     all-ASCII value without tokenizing it when the value lacks the query
     tokens' bytes; the matcher still decides every other value.
3. **An OR of `has_word` on one column is pushed down.** A disjunction whose
   arms are all `has_word(col, lit)` on the same column becomes one
   `Predicate::AnyHasWord { column, words }`.
   - **Bloom prune:** a block survives when any word's tokens all pass its
     bloom.
   - **Row match:** one tokenization of the body is matched against every
     word in the same pass.
   - It is reported `Exact`, as `HasWord` is.
   - A disjunction mixing columns or other predicates is not rewritten. It
     stays a DataFusion filter, as today.

```mermaid
flowchart TB
  Q["SQL: has_word / OR of has_word"] --> PD["logs_pushdown: HasWord | AnyHasWord (D3)"]
  PD --> PL{"plan pass per segment"}
  PL -- "today: skip index cannot decide" --> W["whole object read (14.13 GB)"]
  PL -- "D1: keyed plan" --> T["suffix + FOOTER + dirs + BLOOM (about 0.45 GB)"]
  T --> PR["reader prune on bloom: survivor blocks"]
  PR --> C["carry footer + dirs to scan open"]
  C --> S["scan: projected body/ts pages of survivors"]
  S --> M["D2: one tokenization per row, all words, no allocation"]
```

## Rejected alternatives

1. **A body-token POSTINGS index.** A new RLOG section mapping tokens to rows
   would answer a count without reading bodies. It is a frozen-format change:
   a section version bump, a writer, compaction carry-through and reader
   gating. Its storage and write cost are unmeasured. Decisions 1 to 3 attack
   the measured costs (a duplicate whole-object read, allocation-bound
   tokenizing) with no format change. Postings, or a body-contiguous layout,
   stay the next step for the bytes the coalescing trade keeps.
2. **Turn the data cache on.** The benchmark method keeps data caches off
   (ADR-4991 decision 3). Even with a cache, `read_v4_whole` admits no
   per-chunk cache entries (log_fetcher.rs:8546-8550), so the scan's ranged
   GETs would still miss.
3. **Raise GET concurrency.** Measured: 20.94 s to 20.34 s on Q01.
4. **Evaluate an OR as a union of separate pushed scans.** One pass per term
   multiplies the reads by the term count. Decision 3 reads once.
5. **Keep the whole-object plan and only widen the carry budget.** It removes
   the double read, but still reads all 14.1 GB to plan a statement that needs
   0.45 GB of blooms. The carry peak is bounded by plan fan-out times object
   size (docs/query-engine.md:1076-1084), so widening it raises memory.

## Consequences

Pre-registered for the re-measure (task T4, same box type, tenant and
method). Each band would count as a miss outside it.

| figure | today | predicted band |
|---|---|---|
| Q01 plan bytes | 14.13 GB | 0.40 to 0.70 GB, predicted |
| Q01 total wire bytes | 24.0 GB | 10 to 15.5 GB, predicted |
| Q01 wall | 20.6 s | 8 to 13.5 s, predicted |
| Q07 wall | 93.7 s | 11 to 35 s, predicted |
| Q07 blocks scanned | 122,241 | below 122,241, predicted |
| Q07 wire bytes | 14.13 GB | 13 to 14.5 GB, predicted |
| Q07 allocator self time | about 34% | under 10%, predicted |
| Q16 (regexp) | 23.2 s | unchanged ±15%, as a control, predicted |

Why the Q01 band is not the 2.5 GB of survivors' body pages:
- **The policy.** The server runs the `cost-based` fetch policy with `request_cost_bytes=6300000` (profile `s3-intra-region-2026`, from the run's resolved settings). The scan bridges gaps of up to about one request cost between wanted pages (ADR-2414; log_fetcher.rs:6114-6117, :8773).
- **The layout.** An object holds about 115 KB per block, with every column's pages interleaved inside the block. So at 44% of blocks surviving, the bridged ranges cover nearly the whole object. Q01's scan today reads 9.83 GB of the 12.7 GB it did not get carried from the plan.
- **What remains.** Decision 1 removes the 14.1 GB whole-object plan read and the re-probes. The scan stays near the object size, so the remaining bytes are ADR-2414's request-for-bytes trade.
- **Beyond that.** Cutting further needs a smaller gap, which a byte-minimal policy would test at the cost of more GETs, or a layout that keeps body pages contiguous. The layout is a format change.

The same holds for decision 3: bloom pruning cuts Q07's CPU (fewer blocks decoded and matched), not its bytes. Q07's floor is the network time for 14.1 GB, about 11 s.

- `plan_full_reads` stops counting `has_word` statements.
- Tests that pin today's whole-object plan for text predicates change with
  decision 1, among them `text_predicate_falls_back_to_full_object_read`
  (crates/ravel-sql/tests/logs_selective_scan_amplification.rs:1160). Each
  change is stated in its task.
- regexp, LIKE and prefix stay a full scan. They are outside this epic.

## Task decomposition

| ID | Title | Crates | Acceptance test | Risk | Deps |
|---|---|---|---|---|---|
| T1 | Bloom-guided plan for content-only predicates | ravel-query (log_fetcher.rs), ravel-sql (logs_scan/plan.rs, scan.rs, tests), docs/query-engine.md | `ravel-sql` test `has_word_plan_reads_no_blocks_bytes_uncached`: uncached, more segments than partitions; plan wire bytes ≤ tail sections; `plan_full_reads == 0`; scan bytes ≤ projected pages of survivors + bounded gap; answers equal the whole-object path | medium | none |
| T2 | One-pass, allocation-free `phrase_match` | ravel-logseg (reader.rs), ravel-codec (tokenizer.rs) | `ravel-logseg` test `phrase_match_streaming_matches_reference` (differential over generated ASCII, Unicode and invalid-UTF-8 inputs) plus a counting-allocator test showing zero allocations per row | medium | none |
| T3 | Push down an OR of `has_word` on one column | ravel-sql (logs_pushdown.rs, logs_provider.rs), ravel-logseg (reader.rs prune and match) | `ravel-sql` test `or_of_has_word_prunes_blocks_and_matches_udf`: blocks scanned < total on a bloom-separable fixture; rows equal the unpushed filter's | medium | T2 |
| T4 | Re-measure on the kept 1B tenant | operator, AWS | the Consequences bands | low | T1, T2, T3 |

Wave 1 is T1 (ravel-query and ravel-sql) and T2 (ravel-logseg and
ravel-codec), on disjoint crates. No task touches durability, the commit
protocol or a format, so none is high risk. Wave 2 is T3, which edits
ravel-logseg after T2. T4 follows.

## Amendment (2026-12-13): the tail-section plan covers has_word beside tail-decided arms

<!-- amendment-applies: sections="Decision" pointer="2026-12-13 tail-plan amendment" -->

Issue #5064. Decision 1 named statements whose block predicate is `has_word`
arms only. Every other arm beside a `has_word` arm sent the statement back to
the whole-object plan read, including arms the reader decides from the same
tail sections. This amendment widens decision 1's scope to those arms. The
plan and its carry stay as decision 1 describes them.

1. **Shapes that plan from tail sections.** Above the whole-object bound,
   a statement plans from the tail sections when its content arms are all
   `has_word` arms in decision 1's sense (with decision 3's OR form) and
   each other arm is one of these (`LogQuery::plan_from_tail_sections`):
   - a numeric range (`NumRange`) or not-equal (`NumNotEq`), which the skip
     index decides through FIELD_DIR;
   - an equality on an attribute (`attrs['k']='v'`, or `=` on a declared
     Str/Bytes column), which POSTINGS decides;
   - a stream-attribute filter, which STREAM_DIR resolves;
   - a KEY_IDX equality or `IN` arm. When the KEY_IDX probe names a block
     set, the plan is restricted to it, as before. When it prunes nothing
     (no KEY_IDX section, or every arm declined), the plan is the
     unrestricted tail plan, not the whole-object read.

   The plan reads the suffix probe, then whichever of SKIP_IDX, PAGE_DIR,
   STREAM_DIR, FIELD_DIR and BLOOM the probe missed, plus POSTINGS when an
   arm is an attribute equality. It reads no BLOCKS byte, and runs the
   reader's own prune over those sections.
2. **Shapes that keep the whole-object plan.** A statement with an arm that
   only decoded BLOCKS cells decide keeps today's path. That covers a
   `LIKE '%x%'` (`Contains`) arm beside `has_word`, with or without other
   arms, and a content arm that is not `has_word`. A statement with no
   `has_word` arm is outside this ADR (the 2026-12-14 amendment below brings
   in one whose arms the tail sections decide).
3. **The plan's wire bytes are split by what they read.** The SQL
   `stats.phases` `plan` entry reports, beside its phase figures, the bytes
   and GETs of tail-section reads, of whole-object (data) reads, and the
   bytes coalescing bridged between wanted extents, with the GETs that
   bridged. The three byte figures sum to the plan's RLOG GET bytes, so a
   report can see whether a statement's plan read data or only tails
   (docs/query-engine.md, `stats.phases`).

Consequences: `plan_full_reads` stops counting the shapes in item 1. A
benchmark or test that used one of them as its whole-object fallback vehicle
changes it to a `Contains` shape. The ravel-sql fallback tests and
ravel-bench's whole-object vehicle (`PROBE_MISS_SQL`, `has_word` beside a
`LIKE` on a declared column) use one.

## Amendment (2026-12-14): the tail-section plan covers statements with no has_word arm

<!-- amendment-applies: sections="Decision|Amendment (2026-12-13): the tail-section plan covers has_word beside tail-decided arms" pointer="2026-12-14 amendment" -->

Issue #5137 (epic #5060). The 2026-12-13 amendment left a statement with no
`has_word` arm outside this ADR. Above the whole-object bound such a
statement with an attribute equality took the whole-object plan read, though
the tail sections decide every arm it holds. SearchBench Q73 is that shape: an equality on
`service.name` and a 30-minute `ts` window, `ORDER BY ts DESC LIMIT 100`. On
the kept 1B tenant with caches off it took 10.74 s and 15.7 GB, of which
14.07 GB were 323 whole-object plan GETs and 1.57 GB the scan's re-fetch
(#5072 comment 7702158815).

1. **The content list may be empty.** `LogQuery::plan_from_tail_sections`
   accepts a statement when all of these hold:
   - every content arm is a `has_word` arm in decision 1's sense, and there
     may be none;
   - every prune arm is one the 2026-12-13 amendment's item 1 lists;
   - it holds at least one block-decision arm: a `has_word` arm, such a
     prune arm, a stream-attribute arm or a KEY_IDX arm.
2. **The plan places what the reader reads.** The plan reads the suffix
   probe and the directories the probe missed. It places BLOOM only for a
   `has_word` arm and POSTINGS only for an attribute equality
   (`FilterSections::for_query`). The survivors are the reader's own prune
   over those sections. A section the footer lists that the plan did not
   place stays a hard error (`LogSegError::Unplaced`). An equality on a field
   POSTINGS holds no entry for prunes nothing there: the survivors widen, and
   the scan evaluates the equality per row.
3. **What does not change.** A statement with no block-decision arm (a `ts`
   window alone, with or without pending erasure) keeps its route. A
   `Contains` arm, or any other content arm that is not `has_word`, keeps the
   whole-object plan. The TopK threshold logic is unchanged: under a
   confirmed `ORDER BY ts [DESC] LIMIT k` threshold the tail plan's survivors
   feed the scan as other planned survivors do.

Consequences: `plan_full_reads` stops counting the shapes item 1 adds, Q73's
among them. A statement whose only block arms are numeric ranges already
planned without a BLOCKS byte on the skip-index branch; it now takes the tail
plan, which also carries its tail bytes into the scan. A test that used an
attribute equality alone as its whole-object plan vehicle moves to another
shape: ravel-server's `cache_admit_tail` tests use a partial `ts` window.
docs/query-engine.md lists the shapes that plan from the tail.

## Amendment (2026-12-15): a byte pre-check rejects ASCII values before the tokenizer

<!-- amendment-applies: sections="Decision" pointer="2026-12-15 word pre-check amendment" -->

Issue #5198. Decision 2 tokenizes every value a `has_word` arm evaluates. On
the tenant, 42.02 percent of a hot Q01's samples sat in the tokenizer under
the phrase matcher, and 75.6 percent of the evaluated bodies did not hold the
word's bytes (388,354,845 rows evaluated, 94,902,425 holding the bytes; #5198,
result comment of 2026-12-15). This amendment puts a page-level byte
pre-check in front of the matcher for a `HasWord` or `AnyHasWord` arm on a
string column. Decision 2's matcher, and its results, are unchanged.

1. **What is searched.** For a `HasWord` phrase, its distinct query tokens,
   longest first, at most three, each required. For an `AnyHasWord` list of
   at most eight words, none without tokens, the longest token of each word,
   one of them required. The needles are the tokenizer's output for the
   query, so a word past the 64-byte token cap is searched as the token the
   tokenizer cut from it, not as written. A `HasWordTree` arm, a query with
   no tokens, and a longer list get no pre-check. Each needle is searched
   over the whole page in one ASCII-lowercased copy of the page's value
   buffer, shared by the needles, and a hit counts for a row only when it
   lies wholly inside the row's cell.
2. **What may be rejected.** A row is rejected unread only when its cell is
   not a hit and every byte of the cell is below 0x80. For a phrase a cell
   is a hit only when it holds every needle, so a cell holding some of them
   but not all is rejected too. For an `AnyHasWord` list only each word's
   longest token is a needle, so a cell holding none of those is rejected
   even when it holds another token of a word. For such a cell the
   tokenizer emits the ASCII-lowercased bytes of each alphanumeric run cut
   at 64 bytes, so any token it emits occurs in the cell ASCII
   case-insensitively. A cell with a higher byte goes to the matcher whether
   it has a hit or not, because Unicode case folding lets it hold a token
   without its ASCII bytes (U+212A KELVIN SIGN folds to `k`, U+0130 to `i`).
   A hit never accepts a row: the matcher decides it.
3. **When it runs.** On a plain page, when the selected rows times 10
   (`WORD_PAGE_DENSITY`) are at least the page's rows; on a dictionary page,
   when they are at least its entries, once per dictionary for the blocks
   sharing it, the verdict kept in the arm's per-entry memo. A sparser
   selection on a plain page runs the matcher on each selected present
   cell. On a dictionary, once a dense block has stored the dictionary's
   word pass in the scan's memo, a later block sharing the dictionary
   rejects through the stored pass whatever its density, which is sound
   because the pass is the same one. Before any dense block has stored it,
   a sparse block runs the matcher once per selected entry.

Consequences: no persistent format, no answer and no `ScanStats` field
changes. The ravel-sql `has_word` UDF and the overflow (`attrs_raw`) arm keep
calling the matcher on every value. Measured 2026-12-15 on a fleet executor
(x86_64, 16 vCPU), release build, with
`cargo bench -p ravel-logseg --bench word_kernel -- word_kernel/`: in the
`word_kernel` group, the one-token case at absent share 0.80 on a plain page
with a dense selection (8,192 rows) took 1,032.4 µs as `reference` (the
same kernel with the pre-check off) and 329.6 µs as `kernel`, from one run
of each, back to back. The 10 versus 12 crossover above is from the
`word_kernel_density` group of the same bench. On the kept 1B searchbench
tenant, against the parent commit, server CPU fell by 30 to 37 percent on
Q01, Q05 and Q57 with identical answers (issue 5198, result comment of
2026-12-15).
