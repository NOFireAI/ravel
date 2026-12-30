# ADR-5086: Plan service.name equality from the key index, and match regex and has_word trees once per scan

Status: Accepted (2026-12-13). Epic #5086, from the research report on #5085
(steps S1, S3 and S4; `research/searchbench-1b-next-steps.md` at `ab813f78b` on
`refs/heads/task/ba26e9bd-290f-478e-93b8-d169deab7754/result`, not on main). The number is the epic issue number. This ADR changes
no persistent format and no query answer. It changes:

Amends: none

- how the searchbench adapter declares its columns;
- how `regexp_like` compiles its pattern;
- which `has_word` shapes and which regex and LIKE predicates the logs reader
  evaluates.

## Context

On the searchbench `otel_logs_1b` run in #5058 (main `a5714c4af`), the cold
geomean over the 57-statement common set is 7.275 s. Stage 0 measured three
groups of statements that take a path no persistent format forces on them.
The tenant is the same kept one: 395 L1 objects and 13.614 GB, with its
footprint identical before and after. The session was `s0-20261213T184437Z`
at main `852220c9f`. Results are on #5086
(#5086#issuecomment-7678471024 and #5086#issuecomment-7679527316).

**Equality on `service.name` reads every object whole to plan.** These
statements filter on `"service.name" = ...`:
- Q73 and Q81 filter on it alone.
- Q76 and Q80 add `has_word` on the body, in a shape #5064 does not list.

Each one plans by reading every object whole:

| statement | cold wall | plan wire bytes | plan GETs | scan bytes | source |
|---|---|---|---|---|---|
| Q81 | 8.32 s | 12.913 GB | 605 | 0 | A1 |
| Q76 | 8.31 s | 12.913 GB | 605 | 0 | A2 (hot 7.75 s, the same bytes) |
| Q80 | 8.33 s | | | | #5058 |
| Q73 | 20.75 s | | | | #5058 |

The tenant was loaded without a key index, because the adapter declares its
typed columns after the load
(`benchmarks/searchbench/ravel/load`, the `typed-attr-column set` step after
the fold). So the plan's key probe declines and falls back to a whole-object
read.

A6 loaded a 100,000,000-row slice into a fresh bucket, with `--key-index
service.name --readers-rolled-out` declared before the load. The flush wrote a
KEY_IDX section into each object (43 of 43; `rlog footprint` reports it as
`UNKNOWN_9`, since the tool does not name section 9). The fold read those 43
sections (432,189 bytes) and wrote one `.kidx` leaf of 4,525 bytes
(`key_index_field_pairs: {"service.name":422}`). The fold's
`--rebuild-key-index` repair also reads each object's KEY_IDX section, so a
tenant loaded without the declaration cannot gain the index without a
reload. Q81 then planned in 11.26 MB and 35 GETs, 0.8% of the 1.378 GB
live. The key index
pruned 8 of 43 segments and 5,718 blocks, and Q81 answered in 0.24 s. The
engine needs no change for these shapes: the adapter only has to declare
before it loads.

**`regexp_like` recompiles its pattern for every batch.** Q16 is
`regexp_like(body, '(^|[^\p{Alphabetic}\p{N}])charg', 'i')`. Its profile
(A3: 24.26 s, CPU 83% busy, 13.68 GB scanned) breaks down as:

- 43.7% regex search;
- 15.6% regex compilation (Thompson NFA and one-pass DFA builders, Unicode
  case folding, and sorting of `ClassUnicodeRange`);
- 10.0% Arrow string building, memcpy and UTF-8 checks;
- 6.7% zstd.

`regexp_like` is DataFusion's builtin. For a scalar pattern it calls
arrow-string 59.3.0's `regexp_is_match_scalar`, which runs `Regex::new` on
each call (`regexp.rs:193`), and a call happens per batch. The statement
scans 122,269 blocks. Twelve common-set statements use `regexp_like` or
`LIKE` on the body: Q16 to Q21, Q25 to Q27, Q58, Q74 and Q82. The research
report's regex class counts eleven, leaving out Q82, a LIMIT with no ORDER
BY that stops after 0.4 s.

**Boolean shapes of `has_word` beyond an OR stay above the scan.** Stage 0
compared three cold tries of each pair, reading identical bytes:

| pair | difference in cold wall | stage 0 item |
|---|---|---|
| Q28 against Q01 | 8.50 against 7.18 s: 1.32 s | A5 |
| Q29 against Q06 | 9.71 against 8.18 s: 1.53 s | A5 |
| Q09 | 50.40 s, every block scanned, CPU 88% busy, 0 plan bytes | A4; the EXPLAIN was refused by the SQL endpoint, so the filter's place is inferred: Q09 is an OR of ANDs of `has_word`, which ADR-5009 decision 3's rewrite (an OR whose every arm is `has_word`) does not take |

The extra is the filter DataFusion evaluates above the scan.

**What is out of scope.** Two kinds of work belong to epic #5060:

- the mixed `has_word` shapes (Q31, Q66, Q68, Q69, Q72), #5064;
- the descending TopK block skip (Q73's tie handling), #5067.

This epic prunes no block for regex or LIKE (decision 4 says why). It only
evaluates them more cheaply.

## Decision

### 1. `regexp_like` compiles its pattern once per statement

ravel-sql registers its own `regexp_like`, in the same way
`regexp_replace_udf.rs` replaces `regexp_replace`. For a scalar pattern and
flags, it compiles the regex once and reuses it for every batch. A per-row
pattern keeps a bounded cache keyed by (pattern, flags). Semantics follow
DataFusion's builtin exactly: the same flag set, the same null handling and
the same error for an invalid pattern. A differential test against the
builtin proves it.

### 2. The adapter declares its columns and the `service.name` key index before the load

`benchmarks/searchbench/ravel/load` runs:

```
typed-attr-column set <tenant> --from-mapping <mapping> --key-index service.name --readers-rolled-out
```

before `ravel-cli load`, not after the fold.

- The flush writes the KEY_IDX field from the declaration in force, and
  compaction carries it to the L1 output. A6 measured the effect.
- The post-load restart and the probe stay as they are: they prove the
  declaration is visible to the server.
- The `--key-index` help text in `services/ravel-cli/src/main.rs` stops
  saying queries do not read the index. A6 shows that they do.

This is benchmark configuration a production tenant would also choose: a
low-cardinality attribute that most statements filter on, declared before
data arrives.

### 3. Any AND, OR and NOT tree of `has_word` on one column is pushed into the reader

ADR-5009 decision 3 pushed an OR of `has_word` down as one `AnyHasWord`
predicate. This decision generalises that to any tree of AND, OR and NOT
whose leaves are `has_word(col, 'literal')` on the same one of `body` or
`severity_text`:

- **Matching.** The reader evaluates the tree per row from one tokenization
  of the value, using the KMP matchers ADR-5009 introduced.
- **Pruning.** The bloom treats a NOT subtree as unknown, so it keeps the
  block, and evaluates the rest of the tree exactly as it does for `HasWord`
  and `AnyHasWord`.
- **Scope.** A tree mixing columns, or holding any other leaf, is not
  rewritten.
- **Exact.** The pushed form is reported Exact.

### 4. Body regex and LIKE are evaluated in the reader, behind a per-row literal pre-check

`regexp_like(body, <literal pattern>[, <literal flags>])` and `body LIKE
<literal>` / `ILIKE <literal>` are pushed into the reader as a predicate the
scan evaluates on the decoded page. The decoded page is matched in place:
no Arrow string array is built for rows the predicate rejects.

- **Pre-check.** Before running the regex on a row, the reader checks the
  exact literal substrings that every match must contain, taken from the
  pattern's literal prefix or required run. With the `i` flag, a required
  literal is used only if every one of its characters has a simple case
  folding class that is entirely ASCII, and it is then matched ASCII
  case-insensitively. A character whose class reaches outside ASCII
  disqualifies the literal: `k` (U+212A KELVIN SIGN folds to it), `s` (U+017F
  LATIN SMALL LETTER LONG S) and any non-ASCII character. A body holding
  `maſſ` must still match `(?i)mass`, and an ASCII-only check would reject
  it. The disqualifying set is computed from the `regex-syntax` crate's
  simple case folding table, the one the verifier uses, not written by hand.
  Q16's required run is `charg`, whose characters all fold within ASCII. A
  row without the required literals is rejected
  without running the regex. Taking the literals is conservative: a pattern
  whose required literals cannot be proven gets no pre-check, and the regex
  runs on every row.
- **Verifier.** The regex is compiled once per scan with the same `regex`
  crate and flags as decision 1, so answers are byte-identical to the
  unpushed path.
- **No block pruning.** No bloom or block statistic prunes for these
  predicates. This is this ADR's own decision: pruning a block for a regex
  needs words that every match provably contains, taken from the pattern and
  matched by the bloom's tokenizer. Nothing has measured how many corpus
  patterns yield such words, or whether a bloom built from tokens agrees with
  a regex on raw bytes. Regex pruning needs that measurement and its own
  decision.

```mermaid
flowchart LR
  SQL["WHERE has_word tree / regexp_like / LIKE on body"] --> RW[ravel-sql rewrite]
  RW -->|one column, literal args| PD[reader predicate, Exact]
  RW -->|anything else| DF[DataFusion filter, as today]
  PD --> BL{block prune}
  BL -->|has_word tree: bloom, NOT = unknown| SC[scan]
  BL -->|regex / LIKE: none| SC
  SC --> PC[per-row literal pre-check] --> RX[compiled-once matcher] --> OUT[rows]
```

## Rejected alternatives

- **The engine route for `service.name` (plan an equality from STREAM_DIR
  without a key index).** A6 shows the declaration-first load reaches the
  same plan bytes with no engine change. The engine route stays available
  for tenants that cannot declare before they load. It is not needed here,
  and it would edit `log_fetcher.rs`, which #5064 is changing.
- **Regex block pruning from required words.** Rejected for now. No one has
  measured how often the corpus's patterns yield provable required words, or
  whether the bloom's tokens agree with a regex on raw bytes (decision 4).
  This epic evaluates and does not prune.
- **Leave regex in DataFusion and only cache the compiled pattern.**
  Decision 1 does exactly that as its first step. It does not remove the
  Arrow string building and copy (10.0% of Q16's CPU), or the regex runs on
  rows the literal pre-check would reject. Decision 4 does.
- **Rewrite `has_word` NOT trees into their complements over the bloom.**
  The bloom cannot prove absence, so a pushed NOT must be "unknown" for
  pruning. Anything else drops rows.

## Consequences

Each figure is on `otel_logs_1b` with the judge's definitions, and each is
predicted until T5.

| figure | today | predicted band | source |
|---|---|---|---|
| cold geomean, 57 common, against #5058 | 7.275 s | 4.9 to 5.7 s, predicted (point 5.29 s); T5 runs on a main that also has #5064 and #5067, and possibly epic #5087's tail-cache tier, which moves hot figures only; T5's geomean band is re-registered against the then-current baseline before it runs, and the per-statement rows below are the acceptance figures. T5 runs first or shares a run with #5087's T4, whose bands are re-registered from T5's measured state | predicted; today from #5058 comment 7662523530; log gains add, each from #5058's three-round cold medians (Q81 8.47 s there, 8.32 s in stage 0 A1): decision 2 `ln(8.47/0.80)+ln(8.31/0.90)+ln(8.33/0.90)+ln(20.75/14.0)` = 7.20/57 = 0.126; decision 3 0.037 and decision 4 (including decision 1) 0.155 from research report section 3.1; `7.276*exp(-0.318)` |
| Q81 cold | 8.32 s | 0.3 to 1.1 s, predicted | A1, comment 7678471024; A6, comment 7679527316: 0.24 s on 100M |
| Q16 cold, after decision 1 alone | 24.26 s | 19.5 to 22.0 s, predicted | A3, comment 7678471024: 15.6% of CPU is compile, at 83% CPU busy |
| Q16 cold, after decision 4 | 24.26 s | 8.5 to 11.5 s, predicted | predicted, research report S4 |
| Q09 cold | 50.40 s | 7.5 to 10.5 s, predicted | A4, comment 7678471024; research report S3, predicted |
| Q28 minus Q01 | 1.32 s | under 0.3 s, predicted | A5, comment 7678471024 |
| load time | 5,802 s | 5,500 to 6,800 s, predicted (the key index adds flush work) | #5058 comment 7662523530 |
| data size | 28.13 GB | 28.1 to 28.6 GB, predicted | #5058 comment 7662523530; A6, comment 7679527316: 43 KEY_IDX sections of 432,189 bytes together, read by the fold |
| check-hits | 66 of 66 | 66 of 66 | #5058 comment 7662523530 |
| Q31, Q66, Q68, Q72 (`service.name` equality with `has_word`, #5064's shapes) | 13.1 to 13.3 s | reported, not banded: the key index prunes their segments too, on top of #5064's tail plan. Q69, #5064's fifth shape, has no `service.name` predicate and is not moved by decision 2 | #5058 comment 7662523530 |

## Task decomposition

| ID | Title | Crates | Acceptance test | Risk | Deps |
|---|---|---|---|---|---|
| T1 | `regexp_like` compiles once per statement | ravel-sql (new `regexp_like_udf.rs`, `session.rs` registration) | `ravel_sql` test `regexp_like_matches_builtin_and_compiles_once`: differential against DataFusion's builtin over generated bodies, patterns and flags, including invalid patterns and nulls; a counter pins one compile per scalar pattern across 1,000 batches, through the shipping SQL session | low | none |
| T2 | Declare columns and the `service.name` key index before the load; fix the help text | benchmarks/searchbench/ravel (load, README.md), benchmarks/searchbench/searchbench.test.sh, services/ravel-cli (main.rs help text) | `searchbench.test.sh` check that `load` runs `typed-attr-column set ... --key-index service.name --readers-rolled-out` before `ravel-cli load`; `scripts/check_docs.py` passes | low | none |
| T3 | Push any AND/OR/NOT tree of `has_word` on one column into the reader | ravel-sql (logs_pushdown.rs), ravel-logseg (record.rs, reader.rs prune and match) | `ravel_sql` test `has_word_tree_pushdown_matches_unpushed`: through the logs table provider and scan; rows equal the unpushed filter's for generated trees with NOT; blocks scanned below total on a bloom-separable fixture with no NOT | medium | T1 (same crate), #5064 merged |
| T4 | Body regex and LIKE in the reader behind a literal pre-check | ravel-sql (logs_pushdown.rs), ravel-logseg (reader.rs), ravel-codec if the pre-check helper lands there | `ravel_sql` test `body_regex_pushdown_matches_unpushed`: differential over generated bodies and patterns, case-insensitive and Unicode classes included; zero blocks pruned for a regex predicate; rows rejected by the pre-check never reach the regex (counter) | medium | T3 (same files) |
| T5 | Re-measure: a full 1B kit run, fresh load | operator, AWS | the Consequences bands, judged | low | T1 to T4 |

Waves:

- **Wave 1:** T1 and T2. They touch disjoint crates and files, and can
  dispatch now, since neither touches `log_fetcher.rs` or `logs_scan/`.
- **Wave 2:** T3, after #5064 merges.
- **Wave 3:** T4.

T1 and T3 are the reachability tests: each drives its change through the
shipping SQL session or logs scan, not a unit.
