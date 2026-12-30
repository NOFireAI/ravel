# ADR-5165: Measure exact row counts for frequent body tokens before any format

Status: Accepted (2026-12-15). Issue #5165, under epic #5060. The number is
the issue number. Amends ADR-5060 decision 3 (the index's direction) and
decision 4 (coverage). No persistent format changes.

Amends: ADR-5060 (decisions 3 and 4)

This ADR authorizes one measurement, S1b, and records what it is measured
against. Nothing a production process reads or writes changes. The structure
measured holds exact per-block row counts for the frequent body tokens of one
compaction output, so that a count such as `count(*) WHERE has_word(body,
'error')` can be answered without reading a body page. A format ADR follows
only if every cell of S1b is in its GO band. Every format change that ADR
would need is named here and left undecided.

## Context

File and line citations are at main `67b4ea691`. A line of ADR-5060 is cited
as `5060.md:N`, short for
`docs/adrs/5060-token-index-plane-restore-provenance-and-io-budgets.md:N`.

### The full index stopped

ADR-5060 decision 1 measured an exact token index over log bodies with an
offline census: a dictionary of every body token, block postings, per-block
row counts, block locators and metadata. Its gate is per corpus: at most 8 %
of live bytes to proceed, over 12 % to stop. The result was STOP:

| Cell | Live bytes | Distinct terms | Dictionary | Block postings | Counts | Base index | Build CPU µs/row | Outcome | Source |
|---|---|---|---|---|---|---|---|---|---|
| 1B tenant, CLI parts | 14,065,350,175 | 200,909,346 | 12.86 % | 5.63 % | 1.95 % | 20.44 % | 0.92 | STOP | comment 7686554221 |
| HDFS, CLI parts | 171,434,610 | 746,724 | 3.75 % | 4.86 % | 2.31 % | 10.92 % | 1.19 | experimental | comment 7686554221 |
| HDFS, server parts | 171,504,451 | 746,724 | 3.75 % | 4.87 % | 2.31 % | 10.94 % | 1.24 | experimental | comment 7686554221 |
| BGL, CLI parts | 77,330,966 | 1,715,445 | 5.93 % | 12.70 % | 3.17 % | 21.80 % | 2.25 | STOP | comment 7686554221 |
| BGL, server parts | 77,357,466 | not published | not published | not published | not published | 21.81 % | 2.25 | STOP | comment 7686554221 |

The comment is on #5071. Decision 3 of ADR-5060 needed a pass on every
corpus, so the term pack it describes is not built. The same comment names the
cause per corpus:

- On the 1B tenant the dictionary is 12.86 % on its own, over the stop line.
- On BGL the postings and counts are 15.87 % with no dictionary at all
  (derived: 12.70 + 3.17).

ADR-5060 decision 1 lists "counts only" among the redesigns after a stop
(`5060.md:170`). Issue #5165 registered that candidate and its bands on
2026-12-14, before any run, and ran a first report-only step.

### The scan floor for Q01

Q01 is `SELECT count(*) FROM logs WHERE has_word(body, 'error')`
(`benchmarks/searchbench/ravel/queries.sql:27`). Objective 1 of epic #5060 is
that count, cold, over 1B rows, under 1 s. On the kept 1B tenant with caches
off it takes 9.46 s (median of 5, #5072 comment 7702158815).

A scan cannot avoid two sets of bytes. Blooms cannot count, so the body pages
of every block that holds the word have to arrive. The tail sections have to
arrive first, to choose those blocks.

| What a Q01 scan reads at least, kept 1B tenant | Bytes | Status | Source |
|---|---|---|---|
| Stored body pages of the blocks that hold `error`, from PAGE_DIR extents | 3.321 GB | measured | #5165 comment 7722863220 |
| Tail sections (BLOOM, PAGE_DIR, SKIP_IDX, footers and directories) | 0.452 GB | measured | #5022 comment 7655864516 |
| Sum | 3.773 GB | derived | 3.321 + 0.452 |

What follows from the sum:

- **Wire time.** 3.773 GB x 8 / 15 Gbit/s = 2.0 s (derived). 15 Gbit/s is the
  measured network plateau of the benchmark box (`5060.md:30`).
- **Fixed time.** Up to 0.46 s passes before the first body page (measured;
  #5165, registration).
- **CPU.** About 4.5 s on 16 vCPU at today's cost per evaluated row (derived
  on #5165).
- **The scan is not bound by wire bytes today.** Byte-minimal fetching moved
  25 % fewer scan bytes (10.03 to 7.48 GB) at an unchanged wall, 9.46 against
  9.47 s (#5072 comment 7702158815).
- **The body-contiguous layout.** ADR-5060 decision 2.5 targets at most
  3.5 GB of Q01 scan bytes (`5060.md:189`). That is 0.18 GB above the floor
  (derived: 3.5 - 3.321). With the tails it is 2.1 s of wire time (derived:
  3.952 x 8 / 15).

Two notes on the 3.321 GB figure:

- It replaces an assumed body share of 38 %, which put the wire floor at 1.3
  to 1.5 s when #5165 was opened. The registered prediction for it was 2.0 to
  2.7 GB, so it missed on the high side.
- It counts only blocks that hold the word. A bloom scan also reads the blocks
  its blooms keep by false positive, so it reads more.

### Step 2: the candidate's upper size

Step 2 of S1b split the census's layers by term frequency and by token class,
and reported a scan floor per query term (#5169; run `s1-20261214T232555Z` at
main `67b4ea691`, `--repeat 5`). It changed no encoding. Every base layer and
the gate verdict reproduce S1's figures, so the registered conservation check
holds (#5165 comment 7722863220).

The upper figure is everything the census encodes for the terms that pass the
1/16 test in their output: their postings bytes, their counts bytes and a
dictionary of those terms alone. The cap and the dense-or-bitset choice can
only remove bytes from it.

| Cell | Live bytes | Terms passing 1/16, all outputs | Upper count-index bytes | Upper share | S1 base | Build CPU µs/row | Source |
|---|---|---|---|---|---|---|---|
| A: 1B tenant, CLI parts | 14.065 GB | 54,191 | 56.22 MB | 0.400 % | 20.44 % | 1.00 | comment 7722863220 |
| C1: HDFS, CLI parts | 0.171 GB | 4,362 | 1.39 MB | 0.811 % | 10.92 % | 1.23 | comment 7722863220 |
| C2: HDFS, server parts | 0.172 GB | 4,356 | 1.40 MB | 0.817 % | 10.94 % | 1.23 | comment 7722863220 |
| D1: BGL, CLI parts | 0.077 GB | 16,852 | 1.68 MB | 2.172 % | 21.80 % | 2.31 | comment 7722863220 |
| D2: BGL, server parts | 0.077 GB | 16,858 | 1.68 MB | 2.176 % | 21.81 % | 2.28 | comment 7722863220 |

Four readings of that comment:

1. **Size.** Cells A, C1 and C2 are under the 2.0 % GO line before any cap.
   D1 and D2 are above it, so BGL has no verdict on size until the capped
   encoder runs.
2. **The cap applies in every corpus.** HDFS's one output holds 4,362 passing
   terms and BGL's holds 16,852, both over 4,096. Cell A's 54,191 terms over
   8 outputs do not fit under 8 x 4,096 = 32,768, so at least one of its
   outputs is over the cap (derived). Which terms the cap leaves out, and how
   many blocks hold them, is not measured.
3. **`error` is not frequent in every output.** On cell A it passes the 1/16
   test in 6 of 8 outputs. In the other two it is in 639 of 52,404 blocks
   (shard 1) and 106 of 10,867 (shard 6): 1.22 % and 0.98 % (derived). Those
   two outputs hold 63,271 of the tenant's 122,241 blocks, 51.8 % (derived;
   block total from `5060.md:16`). The blocks that hold `error` in them
   store 5.76 MB and 0.59 MB of body pages.
4. **Build CPU.** The census's build CPU is inside the 2.5 µs/row GO line in
   every cell. BGL is closest, at 2.31.

### Facts from code and earlier runs

- **No tokenizer version exists in production code.** The only identifier is
  the census's own label, `TOKENIZER_ID`
  (`crates/ravel-bench/src/token_census.rs:66`). The format document says a
  change to the tokenizer rules is not a format version bump, and that an
  object written under earlier rules can miss a word until it is rewritten
  (`docs/log-segment-format.md:1797`). The tokenizer takes its character
  classes and case mapping from the standard library
  (`crates/ravel-codec/src/tokenizer.rs:121`, `:125`).
- **The census builder cannot ship as a compaction step.** It keeps every
  distinct term of an output. The process held 26 GB on the 1B cell, and its
  per-output peak figure does not track the output's size (#5071 comment
  7686554221; #5116).
- **No 1B tenant at server-default part size exists** (#5071 comment
  7686554221; #5072 comment 7702158815).
- **At server-default part size a fallback reads objects whole.** The
  bloom-guided plan applies only to objects above `plan_whole_object_bound`
  (`crates/ravel-query/src/log_fetcher.rs:2013`), 18,900,000 bytes under the
  default policy (`5060.md:40`), and server-default parts are 5.42 to 5.54 MB
  (`5060.md:44`).
- **A copied bucket does not compact.** One seeded by copy compacted 0 units
  in 19.5 hours (`5060.md:53`), and ADR-5060 decision 5 rules that
  benchmarks never seed a run by copying a bucket.

## Decision

### 1. The scan floor is on record

On the kept 1B tenant a Q01 scan moves at least 3.773 GB. That is at least
2.0 s of wire time at the box's network plateau, before 0.46 s of fixed time
and before any CPU (Context; derived from measured figures).

- Objective 1 of epic #5060 is not reachable by scan work. No scan work is
  scheduled against it.
- The no-format scan fixes of ADR-5060 decision 2 continue for the statements
  they serve, and are judged on those statements.
- Objective 1 stays gated on an index that answers the count without body
  reads. If the kill rule of decision 6 fires, the objective is reworded to
  the scan path, starting from this floor.

### 2. Direction: counts only, bounded vocabulary

A follow-up format ADR under epic #5060 proposes this structure and no wider
one. S1b measures it under the name CI(1/16, 4,096).

| Part | Definition |
|---|---|
| Unit | One compaction output: the served L1 objects of one (shard, ingest hour), as the census groups them (`crates/ravel-bench/src/token_census.rs:6`) |
| Vocabulary | The body tokens held by more than 1/16 of the output's blocks, at most 4,096 of them, chosen by block frequency with ties broken by term bytes. The test is the census's bitset test, `df * 16 > blocks` (`token_census.rs:195`) |
| Per term | The number of rows of each block whose body holds the term, stored as the smaller of two encodings: a presence bitset over the output's blocks plus the counts of the blocks present, or a dense count vector |
| Beside the counts | A dictionary of the vocabulary, and metadata naming the tokenizer, the 1/16 rule and the cap |
| Left out | Postings for any other term, block locators, row sets |

A term outside the vocabulary takes today's bloom-guided scan.

**What it answers without a body read.** A `count(*)` whose filter is
`has_word` of one single-token word in the vocabulary, alone or with a range
on `ts`. A `ts` range becomes the scan's time bounds
(`crates/ravel-sql/src/logs_pushdown.rs:17`), and the count is taken from the
index for blocks wholly inside them.

The benchmark's statements of that shape are Q01, Q02 and Q30
(`benchmarks/searchbench/ravel/queries.sql:27`, `:29`, `:85`). Q30 carries a
6-hour `ts` range, so its edge blocks are scanned. Whether a statement of
that shape is served depends on coverage: `error` is partly covered on cell A
(Context), and `payment` has no published result.

**What it does not answer.** AND, OR, NOT, phrases, GROUP BY, TopK, and a
count with any predicate other than a `ts` range. Those keep the scan.

**Why the answer is exact.**

- For every term in the vocabulary and every block of the output, the stored
  count equals the number of rows of that block whose body holds the term. A
  term is in or out for the whole output, never per block.
- Each block is answered by one path, the stored count or the scan. Both
  evaluate the same predicate over the same immutable bytes with the same
  tokenizer, so their sum equals the scan's answer.
- The argument never uses which terms are in the vocabulary. Any vocabulary
  is exact, as long as a term outside it is never answered as zero
  (decision 3).

**Why this shape.** A frequent term is where blooms prune least: for `error`
the scan reads 53,445 of the kept tenant's 122,241 blocks (`5060.md:21`,
`:16`). The terms that pass the 1/16 test cost at most 0.400 % of live
bytes on the 1B tenant, against 20.44 % for the full index (Context).

**The fallback bound is not 1/16.** With no cap, a term outside the
vocabulary is in at most 1/16 of its output's blocks. The cap applies in
every corpus measured, so a term the cap leaves out can be in more blocks
than that. Figure 5 of decision 5 reports the largest such share per cell.

**Constraints kept.** All five of ADR-5060 decision 3 stand:

- derived and rebuildable from the L1 parts alone;
- bound to the ordered content hashes of the objects it covers, the column,
  the token class and the tokenizer version;
- carried by existing records;
- every range a reader consumes is validated;
- one framework with `.kidx` and `.npost`, not one more family.

Its ordering rule stands too: readers, sweeper protection, mixed-version
tests, retention, holds and erasure rebuild ship before any writer. The
carrier default, one derived object per compaction output, is the one item
the format ADR may reopen (decision 8).

### 3. Coverage per object and term

ADR-5060 decision 4 partitions a statement's snapshot once into covered and
uncovered objects. A bounded vocabulary adds a case that decision does not
cover: a valid index that lists an object and holds no count for the
statement's term. The rules, which the amendment to ADR-5060 carries:

1. **Validity is unchanged.** An index is valid or invalid as a whole, by
   ADR-5060's rule.
2. **Coverage is per (object, term).** An object is covered for a term only
   when exactly one valid index lists the object and holds the term in its
   vocabulary.
3. **An unindexed term is uncovered.** An object that a valid index lists
   without the term is scanned for that term as today. The fallback is counted
   under a sixth reason, `unindexed`, beside `missing`, `corrupt`, `stale`,
   `overlapping` and `incompatible`.
4. **Never zero.** A term absent from an index's vocabulary is never answered
   as zero rows. The vocabulary is chosen by block frequency under a cap, so
   absence says nothing about rows.
5. **One partition.** The partition is made once per statement, before any
   count is summed. No block is answered by both paths.
6. **Pending erasure.** While an erasure request's `.dreq` is listed, no
   count shortcut is taken for any shard-hour its window overlaps. Those
   objects go to ADR-5060's verify path: bodies are read and the pending
   predicates filter the rows.
7. **Uncovered by construction.** A late L0 commit record, a token-resolved
   segment and an unfolded object, as in ADR-5060.

```mermaid
flowchart TB
  Q["count(*) WHERE has_word(body, 'error')"] --> R["resolve the snapshot once: served objects and listed .dreq requests"]
  R --> PT{"partition once, per object and term"}
  PT -->|"one valid index lists the object and holds the term"| CV["covered for the term"]
  PT -->|"a valid index lists the object, the term is not in its vocabulary"| UT["uncovered, reason unindexed"]
  PT -->|"no valid index: missing, corrupt, stale, overlapping, incompatible"| UI["uncovered, reason counted"]
  PT -->|"late L0, unfolded, token-resolved"| UC["uncovered by construction"]
  CV --> ER{"a listed .dreq overlaps the shard-hour?"}
  ER -->|"yes: no count shortcut"| VF["verify path: bodies are read, pending erasure predicates filter rows"]
  ER -->|"no"| WN{"block wholly inside the window?"}
  WN -->|"yes"| IX["add the block's stored row count: no body page read"]
  WN -->|"no: edge block"| SC["bloom scan as today: blooms choose blocks, bodies are matched"]
  UT --> SC
  UI --> SC
  UC --> SC
  IX --> SUM["count = rows from the index + rows from the scan"]
  VF --> SUM
  SC --> SUM
```

Which objects lie wholly inside the window is known from the snapshot:
`SegmentRef` carries `min_event_ts_ns` and `max_event_ts_ns`
(`crates/ravel-catalog/src/snapshot.rs:51`). An object that straddles a
window edge needs its block time bounds, and its edge blocks are scanned.

A statement that mixes covered and unindexed outputs is the ordinary case.
On the kept 1B tenant, Q01 under the 1/16 test is covered in at most 6 of 8
outputs and takes the bloom scan in the other two (Context, reading 3).
Whether `error` also survives the cap in those 6 is figure 7's question.

### 4. S1b proper is authorized

S1b proper is the rest of the measurement registered on #5165, after its
report-only step 2. All of it lives in `crates/ravel-bench`. No production
crate changes, and the census keeps writing nothing.

1. **The count-index encoder in the census.** It encodes CI(1/16, 4,096) per
   compaction output, with the cap and the dense-or-bitset choice of
   decision 2. The base encoding does not change, so the conservation check
   still holds. The same encoder produces the reported figures 12 and 13,
   and the census run reports figure 14 if the owner keeps it.
2. **A bounded builder with an honest peak.**
   - Its memory is bounded by construction, not by the corpus.
   - It emits a term's counts only if it counted that term in every block
     from the term's first occurrence in the output. It never re-admits a
     term it dropped.
   - It may index fewer terms than CI(1/16, 4,096). A term it drops is
     uncovered, never wrong. The coverage it loses shows in figures 5 and 7.
   - The census asserts that its counts equal the unbounded builder's for
     every term it indexes.
   - Its peak is reported per output as tracked bytes and as process
     high-water. #5116 is fixed first, so that the per-output peak tracks the
     output's size.
3. **The cold-read probe.** A second, small binary. It writes one cell's
   encoded index to a scratch prefix in a separate bucket that holds no
   tenant data, reads back what a Q01 count needs, and deletes what it wrote.
   Those objects have no key-layout entry, no production reader and no
   sweeper rule. They are a measurement input, not a format.
4. **Cell A2.** A 1B tenant at server-default part size: the same corpus as
   cell A, loaded fresh into an empty bucket and compacted to about 5.5 MB
   parts, never seeded by copy. That is about 2,560 objects if its stored
   bytes match cell A's (derived: 14,065,350,175 / 5,500,000). Before the
   load, issue #5165 registers its expected rows, object count, part-size
   range and state stamps. It also registers the compaction method: a server
   at its defaults, or the CLI with the part cap that cells C2 and D2 used
   (#5071 comment 7665526935).

Not authorized: a production reader or writer, a key prefix, a proto field, a
HEAD field, a `sys/compat` family, an RLOG section, or any object written
under a tenant's prefix.

### 5. The registered bands stand

The cells, state checks, gated bands and figures 1 to 13 below are copied
from the body of issue #5165, registered on 2026-12-14 before step 2 ran.
This ADR changes none of them. Where a copied row and the issue differ, the
issue is right. Two items written after step 2 are kept apart, at the end of
this decision.

**Cells.** Each is reported on its own, never averaged. A corpus passes only
when every one of its cells passes.

| Cell | Corpus | Parts | State |
|---|---|---|---|
| A | 1B kept tenant (280 L1 objects) | CLI, about 50 MB | kept |
| A2 | 1B at server-default part size | about 5.5 MB | not loaded; required before any GO |
| C1, C2 | LogHub HDFS v1 | CLI, server | kept |
| D1, D2 | LogHub BGL | CLI, server | kept |

**State.** Each cell is stamped before the first pass and after the last:
objects, L0 objects (expected 0), live bytes, pending erasure (expected 0)
and the fold watermark. The base index is emitted again with its encoding
unchanged, and each base layer's bytes must equal S1's for cells A, C and D.
A difference voids the run.

**Gated bands,** per cell. The first three are gated together.

| Gated figure | GO band | STOP band | Between | Source |
|---|---|---|---|---|
| `ci_share`: count-index bytes over live bytes | at most 2.0 % | above 4.0 % | experimental | #5165 registration; yardstick: BLOOM is 3.14 % of the kept tenant's live bytes, derived from 441,584,754 bytes (comment 7655864516) |
| Build CPU of the bounded builder | at most 2.5 µs/row | above 4 µs/row | experimental | ADR-5060 decision 1's lines (`5060.md:169`, `:170`); S1 measured 0.92 to 2.25 µs/row (comment 7686554221) |
| Builder peak per output | at most 256 MiB | above 1 GiB | experimental | #5165 registration, as a proposal; the peak is predicted under 256 MiB |
| Exactness (figure 6) | equal | any difference | none | the census counted 93,638,388 rows for `error`, equal to Q01's answer (comment 7686554221) |
| Cold read (figure 9), cell A | at most 0.4 s | above 0.6 s | experimental | #5165 registration: fixed time is up to 0.46 s, and 0.46 + 0.6 is over 1 s; the read is predicted at 0.10 to 0.30 s |

ADR-5060's gate is unchanged and still applies to every layer a format would
enable: 8 % and 12 %, 2.5 and 4 µs/row (`5060.md:169`, `:170`).

The builder-peak lines were registered as a proposal that the compaction
owner (#3853) had not confirmed. For scale, the compactor's derived part
memory target for one merge has a 256 MiB floor
(`crates/ravel-maintain/src/config.rs:1165`). The lines stay as registered. A
confirmation or an objection goes on #5165 before S1b proper runs. Which of
the two peaks figure 4 reports is gated was settled after the run (see the
memory reading amendment below).

**Figures.** Each is present once per cell. A missing or repeated figure
fails the run.

| # | Figure | Predicted | Miss | Source |
|---|---|---|---|---|
| 1 | `ci_share` | A, A2: 0.3 to 2.0 %; C: 0.3 to 2.5 %; D: 0.3 to 2.0 % | outside the range. Above 3.5 % on A or 7.7 % on C contradicts the derived bound: recheck state first | predicted; #5165 registration |
| 2 | Terms above 1/16 per output before the cap: largest output, and total | 500 to 8,000 in the largest output | over 4,096: the cap applies and figure 5 decides | predicted; #5165 registration |
| 3 | Build CPU of the bounded builder over the decode-and-tokenize baseline, median of 5 | at or under S1's: 0.92, 1.19 to 1.24, 2.25 µs/row | above S1's figure for the cell | predicted; S1 figures from comment 7686554221 |
| 4 | Peak bytes of the bounded builder per output, tracked and process high-water | under 256 MiB | over 256 MiB | predicted; #5165 registration |
| 5 | Largest block share of any term left out | at most 1/16 | above 1/16 | predicted; #5165 registration |
| 6 | Row counts of registered terms from the index | A: `error` 93,638,388; `payment` 2,066,686 | any difference. Equality, not a range | `error`: comment 7686554221. `payment`: #5165 registration, measured on the 395-object 1B tenant and re-measured on A before it binds |
| 7 | Outputs in which each registered term is indexed | `error` and `payment`: 8 of 8 on A | fewer | predicted; #5165 registration |
| 8 | Scan floor per registered term: body bytes of the blocks that hold it, from PAGE_DIR extents | `error` on A: 2.0 to 2.7 GB | outside the range | predicted; #5165 registration |
| 9 | Cold read of what Q01 needs from a scratch copy of cell A's index: GETs, bytes, wall, median of 5 after a page-cache drop | at most 24 GETs, at most 20 MB, 0.10 to 0.30 s | over 0.4 s | predicted; #5165 registration |
| 10 | S1 base layers split by frequency: the four classes, and the bitset test on its own | reported | terms, pairs, postings bytes or counts bytes do not sum to the base | the sum rule, `Splits::check_sums` (`crates/ravel-bench/src/token_census.rs:400`); #5165 registration |
| 11 | The same split by token class and by token length | reported | as figure 10 | the same sum rule (`crates/ravel-bench/src/token_census.rs:400`); #5165 registration |

Two registered figures are reported with no prediction and no failure
condition:

| # | Reported figure | Decides | Registered in |
|---|---|---|---|
| 12 | Per-object variant: `ci_share` with one dictionary per object, at 1,024 and 4,096 terms, counts per object and per block | the carrier (decision 8) | #5165, issue body |
| 13 | CI at thresholds 1/64 and 1/256 | nothing by itself; it informs the one change the procedure below allows | #5165, issue body |

**Step 2 against the registration.** Step 2 can give an early GO on size. It
cannot stop the branch.

| Figure | Registered prediction | Step 2 | Reading | Source |
|---|---|---|---|---|
| 1, cells A and C | 0.3 to 2.0 %; 0.3 to 2.5 % | upper 0.400 %; 0.811 % and 0.817 % | early GO on size. The cap can only lower them, and under 0.3 % is a registered miss on the low side | comment 7722863220 |
| 1, cell D | 0.3 to 2.0 % | upper 2.172 % and 2.176 % | outside the range before the cap. Figure 1 is the capped figure and is not measured yet | comment 7722863220 |
| 2 | 500 to 8,000 in the largest output | C: 4,362 and 4,356; D: 16,852 and 16,858; A: 54,191 over 8 outputs | over 4,096 in every corpus, the registered miss; on D also over 8,000 | comment 7722863220 |
| 5 | at most 1/16 | not measured; the cap applies in every cell (figure 2) | expected to miss: a term the cap leaves out can be in more than 1/16 of the blocks. The capped share is not measured yet | comment 7722863220 |
| 7 | `error`: 8 of 8 on A | passes the 1/16 test in 6 of 8; `payment` is not in the comment | missed for `error`. Survival under the cap is not measured | comment 7722863220 |
| 8 | 2.0 to 2.7 GB | 3.321 GB | missed, high. It replaces the assumed 38 % body share | comment 7722863220 |

The registered procedure on a miss is: verify the stamped state, read the
per-class split, then change one variable, the cap or the threshold, once.
The state is verified (the conservation check holds). This ADR does not take
the one change: S1b proper measures CI(1/16, 4,096) as registered, and
figure 13 reports the two lower thresholds. Two derived facts for whoever
takes it later:

- `error`'s shares in the two outputs, 1.22 % and 0.98 %, are above 1/256
  (0.39 %) and below 1/64 (1.56 %).
- In an output where the cap already applies at 1/16, a lower threshold
  selects the same 4,096 terms. A lower threshold changes only the outputs
  that are under the cap.

#### Two additions after step 2

Neither is in the registration. Neither changes a band, a prediction or a
cell. Both were written after step 2's result, both are posted to #5165
before S1b proper runs, and the owner may strike either.

**A reading of figure 6 for a partly covered term.** Figure 6 was registered
when `error` was predicted to be indexed in all 8 outputs. Step 2 found it
outside the 1/16 test in two. Read literally, the index's row count for
`error` is then short of 93,638,388 whatever the index holds. The exactness
line fails, and the kill rule fires on a term the structure leaves to the
scan by design. The proposed reading is two equalities, both required:

- for every output where the term is indexed, the index's row count equals
  the unbounded census's count for that output;
- the index's rows plus the census's rows for the remaining outputs equal the
  registered total.

Any difference in either is a failure. If the owner rejects this reading,
the literal one stands, and S1b proper cannot pass exactness on cell A at the
1/16 threshold. The other way to keep the literal reading is the one change
the procedure on a miss allows, which this ADR does not take.

**Figure 14: the fallback floor per registered term.** For the outputs where
a registered term is not indexed, it reports their block count, their
tail-section bytes, and the stored body bytes of the blocks that hold the
term. It has no band and no prediction. It is present once in cells A and A2,
where the registered terms are, and the present-once rule covers it there.
Figure 9 times the index read only, so it says nothing about the outputs
that fall back. Figure 14 reports the least those outputs cost.

### 6. Kill rule

Committed now, before S1b proper runs. It is read from S1b proper's figures,
never from step 2's.

The epic accepts the Q01 miss if any of these holds:

- any cell (A, A2, C1, C2, D1, D2) is in STOP on a gated figure;
- exactness fails (figure 6; decision 5 gives its reading for a partly
  covered term);
- the cold read on cell A takes over 0.6 s.

Then:

- no format ADR is written;
- objective 1 is reworded to what the scan path can reach, starting from the
  floor of decision 1;
- the evidence and the reason go on epic #5060, as ADR-5060's Consequences
  require;
- the two candidates that S1b reports and does not gate stay recorded as
  open: a vocabulary chosen by a rule on the token bytes (figure 11), and
  counts carried inside each object (figure 12).

A format ADR is written only when every cell, A2 included, is in GO on every
gated figure that applies to it: size, build CPU and builder peak in every
cell, exactness in cells A and A2, and the cold read in cell A. Figure 3's
prediction is read against step 2's build CPU for the cell (comment
7722863220), which already sat up to 9 % above S1's with the encoding
unchanged; the gated 2.5 and 4 µs/row band is unaffected. The builder peak
in this rule is read as tracked bytes (see the memory reading amendment
below).

A result between the two is neither, and no format ADR is written on it. The
registered procedure on a miss applies, and its one change is registered on
issue #5165 before the rerun. This ADR does not commit what follows a rerun
that still leaves a cell between the lines. The owner decides that on the
epic.

### 7. Prerequisite: a tokenizer version identifier

ADR-5060 decisions 3 and 4 bind an index to "the tokenizer version" and make
an index of another version `incompatible`. Production code has no such
identifier (Context). A count-bearing index needs one, because the two
structures fail differently when the tokenizer rules change:

| Structure | After a rule change, an object written under the old rules | Source |
|---|---|---|
| BLOOM, POSTINGS | can miss a word: a false negative, documented | `docs/log-segment-format.md:1797` |
| Stored row counts | would return a count of the old rules' rows, with no scan behind it to correct it | derived from decision 2 |

S1b defines no identifier. The census keeps its own label, whose bytes are
counted in the measured metadata.

What a later format ADR has to do:

1. **Define the identifier** beside the tokenizer in `ravel-codec`, covering
   every rule of the format document's "Tokenizer" section: the split, the
   case fold, the dropped marks and the 64-byte truncation.
2. **Decide whether it covers the Unicode tables.** The tokenizer calls the
   standard library's `char::is_alphanumeric` and `char::to_lowercase`
   (`crates/ravel-codec/src/tokenizer.rs:121`, `:125`). If a toolchain
   upgrade can change their answer for some character, that upgrade is a
   tokenizer change and has to move the identifier.
3. **Stamp and check it.** The index stores the identifier it was built
   under. A reader whose identifier differs treats the index as
   `incompatible` and scans. It never serves a count built under another
   tokenizer.
4. **Pin it with a test.** A fixed set of inputs and their token sequences,
   so that a change in tokenizer output without a new identifier fails the
   build.
5. **Revise the format document.** Its sentence that a tokenizer change is
   not a format version bump stays true for BLOOM and POSTINGS. For a
   count-bearing object it has to say that a rule change moves the
   identifier, makes every existing index uncovered, and costs one rebuild
   pass per compaction output.
6. **Name the reference answer.** The index counts under the current rules.
   The bloom scan of an object written under older rules can miss rows. The
   format ADR states that exactness is judged against the match over every
   block, which is what the census computes.

### 8. Left to the format ADR

Not decided here. A format ADR, if S1b allows one, resolves each by the
format-change procedure.

- **The carrier.** ADR-5060's default is one derived object per compaction
  output. The other candidate carries the counts in an optional RLOG section
  and builds a catalog object from the sections at fold, as KEY_IDX and the
  `.kidx` leaf do (ADR-2707). Figure 12 reports the per-object sizes that
  decide it. Choosing the second is an amendment of ADR-5060 decision 3.
- **The frozen boundaries** ADR-5060 decision 3 lists: a `sys/compat` family,
  a compaction-record field, a HEAD part field with its HEAD version, and a
  key location that is not a suffix under `l1/`.
- **Erasure.** An index built over a superseded object still holds counts
  that include erased rows. Its counts minus the rebuilt index's give, per
  frequent token, the number of erased rows that held it. ADR-4747's
  completion rule (decision (a), rule 1) has to cover the index, so that
  `.done` waits until HEAD names no index that lists a superseded object.
- **The builder inside compaction.** Its memory bound, and the coverage it
  gives up for that bound, against the compactor's budget.
- **The cap and the threshold,** and the fallback bound they give, from
  figures 5, 7, 13 and 14.
- **The tokenizer identifier** of decision 7.
- **#849, #855, #858 and #944.** The format ADR states which of their forks
  it resolves, as ADR-5060's Consequences require.

## Rejected alternatives

| alternative | reason it lost |
|---|---|
| Keep working the scan toward objective 1 (body-contiguous layout, matcher work, more parallelism) | The floor is 3.773 GB, at least 2.0 s of wire time (derived, decision 1), before 0.46 s of fixed time. ADR-5060 decision 2.5's own target of 3.5 GB is 2.1 s with the tails (derived). The work stays for the other `has_word` statements. |
| The full exact index of ADR-5060 decision 1 | Measured STOP: 20.44 % on the 1B tenant and 21.80 % on BGL, against a 12 % stop line (#5071 comment 7686554221). |
| A denser postings encoding for the full index | It leaves the dictionary alone, and the 1B dictionary is 12.86 % on its own. On BGL, postings and counts are 15.87 % and would have to fit in 6.07 % to leave STOP (derived: 12 - 5.93), a 62 % cut. |
| A larger unit: one index per hour across shards, or per day | HDFS and BGL are each one compaction output, so the unit changes nothing there: 10.92 % and 21.80 %, and BGL stays in STOP. On the 1B tenant the tenant-wide build was killed on a 64 GB host before it produced a figure (#5071 comment 7681311790). A larger unit also widens what one rewritten object leaves uncovered. |
| A full index over a vocabulary chosen by a rule on the token bytes (for example, no token that holds a digit) | No published figure, and not a size bound. Step 2 reported the split by token class (figure 11), and its result comment does not quote it. The rule would have to remove 41.3 % of the 1B base index to leave STOP and 60.9 % for GO, and 45.0 % and 63.3 % on BGL (derived: 1 - 12/20.44, 1 - 8/20.44, 1 - 12/21.80, 1 - 8/21.80). A corpus with many distinct letters-only tokens fails it again, and frequent tokens that hold a digit stay on the scan. The "about 7.6 %" in the S1 result is the base minus the dictionary (20.44 - 12.86): it keeps postings and counts that nothing could look up. |
| Row sets for the frequent terms | 42.9 % of live bytes on the 1B tenant for the above-1/16 class alone (#5071 comment 7686554221). |
| Write the format ADR now | BGL's upper figure, 2.172 %, is above the 2.0 % GO line. The cap applies in every corpus and what it leaves out is not measured. `error` passes the 1/16 test in 6 of 8 outputs. The census builder held 26 GB. No cold read has been timed, cell A2 does not exist, and no tokenizer identifier exists. |
| Accept the miss now | S1 stopped an index that Q01 does not need. The terms that pass the 1/16 test cost at most 0.400 % on the 1B tenant and 0.817 % on HDFS before any cap. What remains to measure is one census change and one load. |
| Change the cap or the threshold now, so that `error` is indexed in all 8 outputs | A change to a registered variable after seeing figure 7. The registered procedure allows one such change, once, after the figures are in. Figure 13 already reports 1/64 and 1/256. |
| Answer a term that is missing from the dictionary as zero rows | Wrong for every term outside the vocabulary. On the kept tenant it would drop the rows of 745 blocks that hold `error` (derived: 639 + 106). |
| Seed cell A2 by copying the kept tenant | A copied bucket compacted 0 units in 19.5 hours, and ADR-5060 decision 5 rules it out. |
| Let the census write the index into the tenant's bucket for the cold-read probe | The census is report-only and writes nothing (`crates/ravel-bench/src/token_census.rs:3`). An object under a tenant prefix with no reader and no sweeper rule is an undeclared key family. |
| Decide the carrier now | The per-object sizes at both part sizes are not measured. Figure 12 reports them. |

## Other ADRs and documents this decision changes

| ADR or document | changed by decision | change |
|---|---|---|
| ADR-5060 | 2 | Decision 3: the follow-up index is count-only over a bounded vocabulary, and its gate is S1b. A dated amendment section in ADR-5060, in the change that lands this ADR |
| ADR-5060 | 3 | Decision 4: coverage is per object and term, with the reason `unindexed`. A second amendment section, same change |
| `docs/adrs/README.md` | none | The index row for this ADR, and "amended by 5165" on ADR-5060's row |
| `docs/log-segment-format.md`, "Tokenizer" | 7 (on the format ADR, not here) | A tokenizer change moves the identifier for count-bearing objects |
| ADR-4747 | 8 (on the format ADR, not here) | The completion rule covers the count index |
| ADR-0849 | 8 (on the format ADR, not here) | As ADR-5060 records: a fourth carrier, and binding to data-object hashes |

## Consequences

- No format, proto, key layout or HEAD change lands under this ADR. The work
  is one census change and one probe binary in `crates/ravel-bench`, one
  fresh 1B load, and one scratch prefix that is emptied after the run.
- **A GO does not show Q01 under 1 s on the kept tenant.** A GO shows that
  the index is small, cheap to build in bounded memory, exact, and readable
  cold in 0.4 s. Under the 1/16 test `error` is unindexed in two outputs that
  hold 51.8 % of the tenant's blocks (derived; Context, reading 3). A Q01
  served from the index still reads those outputs' tail sections and scans
  them through the blooms. The blocks that hold `error` there store about
  6.3 MB of body pages (#5165 comment 7722863220). That is the least the
  fallback reads: bloom false positives and the tails add to it. Figure 14
  reports that cost. This ADR registers no end-to-end time, and the wording
  of objective 1 is the owner's.
- **Coverage is narrower than the tenant.** On a live tenant the newest hours
  are L0 or unfolded and are scanned. A shard-hour under a listed `.dreq` is
  scanned. At server-default part size a fallback reads objects whole, and
  its bytes are not measured until cell A2 exists.
- **What a GO would buy.** Three benchmark statements (Q01, Q02, Q30) and one
  production shape, a plain word count over a folded window. It would add a
  count-bearing carrier of erased data under ADR-4747. The owner weighs that
  against the format work when the figures are in.
- The follow-up format ADR, the tokenizer identifier and the ADR-4747 change
  are written only after a GO in every cell.
- If the kill rule fires, the branch stops. The evidence, the reworded
  objective and the two open candidates are recorded on epic #5060.
- Rollback is a revert of the census change. Nothing written under this ADR
  is read by a production process.

## Amendment (2026-12-16): the memory reading of the builder-peak gate

<!-- amendment-applies: sections="5. The registered bands stand|6. Kill rule" pointer="memory reading amendment" -->

S1b proper ran on all six cells (#5165 comments 7748510702 and 7753545746).
Decision 5 gates one figure, the builder peak per output, and figure 4
reports two: tracked bytes and process high-water. The ADR did not say which
one the gate reads. The owner decided after the figures were in: the gate
reads tracked bytes, and process high-water is reported, not gated. This is a
post-run reading and is recorded as one. Both readings follow.

| Cell | Tracked peak | Process high-water | Tracked reading | Process reading | Source |
|---|---|---|---|---|---|
| A | 133,091,137 B | census 11,304,349,696 B; probe-only build 373,690,368 B | GO | experimental (probe-only build) | #5165 comment 7748510702 |
| A2 | 29,405,963 B | census 4,865,572,864 B; no isolated build | GO | STOP as printed | #5165 comment 7753545746 |
| C1 | 20,601,830 B | 290,410,496 B | GO | experimental | #5165 comment 7748510702 |
| C2 | 20,626,377 B | 222,232,576 B | GO | GO | #5165 comment 7748510702 |
| D1 | 22,870,596 B | 410,570,752 B | GO | experimental | #5165 comment 7748510702 |
| D2 | 22,872,176 B | 368,807,936 B | GO | experimental | #5165 comment 7748510702 |

The census process also builds the full-index census state, which is why it
held 11.3 GB on cell A. The probe-only build on cell A builds only the count
index, and still holds the binary, the snapshot resolve and each object's
bytes while it reads them. No run separates those parts from the builder,
so how much of the 373,690,368 B belongs to the builder is inferred, not
measured.

Under the tracked reading, every cell is in GO on every gated figure that
applies to it. Size, build CPU and builder peak are GO in all six. Exactness
is GO in A and A2 under the two-equality reading of figure 6 (decision 5),
which the owner approved before S1b proper ran (#5165 comment 7726554767). In
both cells, 0 outputs are unequal for either registered term. Index rows plus
scanned rows equal the registered totals: `error` 93,638,388 in both cells,
and `payment` 2,066,686 in both. On A, `payment` is in 1 output and is
indexed there. On A2 it is in 8 outputs and indexed in 1; the other 7 hold
1,681,957 of its rows in 2,702 blocks and 644,822,562 body bytes, which the
reader scans (#5165 comment 7753702930).
The cold read is GO in A: 0.104 s, 21 GETs and 108,784 bytes (comment
7748510702). Decision 6's condition for a format ADR holds under this
reading. Under the process reading, A, A2, C1, D1 and D2 are not in GO, and
no format ADR would be written.

Conditions this reading puts on the format ADR:

- It sets a memory budget for the builder inside compaction, stated as the
  process memory the builder adds to a compaction, and names a test that
  fails when the builder exceeds it.
- Figure 9 measured the index read only. On cell A that read returned
  93,630,920 rows from 5 of 8 outputs. The other 7,468 rows come from a scan
  of 825 blocks and 9,987,779 body bytes in the 3 outputs where `error` is
  not indexed, and the 0.104 s does not include that scan. Two of those
  outputs fail the 1/16 test (Context, reading 3). The 4,096-term cap leaves
  out the third: step 2 indexed `error` in 6 outputs and the capped run
  in 5. The figure is not evidence that an exact Q01 count runs under 1 s.
  On cell A2, `error` is indexed in all 8 outputs, and no cold read was run
  there.

Decisions 5 and 6 otherwise stand as written, the kill rule included.
