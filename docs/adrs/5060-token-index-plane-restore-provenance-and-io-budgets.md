# ADR-5060: Measure the exact token index first; make restore and query I/O safe now

Status: Accepted (2026-12-13). Epic #5060. The number is the epic issue
number.

Amends: ADR-0774 (when implemented), ADR-1101 (receipt attributes on audit records), ADR-1199 (when implemented), ADR-1306 (when implemented), ADR-1374 (the object-set digest), ADR-3541 (receipt attributes on audit records), ADR-4561 (the all-inputs-late outcome), ADR-5009 (decision 1)
Amended-by: ADR-0118, ADR-5165, ADR-5255

This ADR changes no persistent format. It decides what is built now without a
format change, which measurements decide the rest, and which later decisions
need their own ADR. Every format change it anticipates (a term pack, a new key
prefix, a proto field, a HEAD field) is named here and left undecided.

## Context

### Measured bottlenecks

**A log count still reads every surviving block's bodies.** On the kept
1B-row logs tenant (280 L1 objects, 14,065,350,175 bytes, 122,241 blocks),
with caches off and one cold try per statement (#5022 comment 7655864516):

| statement | wall | wire bytes | what dominates |
|---|---|---|---|
| Q01 `count(*) WHERE has_word(body,'error')` | 10.57 s | 10.80 GB | scan: 10.03 GB wire, 42.2 GB decompressed, 53,445 blocks, 437 M rows matched |
| Q07 OR of four `has_word` | 11.47 s | 11.97 GB | scan: 11.2 GB, 63,234 blocks |
| Q73 newest 100 rows of one service | 24.10 s | 26.85 GB | plan reads every object whole, then the scan reads most again |

The query-path crates are unchanged between the measured build (`bf94d5899`)
and `ab149cf16` (`git diff bf94d5899 ab149cf16 -- crates/ravel-query
crates/ravel-sql crates/ravel-logseg crates/ravel-codec crates/ravel-catalog`
is empty), so this is the shipping behaviour. Per-block blooms keep 29 to 52 %
of blocks for the benchmark's terms and cannot produce a count. 10.8 GB at the
benchmark box's measured network plateau of about 15 Gbit/s takes at least
5.8 s (derived: 10.8 GB x 8 / 15 Gbit/s); matching and
decompressing take about 80 core-seconds (derived from the run's CPU
sampling). Neither limit moves without reading fewer bytes.

Three code facts narrow ADR-5009's reach:

- the bloom-guided plan applies only when the block predicate is `has_word`
  arms and nothing else (`crates/ravel-query/src/log_fetcher.rs:447-452`);
- it applies only to objects above the whole-object plan bound, which the
  fetch policy derives: 18,900,000 bytes under the default cost-based policy
  on the S3 intra-region profile (`plan_whole_object_bound`,
  `crates/ravel-query/src/log_fetcher.rs:1867`), lower under a byte-minimal policy or an explicit
  setting. A server compacting at its defaults wrote
  parts of 5.42 to 5.54 MB in all 12 units built in the def4 runs (full-hour
  units: 1,337 to 1,417 parts, 7.35 to 7.68 GB; to be published with the
  phase 2 readout on #3853), so under the default policy no part of that
  size takes that route;
- a descending TopK publishes no threshold the scan skips blocks by: the
  scan confirms a TopK filter only for an ascending, nulls-last leading key
  (`crates/ravel-sql/src/logs_scan/threshold.rs:108-118`).

**A copied bucket does not compact with the fence on, and nothing says so.**
A bucket seeded by copy held 114,255 commit records and compacted 0 units in 19.5 hours: the copy
gave every record a new store stamp past its hour's late-commit cutoff
(`crates/ravel-maintain/src/read.rs:129-131`), and the plan reported the
ordinary `BelowMinInputs { count: 0 }` (#3853 comment 7655330379). No shipped
alert watches the late-record counter. On GCS the stamp read is the object's
`updated` time (`crates/ravel-object-store/src/gcs/list.rs:53-54`).
`docs/guides/disaster-recovery.md:619-622` sanctions such a copy. The
documented way out, `--late-commit-fence off`, can serve erased rows again
unless every overlapping completed erasure request is resubmitted from the
operator's own records (ADR-4561, #4750).

**A cold process pays one GET per unfolded commit record.** Before #5051 a
15 s count poll drove 5,425 commit-record GETs per second at 105,687 unfolded
records (#3853 comment 7615763250); after it, at most 201 misses per 15 s once
warm (comment 7660397709). A restarted, failed-over or newly scaled process is
still cold, and every resolve still lists every unfolded commit key. Cold
resolve has not been measured above 25,000 records since ADR-1733's limiter,
nor on GCS.

**Nothing records what a query read.** The query audit record carries seven
attributes, plus the principal's subject pair when it has one and, on a
call-wrapped surface such as MCP, the query id and engine language; it carries
no snapshot identity, no object set, no cost and no result
digest (`crates/ravel-maintain/src/query_audit.rs:101-124`). The object set
already exists on every SQL execution
(`crates/ravel-sql/src/executor.rs:1964`, `segment_set`). The MCP paging
cursor pins a digest of it
(`services/ravel-server/src/mcp/service_impl.rs:773-775`); the audit record
does not carry it.

**Compaction keep-up is owned by #3853.** def4 phase 1 (comment 7660397709)
stored 120,005 rows/s with 0 dropped and built 62,570 rows/s, with 23 route
refusals; #5059 has since priced the route's lifetime check with a route model.
Admission still prices every unit as a two-level merge
(`crates/ravel-maintain/src/compact.rs:1184` calls `estimate_unit_wall_secs`
with a level-1 and a level-2 worker count; `:590-591` says a unit that will
merge in one level is priced as if it took two).
Phase 2 measures a 3-of-8 share. This ADR does not decide compaction
scheduling; it records the acceptance definition this epic consumes (Decision
9).

### What already exists

- ADR-0849 (accepted, not built) decides a snapshot-bound index plane and the
  safety lemma: a missing, stale or corrupt index makes a query slower, never
  wrong. Its §1a leaves the statistics carrier open; #855 (wave 0: HEAD and
  sweeper must name packs before any is written), #858 (no backfill path) and
  #944 (part-bound derived objects do not converge by fold cadence) record the
  open forks. #849 has had no activity since 2026-08-30.
- The `.kidx` leaf (ADR-2707) is the one shipped instance of ADR-0849's
  binding: bound to the snapshot part's blake3, named by HEAD, protected by
  the sweeper (`crates/ravel-maintain/src/sweep.rs:4496`).
- **An exact token index was measured once, on small objects, and failed its
  size bar** (T13 arm 2, issue #3711, `docs/internal/bench-reports.md` sidecar
  arm; `crates/ravel-bench/src/fulltext_sidecar.rs`). On two LogHub corpora,
  in about 8 MB RLOG objects, a block-granular body-token POSTINGS section
  built by the production `encode_postings_section` measured 9,816,814 bytes
  over 81,283,745 object bytes (12.1 %, HDFS) and 20,391,383 over 76,898,472
  (26.5 %, BGL); a row-granular sidecar measured 52 % and 58 % and was NO-GO
  on size (and on build CPU for BGL, 1.88 times compaction). Each of those
  objects carries its own dictionary. Whether one dictionary shared by a whole
  compaction output (hundreds to thousands of objects) brings block postings
  under 8 % is exactly what Decision 1 measures; it is not assumed.
- ADR-0049 and ADR-0849 (rejected alternative 3) reject row-granularity
  postings because the scan re-evaluates predicates anyway. This ADR keeps that
  rejection for candidate selection. Per-block matching-row counts are not row
  postings: they answer a single-token count without reading bodies, which no
  existing structure does.
- RLOG already has a POSTINGS section (kind 6, ADR-0049) for exact equality on
  declared attribute fields, per object; a field with more than
  `postings_max_distinct` distinct values in one object (default 10,000) has
  its postings dropped for that object (`docs/log-segment-format.md:1338`). It holds no body
  tokens.
- The bloom builder already stages each block's distinct `(column, token)`
  keys as token bytes (`crates/ravel-codec/src/bloom.rs:302-356`), behind two
  dedup caches, `recent_keys` and `recent_values` (`:279-311`), that return
  early for a key or value seen recently.

## Decision

### 1. Measure the index before designing its bytes (authorized)

Build an offline census (`ravel-bench`, no format change) that reads a
tenant's live L1 objects and reports, per corpus, the encoded size of a
candidate exact token index by layer: dictionary, block postings, per-block
matching-row counts, block locators, metadata, and optional row sets by term
frequency class; peak memory; and incremental CPU per row over the same encode
without indexing. Sizes are divided by live compressed data bytes, excluding
superseded L0.

It runs on three corpora, each at the server's default part size and at the
CLI's larger parts, and the gate reads all three, each part size as its own
cell (a corpus passes only when both of its cells pass): the kept 1B SearchBench
tenant; LogHub HDFS v1 (about 11 M lines; bodies carry unique block ids and IP
addresses); and LogHub BGL (about 4.7 M lines), the two subjects T13 already
used. Every corpus must pass on its own; BGL, which T13 measured at 26.5 %, is
not a reported-only check. The sustained
logs benchmark is not a high-entropy corpus: its bodies are generated phrases
and its unique request ids are attributes, not body text.

Prediction, registered here and on the epic before the run: on the 1B tenant
the base index is 3 to 10 % of live bytes; on HDFS and BGL 8 to 20 %, because
T13 measured 12.1 % and 26.5 % with one dictionary per 8 MB object and a shared
dictionary removes only the repeated part. A miss is any figure outside those
bands; the HDFS and BGL predictions straddle the 8 % gate on purpose, because
that is where the decision is.

Row counting in the census, and in any later builder, must count before either
dedup cache can hide a hit: 8,192 identical `error error` bodies in one block
count 8,192 rows containing `error`, across cache hits.

Go/no-go, per corpus, never averaged. Both figures must pass to proceed;
either figure in its stop band stops:

| base index (dictionary, block postings, counts, locators, metadata) | build CPU | outcome |
|---|---|---|
| at most 8 % of live bytes | at most 2.5 µs/row | proceed to a format ADR |
| over 12 % | or over 4 µs/row | stop; redesign (coarser blocks, counts only, or no index) |
| over 8 % up to 12 % | or over 2.5 up to 4 µs/row, with neither figure in its stop band | experimental only |

Optional row sets are reported separately and every layer a format would
enable counts against the 8 % cap.

### 2. Search fixes that need no format change (authorized)

1. **Attribute the plan bytes** (#5057): statement stats split plan wire bytes
   into tail-section bytes, whole-object plan bytes and bridged-gap bytes.
2. **Plan `has_word` with other predicates from directories and blooms**:
   Q31, Q66, Q68, Q69 and Q72 shapes plan with zero whole-object reads.
3. **Descending TopK skips by block time bound**, ties included (Q73).
4. **Experiment S0**: byte-minimal against cost-based fetching on Q01, Q03,
   Q07 and Q10, at server-default and CLI part sizes. A default changes only on
   at least 20 % wall improvement.
5. **Experiment S2**: fuzz the physical order of pages behind PAGE_DIR against
   today's readers. If every reader treats PAGE_DIR as authoritative, a
   body-contiguous L1 layout is a writer option; otherwise it is an RLOG
   version change under its own ADR. Target: Q01 scan bytes at most 3.5 GB with
   the default policy.

### 3. The term pack: direction fixed, format undecided (not authorized)

(Decision 1 measured STOP, so the condition below is not met. The gate and the
direction that replace it are in the ADR-5165 direction amendment below.)
If and only if Decision 1 passes on every corpus it measures (the 1B tenant, HDFS and BGL), a follow-up ADR proposes one
derived object per compaction output, under the format-change procedure. This
ADR fixes the constraints that ADR must meet, so the census measures the right
thing:

- **Derived and rebuildable.** Built only from the immutable L1 parts it
  covers, alongside L1, from the same token stream the bloom builder stages,
  with no second tokenization pass and nothing on the acknowledgement path.
  `repack` rebuilds it from the parts alone.
- **Bound to its inputs.** Bound to the ordered content hashes of the data
  objects it covers, the column, the token class and the tokenizer version.
  This differs from `.kidx`, which binds the snapshot part, and is an ADR-0849
  amendment: a refold that rewrites a part without touching its objects must
  not invalidate the pack.
- **Carried by existing records.** Named by the compaction record that
  publishes its parts, then by the folded HEAD. That is a fourth carrier beside
  the three of ADR-0849 §1a, and an amendment of it.
- **Validated per range read.** The reader validates every range it consumes
  (a per-block or per-dictionary-block checksum); a whole-pack hash cannot
  validate a partial read.
- **One framework, not one more family.** The follow-up ADR shows how `.kidx`
  and `.npost` migrate to the same container before it adds a family.

Frozen boundaries the follow-up ADR must resolve, each by the format-change
procedure: a new `sys/compat` family for the pack (Class B, activated, never
just deployed); a compaction-record proto field (content-versioned ceiling
family; an older reader that ignores it answers correctly by scanning); a HEAD
part field, which raises the HEAD version for exactly the HEADs that carry it
(`head_format_version_for`); and a key location. A new suffix under `l1/` is
not acceptable: the unreferenced-part sweep parses every key it lists there as
an L1 part and fails the pass on one that does not parse
(`crates/ravel-maintain/src/sweep.rs:3850`), and it classifies for deletion a
key that no compaction record of a compacted bucket names (`:3911-3923`). The
key layout rule asks for a new prefix.

Ordering the follow-up ADR must keep: readers, sweeper protection before and
after fold, mixed-version tests, retention, holds and erasure rebuild ship
before any writer is enabled (#855's rule).

(The follow-up is ADR-5255. It carries the folded reference in the `.csnap`
part header rather than a HEAD part field, and provides no `repack`; see the
ADR-5255 format amendment below.)

### 4. The query contract any index must keep (authorized as a contract)

A statement's resolved snapshot is partitioned **once** into covered and
uncovered objects:

- coverage is decided per object, and a pack is valid or invalid as a whole.
  (Narrowed by the ADR-5165 coverage amendment below: coverage is per object
  and term, and a term the pack does not hold is uncovered, never zero.)
  A pack is valid when every object it lists is served by the snapshot with
  the listed content hash, the reader supports the pack's version and
  tokenizer version, and every range the reader consumes validates. An object
  is covered for a (column, token class) only by exactly one valid pack that
  lists it. A served object that no valid pack lists, including another object
  of the same shard-hour, is uncovered; it is not a reason to reject the pack.
  The cost of all-or-nothing validity: one listed object no longer served
  (rewritten by erasure, superseded by recompaction) leaves every object the
  pack lists uncovered until a rebuilt pack is published, so that shard-hour
  scans in the meantime;
- every other object is uncovered and scanned as today. Fallback reasons are
  counted: `missing`, `corrupt`, `stale`, `overlapping`, `incompatible`;
- two packs claiming one object both lose for it (`overlapping`). Counts from
  two packs are never summed over one object;
- a late L0 commit record, a token-resolved segment and an unfolded object are
  uncovered by construction;
- while an erasure request's `.dreq` is listed, a count shortcut is refused
  for every shard-hour its window overlaps. Those objects go to the verify
  path: the pack may choose candidate blocks, and the rows are matched and
  filtered by the pending predicates after fetch, as today. Narrowing the
  refusal to shard-hours the request's rewrite has not reached needs durable
  per-entry evidence of applied request ids, which snapshot entries do not
  carry; that refinement belongs to the pack's own ADR;
- AND, overlapping OR, minimum-should-match, phrases and time-window edges use
  exact row sets where present, otherwise verify candidate rows against
  bodies. Phrase order is always verified against bodies.

(Validity is narrowed, and the erasure refusal is stated on event-time
bounds; see the ADR-5255 format amendment below.)

#### Worked example

One shard-hour `H` on shard 0, at the default margins. Compaction ran after
the late-commit cutoff `end(H) + 65 min` and wrote one L1 part `P` (blocks `b0` and `b5`) and a pack
`K` that lists `P` with `blake3(P)`. Rows containing `error`: `r1`, `r2` in
`b0`; `r3` in `b5`.

A commit `C` for hour `H` landed between the late-commit cutoff and the fold's
seal (`end(H) + 80 min`): the late-commit fence kept it out of compaction, but
the fold listed it, so the folded HEAD names its L0 object `L` beside `P`. `L`
holds one matching row `r4`. (A commit landing after the seal would be
invisible to a read without its commit token until HEAD is rebuilt;
`docs/catalog-and-mvcc.md:2995-3000`.)

An erasure request `E` (`user = alice`) is pending; its window covers `H`; it
matches `r2` and not `r4`. `E` cannot complete while the late `L` sits in `H`
(ADR-4561: a late L0 blocks the completion gate), so `E` stays pending through
every variant below. Correct answer: `r1`, `r3`, `r4` = **3**.

```mermaid
flowchart TB
  S["resolve from HEAD: serves P and L for H; pending erasure = {E}"] --> PT{"partition once, per object"}
  PT -->|"P listed by K, hash matches"| CV["P covered by K"]
  PT -->|"L not listed by any pack"| U["L uncovered: scan as today"]
  CV --> E{"E listed and overlaps H?"}
  E -->|"yes: no count shortcut"| V["verify path: K gives candidate blocks b0, b5"]
  V --> F["read body and attribute pages of b0, b5 only"]
  F --> M["match error: r1 r2 r3; E filter drops r2: 2"]
  U --> M2["match: r4: 1"]
  M --> SUM["3"]
  M2 --> SUM
```

| variant | what the snapshot serves | path | rows counted |
|---|---|---|---|
| as above | `P`, `L` | `P` verified via `K` (2 pack reads, 2 blocks' pages); `L` scanned | 2 + 1 = **3** |
| `K` deleted | `P`, `L` | `P` uncovered, reason `missing`; scanned whole; `E` filters `r2` | 2 + 1 = **3** |
| `K`'s dictionary block fails its checksum | `P`, `L` | `P` uncovered, reason `corrupt`; scanned | **3** |
| two packs both list `P` | `P`, `L` | both lose for `P`, reason `overlapping`; scanned | **3** |
| `E`'s rewrite ran, HEAD not yet refolded | still `P` and `L`: HEAD keeps naming the pre-rewrite part until a fold re-lists the hour (ADR-4747) | as the first row; the `.dreq` filter still hides `r2` | **3** |
| refolded after the rewrite, which wrote `P'` (no `r2`) and a rebuilt pack `K'` | `P'`, `L`; any `K` still named lists `blake3(P)`, so it covers nothing served (reason `stale`) | `P'` verified via `K'` because `E` is still listed | 2 + 1 = **3** |
| counter-example: no erasure pending | `P`, `L` | `K` counts `b0` 2, `b5` 1, zero body reads on `P`; `L` scanned | 3 + 1 = 4, correct for that data |

The late row is counted once in every variant because no pack lists `L`.
The worst case costs what today's scan costs for `P`; the best case reads no
body page of `P`.
(Under the ADR-5165 coverage amendment below, the best case and the table's
last row need `K` to hold `error`; one more variant is worked there.)

### 5. Restore: diagnosable now (authorized)

1. A plan whose every listed commit record is late returns a distinct outcome
   `AllInputsLate { count }`, logs one warning per bucket per pass, and a
   shipped alert rule fires within one pass. The fence stays on. (See the
   compaction minimum amendment below for the one exception to the warning.)
2. GCS listings report the object's `timeCreated` as the store stamp. This
   stops metadata edits from re-stamping a record. It does not recover a
   copied object's source stamp: a copy creates a new object.
3. `docs/guides/disaster-recovery.md` stops sanctioning a re-stamping copy,
   and its fence-off step carries the erasure check the maintenance guide
   already requires.
4. `ravel-cli erase verify <request>` reports what HEAD and the served set can
   establish today for a completed request (served set clear, HEAD names
   nothing the rewrite superseded) and reports `unknown` for anything it lacks
   evidence for. It never reports success on missing evidence.

Benchmarks never seed a run by copying a bucket.

### 6. Restore: provenance (not authorized; each part needs its own ADR)

Store incarnation records, erasure seals written before `.done`, and a
resumable, CAS-fenced `store adopt` that routes unknown source stamps through
an erasure-aware intake (#4750 follow-up 2). These add proto records and key
families. A restored bucket cannot attest to deletions lost with its own
history; the ADRs that follow must state that limit, evaluate a separate
erasure journal, and must not offer "delete the safety record" as a rollback.

### 7. Query I/O budgets, report-only (authorized)

Every statement reports dependency depth, serial LIST pages, service batches,
requests and wire bytes across resolve, planning, execution, retries and
fallback, and the budget it would have exceeded. Budgets derive from the
observed commit rate, not from the flush cadence: today's per-shard allowance
is `ceil(covered_span / max_flush_delay)` unsealed flushes times a fixed
request count per flush (covered span 14,100 s at the reference seal margin; `request_budget_parts`, `crates/ravel-query/src/config.rs:235-249`),
which under-counts a tenant whose flushes are size-triggered. One release in report-only mode;
typed refusal naming the exceeded limit is a later decision on that release's
evidence. Nothing is ever truncated silently.

Experiment T1 (authorized): cold GCS resolve at 10k, 50k, 100k and 200k
unfolded records, 4 and 16 shards, with 120k lines/s of ingest. At 100k and 16
shards: p99 over 3 s or a failover fold over 300 s justifies proposing
writer-side commit summaries (own ADR: they need a new key prefix, and a
suffix LIST alone cannot prove that a skipped lower sequence is complete);
p99 under 1 s with LIST depth under 200 and a passing failover means no
summaries. Anything between keeps measuring with summaries off. ADR-1199's
production gate (T2) needs a fleet population this epic does not have; it
stays open.

### 8. Receipts, first part (authorized)

Audited statements on every surface (SQL, PromQL, ES|QL, MCP, Flight SQL and
alert evaluation) add attributes to their existing audit record: the actual
window, the redacted statement fingerprint, the per-signal object-set digest
and HEAD version, the pending-erasure digest, coverage and strategy, the
budgets applied, per-phase cost, the outcome including refusals, and a keyed
digest of a canonical encoding of the result. Audit modes and `required`
semantics are unchanged. Attributes on an audit record are data in an RLOG
record, not a schema change. A digest cannot reconstruct an object list, and
re-execution needs a valid pin plus current authorization, retention and
erasure checks. Per-process chains and Ed25519-signed anchors add a key family
and need their own ADR. (Alert evaluation had no audit record to add to: see
the alert evaluation record amendment below.)

### 9. Compaction keep-up and metrics are measured, not decided, here

- **#3853 owns compaction.** This epic consumes its result under one
  definition, I1: one n2d-standard-8, 32 GB, GCS, one process, server
  defaults, a fresh empty bucket, a 15 s count poll, 120,000 buffered lines/s
  held through four consecutive complete eligible hours with every shard of
  each hour published within 60 minutes of eligibility, zero drops,
  stored/sent at least 0.995 per 5 minutes, process CPU at most 7.2 vCPU, no
  growing eligible backlog, final counts reconciled after flush. Strict
  acknowledgements are measured separately (I3) with the default and `arrival`
  policies; the 533 ms bound is on the mean for 32 closed-loop workers of 2,000
  lines, and p99 under 533 ms is a separate, stronger target. Buffered means
  enqueued, never durable.
- **Metrics are measured before any optimisation.** MetricsBench Run B (#4821,
  under #4802) runs first; the 0.44 s per segment catalog decode is profiled
  (M0) against a 10x target; per-series postings and the class difference
  model (#4146) are compared end to end (M2) before either is chosen. ADR-0118
  rollups stay unbuilt (M3 rejected until decode and routing are fixed and a
  live trigger fires on an exact, useful query shape). (The owner scheduled
  the rollup tier on 2026-12-30: see the rollup build amendment below.)

## Rejected alternatives

| alternative | reason it lost |
|---|---|
| Design the term-pack format now | Its size and build cost on Ravel's data are unmeasured; on the 1B tenant the bloom section implies about 3,000 distinct keys per 8,192-row block (derived from 0.44 GB of bloom at 9.585 bits per key over 122,241 blocks), under one per row, so it would flatter any index. The census decides first. |
| A row-granular full-text sidecar per object | Measured NO-GO: 52 % and 58 % of object bytes on two LogHub corpora (T13 arm 2, #3711). |
| A token index section inside each RLOG object | Routing per object: 280 objects on the 1B tenant today, 1,337 to 1,417 parts per full-hour unit at server defaults (Context). ADR-0849 §2 rejects per-object routing. It would also tie index evolution to an RLOG version bump. |
| Keep tuning the bloom-guided scan | ADR-5009 reached 10.57 s and 10.8 GB for a count; blooms cannot count. Further gains are bounded by body bytes and matching CPU. Only the no-format fixes in Decision 2 stay. |
| Rely on bigger caches for counts | Disposable compute means cold processes are routine; caches help warm repeats only. |
| Turn the late-commit fence off for restored buckets | It can serve erased rows again (ADR-4561, #4750). |
| Seed benchmarks by copying a bucket | Measured: 0 units in 19.5 hours. |
| ADR-1199's fold-built tail checkpoint as specified | Needs a mutable tail head and a fold owner and is as stale as the fold; superseded by T1 and, if justified, writer-side summaries under their own ADR. |
| Exact rollups now (ADR-0118) | The measured metrics cost is serial catalog decode; none of MetricsBench's long-range statements is rollup-exact. (Overridden by the owner on 2026-12-30: see the rollup build amendment below.) |
| n-gram index, BM25, global dictionaries, a second durable catalog, a copy in an external table format | No measurement asks for them; each adds a carrier for erased data or a second source of truth. |

## Other ADRs and documents this decision changes

Each gets a dated amendment section in the named ADR, per
`docs/adrs/README.md` ("Amending an ADR"), in the change that implements it:

| ADR | amended by decision | change |
|---|---|---|
| ADR-5009 | 2 | the bloom-guided plan also serves `has_word` mixed with other block predicates; plan-byte attribution |
| ADR-0774 | 2 | descending TopK skips blocks by their time bound |
| ADR-4561 | 5 | a distinct `AllInputsLate` outcome and alert; benchmarks never seed by copy |
| `docs/object-store-contract.md` | 5 | GCS store stamp is `timeCreated`; which decisions read the store stamp |
| ADR-1199 | 7 | decision 1's figures become report-only budgets; decision 3 waits on T1 |
| ADR-1306 | 7 | budgets derive from the observed commit rate |
| ADR-1101, ADR-3541, ADR-1374 | 8 | receipt attributes on audit records; the object-set digest is reported |
| ADR-0849 | 3 (on the pack ADR, not here) | fourth carrier; binding to data-object hashes |

## Consequences

- No format, proto, key layout or HEAD change lands under this ADR.
- The term pack, restore provenance, commit summaries and receipt anchors each
  need their own ADR, written only after the gate named for them. (For the
  term pack, see the ADR-5165 direction amendment below: the follow-up ADR is
  for a count-only index, and its gate is S1b.)
- #849, #855, #858 and #944 stay open; the term-pack ADR, if it comes, takes
  them over and states which of their forks it resolves.
- Rollout: Decisions 2, 5, 7 and 8 ship behind no flag where they change only
  reporting or add an outcome; behaviour changes (TopK skip, mixed-predicate
  planning, GCS stamp) ship with differential tests against today's answers.
  Rollback for each is a revert; none writes data a revert cannot read.
- A failed gate stops its branch only. The evidence, the fallback and what
  would justify revisiting it are recorded on the epic.

## Amendment (2026-12-14, #5150): the compaction minimum on the all-late warn

<!-- amendment-applies: sections="Decision" pointer="compaction minimum amendment" -->

Decision 5.1's "one warning per bucket per pass" holds for every bucket with
late records, with one exception the implementation added: a compaction plan
for a bucket whose every record is late but fewer than
`min_compaction_inputs` logs only the per-record debug lines and reports
`BelowMinInputs`, because that bucket would not compact on time either. The
migration and erasure rewrite passes keep the all-late warn for every
all-late bucket. ADR-4561's all-inputs-late amendment, item 2, states the
same rule.

## Amendment (ADR-5165, 2026-12-15): the follow-up index is count-only over a bounded vocabulary

<!-- amendment-applies: sections="3. The term pack: direction fixed, format undecided (not authorized)|Consequences" pointer="ADR-5165 direction amendment" -->
<!-- amendment-supersedes: phrase="If and only if Decision 1 passes on every corpus it measures" pointer="ADR-5165 direction amendment" -->

Decision 1's census ran and measured STOP (#5071 comment 7686554221). The
base index is 20.44 % of live bytes on the 1B tenant and 21.80 % and 21.81 %
on the two BGL cells, against the 12 % stop line. The two HDFS cells, at
10.92 % and 10.94 %, are experimental. Decision 3 opens with a condition, a
pass on every corpus, and that condition is not met. The term pack as
decision 3 frames it, with a dictionary of every body token, block postings,
counts and locators, is not proposed.

ADR-5165 replaces that opening condition and narrows the direction. The rest
of decision 3 stands.

- **Direction.** A follow-up format ADR proposes exact per-block row counts
  for a bounded vocabulary, and no wider structure. Per compaction output the
  vocabulary is the body tokens held by more than 1/16 of the output's
  blocks, at most 4,096 of them by block frequency. The index holds no
  postings, locators or row sets for any other term. A term outside the
  vocabulary takes the bloom-guided scan.
- **Gate.** That ADR is written only if S1b is in its GO band in every cell,
  the 1B corpus at server-default part size included. S1b's cells, figures
  and bands were registered on #5165 before any run, and ADR-5165 decisions 5
  and 6 copy them. Decision 1's lines (8 % and 12 %, 2.5 and 4 µs/row) stay
  as the ceiling for every layer a format would enable.
- **Kept as written.** The five constraints of decision 3 (derived and
  rebuildable, bound to its inputs, carried by existing records, validated
  per range read, one framework), the frozen boundaries the follow-up ADR has
  to resolve, and the ordering rule that readers and sweeper protection ship
  before any writer. Where decisions 3 and 4, the worked example and the
  Consequences say "pack", they now mean the count index's object.
- **The tokenizer version.** Decision 3 binds a pack to "the tokenizer
  version". Production code has no such identifier, and the follow-up ADR has
  to define one (ADR-5165 decision 7).
- **The carrier.** One derived object per compaction output stays the
  default. S1b also reports the size of counts carried inside each object. A
  follow-up ADR that chooses that carrier amends decision 3 itself (ADR-5165
  decision 8).

Measured basis for the direction (#5165 comment 7722863220): everything the
census encodes for the terms that pass the 1/16 test, before the cap, is
0.400 % of live bytes on the 1B tenant, 0.811 % and 0.817 % on HDFS, and
2.172 % and 2.176 % on BGL.

If S1b's kill rule fires (ADR-5165 decision 6), no index ADR is written and
objective 1 of epic #5060 is reworded to the scan path. The measured scan
floor for that path is in ADR-5165 decision 1.

In Consequences, "the term pack" in the second bullet and "the term-pack ADR"
in the third now name the count-index ADR.

## Amendment (ADR-5165, 2026-12-15): coverage is per object and term

<!-- amendment-applies: sections="4. The query contract any index must keep (authorized as a contract)" pointer="ADR-5165 coverage amendment" -->
<!-- amendment-supersedes: phrase="coverage is decided per object" pointer="ADR-5165 coverage amendment" -->

Decision 4 decides coverage per object. That is enough for an index that
holds every term. The index of the direction amendment above holds a bounded
vocabulary, so a valid pack can list an object and still hold no count for
the statement's term. Decision 4 is narrowed as follows.

- **Validity is unchanged.** A pack is valid or invalid as a whole, by the
  rule in decision 4's first bullet. A pack built under another tokenizer
  version is `incompatible`, as that rule says.
- **Coverage is per (object, term).** An object is covered for a (column,
  token class, term) only when exactly one valid pack lists it and that
  pack's vocabulary holds the term.
- **A term the pack does not hold is uncovered.** The objects the pack lists
  are scanned for that term as today. The fallback is counted under a sixth
  reason, `unindexed`. The five reasons of decision 4 describe a pack;
  `unindexed` describes a term in a valid pack.
- **Never zero.** A term absent from a pack's vocabulary is never answered as
  zero rows for the pack's objects. The vocabulary is chosen by block
  frequency under a cap, so absence says nothing about rows.
- **One partition.** The snapshot is still partitioned once per statement.
  For a count over one term, each object comes out covered, uncovered for the
  term, or uncovered. Rows from the index and rows from the scan are summed,
  and no block is answered by both.
- **The count shortcut.** It applies to a `count(*)` whose filter is
  `has_word` of one single-token word, alone or with a range on `ts`. The
  `ts` range is applied as the statement's window, and the count comes from
  the index for blocks wholly inside it. The index has no row sets, so
  decision 4's last bullet always takes its second branch: AND, overlapping
  OR, minimum-should-match, phrases and window-edge blocks are verified
  against bodies.
- **Unchanged.** The pending-erasure rule, the cost of all-or-nothing
  validity, the `overlapping` rule, and the objects that are uncovered by
  construction.

Measured basis (#5165 comment 7722863220): on the kept 1B tenant `error`
passes the 1/16 test in 6 of 8 compaction outputs. In the other two it is in
639 of 52,404 blocks and 106 of 10,867. One statement therefore mixes outputs
that are covered for `error` with outputs that are not, in one snapshot.
Answering the two as zero would drop the rows of 745 blocks that hold `error`
(derived: 639 + 106).

One more variant of the worked example. `K` is valid, lists `P`, and does not
hold `error` in its vocabulary. `E` is pending, as in the first row.

| variant | what the snapshot serves | path | rows counted |
|---|---|---|---|
| `K` valid, `error` not in its vocabulary | `P`, `L` | `P` uncovered for `error`, reason `unindexed`; scanned through its blooms; `E` filters `r2`; `L` scanned | 2 + 1 = **3** |

The worked example's last row (no erasure pending, `K` counts `b0` 2 and
`b5` 1 with zero body reads on `P`) holds only when `K` holds `error`.
Otherwise `P` is scanned and the answer is the same 4.

## Amendment (ADR-5255, 2026-12-16): the count index's format decisions

<!-- amendment-applies: sections="3. The term pack: direction fixed, format undecided (not authorized)|4. The query contract any index must keep (authorized as a contract)" pointer="ADR-5255 format amendment" -->

ADR-5255 (Accepted 2026-12-16) is the follow-up format ADR that decision 3
and the ADR-5165 direction amendment call for. It resolves decision 3's
frozen boundaries and changes three things in decisions 3 and 4.

- **Decision 3, the carrier.** The publishing record names the index
  (`CompactionRecord` field 12 at version 3, `RewriteRecord` field 12 at
  version 2). The folded reference goes in the `.csnap` part header, not in
  a HEAD part field, so no HEAD version is raised. A HEAD field would be
  read by every resolve and would need HEAD version 3, which ADR-0118
  claims. The key is under a new `cidx/` prefix, not under `l1/`. The
  `sys/compat` family is `didx`, for a derived-index container that `.kidx`
  and `.npost` may later join under their own ADRs.
- **Decision 3, `repack`.** ADR-5255 provides no rebuild and no index-only
  repack. An immutable record cannot gain a reference, and the existing
  force-2 re-encode cannot rebuild an index (ADR-5255 decision 8). An
  output without a valid index scans until retention or a rewrite run for
  another reason replaces it. The owner accepted that loss on 2026-12-16,
  and a rebuild and repack ADR is on the backlog after S3.
- **Decision 4, validity, narrowed.** An index is valid only when the set
  of L1 objects the snapshot serves for its (shard, ingest hour) equals the
  set it lists. A served object it does not list makes it `stale`. That
  replaces "it is not a reason to reject the pack" for this index.
- **Decision 4, pending erasure.** The refusal is stated on event-time
  bounds: an output is refused when a listed `.dreq` satisfies
  `bucket_may_overlap` for its live event-time bounds, which is the
  rewrite's own bucket selection. "Every shard-hour its window overlaps"
  reads that way for this index, because an erasure window is on event
  time.

Refs: #5255

## Amendment (2026-12-25, #5070): receipt digests are keyed from the audit token key

<!-- amendment-applies: none reason="decision 8 stands as written; this records where the digest keys come from" -->

The result digest, the statement fingerprint and the erasure digest of
decision 8 are keyed with subkeys of the audit token key. No new secret is
configured. The BLAKE3 derive-key contexts are
`ravel audit receipt result digest v1`, `ravel audit receipt fingerprint v1`
and `ravel audit receipt erasure digest v1`; each subkey is then keyed by the
tenant hash. The key id on the record uses `ravel audit receipt key id v1`.
The keys resolve whatever `--audit-text` says. A `plaintext` process with no
usable key starts and records `no_key`. There is no unkeyed fallback, because
a plain hash of a small result can be recovered by guessing. The keying does
not stop the tenant: a principal that can run SQL and read its own `audit`
table can confirm a guessed result against an old record, a value erased since
included, for the query-audit retention (90 days by default), because an
erasure does not rewrite past audit records.

## Amendment (2026-12-26, #5070): alert evaluation writes an audit record of its own

<!-- amendment-applies: sections="8. Receipts, first part (authorized)" pointer="alert evaluation record amendment" -->

Decision 8 lists alert evaluation among the surfaces that add attributes to
"their existing audit record", and says that audit modes and `required`
semantics are unchanged. Alert evaluation had no audit record: the evaluator
called the engine and the SQL executor directly. Decision 8 is corrected for
that one surface.

- **A new record.** Each rule query that the evaluator runs submits one
  `kind=query` record with the receipt of decision 8, one for each rule
  evaluation. `query.language` is `alert:promql` or `alert:sql`, `query.id` is
  the rule id, and there is no subject.
- **`required` now covers alerting.** The evaluator waits for the record
  before it tests the condition (the one-wait amendment below moves the wait).
  Under `--audit-mode required` a record that
  did not become durable refuses the rule for that tick. It writes no
  transition, keeps the state of its alerts, and runs again on the next tick.
  Alerting therefore fails closed on the audit plane: while audit records
  cannot be written, the tenant's alerts neither fire nor resolve. Before this
  change an audit failure did not reach alerting. Under `best-effort` the
  failure is counted and the rule is evaluated. Under `off` there is no record
  and no wait.
- **The cost is tick time.** The rules of a tenant wait one after another
  (changed by the one-wait amendment below), and the evaluator has no timeout of its own on the wait. The pipeline bounds the
  write of one tenant's batch at 30 seconds, so a slow store can make a tick
  outlive the alert lease. `docs/guides/alerting.md`, "Time that the query
  audit adds", has the figures.

The other surfaces, and the audit modes on them, stand as decision 8 has them.
The record's shape is in the #5070 amendment of ADR-1101.

## Amendment (2026-12-28, #5534): an alert tick waits once for its audit records

<!-- amendment-applies: sections="Amendment (2026-12-26, #5070): alert evaluation writes an audit record of its own" pointer="one-wait amendment" -->
<!-- amendment-supersedes: phrase="before it tests the condition" pointer="one-wait amendment" -->
<!-- amendment-supersedes: phrase="wait one after another" pointer="one-wait amendment" -->

The #5070 amendment had the evaluator wait for each rule's record in turn. A
tick then grew by one audit write for each rule, which on a slow store is long
enough to outlive the alert lease (#5534). This amendment changes when the
evaluator waits. What a record holds, one record for each rule evaluation, and
what `required` and `best-effort` do with a failed write all stand.

- **One wait.** With the audit on, the evaluator submits each rule's record
  when that rule's query ends, tests the condition, and runs the next rule's
  query. After the last query it waits once for every record of the tick, and
  only then writes the transitions of any rule, in rule order. A rule whose
  record was refused under `required` writes none and keeps the state of its
  alerts, as before.
- **Shared writes.** Records queued together share a write, so one failed
  write refuses each rule whose record it held. The other rules of the tick
  are evaluated.
- **A long tick writes nothing.** Transitions now come after every query. A
  tick whose queries and wait outlast the publish lifetime writes no
  transition for any rule, where the earlier rules used to write theirs
  before the tick was abandoned. A rule not yet queried, or with a transition
  to write, fails with the abandoned-tick error and runs again on the next
  tick; a rule that was queried and has no transition to write counts as
  evaluated.
- **`off` is unchanged.** With no record there is no wait, and each rule
  writes its transitions before the next rule's query runs.

Measured on a paused clock over a store whose PUT takes 1 second, the wait of
a tick under `required` went from 200 seconds to about 2 at 100 rules, and
from over 600 seconds to about 8 at 1,000 (issue #5534, comment 8133665233).
`docs/guides/alerting.md`, "Time that the query audit adds", has the figures
for a healthy store.

## Amendment (2026-12-30, #5723): the ADR-0118 rollup tier is scheduled

<!-- amendment-applies: sections="9. Compaction keep-up and metrics are measured, not decided, here|Rejected alternatives" pointer="rollup build amendment" -->

Decision 9 says ADR-0118 rollups stay unbuilt until catalog decode and
routing are fixed and a live trigger fires on an exact, useful query
shape, and "Rejected alternatives" rejects exact rollups now. The owner
scheduled the tier on 2026-12-30 as epic #5723, without that trigger and
before MetricsBench Run B (#4821) has a readout. ADR-0118's amendment of
the same date records the decision and what it costs.

The two reasons given here are unchanged as facts. The measured metrics
cost is serial catalog decode. And the tier serves none of MetricsBench's
three long-range statements (`benchmarks/metrics/metrics.corpus.json`):
`mb_long_range_7d_avg` uses `avg_over_time` and
`mb_long_range_predict_linear` uses `predict_linear`, both RAW ONLY in
the matrix, and `mb_long_range_subquery_max` takes a subquery as its
range argument, which reads raw. The rest of decision 9 stands: Run B, the decode
profile (M0) and the postings comparison (M2) are still owed.

Refs: #5723, #118
