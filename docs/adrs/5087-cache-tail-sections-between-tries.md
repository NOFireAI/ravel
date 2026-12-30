# ADR-5087: Cache data-object tail sections between tries, and state the searchbench cache policy by content

Status: Accepted (2026-12-13). Epic #5087, from the research report on #5085
(step S10; `research/searchbench-1b-next-steps.md` at `ab813f78b` on
`refs/heads/task/ba26e9bd-290f-478e-93b8-d169deab7754/result`, not on main). The number is the epic issue number. This ADR changes no
persistent format and no query answer. It adds an admission scope to the
query read cache, turns it on in the searchbench adapter, and amends
ADR-4991 decision 3.

Amends: ADR-4991 (decision 3)
Amended-by: ADR-5173

## Context

ADR-4991 decision 3 is titled "data off, metadata on". It gives as its
reason that the published method "kept split metadata and marks and dropped
data caches" (docs/adrs/4991-searchbench-on-s3.md:104-108). It fixes the
policy as two flag values, `--cache-max-bytes 0 --decoded-cache-max-bytes 0`.

In Ravel a data object's tail sections are cached in only one place: the
same read cache that holds its BLOCKS bytes. The tail sections are the
trailer, footer, FIELD_DIR, PAGE_DIR, SKIP_IDX, STREAM_DIR, BLOOM, POSTINGS
and KEY_IDX. So the two flag values drop more than their title says: every
hot try re-reads the tail of every object it plans from.

Stage 0 measured this on the kept `otel_logs_1b` tenant
(#5087#issuecomment-7678470751). The run was `s0-20261213T184437Z`, at main
`852220c9f`, on an m8gd.4xlarge reading S3 Standard in us-east-1. The tenant
held 395 L1 objects and 13.614 GB, and its footprint was identical before
and after the session.

| statement | caches | cold s | hot s (two tries) | plan wire bytes, cold / hot |
|---|---|---|---|---|
| Q77 | off | 0.79 | 0.73, 0.68 | 0.442 / 0.442 GB, 563 GETs each |
| Q77 | 32 GiB read cache | 0.49 | 0.23, 0.19 | 0.366 GB / 0 |
| Q01 | off | 7.20 | 6.96, 7.09 | 0.442 / 0.442 GB |
| Q01 | 32 GiB read cache | 6.22 | 3.96, 3.89 | 0.366 GB / 0 |
| Q81 | off | 8.19 | 7.76, 7.73 | 12.913 / 12.913 GB (whole objects) |
| Q81 | 32 GiB read cache | 9.13 | 0.21, 0.16 | 12.838 GB / 0 |

Four facts follow from the table.

1. A statement that plans from tails, with almost no scan, spends about
   0.5 s of its hot try re-fetching them. Q77 hot is 0.70 s with caches off
   (mean of 0.73 and 0.68) and 0.21 s with tails in memory. The research
   report assumed 0.30 s.
2. The tails are small: 0.398 GB for the tenant (BLOOM 387.4 MB, PAGE_DIR
   7.9 MB, SKIP_IDX 3.0 MB, the rest under 0.2 MB), from `ravel-cli rlog
   footprint`. A 1 GiB tier holds all of them.
3. Q81's hot try falls from 7.7 s to 0.2 s with the read cache on. Its plan
   reads every object whole, so a hot try served from that cache was served
   row data. That is the leak ADR-4991's check exists to catch, and it must
   keep catching it.
4. With the cache on, even the cold try is faster (Q77 0.79 to 0.49 s, Q01
   7.20 to 6.22 s), though it starts from an empty cache after a restart.
   Most of that is not tail sections:

   | phase | cache hits | bytes served from cache |
   |---|---|---|
   | Q01's plan | 288 | 75 MB |
   | Q01's scan | 4,437 | 3.75 GB |

   The scan's wire bytes fell from 9.18 to 5.49 GB, while its total bytes
   (wire plus cache) stayed at 9.24 GB. So with caches off, Q01's scan
   fetches about 3.7 GB of BLOCKS twice inside one statement. A tail-only
   tier does not remove that; it is filed separately as a cold-path finding.
   The tail tier keeps only the plan's share of the within-statement reuse
   (Q01's plan GETs 563 to 275).

On #5058 the hot geomean over the 57-statement common set is 7.018 s, and
the cold geomean 7.275 s. Both are on the judge's basis: hot is the faster
of tries 2 and 3, and both are medians over 3 rounds. The hot try is 0.965
of the cold one, because nothing the cold try fetched is kept.

## Decision

### 1. A tail-only admission scope for the read cache

ravel-server gains `--cache-admit <all|tail>`, with default `all` (today's
behaviour). With `tail`, the query read cache admits only extents outside
the BLOCKS section of a log data object: the suffix probe, the trailer,
FOOTER, FIELD_DIR, PAGE_DIR, SKIP_IDX, STREAM_DIR, BLOOM, POSTINGS and
KEY_IDX. It never admits a BLOCKS range, a whole-object read, or the
per-block entries a whole-object read would otherwise admit. A lookup under
`tail` behaves as today: a cache hit serves the bytes, a miss fetches them.
`--cache-max-bytes` still bounds the cache. (The suffix-probe amendment
below states how the probe and combined reads are classed as shipped.)

`--cache-admit tail` with `--cache-max-bytes 0` is refused at startup,
because it would cache nothing and the operator plainly meant something
else.

```mermaid
flowchart LR
  Q[statement] --> P[plan: probe, footer, directories, BLOOM]
  P -->|tail extents| C{read cache<br/>--cache-admit tail}
  C -->|hit| P
  C -->|miss| S3[(S3)]
  Q --> SC[scan: BLOCKS ranges]
  SC -->|never admitted| S3
  W[whole-object plan read] -->|never admitted| S3
```

### 2. The searchbench adapter turns the scope on

`benchmarks/searchbench/ravel/start` runs the server with `--cache-max-bytes
1073741824 --cache-admit tail --decoded-cache-max-bytes 0`. The 1 GiB figure
is 2.7 times the tenant's measured 0.398 GB of tails. The start script
stamps the resolved cache settings into the run's evidence, as it does
today.

### 3. ADR-4991 decision 3 states the policy by content

A dated amendment to ADR-4991 replaces the flag values as the definition of
the policy:

- **Data caches stay off.** No BLOCKS byte, no whole-object read and no
  decoded block is served from a cache across tries.
- **Metadata caches stay on.** The catalog cache and the tail sections of
  data objects are cached.

The amendment keeps "data off, metadata on" as the title, and makes the
flags its implementation.

### 4. The leak check keeps its purpose, on the bytes it is about

The judge's hot-cache leak check changes in three ways. The last two need
plan wire bytes split into tail-section, whole-object and bridged-gap
bytes. ADR-5060 decision 2 item 1 asks for that split under #5057, and
#5064 is the task that delivers it: its item 1, "Attribute plan bytes", is
titled as covering #5057. So this decision lands after #5064 has merged
and the split's fields are in the statement stats. T2 checks that those
fields exist before it builds on them.

- **A hot try is a leak when its data bytes are more than 10% below its
  cold try's.** Data bytes are the `s3GetWireBytes` of the scan, probe,
  keyIndex and fetch phases, plus the plan phase's whole-object and
  bridged-gap bytes. The plan phase is not exempted wholesale: Q81's
  whole-object plan read is data, and a hot Q81 served from a cache must
  still fail.
- **Tail-section bytes are exempt.**
- **A new assertion proves the cache works.** A run fails if the hot tries'
  tail-section bytes over the common set exceed 5% of the cold tries'.
  Otherwise a run could claim the cached figure without being served from
  the cache.

The `resolve` exemption and the LIMIT-without-ORDER-BY exemption stay as
ADR-4991 states them.

The probe phase's tail-section bytes and the keyIndex phase's bytes are
exempt too, and the tail-cache assertion is judged per phase (see the
keyIndex and per-phase ratio amendment below).

The scan phase's bytes are left out of the comparison for a `ts`-ordered
TopK that skipped units before their fetch, and only for it (see the
threshold-scan text below).

### 5. Reuse inside one statement is not a leak

A cold try starts from an empty cache after a server restart. Within that
statement, a tail extent fetched once may serve a later read of the same
extent. The cold figure includes that, and it is not a cross-try leak.

## Rejected alternatives

- **Turn the data cache on (`--cache-max-bytes` large, admit everything).**
  This makes the hot figure a different measurement, not a better one. Q81
  hot falls from 7.7 s to 0.2 s because 12.9 GB of objects are served from
  memory. It contradicts the published method ADR-4991 matched, and it
  removes the leak check's meaning.
- **A separate metadata cache type, beside the read cache.** It would
  duplicate the read cache's keying, budget and accounting, and still need
  the same admission rule. One cache with an admission scope keeps one
  ledger.
- **Exempt the whole plan phase from the leak check.** The plan phase also
  carries the whole-object fallback (Q81, Q76, Q80 and Q73 today), so a
  wholesale exemption would pass exactly the hot try the check exists to
  fail.
- **Keep the flags and accept the hot figure.** The hot try then measures a
  second cold fetch of 0.4 GB of tails per statement, which is not what
  ADR-4991's title says the method keeps. The figure is honest but
  mislabelled.

## Consequences

Every figure below is on `otel_logs_1b` with the judge's definitions. Each
is predicted until the T4 re-measure.

| figure | today | predicted band | source |
|---|---|---|---|
| hot geomean, 57 common, against #5058 | 7.018 s | 5.9 to 6.5 s, predicted (point 6.13 s); T4 runs on a main that also has #5064, #5067 and epic #5086 (whose key index changes which statements plan from tails), so T4's band is re-registered against the then-current baseline before it runs | #5058 round JSON (comment 7662523530); 35 statements that plan from tails each lose 0.49 s of hot time, floored at 0.15 s. The 0.49 s is measured on Q77 alone (0.70 to 0.21 s), with the read cache admitting everything (stage 0 C2, comment 7678470751), and Q77's scan is 5 to 22 MB, so the saving is its tails |
| cold geomean, 57 common | 7.275 s | 6.8 to 7.35 s, predicted (at most a small gain from tail reuse inside a cold try) | stage 0, comment 7678470751: Q01's plan served 75 MB of tails from the cache inside the cold try; the scan's 3.75 GB of within-statement BLOCKS reuse is outside the tail scope |
| hot over cold | 0.965 | 0.80 to 0.96, predicted | predicted, the quotient of the two rows above (5.9 / 7.35 to 6.5 / 6.8) |
| Q77 hot | 0.68 s | 0.15 to 0.30 s, predicted | stage 0 C2, comment 7678470751: 0.23 and 0.19 s with a 32 GiB cache |
| Q81 hot, on a tenant loaded without the `service.name` key index | 7.73 s | 7.3 to 8.3 s, predicted (unchanged: whole-object plan reads are not admitted) | stage 0 C1, comment 7678470751, caches off |
| Q81 hot, on a tenant loaded with the key index (ADR-5086 decision 2) | 7.73 s | 0.15 to 0.6 s, predicted: the plan reads KEY_IDX and tail sections, which the tier admits | predicted; stage 0 A6, #5086 comment 7679527316: 0.24 s cold on 100M |
| hot tail-section bytes over the common set | equal to cold | at most 5% of cold, predicted | predicted, from decision 4 |
| hot cache leaks | 0 | 0, predicted | predicted; ADR-4991 decision 3 as this ADR states it |
| server RSS growth from the tier | 0 | at most 1.1 GB, predicted | 0.398 GB of tails, `rlog footprint`, measured 2026-12-13 |

The 35 statements are the common-set `has_word` statements, less three
groups:
- Q09, which plans nothing;
- the mixed shapes Q31, Q66, Q68, Q69 and Q72, which read whole objects
  until #5064 lands;
- Q76 and Q80, which pair `has_word` with a `service.name` equality and
  read whole objects until epic #5086's key index (stage 0 A2 measured
  Q76's 12.913 GB plan on both tries).

Adding the five once #5064 is in gives 6.11 s at the same 0.49 s saving.
Adding Q73, Q76, Q80 and Q81 as well, once #5086 is in, gives 6.09 s,
counting the tier's saving only.

**Interaction with epic #5086.** ADR-5086 decision 2 makes the adapter
declare a `service.name` key index before the load. Q73, Q76, Q80 and Q81
then plan from KEY_IDX and tail sections instead of whole objects, so they
join the statements this tier serves on the hot try, and the mixed shapes
are pruned by the key index as well. #5086's re-measure (its T5) runs
first, or in the same run as this epic's T4. Either way, the hot-geomean
and Q81 bands here are re-registered from that run's measured state before
T4 is judged. The whole-object leak case is still exercised by T2's
`kit.test.sh` fixtures, which do not depend on how a tenant was loaded.

The saving per statement is fixed while scan costs fall. So the tier is
worth more after the epics that cut scan time: the research report predicts
0.91 s hot against 1.13 s once the token index lands.

## Task decomposition

| ID | Title | Crates | Acceptance test | Risk | Deps |
|---|---|---|---|---|---|
| T1 | `--cache-admit tail`: the read cache admits tail extents only | ravel-server (config.rs, store.rs), ravel-query (log_fetcher.rs admission points) | `ravel-server` test `cache_admit_tail_serves_tails_and_never_blocks` through the shipping SQL logs scan: a second statement's plan tail bytes come from the cache, its BLOCKS bytes and whole-object reads come from the store, and the cache holds no BLOCKS key; plus `cache_admit_tail_with_zero_bytes_is_refused` | medium | #5064 merged (shares log_fetcher.rs) |
| T2 | Leak check on data bytes; tail-cache assertion | benchmarks/searchbench/kit (judge, prereg.toml, kit.test.sh) | `kit.test.sh` cases: a hot Q81-shaped try served whole objects from a cache fails; a hot try with zero tail bytes and equal data bytes passes; a run whose hot tail bytes exceed 5% of cold fails | low | #5064 merged, which delivers #5057's plan-byte split; the task refuses to start if the split's fields are absent from the statement stats |
| T3 | Adapter flags and the ADR-4991 amendment | benchmarks/searchbench/ravel (start, README.md), docs/adrs/4991-searchbench-on-s3.md | `searchbench.test.sh` check that `start` passes `--cache-admit tail` with a non-zero `--cache-max-bytes`; `check-amendment-integrity.sh` passes | low | T1 |
| T4 | Re-measure: the full 1B kit run | operator, AWS | the Consequences bands, judged | low | T1, T2, T3 |

T1 is the reachability task: its test drives the scope through the server's
SQL logs scan as built by `build_cache`, not a unit-level cache.

## Amendment (2026-12-14): the suffix-probe amendment, admission by byte range as T1 shipped

<!-- amendment-applies: sections="1. A tail-only admission scope for the read cache" pointer="suffix-probe amendment" -->

Decision 1 lists the suffix probe among the extents `tail` admits. As
shipped in #5117 (T1), admission is decided by byte range against the
object's BLOCKS section, not by which read or section kind fetched the
bytes:

- **The suffix probe**, and a footer chase, is admitted only when its byte
  range shares no byte with BLOCKS, as the footer that same read returned
  locates BLOCKS. An object whose tail sections are shorter than the probe
  window therefore gets no tail caching: each statement that probes it
  fetches the probe again (issue #5115). The probe window is sized per
  object and is never smaller than 128 KiB (`LOG_SUFFIX_FLOOR_BYTES`,
  crates/ravel-query/src/log_fetcher.rs). On the kept `otel_logs_1b`
  tenant, 56 of its 395 objects have tails under 128 KiB, from the stage 0
  `ravel-cli rlog footprint` (issue #5115), so at least those 56 get no
  tail caching.
- **Whole-section and coalesced reads** are classed by their byte range
  against BLOCKS. A read that spans any BLOCKS byte is not admitted, and a
  malformed footer whose section overlaps BLOCKS admits nothing from it.
- **Refusal.** `--cache-admit tail` is refused at startup whenever the read
  cache size resolves to 0, which includes `--mode gateway` with no
  `--cache-max-bytes`, not only an explicit `--cache-max-bytes 0`. It is
  also refused with `--disable-cache`.

The Consequences bands are unchanged by this amendment. They stay predicted
until T4, which re-registers them against the measured state before it
runs.

## Amendment (2026-12-14): the keyIndex and per-phase ratio amendment, keyIndex bytes exempt and the tail-cache ratio judged per phase

<!-- amendment-applies: sections="4. The leak check keeps its purpose, on the bytes it is about" pointer="keyIndex and per-phase ratio amendment" -->

Issue #5132. Decision 4 counts the scan, probe, keyIndex and fetch phases as
data and asserts one tail-cache ratio over the common set. As the judge
ships after #5121 and #5132, three things change.

- **The keyIndex phase's bytes are exempt.** The keyIndex phase reads an
  object's KEY_IDX section (its prefix and at most one bucket per arm), a
  tail section by decision 1's list, and, on the SQL logs scan's tier-2
  route, ranges of the catalog's immutable key-index leaves. Neither holds a
  row, and both are read through the query read cache when one is set.
  Since #5096 the searchbench adapter declares a `service.name` key index
  before the load, so Q73, Q76, Q80 and Q81 read KEY_IDX in the keyIndex
  phase, and issue #5132 reports their other data bytes as small: counted
  as data, a hot try served those bytes from the tail cache would read as a
  leak. The adapter writes the phase's
  `s3GetWireBytes` as `keyIndexS3GetWireBytes` on each stats line, and the
  judge subtracts them from data bytes as it subtracts the plan and probe
  phases' tail-section bytes (the probe's since #5121). Data bytes are
  therefore a try's S3 wire bytes less its resolve, plan tail-section,
  probe tail-section and keyIndex bytes.
- **The tail-cache ratio is judged per phase.** Pooled, a large phase the
  cache served dilutes a small one it did not: a plan phase that reads
  300,000 bytes cold and 300,000 on every hot try, beside a probe phase
  that reads 6,000,000 cold and 0 hot, pools to 0.048 and passes the 5%
  bound. The judge reports `hot_tail_section_ratio_plan`,
  `hot_tail_section_ratio_probe` and `hot_tail_section_ratio_keyindex`, each
  bounded at 5% on a 1B run. A phase whose cold and hot sums are both 0 is
  not applicable, neither a pass nor a failure; a phase whose cold sum is 0
  while its hot sum is not fails as not computable, since the hot tries read
  tail bytes the cold tries did not; a run where every phase's cold sum is 0
  fails as not computable. The pooled ratio is printed as a report line and is
  never judged.
- **The known remaining gaps.** Issue #5133 tracks tail sections the judge
  still counts as data: the fetch phase's tail reads and a suffix probe the
  scan issues. While a hot try reads no more of those bytes than
  `leak_ratio` of its cold try's, which holds when the cache serves them,
  they can only over-flag a leak, never hide one. A gap read live on every
  try, such as a suffix probe that shares a byte with BLOCKS and so is not
  admitted (the suffix-probe amendment above, issue #5115), adds the same
  bytes to both tries and dilutes the drop instead. A LEAK on a TopK or
  late-materialization statement is inspected per phase before it is
  believed.

The Consequences row for hot tail-section bytes now holds per phase. Every
band stays predicted until T4.

## Amendment (2026-12-16): the threshold-scan text, a TopK that skips units is compared without its scan bytes

<!-- amendment-applies: sections="4. The leak check keeps its purpose, on the bytes it is about" pointer="threshold-scan text" -->

ADR-5173, "Changes to other ADRs", applied by its task T5 (issue #5173).
Decision 4 counts the scan phase's `s3GetWireBytes` as data on every
statement. For one kind of statement that no longer says anything about a
cache.

A `ts`-ordered TopK that skips units before their fetch (ADR-5173)
reads a number of units that depends on how its partitions interleave
before the bound tightens: between `n` and `n + 2 x P`. Its scan bytes
therefore differ between tries with no cache involved; for Q73 (`n` =
88, `P` = 32) two honest tries can stand at 88 / 152 = 0.58, under the
check's 0.9. When a statement's stats line reports
`segmentsSkippedByThreshold` or `blocksSkippedBeforeFetch` above 0 on
either try being compared, so that a skipped unit of any kind counts,
an unplanned whole object included,
`judge` leaves the scan entry's `s3GetWireBytes` out of both tries'
data bytes, and nothing else. The plan phase's whole-object and
bridged-gap bytes and the fetch phase's bytes stay in the comparison
as this decision states them, so the plan phase is still not exempted
wholesale and neither is the statement. Such a statement is not
counted in `leak_unchecked`. It is counted in `leak_scan_exempt`, with
a 1B band of [0, 24]: Q68 to Q75 over 3 rounds. The key is the stats
line and not the SQL text, so a statement that stops skipping units
returns to the full check on its own. The caches are configured per
server, so a scan-phase leak would still show on the statements the
check covers in full.

As the judge ships it:

- The adapter writes the scan entry's `s3GetWireBytes` on each stats line as
  `scanS3GetWireBytes`, and the two counters under their own names, each
  only when the response carries it.
- The exemption is decided per pair of compared tries. A hot try whose own
  line and whose cold try's line both report no skipped unit gets the full
  check, even when another try of the same statement skipped some.
- The probe phase's tail-section bytes are counted inside the scan entry's
  `s3GetWireBytes` and are already exempt (the keyIndex and per-phase ratio
  amendment above), so the judge takes them off once: the bytes this text
  leaves out are `scanS3GetWireBytes` less `probeTailSectionWireBytes`.
- A compared line that reports a skipped unit and carries no
  `scanS3GetWireBytes`, or one below its probe tail-section bytes, is an
  error. A missing figure is not 0.
- `leak_scan_exempt` counts one per statement per round, as `leak_unchecked`
  does.

The band is predicted until ADR-5173's T6 re-measures.
