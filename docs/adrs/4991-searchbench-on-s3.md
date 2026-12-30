# ADR-4991: run the searchbench log-search benchmark against Ravel on AWS S3

Status: Accepted (2026-12-08). Epic #4991. The number is the epic issue
number. This ADR changes no format and no production code path. It adds a
benchmark adapter and a launch kit under `benchmarks/`.

Amends: none
Amended-by: ADR-5087, ADR-5171, ADR-5173

## Context

searchbench (https://github.com/quickwit-oss/searchbench, Apache-2.0,
pinned here at `1c980fe76da9`) is a log-search benchmark with a
ClickBench-shaped driver. Each engine supplies seven required scripts
(`install`, `start`, `stop`, `check`, `load`, `query`, `data-size`), the
optional `version` and `load-cpu-usage`, and a `queries.sql` holding 92
tagged statements. The shared `lib/benchmark.sh` does the rest:
it loads, then runs every statement three times, and writes one result JSON
per engine.

The workload:

- **Corpus:** `otel_logs_1b`, one Parquet file
  (`https://public-pme.s3.eu-west-3.amazonaws.com/text_bench/part_000.parquet`,
  40,991,166,725 bytes). It holds 1,000,000,000 rows in 1,624 row groups,
  timestamps 2025-09-23 00:00:00 to 00:29:24 UTC.
- **Schema:** read from the footer on 2026-12-08:
  - `Timestamp` `timestamp[ns, UTC]`;
  - `TraceId` and `SpanId` hex `string`, with TraceId empty on 449,065 of the
    614,400 rows of row group 0;
  - `TraceFlags` and `SeverityNumber` `uint8`;
  - `SeverityText`, `ServiceName`, `Body` and `ScopeName` `string`
    (plain Utf8, not Utf8View);
  - `ResourceAttributes`, `ScopeAttributes` and `LogAttributes` as
    `map<string,string>`.

  The longest body in row group 0 is 1,350 bytes.
- **Queries:** 92. Q01-Q32 count matches on `Body`: token, AND, OR, phrase,
  regexp, prefix, fuzzy, substring, negation and time window. Q33-Q53 are
  BM25 top-k. Q54-Q67 group by severity, scope or minute. Q68-Q83 are
  "recent" (newest-first or unordered, `LIMIT 100`). Q84-Q92 are self-joins
  on trace id.
- **Method of the published S3 run set** (`runs/hippo-20261105`):
  - one AWS m8gd.4xlarge (16 Graviton4 vCPU, 64 GiB, local NVMe) in
    us-east-1, data on S3 Standard in the same region;
  - three tries per query: a cold try after an engine restart and an OS
    page-cache drop, then two hot tries;
  - a 60 s cap, with result caches and data caches off and metadata caches
    on;
  - timing is the client round trip;
  - the headline figure is the geomean over the 57 queries every compared
    engine answers. Load time and data size are reported separately.

What Ravel offers today (research at `52c2b32e4`):

- **Ingest:** `ravel-cli load --parquet --signal logs --mapping` writes
  through the OTLP router in process (docs/guides/ingest.md:737-762). It
  ignores map columns on a logs load, refuses Utf8View, and stops the whole
  load at the first body over 65,536 bytes.
- **Query:** SQL on `POST /api/v1/sql`, table `logs`. Every request must
  carry `start` and `end`, or the server reads only the last hour
  (docs/reference/http-api.md:374).
- **Text search:**
  - `has_word(body, 'lit')` is a case-insensitive token or phrase match on
    the RLOG tokenizer (docs/log-segment-format.md:1768-1800). The server
    pushes it to the per-block body bloom only as a top-level AND conjunct
    (crates/ravel-sql/src/logs_pushdown.rs:604-635). The scan still
    fetches every object in the window (crates/ravel-bench/src/fulltext_sidecar.rs:26-30).
  - The server does not push down OR, NOT, `regexp_like` or `LIKE` on
    `body`.
  - There is no body postings list, no BM25
    (docs/adrs/0049-rlog-postings.md:148-150), and no function that splits
    a body into tokens.
- **Cost reporting:** every SQL response carries `stats.phases[]` with
  `s3GetRequests` and `s3GetWireBytes` (wire bytes of GETs) per phase
  (crates/ravel-sql/src/stats_json.rs:39-60).
- **Caches:** `--cache-max-bytes 0` builds no fetcher cache of data-object
  bytes. `--decoded-cache-max-bytes` defaults to 0. The catalog byte cache
  holds metadata and stays on (docs/reference/ravel-server-flags.md:61-71).
- **Credentials:** `--store s3 --s3-auth instance-role` takes credentials
  from EC2 instance metadata (ADR-0106).

The ClickBench kit (`benchmarks/clickbench/kit`) launches EC2 boxes, builds
Ravel at a pinned SHA on the box and self-terminates. It runs its store on
loopback RustFS, though, and drives its own corpus format, so it does not
run this benchmark as published.

## Decision

1. **The upstream driver runs, not a re-implementation.** The kit clones
   searchbench at the pinned commit, copies in a Ravel adapter, and runs
   `lib/benchmark.sh` unchanged. Tries, cold handling, the 60 s cap,
   timing and the result JSON are then the same code that produced the
   published columns. The adapter lives in this repository at
   `benchmarks/searchbench/ravel/`, laid out so it can be copied into a
   searchbench checkout as `ravel/` with no edits.

2. **Same box, same region, same store class.** One m8gd.4xlarge
   (aarch64) in us-east-1:
   - `ravel-server --store s3 --s3-auth instance-role` on a bucket in
     us-east-1 (S3 Standard);
   - AWS account: the `nf-sandbox` profile (owner decision, 2026-12-08:
     "run it on aws in the same s3 region");
   - Ravel is built on the box from one pinned `main` SHA:
     `ravel-server --features sql` and `ravel-cli`, release profile.

3. **Caches: data off, metadata on.** The server runs with
   `--cache-max-bytes 0` and `--decoded-cache-max-bytes 0` (the tail-cache
   amendment below states this policy by content and replaces these flags), no
   `--cache-dir`, and the catalog cache at its default. That matches the
   published S3 columns, which kept split metadata and marks and dropped
   data caches. The adapter's `start` script stamps the resolved cache
   settings from the startup log into the run's evidence.

   The leak check leaves out the `resolve` phase only. That phase covers
   the catalog's commit-record GETs (crates/ravel-query/src/phase_accounting.rs:20-21).
   A cold try follows a restart and pays them, while a hot try is served
   them from the catalog cache by design. Every other phase reads data
   objects, and with both data caches off those bytes come from S3 on
   every try. That includes `plan`, which reads the object's footer,
   metadata and block index (phase_accounting.rs:22-23;
   crates/ravel-query/src/log_fetcher.rs:4807-4809). The check therefore
   sums `s3GetWireBytes` over `plan`, `probe`, `scan`, `keyIndex` and
   `fetch`. A hot try whose sum is more than 10% below its cold try's is
   flagged in the report as a cache leak, and it is not a valid hot
   figure. The judge leaves statements with a LIMIT and no ORDER BY out of
   this check (see the LIMIT leak-check amendment below). Since the
   tail-cache amendment below, `plan` tail-section bytes are served from the
   read cache on hot tries and the check counts data bytes only.

4. **The load runs until data is settled.**

   Before the driver starts, the kit runs a body-length pre-check over the
   `Body` column of the whole 1B corpus. It is outside the timed load,
   because no compared engine's load does this pass. The loader stops the
   whole load at the first body over 65,536 bytes
   (services/ravel-cli/src/load/logs.rs:2217-2221), with no flag to skip
   the row. The footer read covered only row group 0 of 1,624, and Parquet
   string statistics give a lexicographic maximum, not a length, so the
   pass has to read the column. Its result (over-cap count, longest
   length) and its duration are stamped in the run's evidence. If any body
   is over the cap, the box stops before the driver runs, and the run
   waits for an owner decision: dropping or truncating rows would change
   the corpus, and a loader change is its own ticket. The 1M and 100M
   smoke slices are prefixes of the same file, so the 1B pre-check covers
   them too.

   `./load` runs these steps, synchronously, so `lib/benchmark.sh`'s
   `load_time` covers all of them:
   1. `ravel-cli load` with a committed mapping:
      - `Timestamp` maps to ts, `Body` to body, the severity columns to
        severity, and `TraceId`/`SpanId` to the trace ids. An empty id
        becomes NULL.
      - `ServiceName` maps to resource attribute `service.name`.
      - `ScopeName` maps to a record attribute.
      - The three map columns are not loaded. No query reads them; the
        published lean mappings skipped them too.
   2. Compaction to settled.
   3. A fold with writers stopped.
   4. `typed-attr-column set --from-mapping` for `service.name` and the
      scope attribute.
   5. A server restart. A running server sees a new declaration only
      after a 60 s staleness horizon (docs/guides/query.md:1072-1076). The
      driver starts querying as soon as `./load` returns, so `./load`
      ends with `stop` and `start`, and `start` stamps the declaration the
      new process resolved.

   Then `SELECT count(*)` must answer exactly the rows the input files'
   Parquet footers declare (1,000,000,000 for the 1B corpus), or the run
   fails. `load-cpu-usage` reports the CPU of the Ravel processes. The
   client that reads the Parquet file runs inside `ravel-cli` and is
   counted: no separate client exists to exclude. `data-size` reports the
   tenant's bucket bytes.

5. **Every query carries an explicit window.** `start` is
   2025-09-23T00:00:00Z or earlier. `end` is one hour after the load
   finished, because historical rows are bucketed by load time
   (services/ravel-cli/src/main.rs:540-548). Statement time filters stay
   as written.

6. **Translation is literal where Ravel has the operator, and marked
   unsupported where it does not.** Nothing is approximated.
   - `hasToken`/`hasAllTokens`/`hasAnyTokens`/`matchPhrase` become
     `has_word` terms combined with AND/OR/NOT.
   - Token-level regexp, prefix, suffix and substring (Q16-Q21, Q25-Q27,
     Q58, Q74, Q82, Q87, Q92) become `regexp_like` on `body`. The pattern
     is anchored to the RLOG tokenizer's token boundaries: an explicit
     Unicode alphanumeric class, never `\b`. Regex word characters
     include `_` and the tokenizer splits on it, so `\bcharg` misses
     `x_charge`, which the tokenizer reads as the token `charge`.
   - `toStartOfMinute` becomes `date_trunc('minute', ts)`.
   - `TraceId != ''` becomes `trace_id IS NOT NULL`.
   - Unsupported: BM25 top-k Q33-Q53 (21), the fuzzy statements that need
     a per-token edit distance, Q22-Q24 and Q59 (4), and proximity Q13
     (1). That is 26 in all.

   The tokenizer differs from the published engines: Ravel's is
   case-insensitive and splits on non-alphanumerics. Hit counts may
   therefore differ from the published ones. The report shows them side
   by side and does not hide them.

7. **Correctness and cost are asserted, not printed.**
   - `./query` sets `SEARCHBENCH_ROWS` the way the driver defines hits:
     the count for count queries, the sum of group counts for GROUP BY,
     and rows returned for top-k and limit queries.
   - It appends each response's summed `s3GetRequests`, `s3GetWireBytes`
     and `segmentsPruned` to a stats log. That gives per-query cold and
     hot S3 GETs and bytes in the published `s3_requests.json` shape. (The
     GETs are store calls, and the log now also carries HTTP GET requests:
     see the store-calls amendment below.)
   - A `check-hits` step compares Ravel's per-query hits with reference
     answers taken from the pinned searchbench commit's published round
     logs. The operator supplies the reference as a local path, and the
     repository carries none (owner decision, 2026-12-08). `check-hits`
     writes the reference's file name and sha256 into the run's evidence,
     so a reader can tell which reference a run was judged against. Its
     own test uses a synthetic fixture. It fails
     the run on any statement whose ratio falls outside the band
     pre-registered on #4991. The band file names each statement with a
     known tokenizer difference.

8. **Scales run in order, each gating the next:** `otel_logs_1m` (adapter
   smoke, engine warm), `otel_logs_100m`, then `otel_logs_1b`. The 1B run
   is the result. The 1B query phase runs three rounds on one box, and
   each round is the driver's full three tries per statement. Figures are
   computed as the published set computed them
   (`runs/hippo-20261105/README.md`): per statement and per round, cold is
   try 1 and hot is the faster of tries 2 and 3. The statement's figure
   is the median of those across the three rounds. Two headline geomeans
   are reported, cold and hot, each over its own medians of the 57 common
   statements, as the published set reports "median cold / hot". A ratio
   against a published column pairs cold with cold and hot with hot,
   never across.

9. **Cost control.** The box self-terminates after uploading. The launch
   script refuses to start without a teardown path: it records the
   instance id and bucket prefix in the run's `in/`. The data bucket is
   deleted after the report is merged, as a confirm-first step.

```mermaid
flowchart LR
  subgraph laptop["operator machine"]
    L["searchbench kit launch.sh<br/>(nf-sandbox, us-east-1)"]
    F["fetch.sh + check-hits<br/>report on #4991"]
  end
  subgraph box["m8gd.4xlarge, us-east-1"]
    B["box/run.sh<br/>build ravel @SHA (aarch64)"]
    D["searchbench lib/benchmark.sh<br/>@1c980fe76da9 (unchanged)"]
    A["ravel adapter<br/>install/start/stop/check/load/query/data-size"]
    S["ravel-server --store s3<br/>--cache-max-bytes 0"]
    C["ravel-cli load / compact / fold"]
  end
  P[("public Parquet<br/>eu-west-3")]
  S3[("S3 Standard us-east-1<br/>tenant data")]
  R[("S3 run prefix<br/>in/ out/")]
  L -->|run.toml, adapter| R
  L -->|run-instances| B
  R --> B
  B --> D --> A
  A --> S
  A --> C
  P -->|download to NVMe| C
  C --> S3
  S <--> S3
  B -->|results, stats log, stamps| R
  R --> F
```

## Rejected alternatives

- **Run on the existing GKE cluster against GCS.** Lost because every
  published column ran on m8gd.4xlarge against S3 in us-east-1. Another
  box and another store would leave any ratio unattributable. The owner
  chose AWS on 2026-12-08.
- **Extend the ClickBench kit's `box/run.sh` with a searchbench mode.**
  Lost because that kit's statement loop, corpus format, RustFS store and
  band judging are its own driver. Running searchbench through it would
  re-implement the timing and try logic that decision 1 keeps upstream.
  The new kit reuses `kit/lib/kit.py` only where it fits: run.toml
  checks, launch and self-terminate.
- **Time queries in process with `sql_latency_bench`.** Lost because it
  measures in process, not the client round trip
  (crates/ravel-bench/src/bin/sql_latency_bench.rs). It would also not
  produce the driver's result JSON.
- **Load over OTLP HTTP from a separate client.** Lost because
  `ravel-cli load` is Ravel's bulk path, the same role as the published
  server-side Parquet `INSERT`. An extra client would add a conversion
  cost that has to be excluded and stamped. The adapter can add an OTLP
  load later as a second column if wanted.
- **Approximate the fuzzy and BM25 statements** with whole-body
  `levenshtein` or by ordering on recency. Lost because it violates exact
  semantics by default. A wrong answer timed fast would be reported as a
  result.
- **Add OR pushdown, body postings or BM25 before measuring.** Lost
  because this epic is the measurement that aims those changes. Building
  them first would be guessing at the bottleneck.

## Consequences

- The first Ravel figure on this workload, recorded with the published
  method, gives a follow-up epic its Stage 0 baseline. The
  pre-registration on #4991 expects most supported statements to be
  S3-throughput-bound scans of the body column. If that holds, the
  follow-up epic is about body pushdown (OR, NOT, token regexp) and
  fetch avoidance, not decode.
- 26 of 92 statements are reported unsupported, but none of the 57-query
  common set is among them, so Ravel's geomean is over the same 57.
- Hit counts can differ because the tokenizer is case-insensitive. A
  ratio is published only beside the hit comparison.
- Cost: one m8gd.4xlarge for about 6-10 hours per full run (build, a
  40 GB download, load, three query rounds), plus 30-60 GB on S3 until
  teardown.
- The adapter is upstreamable to searchbench as-is. Whether to submit it,
  and whether results that name other engines appear in this public
  repository, is an owner decision outside this ADR. Until then the
  comparison lives in the run evidence. The issue and this ADR carry only
  Ravel's own figures.

## Task decomposition

| ID | title | scope | acceptance test | risk |
|---|---|---|---|---|
| T1a (#4993) | searchbench adapter, mapping, queries, hits check | `benchmarks/searchbench/` outside `kit/`, one step in `.github/workflows/ci.yml` | `benchmarks/searchbench/searchbench.test.sh`. Cases: 92 tags in upstream order; exactly the 26 unsupported markers; every supported statement carries `has_word`/`regexp_like` forms with no `\b`; `query` against a stub HTTP server sends `start`/`end`, prints the elapsed time as the last stderr line, and sets `SEARCHBENCH_ROWS` per task; the stats log sums phases and keeps the resolve phase's bytes apart; `check-hits` fails on an out-of-band row and names the reference by sha256 | medium |
| T1b (#4995) | AWS launch kit, judge, body pre-check | `benchmarks/searchbench/kit/`, one step in `.github/workflows/ci.yml` | `benchmarks/searchbench/kit/kit.test.sh`. Cases: `launch.sh --dry-run` refuses a non-aarch64 instance type, a region other than us-east-1, and a run that cannot write its teardown record; `judge` computes decision 8's geomeans and fails a figure out of band, missing or present twice; the leak check leaves out resolve bytes. The body pre-check (`kit/box/body_precheck.py`) needs pyarrow, which the CI leg lacks: it is shown at the cap boundary on synthetic Parquet (65,536 bytes pass; 65,537 bytes and 32,769 two-byte characters fail), and the 1B run's `body-precheck.json` is part of T2's evidence | medium |
| T2 (#4994) | smoke, 100M and 1B runs; report | run evidence in the run's S3 prefix | the end-to-end reachability test: the 1B run itself, which drives every verb through the shipping `ravel-server` binary on S3. The checks: `body-precheck.json` reports 0 bodies over the cap; `SELECT count(*)` = 1,000,000,000; the result JSON parsed by upstream `lib/check_results.py`; `judge` passes; `check-hits` in band | medium |

T1a and T1b have disjoint files and ran in parallel; T2 needs both. T2 is
run from the operator machine (fleet executors hold no AWS credentials).
Any Ravel defect it surfaces gets its own sub-issue and fleet task.

## Amendment (2026-12-09): the leak check leaves out a LIMIT with no ORDER BY

<!-- amendment-applies: sections="Decision" pointer="LIMIT leak-check amendment" -->

Decision 3 says that with both data caches off, every phase past `resolve`
reads its bytes from S3 on every try. That holds for the bytes a try reads,
but not for which objects it reads. A statement with a LIMIT and no ORDER BY
stops at whichever rows arrive first, so the objects its concurrent fetches
reach before the limit is met change from try to try. The 1M smoke run
(`searchbench-20261209T005340Z-44076-7813`, one round, main 53e8507fe)
showed this on 4 of the 8 such statements in the 66 supported ones: their
hot tries read from 0.63 to 4.61 times their cold try's bytes past
`resolve`, both below and above it. All 58 other statements read within 2%
of their cold try on both hot tries. A cache can only lower a hot try's
bytes, so a hot try that reads more than its cold try is not a leak. The
one LEAK line that run printed (Q79 try 2, at 0.63 of cold) came from this
variation and not from a cache.

`judge` therefore leaves statements with a LIMIT and no ORDER BY out of the
leak check and reports how many it left out, per round, as
`leak_unchecked`. A LIMIT with an ORDER BY returns the same rows on every
try and stays in the check. The caches are configured per server and not
per statement, so a leak would still show on the 58 statements the check
covers. The `hot_cache_leaks` band on 1B stays [0, 0]. `leak_unchecked`
gets a 1B band of [0, 24], which is Q76 to Q83 over 3 rounds, so an
exclusion that grows past those 8 statements fails the run. A LIMIT or an
ORDER BY inside a string literal does not count.

A LIMIT with an ORDER BY still stays in the check, but one kind of it is
compared without its scan-phase bytes (see the threshold-scan leak-check
text below).

## Amendment (2026-12-14): the tail-cache amendment states decision 3 by content

<!-- amendment-applies: sections="Decision" pointer="tail-cache amendment" -->
<!-- amendment-supersedes: phrase="`--cache-max-bytes 0` and `--decoded-cache-max-bytes 0`" pointer="tail-cache amendment" -->

Decision 3 keeps its title, "data off, metadata on", and is now defined by
what is cached, not by two flag values (ADR-5087 decision 3):

- **Data caches stay off.** No BLOCKS byte, no whole-object read and no
  decoded block is served from a cache across tries.
- **Metadata caches stay on.** The catalog cache, and the tail sections of
  log data objects: the trailer, footer, FIELD_DIR, PAGE_DIR, SKIP_IDX,
  STREAM_DIR, BLOOM, POSTINGS and KEY_IDX.

The flags implement the policy. The adapter's `start` runs the server with
`--cache-max-bytes 1073741824 --cache-admit tail --decoded-cache-max-bytes
0` (ADR-5087 decisions 1 and 2), and `searchbench.test.sh` checks that it
does. Under `--cache-admit tail` the read cache admits only extents that
share no byte with an object's BLOCKS section, so an object whose tail is
shorter than the suffix probe gets no tail caching (issue #5115; ADR-5087,
its 2026-12-14 amendment). The architecture diagram's server node still
shows the flag from before this amendment.

The leak check therefore no longer assumes every `plan` byte comes from S3
on every try. It counts data bytes, as the judge does since #5114: each
try's S3 wire bytes less its `resolve` bytes and less its plan phase's
tail-section bytes (`planTailSectionWireBytes`). A whole-object plan read
served from a cache is still a leak. The judge also fails a 1B run whose hot
tries' tail-section bytes over the common set exceed 5% of the cold tries'
(`hot_tail_section_ratio`, ADR-5087 decision 4), so a run cannot claim the
cached figure without the cache serving it. The `resolve` and LIMIT
exemptions stand as written. ADR-5087's decision-4 amendment of the same day
(#5132) widens the data-byte rule to subtract probe tail-section and keyIndex
bytes as well, and judges the tail-cache ratio per phase; where the two texts
differ, that amendment governs.

## Amendment (2026-12-15): the stats log's GETs are store calls, and it also carries HTTP GET requests

<!-- amendment-applies: sections="Decision" pointer="store-calls amendment" -->

Decision 7 calls the stats log's summed `s3GetRequests` "per-query cold and
hot S3 GETs". The figure counts store calls: one per `get`, whatever the
adapter sent for it. On the S3 adapter a whole-object read above the
request-body bound is one call and several HTTP requests (ADR-5171, Context),
so the figure is below the HTTP GET requests such a statement sends.

The stats log also carries `s3GetHttpRequests` (ADR-5171 decision 5): the sum
over the response's phases of the store calls plus the HTTP requests the
server counted beyond one per call. The adapter writes the key only when
every phase entry of the response carries the figure; a response without it
gets no key, not a 0. The judge prints the cold total as
`cold_s3_http_gets_common` beside `cold_s3_gets_common`, or prints it as
missing when a line the sum reads lacks the key. `prereg.toml` sets no band
for it: ADR-5171 decision 5 leaves the band to a pre-registration on the
tracking issue before the next 1B run. `cold_s3_gets_common` and its band stay
as they are, in store calls, and the request figures of earlier runs stay as
recorded.

## Amendment (2026-12-15): every adapter server runs in --mode query

<!-- amendment-applies: none reason="the Decision named no server mode, so this adds a method decision and retires no wording" -->

Until this change a server started by `ravel/start` with no `--mode` in
`RAVEL_SB_SERVER_EXTRA_FLAGS` ran in mode all, with the maintenance loop and the
scheduled fold: the driver's runs, the restart inside `load` and a hand start.
`kit/lanes.sh` already added `--mode query`, and the measurement sessions on
issue 5194 ran in query mode. From this change every start passes `--mode query`
and refuses any other mode in `RAVEL_SB_SERVER_EXTRA_FLAGS`. It also refuses
`--disable-maintenance`, `--audit-mode` (an audit writes audit objects and
commit records under the tenant), `--alert-rules-file` (the alert evaluator
writes), a `RAVEL_AUDIT_MODE` other than `off`, and a newline in the extra
flags. A server already running is left alone only when its start record shows
query mode.

With those refusals, a server the adapter starts runs no maintenance loop, no
scheduled fold, no audit writer and no alert evaluator. The admin fold route
(`POST /api/v1/admin/fold`) stays mounted in query mode and takes the server's
token; the adapter never calls it.

Mode all with `--disable-maintenance` was rejected because that process still
runs the scheduled fold, which can write to the tenant.

The only comparison of the two modes is two runs a day apart, not one session.
On the kept one billion row tenant, with the same binary (4a7fb7c74) and the
same instance type, Q01 took 6.04 s cold on 2026-12-14 with the server in mode
all (the run published that day), and 6.13 s (cold median of three tries) on
2026-12-15 with the server in query mode (issue 5194, the one-variable check).
The two figures differ by 1.5 percent. That is one statement over two days;
there is no hot figure for mode all.

Published full runs through 2026-12-14 ran in mode all, and their figures stay
as recorded.

## Amendment (2026-12-16): the threshold-scan leak-check text, a TopK that skips units is compared without its scan bytes

<!-- amendment-applies: sections="Amendment (2026-12-09): the leak check leaves out a LIMIT with no ORDER BY" pointer="threshold-scan leak-check text" -->

ADR-5173, "Changes to other ADRs", applied by its task T5 (issue #5173). No
band this ADR sets is widened.

The LIMIT leak-check text says a LIMIT with an ORDER BY returns the
same rows on every try and stays in the check. It does stay in the
check. Under ADR-5173 a `ts`-ordered TopK that skipped units before
their fetch has its scan-phase wire bytes, and only those, left out of
the comparison (ADR-5087 decision 4, threshold-scan text), and is
counted in `leak_scan_exempt`, 1B band [0, 24]. The `leak_unchecked`
band stays [0, 24], Q76 to Q83 over 3 rounds, and the
`hot_cache_leaks` band stays [0, 0].

The stats log gains what that comparison and ADR-5173 decision 6 read, each
key written only when the response carries it: `scanS3GetWireBytes`,
`segmentsSkippedByThreshold`, `blocksSkippedByThreshold`,
`blocksSkippedBeforeFetch`, `thresholdUnitsFetched`, `thresholdUnitsDecoded`,
`unplannedSegmentsOpened`, `thresholdUnitWireBytes`,
`thresholdUnitGetRequests`, `unplannedWireBytes`, `unplannedGetRequests` and
`planWholeObjectWireBytes`. The adapter also appends each answered
statement's returned rows to `rows.jsonl`, and the box keeps each round's
slice in `out/`, so `kit/compare-rows` can compare two runs' answers under
ADR-5173 decision 3.
