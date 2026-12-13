# searchbench otel_logs_1b: what it takes to reach the targets

Research for issue #5085. No code changes; no build, test or gate was run.
The evidence is the per-statement table of the run on issue #5058 (main
`a5714c4af`) plus the source tree at `65270fe`.

Every figure marked **predicted** is arithmetic on the run's table and the
code, not a measurement. Other engines' figures are referred to only as "the
targets": cold geomean about 1.34 s, hot geomean about 0.89 s.

## 0. Inputs and method

**What was read.** The run's per-statement table as given in the task for
#5085 (66 supported statements, 57 in the common set); the adapter and its
statements (`benchmarks/searchbench/ravel/`); ADR-4991, ADR-5007, ADR-5008,
ADR-5009 and ADR-5060; and the SQL read path in `crates/ravel-sql`,
`crates/ravel-query`, `crates/ravel-logseg`, `crates/ravel-codec`,
`crates/ravel-catalog` and `services/ravel-server`.

**What could not be read.** Three limits on the evidence, stated once here:

- `gh` is not installed on this executor, so issues #4994, #5003 to #5006,
  #5022, #5057 and #5058 were not read. What this report knows of them is what
  the task text and the ADRs quote.
- The clone is shallow (two commits). `a5714c4af`, the SHA the run was built
  from, is not in it, so the code was read at `65270fe` and the two could not
  be diffed. Every `file:line` below is at `65270fe`. Where a code fact
  decides a prediction, the stage-0 measurement re-checks it on the box.
- The fresh tenant's object count and size distribution are not in the
  table. ADR-5060 gives the previously kept tenant as 280 L1 objects,
  14,065,350,175 bytes and 122,241 blocks
  (docs/adrs/5060-token-index-plane-restore-provenance-and-io-budgets.md:15-17).
  This report uses 13,682 MB as the live bytes (the wire bytes of every
  full-scan statement in the table) and "about 280 objects of about 49 MB"
  where it needs a count, and says so each time.

**One figure that does not reproduce.** The table's cold medians give a
geomean of 7.276 s over the 57 common statements, which is the headline
7.275 s. The table's hot medians give 7.073 s, not the headline 7.018 s
(arithmetic: `exp(mean(ln hot))` over the 57 rows marked `*`). The gap is
0.8%. The likely cause is that the headline takes the faster of tries 2 and
3 per round before the median, and the table's hot column is a plain median;
that is a guess, and it is open question 10. Every hot prediction below is
stated against 7.07 s, the figure the table reproduces.

**Units.** MB is 10^6 bytes and GB is 10^9 bytes of S3 GET wire bytes, as in
the table. Gbit/s is MB/s times 8 / 1000. The box's network ceiling is taken
as 15 Gbit/s, which is 1,875 MB/s.

**Statement classes used throughout.** The 57 common statements fall into
five classes by the code path they take (section 1.3 has the evidence):

| class | statements | n | cold geomean s | hot geomean s | share of the log-sum |
|---|---|---|---|---|---|
| H: `has_word` planned from blooms, then scanned | Q01-Q08, Q10-Q12, Q14, Q15, Q28-Q30, Q32, Q54-Q57, Q60-Q65, Q67, Q69-Q71, Q75 | 32 | 6.01 | 5.91 | 50.7% |
| R: body regex evaluated above the scan | Q16-Q21, Q25-Q27, Q58, Q74 | 11 | 21.71 | 21.81 | 29.9% |
| W: `"service.name" = ...`, planned by reading every object whole | Q31, Q66, Q68, Q72, Q73, Q76, Q80, Q81 | 8 | 11.73 | 11.17 | 17.4% |
| U: boolean `has_word` shape with no pushed form | Q09 | 1 | 53.23 | 53.12 | 3.5% |
| F: LIMIT with no ORDER BY that stops early | Q77, Q78, Q79, Q82, Q83 | 5 | 0.70 | 0.60 | -1.6% |

"Share of the log-sum" is the class's sum of `ln(cold seconds)` over the
total, 113.12. It is the class's weight in the geomean: the geomean is
`exp(113.12 / 57) = 7.276`. The task's own split (43 `has_word` statements at
5.73 s, 14 others at 15.18 s) cuts the same 57 by predicate; this report cuts
by code path because that is what a step changes.

## 1. Where the time goes

### 1.1 Effective S3 throughput per statement

Computed from the table: `MB/s = cold GET wire MB / cold median s`;
`s at 15 Gbit/s = wire MB * 8 / 15,000`, the time the bytes alone would take
at the box's rated ceiling. The cold median is over three rounds and the
bytes are round 1's, so a figure here is good to a few percent, not to the
digit. Class J is the nine trace-id self-joins, which are outside the common
set and so outside the headline.

| tag | class | cold s | wire MB | MB/s | Gbit/s | % of 15 Gbit/s | MB per GET | s at 15 Gbit/s | cold minus that |
|---|---|---|---|---|---|---|---|---|---|
| Q01* | H | 7.21 | 9623 | 1335 | 10.7 | 71 | 6.1 | 5.13 | 2.08 |
| Q02* | H | 3.97 | 3921 | 988 | 7.9 | 53 | 2.1 | 2.09 | 1.88 |
| Q03* | H | 5.18 | 5038 | 973 | 7.8 | 52 | 5.0 | 2.69 | 2.49 |
| Q04* | H | 3.40 | 3889 | 1144 | 9.2 | 61 | 4.3 | 2.07 | 1.33 |
| Q05* | H | 3.24 | 2242 | 692 | 5.5 | 37 | 3.0 | 1.20 | 2.04 |
| Q06* | H | 8.20 | 11115 | 1355 | 10.8 | 72 | 7.4 | 5.93 | 2.27 |
| Q07* | H | 8.71 | 11994 | 1377 | 11.0 | 73 | 8.8 | 6.40 | 2.31 |
| Q08* | H | 9.73 | 13391 | 1376 | 11.0 | 73 | 12.1 | 7.14 | 2.59 |
| Q09* | U | 53.23 | 13682 | 257 | 2.1 | 14 | 19.8 | 7.30 | 45.93 |
| Q10* | H | 3.40 | 3774 | 1110 | 8.9 | 59 | 3.9 | 2.01 | 1.39 |
| Q11* | H | 3.30 | 3726 | 1129 | 9.0 | 60 | 4.1 | 1.99 | 1.31 |
| Q12* | H | 3.16 | 2243 | 710 | 5.7 | 38 | 3.0 | 1.20 | 1.96 |
| Q14* | H | 5.38 | 6803 | 1264 | 10.1 | 67 | 4.1 | 3.63 | 1.75 |
| Q15* | H | 3.30 | 3494 | 1059 | 8.5 | 56 | 4.0 | 1.86 | 1.44 |
| Q16* | R | 22.20 | 13682 | 616 | 4.9 | 33 | 19.8 | 7.30 | 14.90 |
| Q17* | R | 22.46 | 13682 | 609 | 4.9 | 32 | 19.8 | 7.30 | 15.16 |
| Q18* | R | 23.49 | 13682 | 582 | 4.7 | 31 | 19.8 | 7.30 | 16.19 |
| Q19* | R | 31.44 | 13682 | 435 | 3.5 | 23 | 19.8 | 7.30 | 24.14 |
| Q20* | R | 23.47 | 13682 | 583 | 4.7 | 31 | 19.8 | 7.30 | 16.17 |
| Q21* | R | 22.88 | 13682 | 598 | 4.8 | 32 | 19.8 | 7.30 | 15.58 |
| Q25* | R | 23.09 | 13682 | 593 | 4.7 | 32 | 19.8 | 7.30 | 15.79 |
| Q26* | R | 15.51 | 13682 | 882 | 7.1 | 47 | 19.8 | 7.30 | 8.21 |
| Q27* | R | 12.09 | 13682 | 1132 | 9.1 | 60 | 19.8 | 7.30 | 4.79 |
| Q28* | H | 8.26 | 9627 | 1165 | 9.3 | 62 | 6.1 | 5.13 | 3.13 |
| Q29* | H | 9.55 | 11116 | 1164 | 9.3 | 62 | 7.4 | 5.93 | 3.62 |
| Q30* | H | 7.10 | 9627 | 1356 | 10.8 | 72 | 6.1 | 5.13 | 1.97 |
| Q31* | W | 13.10 | 18877 | 1441 | 11.5 | 77 | 11.0 | 10.07 | 3.03 |
| Q32* | H | 9.55 | 13384 | 1401 | 11.2 | 75 | 12.1 | 7.14 | 2.41 |
| Q54* | H | 8.35 | 11115 | 1331 | 10.6 | 71 | 7.4 | 5.93 | 2.42 |
| Q55* | H | 5.29 | 6613 | 1250 | 10.0 | 67 | 4.0 | 3.53 | 1.76 |
| Q56* | H | 5.33 | 5044 | 946 | 7.6 | 50 | 5.0 | 2.69 | 2.64 |
| Q57* | H | 8.66 | 12101 | 1397 | 11.2 | 75 | 8.4 | 6.45 | 2.21 |
| Q58* | R | 23.03 | 13680 | 594 | 4.8 | 32 | 20.1 | 7.30 | 15.73 |
| Q60* | H | 8.61 | 12098 | 1405 | 11.2 | 75 | 8.4 | 6.45 | 2.16 |
| Q61* | H | 7.14 | 9627 | 1348 | 10.8 | 72 | 6.1 | 5.13 | 2.01 |
| Q62* | H | 5.17 | 5044 | 976 | 7.8 | 52 | 5.0 | 2.69 | 2.48 |
| Q63* | H | 3.45 | 3726 | 1080 | 8.6 | 58 | 4.1 | 1.99 | 1.46 |
| Q64* | H | 8.74 | 12153 | 1391 | 11.1 | 74 | 8.8 | 6.48 | 2.26 |
| Q65* | H | 7.05 | 9630 | 1366 | 10.9 | 73 | 6.1 | 5.14 | 1.91 |
| Q66* | W | 13.25 | 18889 | 1426 | 11.4 | 76 | 11.1 | 10.07 | 3.18 |
| Q67* | H | 8.78 | 12097 | 1378 | 11.0 | 73 | 8.4 | 6.45 | 2.33 |
| Q68* | W | 12.93 | 16845 | 1303 | 10.4 | 69 | 15.8 | 8.98 | 3.95 |
| Q69* | H | 9.38 | 12153 | 1296 | 10.4 | 69 | 8.8 | 6.48 | 2.90 |
| Q70* | H | 7.43 | 9623 | 1295 | 10.4 | 69 | 6.2 | 5.13 | 2.30 |
| Q71* | H | 3.68 | 3734 | 1015 | 8.1 | 54 | 4.1 | 1.99 | 1.69 |
| Q72* | W | 13.17 | 18779 | 1426 | 11.4 | 76 | 11.0 | 10.02 | 3.15 |
| Q73* | W | 20.75 | 25294 | 1219 | 9.8 | 65 | 20.1 | 13.49 | 7.26 |
| Q74* | R | 25.56 | 13674 | 535 | 4.3 | 29 | 20.7 | 7.29 | 18.27 |
| Q75* | H | 7.21 | 10127 | 1405 | 11.2 | 75 | 6.1 | 5.40 | 1.81 |
| Q76* | W | 8.31 | 12913 | 1554 | 12.4 | 83 | 21.2 | 6.89 | 1.42 |
| Q77* | F | 0.75 | 444 | 592 | 4.7 | 32 | 0.8 | 0.24 | 0.51 |
| Q78* | F | 0.93 | 564 | 606 | 4.9 | 32 | 0.9 | 0.30 | 0.63 |
| Q79* | F | 0.80 | 465 | 581 | 4.7 | 31 | 0.8 | 0.25 | 0.55 |
| Q80* | W | 8.33 | 12913 | 1550 | 12.4 | 83 | 21.2 | 6.89 | 1.44 |
| Q81* | W | 8.47 | 12913 | 1525 | 12.2 | 81 | 21.2 | 6.89 | 1.58 |
| Q82* | F | 0.39 | 64 | 164 | 1.3 | 9 | 1.3 | 0.03 | 0.36 |
| Q83* | F | 0.75 | 445 | 593 | 4.7 | 32 | 0.8 | 0.24 | 0.51 |
| Q84 | J | 32.72 | 43264 | 1322 | 10.6 | 71 | 13.9 | 23.07 | 9.65 |
| Q85 | J | 27.80 | 35307 | 1270 | 10.2 | 68 | 12.2 | 18.83 | 8.97 |
| Q86 | J | 19.71 | 27460 | 1393 | 11.1 | 74 | 11.7 | 14.65 | 5.06 |
| Q87 | J | 37.94 | 37370 | 985 | 7.9 | 53 | 17.7 | 19.93 | 18.01 |
| Q88 | J | 22.55 | 28819 | 1278 | 10.2 | 68 | 11.9 | 15.37 | 7.18 |
| Q89 | J | 23.39 | 33067 | 1414 | 11.3 | 75 | 10.5 | 17.64 | 5.75 |
| Q90 | J | 19.59 | 26845 | 1370 | 11.0 | 73 | 10.4 | 14.32 | 5.27 |
| Q91 | J | 22.30 | 31098 | 1395 | 11.2 | 74 | 10.3 | 16.59 | 5.71 |
| Q92 | J | 37.52 | 37361 | 996 | 8.0 | 53 | 17.7 | 19.93 | 17.59 |

Three things stand out.

1. **No statement averages more than 12.4 Gbit/s, and the byte-heavy ones sit
   on a plateau of 10.4 to 11.5 Gbit/s (1.30 to 1.44 GB/s).** The highest
   average is the three statements that do nothing but read every object
   whole and stop (Q76, Q80, Q81: 12,913 MB in 8.3 to 8.5 s, 12.2 to
   12.4 Gbit/s). That is 81% to 83% of the rated 15 Gbit/s with no decode
   work competing, so the usable ceiling on this box and path is about
   12.4 Gbit/s unless a measurement shows otherwise (open question 2).
2. **Among the `has_word` counts, time is a straight line in bytes.** A
   least-squares fit over the 15 count statements with no residual filter
   (Q01-Q08, Q10-Q12, Q14, Q15, Q30, Q32) gives

       cold s = 1.46 + 0.604 * GB        (rms residual 0.31 s, worst 0.68 s)

   The slope is 1 / 0.604 = 1.66 GB/s, which is 13.2 Gbit/s: each extra
   gigabyte costs what it costs to move it at 88% of the rated ceiling. The
   intercept, 1.46 s, is what a `has_word` statement pays whatever its
   bytes. Section 1.2 splits it.
3. **The same 13,682 MB takes 12.1 s to 53.2 s.** Q27, Q26, Q16, Q19 and Q09
   read the same bytes in the same 691 GETs. The spread is CPU above the
   fetch, not the fetch.

### 1.2 What binds each class

**Class F: the per-statement floor (5 statements, 0.39 to 0.93 s).**

- Q82 is the floor: 0.39 s cold, 0.28 s hot, 50 GETs, 64 MB, 9 LISTs. It is a
  regex with a LIMIT and no ORDER BY, so it has no plan pass and stops at the
  first 100 rows.
- Q77, Q79 and Q83 add the `has_word` plan pass and nothing else: 570 to
  577 GETs, 444 to 465 MB, 0.75 to 0.80 s. The plan pass therefore costs 0.36
  to 0.41 s (0.75 - 0.39, 0.80 - 0.39). It is bound by round trips, not bytes:
  570 GETs through a plan concurrency of 32 is 18 sequential rounds, so a
  round is 20 to 23 ms, while 444 MB at the 1.66 GB/s slope would take
  0.27 s if nothing else limited it.
- Class F is bound by request latency and by fixed work. No byte or CPU step
  moves it.

**Class H: bytes, with CPU close behind (32 statements, 3.16 to 9.73 s).**

- The fit above holds across the class: `1.50 + 0.611 * GB` over all 32.
- The intercept, 1.46 s, is the 0.39 s floor, plus 0.36 to 0.41 s of plan
  pass, plus about 0.7 s that the table does not attribute. The code suggests
  what the 0.7 s is: with the caches off each object is one unit owned by one
  partition (`crates/ravel-sql/src/logs_scan/mod.rs:2612-2617`), and a
  partition decodes one block at a time
  (`crates/ravel-sql/src/logs_scan/scan.rs:2470-2488`), so a statement cannot
  end before its slowest object has been fetched and then matched on one
  thread. For a 49 MB object that is 49 MB at the cost profile's 90 MB/s per
  connection (`crates/ravel-types/src/cost_profile.rs:177`), 0.54 s, before
  any matching. This is a reading of the code, not a measurement (open
  question 3).
- CPU is not far behind the bytes. ADR-5060 derived about 80 core-seconds for
  Q01's matching and decompression from CPU sampling on the previous tenant
  (docs/adrs/5060-token-index-plane-restore-provenance-and-io-budgets.md:30-33),
  over 53,445 blocks, which is 437.8 M rows and 183 ns per row scanned. The
  read gate allows `cores - 1 = 15` decode jobs
  (`crates/ravel-cpu-gate/src/lib.rs:54-56`). If the 80 core-seconds still
  holds, Q01's CPU alone needs 80 / 15 = 5.3 s of its 7.21 s, and the gate is
  74% busy (80 / 7.21 / 15). So a step that removes bytes and leaves the
  matching alone buys at most about 7.21 / (0.75 + 5.3) = 1.2 times on Q01
  (predicted). Whether that still holds at `a5714c4af` is open question 1,
  and it decides the value of every bytes-only step.
- Two members pay a visible CPU extra over their twins for a filter that
  stays above the scan: Q28 (Q01 plus `NOT has_word`) is 8.26 s against 7.21 s
  for the same 9,627 MB, and Q29 is 9.55 s against Q06's 8.20 s for the same
  11,116 MB.

**Class R: CPU (11 statements, 12.1 to 31.4 s).**

- Every member moves the whole tenant, 13,674 to 13,682 MB. On the H line
  those bytes cost `1.46 + 0.604 * 13.68 = 9.7 s`. Q27, a four-letter
  literal, takes 12.1 s. The anchored patterns take 22.2 to 23.5 s, the
  suffix 15.5 s, and the pattern with two Unicode classes 31.4 s.
- So 12.5 s of Q16's 22.2 s, and 21.7 s of Q19's 31.4 s, is regex and
  materialisation CPU above a fetch that could have finished in 9.7 s. Their
  effective throughput is 3.5 to 4.9 Gbit/s, a third of the plateau.
- ADR-5009 measured this statement shape at 88% CPU busy on the previous
  tenant (docs/adrs/5009-has-word-reads-what-it-needs.md:27). At that level
  Q16 spends about `22.2 * 16 * 0.88 = 313` core-seconds, 313 ns per row,
  against 183 ns per row for a pushed `has_word`.
- Q82 is the same regex with a LIMIT and no ORDER BY, and it is the fastest
  statement in the run. The regex is slow only when it must see every row.

**Class W: bytes that only the plan reads (8 statements, 8.3 to 20.8 s).**

- Q76, Q80 and Q81 return 100 rows after moving 12,913 MB in 609 GETs. That
  is the plan pass reading every object above the plan bound whole. They are
  the cleanest network measurement in the run: 12.2 to 12.4 Gbit/s.
- The other five add a scan on top of the same 12,913 MB. Subtracting gives
  the scan's own bytes: Q68 3,932 MB, Q72 5,866 MB, Q31 5,964 MB, Q66
  5,976 MB, Q73 12,381 MB. Q31, Q66, Q68 and Q72 sit on the H line for their
  total bytes (Q31: `1.46 + 0.604 * 18.88 = 12.9 s` against 13.10 s
  measured). So between 68% and 77% of their bytes, and about the same share
  of their time, is the plan read (12,913 / 18,877 = 68%; 12,913 / 16,845 =
  77%).
- Q73 is 4.0 s over the line (`1.46 + 0.604 * 25.29 = 16.7 s` against
  20.75 s). It has no text predicate; it sorts every row of one service to
  keep 100, and builds four columns including `body` for each of them.

**Class U: CPU (Q09, 53.2 s).**

- Q09 moves the same 13,682 MB as class R and takes 45.9 s longer than the
  bytes need. It is the slowest statement in the common set by a factor of
  1.7.

### 1.3 The code path of each class

All paths are at `65270fe`.

**Every statement: the fixed path.**

| step | code | object-store I/O per statement |
|---|---|---|
| route, authentication, admission | `services/ravel-server/src/sql.rs:205`, `:244-245`; `services/ravel-server/src/service/mod.rs:739` | none |
| validation and complexity guard | `crates/ravel-sql/src/executor.rs:2611-2612` | none |
| declared columns | `crates/ravel-sql/src/executor.rs:2891-2893`; served from a 60 s cache, `services/ravel-server/src/declared_columns.rs:94`, refreshed at `:458` | one GET per 60 s |
| snapshot resolve | `crates/ravel-sql/src/executor.rs:2938-2941` into `crates/ravel-catalog/src/catalog.rs` | below |
| shard-generation history | read "fresh and uncached on every resolve" when provisioning is enforced, `crates/ravel-catalog/src/catalog.rs:1264-1265` | one GET |
| catalog HEAD | 30 s TTL, `crates/ravel-catalog/src/config.rs:425`; `crates/ravel-catalog/src/snapshot_resolve.rs:730-737` | one GET per 30 s |
| pending-erasure LIST | "One LIST of `t/<th>/<sig>/del/` per resolve", `crates/ravel-catalog/src/catalog.rs:3296` | one LIST |
| unfolded-commit LISTs | one bounded LIST per shard above the folded watermark, `crates/ravel-catalog/src/catalog.rs:3794-3797`, issued together (`:3835-3846`, joined with the erasure LIST at `:3264`) | 0 or 8 LISTs |
| query audit | awaited before the response, `services/ravel-server/src/service/mod.rs:761-771`, but `--audit-mode` defaults to `off` (`services/ravel-server/src/config.rs:1641-1647`) and the adapter does not set it | none in this run |

The LIST column of the table is explained by the fourth and fifth rows. The
listed hours end at the clock, not at the query window:
`window_end_ns = now_ns + clock_skew_allowance`
(`crates/ravel-catalog/src/catalog.rs:3776`). While that hour is at or below
the folded HEAD's watermark hour, the listing suffix is empty and only the
erasure LIST runs (`crates/ravel-catalog/src/catalog.rs:3236-3243`): 1 LIST,
as Q01 to Q16 show. Once the clock plus the 5-minute allowance crosses into
the next hour, every statement lists all 8 shards: 9 LISTs, as Q17 onward
show. The 8 LISTs are concurrent, so they cost one round trip, not eight.
The table cannot say how long that round trip is, because the statements on
each side of the change differ (open question 7).

**Class H.**

- Pushdown. A single `has_word`, an AND of them, and an OR of them on one
  column become reader predicates and are reported exact:
  `crates/ravel-sql/src/logs_pushdown.rs:624-630` (the OR as one
  `AnyHasWord`), `:655-658` (one call), `:461-465` (exactness), reported by
  `crates/ravel-sql/src/logs_provider.rs:587-592`.
- Plan pass. A statement whose block predicate is `has_word` arms only
  (`crates/ravel-query/src/log_fetcher.rs:447-452`) on an object above the
  whole-object plan bound (`:3029-3030`) is planned from the object's tail:
  the suffix probe, then the directories and BLOOM, and no BLOCKS byte
  (docs/query-engine.md:1012-1019). The bound is 18,900,000 bytes under the
  default policy (`crates/ravel-query/src/config.rs:1116`, from
  `crates/ravel-query/src/log_fetcher.rs:1867-1869` and
  `crates/ravel-query/src/config.rs:637-640`). Every partition waits for the
  whole pass (`crates/ravel-sql/src/logs_scan/plan.rs:747-749`), which runs
  `target_partitions` objects at a time (`:880-881`).
- Block prune. A block survives when every token of a word passes its bloom
  (`crates/ravel-logseg/src/reader.rs:1191-1193`). The bloom is sized for
  about 1% false positives (`crates/ravel-codec/src/bloom.rs:22-27`). It can
  drop a block; it cannot prove that a block matches, and it holds no counts.
- Scan fetch. The scan asks for the pages of the surviving blocks and bridges
  any gap up to one request cost: 6,300,000 bytes under the default
  cost-based policy (`crates/ravel-query/src/log_fetcher.rs:6397-6400`;
  `crates/ravel-query/src/config.rs:371-374`; the profile's 70 ms and 90 MB/s
  at `crates/ravel-types/src/cost_profile.rs:176-177`). When the bridged runs
  cover 75% of BLOCKS it reads the object whole (`:8847-8850`, threshold at
  `:4802`). Pages are stored by row group of 32 blocks, column-major inside
  the group (docs/log-segment-format.md:515-520;
  `crates/ravel-logseg/src/writer.rs:107`). So `body` is one chunk per row
  group, and the other columns' chunks between two `body` chunks are smaller
  than the 6.3 MB gap. That is why a statement that needs only `body` of 44%
  of the blocks moves 9.6 GB of a 13.7 GB tenant in which `body` is 41% of
  the bytes (5.79 of 14.07 GB,
  docs/adrs/5009-has-word-reads-what-it-needs.md:16-19).
- Decode and match. Selected columns are `ts`, `stream_ref` and, for the
  predicate, `body` (`crates/ravel-sql/src/logs_scan/mod.rs:692-698`,
  `:741-743`; `ts` is "always decoded", `:637-638`). Pages are zstd level 3
  (`crates/ravel-logseg/src/writer.rs:102`) and a plain page is copied once
  after decompression (`crates/ravel-logseg/src/block.rs:2179`). The match
  runs in place on the decoded cells
  (`crates/ravel-logseg/src/reader.rs:2808-2810`) through a streaming
  tokenizer that stops at the first match
  (`crates/ravel-logseg/src/phrase.rs:101-110`;
  `crates/ravel-codec/src/tokenizer.rs:79-104`). Separate AND arms each
  tokenize the surviving rows again (`crates/ravel-logseg/src/reader.rs:2670-2675`).
  For a `count(*)` no `body` array is built.
- Parallelism. A block's decode and match is one job on the read gate
  (`crates/ravel-sql/src/logs_scan/scan.rs:1016-1024`), which has 15 permits
  on 16 cores (`crates/ravel-cpu-gate/src/lib.rs:54-56`). GET permits are
  `2 * cores = 32` (`services/ravel-server/src/config.rs:5726`, `:6573-6574`)
  and SQL partitions default to the same number
  (`crates/ravel-query/src/config.rs:884-886`). The shard count plays no part
  in read parallelism; with the caches off the unit of work is one object
  (`crates/ravel-sql/src/logs_scan/mod.rs:2612-2617`).
- No count shortcut. An answer from metadata requires an empty content
  predicate (`crates/ravel-sql/src/logs_scan/mod.rs:2807-2808`), and the
  reader's only "whole block matches" proof covers time and stream arms, not
  words (`crates/ravel-logseg/src/reader.rs:2522`, `:2546`).
- Q28 and Q29. `NOT has_word` has no pushed form
  (`crates/ravel-sql/src/logs_pushdown.rs:660-662` handles only `LIKE` there;
  the test at `:1451` pins that a NOT pushes nothing). The positive arm is
  pushed and planned from blooms; the NOT is a filter above the scan, which
  keeps `body` in the projection and builds it as an Arrow string array
  (`crates/ravel-sql/src/logs_scan/batch.rs:3444-3453`).
- Q69, Q70, Q71, Q75 (`ORDER BY ts DESC LIMIT 100`). A TopK publishes a
  threshold the scan can skip blocks by only when its leading key is
  ascending (`crates/ravel-sql/src/logs_scan/threshold.rs:113-118`). A
  descending TopK reads and sorts every matching row. Late materialization
  does not apply either: it needs the projection to be more than 8 columns
  wider than the sort needs (`crates/ravel-sql/src/late_materialization.rs:383`),
  and these select 4.

**Class R.**

- `regexp_like` is the SQL engine library's builtin, admitted by name
  (`crates/ravel-sql/src/session.rs:365`). `handle_leaf` has no arm for it
  (`crates/ravel-sql/src/logs_pushdown.rs:624-665`), so it is a filter above
  the scan with no block predicate.
- With no block predicate and every object inside the time window, the scan
  takes the whole-segment fast path and has no plan pass
  (`crates/ravel-sql/src/logs_scan/mod.rs:3215-3236`).
- The filter keeps `body` in the projection, so every body of every block is
  copied into an Arrow string array with a UTF-8 check per cell
  (`crates/ravel-sql/src/logs_scan/batch.rs:3444-3453`, `:3238-3239`) in
  batches of 8,192 rows (`crates/ravel-sql/src/logs_scan/mod.rs:489`), after
  the decode's own copy (`crates/ravel-logseg/src/block.rs:2179`). Each body
  byte is therefore written three times before the regex reads it.
- Ravel's code adds no literal pre-filter for a body regex. A search of
  `crates/ravel-sql/src` and `crates/ravel-logseg/src` for a regex or literal
  search on the logs path finds only `memchr::memmem` for the `Contains`
  predicate (`crates/ravel-logseg/src/reader.rs:14`), which serves `LIKE` on
  declared string columns, not `body`. What the regex library does inside
  the builtin was not read.
- A LIMIT is not pushed below an inexact filter; the scan gets a
  non-truncating hint (`crates/ravel-sql/src/logs_scan/limit_hint.rs:10-19`).
  Q82 is fast because the engine stops pulling batches after 100 rows.

**Class W.**

- `"service.name" = 'x'` on a declared string column becomes a key-equality
  arm and a prune-only `Equals` arm
  (`crates/ravel-sql/src/logs_pushdown.rs:690-692`, `:715-717`, `:828-851`).
  The SQL scan does not turn it into a stream filter: it adds content, prune
  and key arms only (`crates/ravel-sql/src/logs_scan/mod.rs:3764-3768`), and
  `with_stream_attr` has no caller under `crates/ravel-sql/src`, although `service.name` is part of the stream identity and STREAM_DIR sits
  in the object's tail.
- Either arm makes `plan_has_word_only` false
  (`crates/ravel-query/src/log_fetcher.rs:449-452`), so the plan goes the
  keyed route with a KEY_IDX probe (`:2906-2913`).
- When the probe finds no usable KEY_IDX, the plan is redone without the key
  arm (`:7279-7285`, `:2886-2897`). What is left is an `Equals` prune arm,
  which is neither predicate-free nor skip-index-decidable (`:2527-2531`,
  `:2567-2570`), so it lands in the fallback that reads the object with
  every column selected (`:2648-2652`, `:2668-2674`), which for a 49 MB
  object is a whole-object GET.
- The benchmark tenant's objects have no KEY_IDX for `service.name`, as far
  as the adapter shows: `load` declares the typed columns after compaction
  and after the fold (`benchmarks/searchbench/ravel/load:65-73`), it declares
  no key index, and a KEY_IDX section is written at flush from the
  declaration in force then
  (`crates/ravel-ingest/src/log_shard.rs:1059-1061`, `:1129-1130`).
- Only the first `plan_concurrency` whole objects are carried to the scan
  (`crates/ravel-sql/src/logs_scan/plan.rs:766-773`, `:941`). The rest are
  fetched again, which is the second 12.4 GB of Q73.
- A LIMIT does not shorten the plan pass, because every partition waits for
  all of it (`crates/ravel-sql/src/logs_scan/plan.rs:747-749`). That is why
  Q76, Q80 and Q81 read 12.9 GB to return 100 rows.

**Class U.**

- An OR whose arms are ANDs has no pushed form: `any_has_word_predicate`
  accepts only an OR of bare `has_word` calls
  (`crates/ravel-sql/src/logs_pushdown.rs:1299-1302`), and the test at
  `:1450` pins that the shape pushes nothing.
- So Q09 runs as class R does (fast path, whole objects, `body` built as
  Arrow), and then evaluates the `has_word` function once per call site per
  batch, each call tokenizing every body it is given
  (`crates/ravel-sql/src/logs_udf.rs:149`, `:163`). Q09 has 12 call sites.
  There are no blooms in play: all 122 thousand blocks are decoded.

## 2. Arithmetic of the targets, cold and hot

The geomean is `exp(sum(ln t) / 57)`. Today the cold sum is 113.12. The cold
target needs `57 * ln(1.34) = 16.68`; the hot target needs
`57 * ln(0.89) = -6.64` against today's hot sum of 111.5. So 96.4 of the
113.1 log units must go for cold, and 118.1 of 111.5 for hot: more than all
of it, because the hot target is below one second.

**One statement barely moves a geomean; a class does.** Halving one statement
changes the geomean by `2^(1/57) = 1.2%`. Halving all 32 class H statements
changes it by `2^(32/57) = 1.48` times. Removing Q09 entirely (53.2 s to
1.0 s) is `53.2^(1/57) = 1.07` times.

**What each class is worth if it alone moves** (all figures computed from the
table; the moved class's time is set to the value in the first column):

| change, everything else as measured | cold geomean s | factor |
|---|---|---|
| none | 7.28 | 1.00 |
| class U (Q09) to 9.2 s | 7.06 | 0.97 |
| class R (11) to 9.9 s, the time their bytes need on the H line | 6.25 | 0.86 |
| class R (11) to 5.3 s | 5.54 | 0.76 |
| class R (11) to 1.0 s | 4.02 | 0.55 |
| class W (8) to 1.0 s | 5.15 | 0.71 |
| class H (32) halved | 4.93 | 0.68 |
| class H (32) to 1.0 s | 2.66 | 0.37 |
| class H (32) to 0.6 s | 2.00 | 0.27 |
| classes H, U and W to 1.0 s, class R as measured | 1.75 | 0.24 |
| classes H, U and W to 1.0 s, class R to 9.9 s | 1.51 | 0.21 |
| classes H, U and W to 1.0 s, class R to 5.3 s | 1.34 | 0.18 |
| every class except F to 1.0 s | 0.97 | 0.13 |
| every statement capped at 1.34 s | 1.27 | 0.17 |

**Which classes must move, and how far.**

- Class H must move, and by about six times. With every other class at 1.0 s
  and class H as measured, the geomean is
  `exp((57.41 - 1.81) / 57) = 2.65 s`. No amount of work on regex, on
  `service.name` or on Q09 reaches 1.34 s while a `has_word` statement takes
  6 s.
- Class H moving is not enough either. With class H at 1.0 s and the rest as
  measured the geomean is 2.66 s. Classes R and W are 47% of the log-sum
  between them.
- The trade between the two is steep. For a cold geomean of 1.34 s, with
  class F as measured, the 41 statements of classes H, U and W must average
  (geometrically):

  | class R at | classes H, U and W must average |
  |---|---|
  | 22 s (as today) | 0.69 s |
  | 9.9 s | 0.85 s |
  | 5.3 s | 1.00 s |
  | 3.0 s | 1.17 s |
  | 1.5 s | 1.41 s |

- Put as one number: with class F as measured, the other 52 statements must
  average 1.43 s for the cold target and 0.92 s for the hot target.

**Why no scan of bodies gets there.** Three figures from section 1 set the
budget.

- The class H intercept alone is 1.46 s, above the 1.43 s average the cold
  target allows, before a single block is read.
- At the fitted slope a statement that may spend 1.43 s in total and pays
  the 0.39 s floor and a 0.38 s plan pass has 0.66 s left, which moves
  `0.66 / 0.604 = 1.1 GB`. The median class H statement moves 9.6 GB today.
  The `body` pages of Q01's surviving blocks alone are about
  `0.44 * 5.79 = 2.5 GB` (44% of blocks survive,
  docs/adrs/5009-has-word-reads-what-it-needs.md:23), which on the line is
  `1.46 + 0.604 * 2.5 = 3.0 s` (predicted), with the matching CPU of 437 M
  rows on top.
- For the hot target the same statement has `0.92 - 0.28 - 0.38 = 0.26 s`
  beyond the hot floor and the plan pass, with data caches off.

So the cold target is reachable only if most class H statements stop reading
and tokenizing bodies at query time, and class R either does the same or
drops to about 5 s. The hot target needs that plus a hot try that does not
re-read what it used to plan. Section 3 predicts 2.85 s cold for every step
that keeps scanning bodies, taken together, and 0.90 to 1.26 s once an exact
token index answers from row sets.

## 3. Candidate steps, ranked

### 3.0 How the predictions are made

Every figure in this section is **predicted**. The model has seven constants,
all taken from section 1:

| constant | value | source |
|---|---|---|
| line | `s = 1.46 + 0.604 * GB` | fit over 15 `has_word` counts, section 1.1 |
| cold floor, hot floor | 0.39 s, 0.28 s | Q82 |
| plan pass from tails | 0.38 s, 0.45 GB | Q77, Q79, Q83 less the floor; their bytes |
| whole-object plan read | 12.913 GB | Q76, Q80, Q81 |
| carried from plan to scan | 1.56 GB | 32 objects of 48.9 MB (`crates/ravel-sql/src/logs_scan/plan.rs:766-773`, object size assumed) |
| matching CPU | 8.72 core-s per GB of today's scan bytes, over 15 permits | ADR-5060's 80 core-s for Q01, over Q01's 9.17 GB of scan bytes |
| `body` share of object bytes | 0.41 | 5.79 / 14.07 GB |

A statement a step does not touch keeps its measured cold and hot medians. A
statement a step moves gets its predicted cold time, and, with the caches as
they are today, a hot time of `cold - (0.08 + 0.02 * cold)`. That is the
cold-to-hot gap the table shows with every cache off: Q82 0.11 s, Q77
0.09 s, Q01 0.21 s, Q08 0.27 s. The cold and hot geomeans therefore move
together for every step except the two cache steps, S10 and S11.

The bands are wide. Where a prediction rests on a figure this report could
not measure, the step's stage-0 measurement is the one that would confirm
or kill it, and its expected figure is stated.

### 3.1 The ranking

Each step alone, applied to the run as measured. "Gain per day" is
`ln(7.276 / cold geomean) / days`, in log units per working day.

| rank | step | cold s | hot s | days | gain per day | format change |
|---|---|---|---|---|---|---|
| 1 | S1 plan `"service.name" = ...` from the tail | 6.07 | 5.88 | 2 (adapter) to 7 (engine) | 0.091 to 0.026 | none |
| 2 | S9 token predicates answered from the dictionary | needs S8; 1.26 to 0.90 after it | 1.13 to 0.80 | 12 | 0.028 | none beyond S8 |
| 3 | S7 request concurrency and unit of work | 6.95 | 6.63 | 2 (flags) to 8 (code) | 0.023 to 0.006 | none |
| 4 | S5 + S6 read only the wanted columns, pre-filter `has_word` | 5.38 | 5.16 | 18 | 0.017 | none, if the stage 0 holds |
| 5 | S8 exact token index with row sets | 3.85 alone; 2.85 to 1.26 after the scan steps | 3.61; 2.68 to 1.13 | 50 | 0.016 | yes: new key prefix, proto fields, HEAD version |
| 6 | S4 body regex matched in the reader | 6.23 | 6.02 | 10 | 0.015 | none |
| 7 | S2 descending TopK skips blocks by time | 6.48 | 6.28 | 10 | 0.012 | none |
| 8 | S3 any boolean shape of `has_word` pushed down | 7.01 | 6.81 | 5 | 0.007 | none |
| hot only | S10 metadata cache tier, ADR-4991 amended | 7.28 | 6.60 | 5 | hot: 0.014 | none |
| hot only | S11 data cache on (a different method) | 7.28 | 4.84 | 0 | not comparable | none |

S8's gain per day is taken where it lands, after the scan steps:
`ln(2.85 / 1.26) / 50`. S9's is `ln(1.26 / 0.90) / 12`.
S5 alone is 6.39 s and S6 alone is 7.13 s; they are ranked together because
each removes the limit that hides the other's gain (section 1.2).

The same steps taken in order, each on top of the ones above it:

| after | cold s | hot s, caches as today | hot s with S10 |
|---|---|---|---|
| the run as measured | 7.28 | 7.07 | 6.60 |
| + S1 | 6.07 | 5.88 | |
| + S7 | 5.76 | 5.47 | |
| + S3 | 5.56 | 5.28 | |
| + S4 | 4.77 | 4.53 | |
| + S2 | 4.24 | 4.01 | |
| + S5 + S6 (every step that still scans bodies) | 2.85 | 2.68 | 2.43 |
| + S8 | 1.26 | 1.13 | 0.91 |
| + S9 | 0.90 | 0.80 | 0.59 |

The order here is the order of work, not of rank: S8 and S9 come last
because S8 needs S5 to pay for anything but a bare count (see S8).

Read against the two targets:

- **Cold, 1.34 s.** No combination of the steps that keep scanning bodies is
  predicted below 2.8 s. S8 is the step that crosses the target (1.26 s
  predicted), and S9 gives the margin (0.90 s). If every indexed statement
  turns out 1.5 times slower than predicted, S8 gives 1.72 s and S8 with S9
  gives 1.24 s; the target then depends on S9.
- **Hot, 0.89 s.** With the caches as today the hot figure tracks the cold
  one: 1.13 s after S8, 0.80 s after S9. S10 on top of S8 is predicted at
  0.91 s, and on top of S9 at 0.59 s. S11 on today's code is 4.84 s: turning
  the data cache on does not reach the hot target by itself, because it
  removes the fetch and leaves the matching.
- A token index with per-block counts and no row sets is not enough. It
  answers Q01, Q02 and Q30 and nothing else in the common set: 2.61 s after
  every scan step, against 1.26 s with row sets.

### S1. Plan `"service.name" = ...` from the object's tail

**What changes.** Class W reads every object whole to plan (section 1.3).
There are two routes to the same result, and the first needs no engine
change.

- *Adapter route.* `benchmarks/searchbench/ravel/load` declares the typed
  columns after compaction and the fold (`:65-73`). Move the declaration
  before `ravel-cli load` and add `--key-index service.name
  --readers-rolled-out` (`services/ravel-cli/src/main.rs:1676-1695`). The
  flush then writes a KEY_IDX section from the declaration in force
  (`crates/ravel-ingest/src/log_shard.rs:1059-1061`, `:1129-1130`) and the
  compactor carries the inputs' KEY_IDX fields to its output
  (`crates/ravel-maintain/src/rlog.rs:67-71`). With a KEY_IDX answer on an
  object above the plan bound, the plan reads the directories and BLOOM for
  the named blocks and no BLOCKS byte (docs/query-engine.md:1059-1063).
- *Engine route.* In `crates/ravel-query/src/log_fetcher.rs`, when the key
  probe declines (`:7279-7285`) the plan drops to the whole-object fallback
  (`:2648-2674`). Plan the remaining `Equals` arm from the tail instead, as
  the `has_word` arms are since ADR-5009. And in
  `crates/ravel-sql/src/logs_scan/mod.rs:3764-3768`, turn an equality on a
  declared resource attribute into the stream filter the fetcher can already
  resolve from STREAM_DIR (`LogQuery::with_stream_attr`,
  `crates/ravel-query/src/log_fetcher.rs:303`; `matching_streams_in`,
  `:4615`). A stream arm also lets the reader prove a whole block matches
  without evaluating rows (`crates/ravel-logseg/src/reader.rs:2522-2546`).
  This is ADR-5060 decision 2.2 (the Q31, Q66, Q68 and Q72 shapes) widened
  to the pure-equality shapes Q73 and Q81.

**Statements moved (predicted).** Bytes after the change are today's scan
bytes, plus the 1.56 GB the scan no longer inherits from the plan, plus a
0.45 GB tail plan.

| statement | today s | arithmetic | predicted s |
|---|---|---|---|
| Q81 | 8.47 | floor + tail plan, as Q77 to Q79 (0.75 to 0.80) | 0.80 |
| Q76, Q80 | 8.31, 8.33 | as Q78, which also stops after a short scan (0.93) | 0.90 |
| Q68 | 12.93 | 16.845 - 12.913 + 1.56 + 0.45 = 5.94 GB; 1.46 + 0.604 * 5.94 | 5.05 |
| Q72 | 13.17 | 18.779 - 12.913 + 2.01 = 7.88 GB | 6.22 |
| Q31 | 13.10 | 18.877 - 12.913 + 2.01 = 7.97 GB | 6.28 |
| Q66 | 13.25 | 18.889 - 12.913 + 2.01 = 7.99 GB | 6.28 |
| Q73 | 20.75 | min(12.381 + 1.56, 13.68) + 0.45 = 14.13 GB gives 9.99; plus its 4.0 s over the line today | 14.0 |

**Predicted geomean after it:** cold 6.07 s, hot 5.88 s.

**Risk.** No format change on either route. The adapter route adds KEY_IDX
bytes to every object and declared-field statistics that today's objects
lack, so the data size and the load time both move and their bands on the
run need re-registering. It writes a version-4 tenant config record, which
is why the flag asks for `--readers-rolled-out`. Whether `ravel-cli load`'s
in-process flush picks up a declaration made just before it was not traced;
the stage 0 checks it. The engine route changes which bytes a plan reads for
a shape that has answer-affecting tests today; it needs a differential test
against the whole-object plan.

**Size.** Adapter route: 2 days plus a reload (5,802 s) and a query round.
Engine route: about 7 days.

**Stage 0.**

1. On the kept tenant, run Q81 once and read `stats.phases[]`. Expected: the
   `plan` phase carries 12.9 GB (band 12.5 to 13.3 GB), `keyIndex` carries no
   bytes or only declined probes, `plan_full_reads` is within 10% of the
   object count. Outside the band, the class W reading in section 1.3 is
   wrong and S1 is re-derived before any work.
2. Load the 100M slice with the declaration first. Expected: Q81's `plan`
   wire bytes under 5% of the tenant's live bytes and `plan_full_reads` 0.
   If the plan still reads objects whole, the adapter route is dead and the
   engine route is the step.

The step sections below follow the order of work in the cumulative table,
not the rank.

### S7. Request concurrency and the unit of work

**What changes.** Three things, the first by flags alone.

- *Flags.* GET permits and SQL partitions both default to `2 * cores = 32`
  (`services/ravel-server/src/config.rs:5726`, `:6573-6574`;
  `--store-get-concurrency` at `:2919`, `--sql-partition-count` at `:2936`).
  The plan pass runs `target_partitions` objects at a time
  (`crates/ravel-sql/src/logs_scan/plan.rs:761-764`). The adapter passes
  extra server flags through `RAVEL_SB_SERVER_EXTRA_FLAGS`, so 64 and 128
  can be tried on the kept tenant with no build.
- *One round trip per object in the plan.* The suffix probe is capped at
  256 KiB (`crates/ravel-query/src/log_fetcher.rs:4687`, `:4735-4737`). The
  tenant's BLOOM is 0.44 GB, about 1.6 MB an object, so every `has_word`
  plan pays a second dependent GET per object: 570 GETs for about 280
  objects. Under the cost-based policy one request is priced at 6.3 MB of
  transfer, so reading the BLOOM-sized tail in the first GET is cheaper by
  the fetch layer's own model.
- *A unit of work smaller than an object.* With the caches off one object
  is one partition's unit and is decoded on one thread
  (`crates/ravel-sql/src/logs_scan/mod.rs:2612-2617`), and a whole-object
  read up to 64 MiB is one GET (`crates/ravel-query/src/config.rs:339`;
  `crates/ravel-query/src/log_fetcher.rs:6308-6316`). Striping row groups
  across partitions is tied to the cache being present, because without it
  each partition would issue its own GETs for the same object (the comment
  at `mod.rs:2596-2605`). A per-statement single-flight on extents would
  allow the stripe with the caches off; splitting a 49 MB read into parallel
  ranges cuts its 0.54 s at 90 MB/s per connection.

**Statements moved (predicted).**

- The plan pass does not fall far. Its 0.45 GB cost
  `0.45 / 1.55 = 0.29 s` at the plateau rate, against 0.38 s today, so fewer
  rounds save about 0.08 s, not 0.3 s. The plan pass is nearly bound by the
  BLOOM bytes themselves. That matters for S8 and S10: only not reading the
  blooms removes this term.
- The 0.7 s of the class H intercept that section 1.2 attributes to the
  slowest object is predicted to fall by 0.25 s (a 49 MB GET in four
  parallel ranges: `49 / 4 / 90 + 0.07 = 0.21 s` against 0.61 s, discounted
  because matching on one thread remains until the stripe lands).
- So: classes H and U `-0.33 s` each (Q01 7.21 to 6.88, Q05 3.24 to 2.91);
  the four class F statements with a plan pass `-0.08 s`; classes W and R
  `-0.2 s`.

**Predicted geomean after it:** cold 6.95 s, hot 6.63 s. It is worth more
later: the same 0.33 s is 5% of a 7 s statement and a third of a 1 s one.

**Risk.** None to formats. More concurrent GETs raise the request rate
against one prefix; S3 throttling (503 SlowDown) would show as retries in
the stats line. The stripe changes GET counts per statement, which the
per-phase request budgets pin in tests.

**Size.** 2 days for the flag experiment; about 8 days for the probe sizing
and the cache-less stripe.

**Stage 0.** On the kept tenant, run Q01, Q05, Q11 and Q77 cold at
`--store-get-concurrency` and `--sql-partition-count` of 32, 64 and 128.
Expected at 128: Q77 falls from 0.75 s to between 0.60 and 0.70 s; Q01
falls by 0.1 to 0.5 s; GET counts do not change. Record CPU busy and
received MB/s per second through each run. If Q01 does not move and CPU is
above 90% busy, class H is CPU-bound today and S6 moves ahead of S5 (open
question 1).

### S3. Push any boolean shape of `has_word` on one column into the reader

**What changes.** `any_has_word_predicate` accepts only an OR of bare calls
(`crates/ravel-sql/src/logs_pushdown.rs:1299-1302`). Generalise it to a tree
of AND, OR and NOT over `has_word` calls on one column, carried as one
reader predicate beside `HasWord` and `AnyHasWord`
(`crates/ravel-logseg/src/record.rs:505-530`). The block prune evaluates the
tree on the blooms (`crates/ravel-logseg/src/reader.rs:1035-1052`,
`:1191-1193`), treating a NOT as unknown so that it never drops a block. The
row match extends `AnyPhraseMatcher` (`crates/ravel-logseg/src/phrase.rs:146`)
to record which words matched in one tokenization and then evaluates the
tree. The predicate is exact, so the filter above the scan goes, and with
it the Arrow copy of `body`.

**Statements moved (predicted).**

| statement | today s | arithmetic | predicted s |
|---|---|---|---|
| Q09 | 53.23 | a block must pass at least two of four blooms, so its blocks are a subset of an OR of the four words; Q07 is a four-word OR at 11,994 MB and 8.71 s | 8.7 |
| Q28 | 8.26 | same bytes as Q01, no filter above the scan | 7.21 |
| Q29 | 9.55 | same bytes as Q06 | 8.20 |

**Predicted geomean after it:** cold 7.01 s, hot 6.81 s. Q09 falls by a
factor of 6 and the geomean by 3.6%, which is section 2's point about single
statements.

**Risk.** No format change. The exactness risk is the NOT: a bloom answers
"maybe present", which under a NOT is no information, so the prune must be
three-valued. A differential test against the unpushed function over
generated trees is the acceptance test. If reader predicates are serialised
for the distributed coordinator, the new arm needs a version there; that
was not traced.

**Size.** 5 days.

**Stage 0.** On the kept tenant: Q09's plan shows a filter above the scan
with 12 `has_word` call sites and all blocks scanned, at CPU busy of 90% or
more (expected). Offline, from the BLOOM sections: the share of blocks that
pass at least two of the four words' blooms. Expected 60% to 100%. At 100%
Q09 lands at 9.7 s, not 8.7 s, and the step is worth the same.

### S4. Match a body regex or LIKE in the reader, behind a literal pre-filter

**What changes.** `handle_leaf` has no arm for `regexp_like`
(`crates/ravel-sql/src/logs_pushdown.rs:624-665`), and the `LIKE` arm needs
a declared string column (`:675`). Add a content arm for
`regexp_like(body, <literal pattern>[, flags])` and for `LIKE` on `body`,
carried as a reader predicate (`crates/ravel-logseg/src/record.rs:505`) and
evaluated in place on the decoded cells, as `Arm::Word` is
(`crates/ravel-logseg/src/reader.rs:2808-2810`). Two parts:

- *Verifier.* The same regex library and flag handling the builtin uses, so
  the answer is the builtin's by construction.
- *Pre-filter.* The longest literal every match must contain (`charg`,
  `conn`, `tion`, `nnec`), searched with the `memchr::memmem` the reader
  already links (`crates/ravel-logseg/src/reader.rs:14`), ASCII
  case-insensitively. It applies only to a cell that is all ASCII; any other
  cell goes straight to the verifier, because under the `i` flag a
  non-ASCII character can fold to an ASCII letter. A pattern with no
  required literal gets no pre-filter. The pre-filter only rejects, so it
  cannot change an answer.

**Statements moved (predicted).** All 11 class R statements move the same
13.68 GB as now; what goes is the CPU above the fetch.

- CPU after the change: the decoded `body` is about 85 GB (ADR-5060's
  42.2 GB decompressed for 53,445 of 122,241 blocks, scaled, less `ts`).
  Decompression at an assumed 2.5 GB/s per core is 34 core-s, the decode
  copy about 9, a literal search at 3 to 6 GB/s per core 14 to 28, and the
  verifier only on candidates. That is 57 to 71 core-s, 3.8 to 4.7 s on 15
  permits (predicted), against about 313 core-s today.
- The bytes then bind: `1.46 + 0.604 * 13.68 = 9.72 s` for each of Q16 to
  Q21, Q25 to Q27, Q58 and Q74 (today 12.1 to 31.4 s).
- Being exact, the predicate lets a LIMIT reach the scan. Q82 is already at
  the floor.

**Predicted geomean after it:** cold 6.23 s, hot 6.02 s.

**Risk.** No format change. The risk is semantic drift from the builtin
(flags, Unicode classes, case folding), which is why the builtin's own
library stays the verifier and a differential test over generated patterns
and bodies, non-ASCII and invalid UTF-8 included, is the acceptance test.
The same serialisation question as S3.

**Size.** 10 days.

**Stage 0.** `perf` on Q16 on the kept tenant. Expected self time: regex
automaton 45% or more; Arrow string building, `memcpy` and UTF-8 checks 15%
or more; zstd 25% or less; CPU busy 85% or more. If the regex is under 25%
the step is worth less than half its prediction. Offline, on one decoded
object: rows per core-second for the builtin's regex with and without the
ASCII pre-filter. Expected: 5 times or more with it.

### S2. Let a descending TopK skip blocks by their time bound

**What changes.** `ascending_topk_filter_id` refuses a descending key
(`crates/ravel-sql/src/logs_scan/threshold.rs:113-118`), so
`ORDER BY ts DESC LIMIT 100` decodes every matching block. ADR-5060
decision 2.3 already authorises the mirror image: read a floor from the
TopK's `ts > t`, and skip a block whose maximum `ts` in SKIP_IDX is strictly
below it, ties kept. For the bytes to fall and not only the CPU, the fetch
has to follow: today a scan plans an object's ranges before any threshold
exists. The scan (`crates/ravel-sql/src/logs_scan/scan.rs`,
`crates/ravel-sql/src/logs_scan/plan.rs`) fetches in two waves: the blocks
with the highest maximum `ts` first, then only the blocks at or above the
threshold those produced. That is exact: a block entirely below the 100th
newest matching row cannot hold a result row.

**Statements moved (predicted).** Records leave compaction in stream then
time order (docs/adrs/5007-rlog-merge-head-heap.md:57-58), so a stream's
newest rows are in its last block. The corpus has about 948 stream
identities (docs/adrs/5008-parquet-loader-map-key-resource-attributes.md:68-69),
so 1,000 to 3,000 of 122 thousand blocks can hold one of the newest 100
rows. Under the 6.3 MB bridge a wanted block pulls up to its row group,
`13.68 GB / 3,820 groups = 3.6 MB`: 1.8 to 3.6 GB at the low end, plus the
tail plan. `1.46 + 0.604 * (0.45 + 2.2) = 3.1 s`.

| statements | today s | predicted s (band 1.5 to 4.5) |
|---|---|---|
| Q69, Q70, Q75 | 9.38, 7.43, 7.21 | 3.0 |
| Q71 | 3.68 | 3.0 |
| Q74 (regex above the scan; blocks are skipped before decode) | 25.56 | 3.0 |
| Q68, Q72, Q73 with S1 | 12.93, 13.17, 20.75 | 3.0 |
| Q68, Q72, Q73 without S1 (the 12.9 GB plan read remains) | | 9.8 |

**Predicted geomean after it:** cold 6.48 s, hot 6.28 s alone; with S1 the
three class W statements join and the pair gives 5.27 s cold, 5.09 s hot.

**Risk.** No format change. Ties and NULL `ts` at the threshold decide
exactness; the two-wave fetch adds one round of dependency depth. A
differential test against the full sort is the acceptance test.

**Size.** 10 days.

**Stage 0.** Offline, from the kept tenant's SKIP_IDX sections: for Q70, the
number of blocks whose maximum `ts` is at or above the `ts` of the 100th
newest matching row (the row is known from one run of Q70). Expected 1,000
to 3,000 blocks, 0.8% to 2.5%. Above 20% the step is dead for this corpus.

### S5 and S6. Read only the wanted columns, and pre-filter `has_word`

These are one step in the ranking because each is hidden by the other's
limit: class H is bound by bytes with CPU at about 74% of its ceiling
(section 1.2), so fewer bytes alone run into the CPU, and less CPU alone
changes nothing while the bytes bind.

**S5, what changes.** A statement that needs `body` moves every column,
because `body` is one chunk per 32-block row group and the chunks between
two `body` chunks are smaller than the bridge (section 1.3). Arithmetic for
this tenant: about 3,820 row groups; `body` is `5.79 GB / 3,820 = 1.5 MB`
per group; the other columns between two `body` chunks are
`(13.68 - 5.79 - 0.45) / 3,820 = 1.95 MB`; the bridge is 6.3 MB. Three
changes, cheapest first:

- *Policy by flags.* `--logs-fetch-policy byte-minimal` sets the request
  cost, and so the bridge, to 1,887,437 bytes
  (`crates/ravel-query/src/log_fetcher.rs:4759`, `:6397-6400`), just under
  the 1.95 MB between `body` chunks; `--logs-request-cost-bytes` sets it
  directly (`services/ravel-server/src/config.rs:2787`). A `body`-only read
  then becomes up to 3,820 GETs of 1.5 MB. At 32 permits and
  `0.07 + 1.5 / 90 = 0.087 s` a GET that is `3,820 / 32 * 0.087 = 10.4 s`,
  slower than today; at 256 permits it is 1.3 s. This is ADR-5060's
  experiment S0 with concurrency as a second variable, and it is why S7's
  flags come first.
- *Bigger row groups from the compactor.* The compactor writes the default
  32-block groups (`crates/ravel-maintain/src/rlog.rs:1440`). The loader
  already takes `--group-target-blocks`, documented as "write each object
  as one row group, so a narrow projection reads one chunk per column"
  (`services/ravel-cli/src/main.rs:947-963`), so objects with larger groups
  are a layout readers already read. Giving the compactor the same setting
  makes `body` one extent of about 20 MB per object: about 280 GETs for the
  column, with no bridge to argue about. The flag's own help names the
  cost: a larger group raises the raw bytes a merge holds per input.
- *Do not fetch `ts` and `stream_ref` for a count.* The narrowest selection
  the reader offers holds both (`crates/ravel-logseg/src/columns.rs:59-62`;
  `crates/ravel-sql/src/logs_scan/mod.rs:637-638`, `:692`). `ts` is 1.97 GB
  of the tenant. When SKIP_IDX puts a block inside the window and no stream
  arm, row filter or pending erasure needs them, a count needs neither.

**S6, what changes.** `PhraseMatcher::matches` runs the tokenizer over each
cell until a match (`crates/ravel-logseg/src/phrase.rs:101-110`;
`crates/ravel-codec/src/tokenizer.rs:92-104`). For a cell that is all ASCII
(the tokenizer already tests this, `tokenizer.rs:83`), first search for the
query's longest token as an ASCII case-insensitive substring; with no hit
the cell cannot match, and with a hit the existing matcher decides. For an
ASCII cell a token equal to the query token is a substring of the cell, so
the pre-filter only rejects. Non-ASCII cells take today's path unchanged.

**Statements moved (predicted).** For a class H statement with `S` GB of
scan bytes today (its wire bytes less the 0.45 GB tail):

    bytes after S5   = 0.45 + 0.41 * S
    time from bytes  = 1.46 + 0.604 * bytes
    time from CPU    = 0.39 + 0.38 + 8.72 * S / 15      (halved by S6)
    predicted        = max(time from bytes, time from CPU)

| statement | S GB | today s | S5 alone | S6 alone | S5 + S6 |
|---|---|---|---|---|---|
| Q05 | 1.79 | 3.24 | max(2.17, 1.81) = 2.17 | 3.24 | max(2.17, 1.29) = 2.17 |
| Q11 | 3.28 | 3.30 | max(2.54, 2.68) = 2.68 | 3.30 | max(2.54, 1.72) = 2.54 |
| Q01 | 9.17 | 7.21 | max(4.00, 6.10) = 6.10 | 7.21 | max(4.00, 3.44) = 4.00 |
| Q08 | 12.94 | 9.73 | max(4.94, 8.29) = 8.29 | 9.73 | max(4.94, 4.53) = 4.94 |

After S4, class R joins: `body` alone is 5.79 GB, `1.46 + 0.604 * 5.79 =
4.96 s` from bytes and `0.39 + 57..71 / 15 = 4.2 to 5.1 s` from CPU, taken
as 6.0 s each.

**Predicted geomean after them:** S5 alone 6.39 s cold, 6.14 s hot. S6 alone
7.13 s cold, 6.90 s hot, which is no change: the bytes still bind, and the
0.15 s is the fit's residuals. Together 5.38 s cold, 5.16 s hot. On top of S1,
S7, S3, S4 and S2: 2.85 s cold, 2.68 s hot.

**Risk.** No format change, on two conditions the stage 0 checks: that
every reader treats PAGE_DIR as the authority on where a page is (ADR-5060
experiment S2), and that a larger compactor row group stays inside the merge
memory budget. The predictions rest on three assumed figures: the 0.41 byte
share applying to the surviving blocks; 8.72 core-s per GB, which comes from
the previous tenant and build; and S6 halving it, for which there is no
measured split of the 183 ns per row between decompression, copy and
tokenizing.

**Size.** S5 about 12 days, S6 about 6 days.

**Stage 0.**

1. `perf` on Q01 on the kept tenant. Expected self time: zstd 25% to 40%;
   tokenizer and matcher 40% to 60%; the decode copy 10% or less. If the
   tokenizer and matcher are under 25%, S6 is dead and S5's value is capped
   at the S5-alone column.
2. Q01, Q03, Q07 and Q10 under `--logs-fetch-policy byte-minimal` at 32, 128
   and 256 GET permits. Expected for Q01: wire bytes fall from 9.6 GB to
   between 3.5 and 5 GB; wall at 256 permits between 5.5 and 6.5 s (the CPU
   bound); wall at 32 permits above today's 7.21 s. If the bytes do not
   fall, the chunk arithmetic above is wrong for this tenant.
3. `ravel-cli rlog footprint` on the fresh tenant, for the object count, the
   per-column bytes and the row-group count this section assumes.

### S8. An exact token index with row sets

**What changes.** This is the term pack ADR-5060 decision 3 fixes the
direction of and does not authorise: one derived object per compaction
output, built from the token stream the bloom builder already stages
(`crates/ravel-codec/src/bloom.rs:302-356`), named by the compaction record
and then by HEAD. `crates/ravel-bench/src/token_census.rs` already encodes
its layers for measurement: a sorted, front-coded dictionary; block postings
per term; per-block row counts; block locators; and, optionally, per-term
row sets within a block (module doc, `:1-40`). The work spans
`ravel-maintain` (build beside L1, sweeper protection), `ravel-catalog` and
`proto/` (the carrier fields), `ravel-query` (pack reader, the coverage
partition of ADR-5060 decision 4), `ravel-logseg` (a scan that evaluates
only candidate rows) and `ravel-sql` (planning a statement onto the pack).

**Row sets are the layer that matters for this benchmark.** Per-block counts
answer a single-token count over blocks wholly inside the window: Q01, Q02
and Q30. Every other class H statement combines terms per row (AND, OR,
NOT, at least two of four), or needs the matching rows themselves (GROUP BY,
TopK). ADR-5060 decision 4 already says so: those shapes "use exact row sets
where present, otherwise verify candidate rows against bodies"
(docs/adrs/5060-token-index-plane-restore-provenance-and-io-budgets.md:262-264).
Verifying against bodies is today's scan. A pack with counts and no row sets
is predicted at 2.61 s after every scan step; with row sets, 1.26 s.

**Statements moved (predicted, cold).** One pack per compaction output is
8 packs for this tenant, whose rows sit in one ingest hour
(docs/adrs/5008-parquet-loader-map-key-resource-attributes.md:14-15). A pack
read is three dependent requests (metadata, dictionary block, postings and
row sets): about `0.39 + 3 * 0.07 = 0.6 s` with the floor.

| shape | statements | arithmetic | predicted s |
|---|---|---|---|
| one-token count | Q01, Q02, Q30 | floor + pack read | 0.60 |
| boolean count | Q03-Q07, Q09, Q28, Q29 | + row sets: a term in half the blocks is at most 61 thousand bitsets of 1 KiB, 63 MB; two to four terms at 1.66 GB/s | 0.80 |
| eight-term count | Q08, Q32 | + up to 0.5 GB of row sets | 0.90 |
| phrase count | Q10, Q11, Q12, Q14, Q15 | candidates from row sets, order verified on `body` pages of candidate blocks: `0.6 + 0.604 * 0.41 * S` | 1.43, 1.41, 1.05, 1.41, 1.36 |
| GROUP BY severity or scope, service filter | Q54-Q57, Q60, Q66, Q67, Q31 | row sets plus one small column's pages | 0.90 |
| GROUP BY minute | Q61, Q62, Q64, Q65; Q63 (phrase) | row sets plus `ts` pages of blocks that straddle a minute | 1.00; 1.61 |
| TopK newest 100 | Q68-Q70, Q72, Q75; Q71 (phrase); Q73 (no text) | exact candidate blocks ordered by maximum `ts`, a few hundred blocks' pages | 1.00; 1.20; 2.00 |
| LIMIT, no ORDER BY | Q76-Q78, Q80, Q83; Q79 (phrase) | pack read, then the first candidate blocks | 0.60; 0.70 |
| regex | class R | not moved by S8; see S9 | 6.0 after S4 and S5 |

**S8 depends on S5.** The GROUP BY, TopK and phrase rows above read a few
columns' pages for many blocks. Under today's bridge that is a whole-object
read again (section 1.3), so without S5 the pack moves only the count and
LIMIT rows: 2.57 s after the other scan steps, 3.85 s on the run as
measured.

**Predicted geomean after it:** cold 1.26 s, hot 1.13 s with the caches as
today, 0.91 s hot with S10. If the phrase statements gain only 20% over
today, cold is 1.39 s. If every indexed statement is 1.5 times slower than
the table, cold is 1.72 s.

**Risk: a frozen-format change, on four boundaries.** ADR-5060 decision 3
lists them (`:217-227`): a new `sys/compat` family; a compaction-record
proto field; a HEAD part field, which raises the HEAD version for the HEADs
that carry it; and a key location, which must be a new prefix because the
unreferenced-part sweep fails on a foreign key under `l1/`. It needs its own
ADR under the format-change procedure, with readers, sweeper protection,
retention, holds and erasure rebuild shipped before any writer.

The second risk is size, and it is the one that can kill the step. ADR-5060
gates the pack at 8% of live bytes with "every layer a format would enable"
counted (`:173-174`). The census stores a row set as 13-bit offsets up to
512 rows and as an 8,192-bit bitset above that, uncompressed
(`crates/ravel-bench/src/token_census.rs:31-35`, `:59-61`). A block of
templated log lines has many words that each occur in most rows; at 1 KiB
per such word, 100 words is 100 KiB against the block's roughly 112 KB of
stored bytes (13.68 GB over 122 thousand blocks). So uncompressed row sets
are predicted between 30% and 150% of live bytes, far over the gate. The
same templating is the way out: words of one template occur in exactly the
same rows, so their row sets are identical, and a block has few distinct
row sets. Stored once each they are predicted under 10% of live bytes. That
figure decides S8 and the census does not report it yet.

The prediction stands against a measurement and a standing decision, and
both have to be answered in S8's ADR. A row-granular full-text sidecar was
measured once at 52% and 58% of object bytes on two public log corpora in
8 MB objects, and was rejected on size
(docs/adrs/5060-token-index-plane-restore-provenance-and-io-budgets.md:105-112).
And ADR-0049 and ADR-0849 reject row-granular postings "because the scan
re-evaluates predicates anyway", a rejection ADR-5060 keeps "for candidate
selection" (`:116-120`). S8 as written here uses row sets for exactly that:
to select candidate rows and, for boolean counts, to answer without the
scan. So S8 is not an extension of ADR-5060. It asks the owner to reopen a
rejected alternative, on the evidence that the block-granular index alone is
predicted at 2.61 s on this benchmark against a 1.34 s target.

**Size.** About 50 days across three waves (the ADR and format procedure;
readers and protection; the builder and the planner), after the census gate.

**Stage 0.** On the kept tenant, `token_census --decide` with row sets
(issue #5071 runs it), plus two additions to the census:

1. The number of distinct row sets per block and their bytes when each is
   stored once. Expected under 10% of live bytes. Over 25%, a pack with row
   sets fails ADR-5060's gate by a wide margin and S8 needs a different
   representation or an amended gate before it is an epic.
2. `--term error`: expected blocks within 1% below the 53,445 the blooms
   keep, and rows equal to Q01's count from the run.
3. The base index share, which ADR-5060 predicts at 3% to 10% for this
   tenant, and the dictionary's own bytes, which S9 needs.
4. A timing probe with the encoded layers written to a scratch prefix: one
   cold read of the dictionary block, postings and row sets for Q06's two
   words. Expected 0.3 s or less on top of the floor.

### S9. Token predicates answered from the dictionary

**What changes.** The benchmark's regex, prefix, suffix and substring
statements are token-level by definition, and the adapter writes them as
`regexp_like` over the whole body anchored to token boundaries because Ravel
has no token-level operator (`benchmarks/searchbench/ravel/README.md:206`,
`:213-219`). Add SQL functions whose semantics are defined on the RLOG
tokenizer: a token with a given prefix, suffix or infix, and a token
matching a pattern (`crates/ravel-sql/src/logs_udf.rs` beside `has_word`,
pushed in `crates/ravel-sql/src/logs_pushdown.rs`). With S8 they resolve to
a set of dictionary terms, a range of the sorted dictionary for a prefix and
a scan of it otherwise, and then to the union of those terms' row sets.
Then retarget Q16 to Q21, Q25 to Q27, Q58, Q74 and Q82 in
`benchmarks/searchbench/ravel/queries.sql`, with the README's translation
table, the pins in `benchmarks/searchbench/searchbench.test.sh`, and an
amendment to ADR-4991 decision 6, which says translation is literal where
Ravel has the operator.

Recognising a token-anchored regex inside the planner would avoid the
adapter change, and is not proposed: it turns an answer on whether a
rewrite fires into a property of how a pattern was spelled.

**Statements moved (predicted, cold, with S8).**

| shape | statements | arithmetic | predicted s |
|---|---|---|---|
| prefix count | Q16, Q17, Q18, Q20, Q21, Q25 | pack read, a dictionary range, union of row sets | 0.80 |
| prefix, GROUP BY scope | Q58 | + one small column | 1.00 |
| prefix, TopK | Q74 | + newest candidate blocks | 1.20 |
| one-character wildcard, suffix, infix | Q19, Q26, Q27 | every dictionary block read and matched (band 0.8 to 3.0, by dictionary size) | 1.50 |

Without S8 these functions are worth what S4 is worth for the same
statements, since they would scan `body` through the tokenizer on the H
line. S9 is ranked as a step only on top of S8.

**Predicted geomean after it:** cold 0.90 s, hot 0.80 s with the caches as
today, 0.59 s hot with S10.

**Risk.** No format change beyond S8's. The answers must equal the regex
translation's, statement by statement: `check-hits` compares hits exactly,
so a divergence fails the run and cannot be shipped as a speed-up. Two
places to look: the tokenizer truncates a token past its byte cap
(`crates/ravel-codec/src/tokenizer.rs:96-101`), which a regex over the body
does not; and the Unicode class the patterns use against the tokenizer's
own notion of alphanumeric.

**Size.** 12 days after S8.

**Stage 0.** From the census dictionary on the kept tenant: the number of
terms with the prefixes `charg`, `ord` and `conn`; the number ending in
`tion` and containing `nnec`; and the dictionary's encoded bytes. Expected:
tens to a few thousand terms per prefix, and a dictionary under 300 MB,
which a cold full scan reads in under 0.2 s. A dictionary over 1 GB (bodies
that carry ids or numbers as tokens) puts Q19, Q26 and Q27 above 1 s each
and takes most of S9's margin away.

### 3.2 The cache policy and the hot figure

Hot is 0.97 of cold in this run because nothing a statement reads from a
data object survives to its next try. The targets' hot figure is 0.67 of
their cold one. This section says what Ravel's caches would hold, what each
policy is predicted to give, and what ADR-4991 would have to say.

**What exists, and what the run turned off.**

| cache | flag, default | holds | in this run |
|---|---|---|---|
| read cache | `--cache-max-bytes`, 25% of the memory budget (`services/ravel-server/src/config.rs:3671-3675`) | raw stored bytes of a data object, keyed by tenant, content hash, offset and length (`crates/ravel-cache/src/key.rs:113-117`); RAM, or RAM over disk with `--cache-dir` (`services/ravel-server/src/store.rs:69-79`) | off: `0` builds no cache (`store.rs:64`) |
| decoded cache | `--decoded-cache-max-bytes`, 0 (`config.rs:3855-3859`) | one decoded column of one block (`crates/ravel-logseg/src/decoded_cache.rs:4-7`, key at `:113-118`); RAM only; read and filled by the columnar scan (`crates/ravel-logseg/src/reader.rs:1724-1727`, `:1772-1775`) | off |
| catalog caches | on by default | HEAD for 30 s (`crates/ravel-catalog/src/config.rs:425`), snapshot parts, commit and compaction records | on |

Three facts about the read cache decide everything below.

- Every logs read goes through it when it exists: a whole object as one
  entry keyed `(0, object size)` (`crates/ravel-query/src/log_fetcher.rs:4033-4039`),
  up to the 64 MiB entry cap (`services/ravel-server/src/store.rs:23`); a
  ranged run under its own extent (`:6617-6619`); and the plan's tail
  sections (`:7038-7041`, `:6661-6664`).
- There is no cache of footers, directories or blooms apart from it. So
  `--cache-max-bytes 0` turns off Ravel's per-object metadata cache together
  with its data cache. What stays on in this run is the catalog only.
- A whole-object read admits no per-chunk entries (`:8926-8930`), so a
  statement that reads an object whole and one that reads ranges of it hold
  the same bytes twice under different keys. A mix of the 57 statements
  needs more cache than the 13.7 GB of live bytes.

There is no result cache and no plan cache on the SQL path (a search for
either name in `crates/` and `services/` finds only metric names and tests).

**What the caches would hold for these statements, on 64 GiB.**

- The tail sections a `has_word` plan reads: 0.45 GB for the tenant. Any
  setting holds them.
- The data objects: 13.7 GB once, more with both read shapes. The derived
  default of 25% of the memory budget is close to that, so the fit would
  depend on eviction order; 32 GiB in RAM, or a `--cache-dir` on the local
  NVMe, holds it with room.
- The decoded `body`: about 85 GB for the tenant, which does not fit. A
  decoded cache on this box holds at most a third of the bodies while taking
  memory from the read cache, and it does not save a fetch ("the pages are
  still fetched", `services/ravel-server/src/config.rs:3852-3854`). It is
  not a lever for statements that touch most blocks, which is most of this
  benchmark.

### S10. A metadata cache tier, with ADR-4991 amended

**What changes.** An admission scope for the read cache that admits only
extents outside BLOCKS (the suffix probe, FOOTER, FIELD_DIR, PAGE_DIR,
SKIP_IDX, STREAM_DIR, BLOOM, POSTINGS, KEY_IDX) and never a BLOCKS range or
a whole-object read. Files: a flag in `services/ravel-server/src/config.rs`
and `services/ravel-server/src/store.rs:63` (`build_cache`); the admission
points in `crates/ravel-query/src/log_fetcher.rs` (`:7038-7041` and
`:6661-6664` admit, the whole-object and BLOCKS paths at `:4033-4039` and
`:6617-6619` do not); the adapter's `start`; the kit's `judge`; and a dated
amendment to ADR-4991.

**Must ADR-4991 be amended? Yes, and it can be without giving up what the
leak check is for.**

- Decision 3 is titled "data off, metadata on" and gives as its reason that
  the published method "kept split metadata and marks and dropped data
  caches" (docs/adrs/4991-searchbench-on-s3.md:104-108). The flags it fixes
  are stricter than its title: they drop Ravel's footers, directories and
  blooms too, because those live in the data-object cache. The amendment
  states the scope by what is cached, not by a flag value: tail sections
  yes, BLOCKS bytes no.
- The leak check's purpose is that a hot figure was not served row data
  from a cache. Keep exactly that assertion, on the bytes it is about: a hot
  try whose BLOCKS bytes are more than 10% below its cold try's is a leak.
- Do not exempt the `plan` phase wholesale. `plan` also carries the
  whole-object plan fallback
  (`crates/ravel-query/src/phase_accounting.rs:166-169`), which is row data.
  Exempting the phase would let a cached whole-object plan read pass as
  metadata, which is the leak the check exists to catch. The amendment
  therefore needs the plan-byte attribution ADR-5060 decision 2.1 already
  authorises (tail-section bytes apart from whole-object plan bytes), and
  exempts tail-section bytes only, as it exempts `resolve` today.
- Add the opposite assertion, so the new setting is measured and not
  assumed: with the metadata scope on, a hot try's tail-section wire bytes
  are at most 5% of its cold try's. A run where the metadata cache did not
  work then fails instead of reporting a slow hot figure.
- Whether S8's packs count as metadata is an owner decision for the same
  amendment. They are index, not row data, but they are not directories
  either. The table in 3.1 gives the hot figure both ways: 1.13 s and 0.80 s
  with packs uncached, 0.91 s and 0.59 s with them cached.

**Statements moved (predicted, hot only).** The plan pass costs 0.36 to
0.41 s cold and 0.38 s hot today (Q77 hot 0.66 s less Q82 hot 0.28 s). With
the tails cached, the 0.45 GB transfer and the round trips go and the bloom
probing stays: `-0.30 s` on the hot try of each class H statement and of
Q77, Q78, Q79 and Q83 (Q77 0.66 to 0.36, Q01 7.00 to 6.70). After S8, a
statement answered from a cached pack is the hot floor plus set arithmetic:
0.40 s for counts and boolean counts, 0.45 s for prefix counts and LIMIT
shapes, 0.70 to 0.80 s where a column is still read, and the cold figure
less 0.35 s for a phrase, whose bodies are row data and are still fetched.

**Predicted geomean after it:** cold unchanged. Hot 6.60 s today (from
7.07 s); 2.43 s after every scan step; 0.91 s after S8; 0.59 s after S9.

**Risk.** No format change. The risk is to the method: a hot column that is
no longer "everything off" must say what was cached and assert it, or the
figure cannot be compared with anything.

**Size.** 5 days, plus the amendment.

**Stage 0.** One session on the kept tenant with the server started by
hand, once with the adapter's flags and once with `--cache-max-bytes` at
32 GiB. Run Q77, Q01, Q11 and Q81, three tries each after a restart.
Expected with the cache on: Q77's hot `plan` wire bytes 0 and its hot time
between 0.33 and 0.40 s, which is what S10 gives every plan-only statement;
Q01's hot time between 5.3 and 6.0 s, which is S11's prediction. If Q77 hot
stays above 0.55 s with zero plan bytes, the plan pass is CPU and S10 is
worth a third of its prediction.

### S11. The data cache on

**What changes.** Only the adapter's `start` flags: `--cache-max-bytes` at
32 GiB or a `--cache-dir` on the NVMe. It is a different method from the
published one, which has data caches off
(docs/adrs/4991-searchbench-on-s3.md:45-46), so it is a second, labelled
column and never the headline, and the leak check is inverted for that run.

**Statements moved (predicted, hot only, today's code).** A repeat of a
statement finds every plan and scan read in the cache, so the fetch goes and
the matching stays.

| class | arithmetic | hot today s | predicted hot s |
|---|---|---|---|
| H | `0.28 + 0.10 + 8.72 * S / 15` | Q05 3.13, Q01 7.00, Q08 9.46 | 1.42, 5.71, 7.90 |
| F with a plan pass | hot floor + bloom probing | 0.66 to 0.85 | 0.38 |
| W, LIMIT only | the plan reads 12.9 GB from memory, taken as 1.5 s | 7.65 to 7.77 | 1.5 |
| W with a scan | `1.5 + 8.72 * S / 15` | Q31 12.54; Q73 20.14 | 5.87; 13.45 |
| R, U | CPU-bound already | 11.8 to 53.1 | unchanged |

With a read cache present the scan also changes shape: objects are striped
across partitions (`crates/ravel-sql/src/logs_scan/mod.rs:2612-2617`), so a
hot try does not run the plan its cold try ran. That may help class H
beyond the table; it was not modelled.

**Predicted geomean after it:** cold unchanged; hot 4.84 s today. After S8,
S9 and S10 it adds little: 0.59 s to 0.52 s.

**Why it does not reach 0.89 s.** The data cache removes bytes. Class H is
within a factor of 1.2 to 1.35 of its matching CPU and class R is CPU
already, so 43 of the 57 statements keep most of their time. The hot target
needs the statements to stop matching bodies (S8, S9), and then needs the
hot try not to re-read what planned it (S10).

**Risk.** The method, as above. Memory: 32 GiB of cache beside the decode
working set on a 64 GiB box.

**Size.** No code. One query round.

**Stage 0.** The same session as S10's.

### 3.3 The considerations the task names, and where each landed

| consideration | finding | step |
|---|---|---|
| scan and decode throughput per core | a pushed `has_word` scans about 5.5 M rows per core-second (183 ns per row, from ADR-5060's 80 core-s); a regex above the scan about 3.2 M (313 ns per row, from 88% busy over 22.2 s). Both predicted from the previous tenant's CPU figures | S6, S4 |
| parallelism across 16 cores and 8 shards | shards play no part in a read. 32 partitions, 32 GET permits, 15 decode permits; with the caches off one object is decoded on one thread (section 1.3) | S7 |
| S3 fetch concurrency and request size | the plateau is 10.4 to 12.4 Gbit/s and the marginal rate 13.2 Gbit/s, so the network holds at most `15 / 10.4 = 1.44` times. Whole objects are one GET of about 49 MB; the plan's GETs average 0.8 MB | S7, S5 |
| whole-body columns fetched when less would do | every `body` statement moves all columns (the 6.3 MB bridge against 1.95 MB between `body` chunks); a count also fetches `ts`; a `service.name` plan fetches everything | S5, S1 |
| a pre-filter or an index instead of `body` | none exists for regex; the bloom drops blocks and cannot count | S4, S6, S8 |
| regex and LIKE cost, literal pre-filters | the regex runs above the scan on a copied Arrow array with no literal pre-filter of Ravel's own | S4, S9 |
| count-only fast paths | none applies to a text predicate today (`crates/ravel-sql/src/logs_scan/mod.rs:2807-2808`; `crates/ravel-logseg/src/reader.rs:2546`). Block statistics hold time and stream bounds, numeric min and max, and no token counts (`crates/ravel-logseg/src/skip_index.rs:36-45`) | S8 |
| TopK | ascending only (`crates/ravel-sql/src/logs_scan/threshold.rs:113-118`) | S2 |
| LIMIT | reaches the scan only under exact filters; under any filter the plan pass runs to the end first (`crates/ravel-sql/src/logs_scan/plan.rs:747-749`) | S3, S4, S12 below |
| the per-query fixed floor | 0.39 s cold, 0.28 s hot. It is 29% of the cold target's 1.34 s and 31% of the hot target's 0.89 s. By the code it is one generation-history GET, the HEAD read every 30 s, and one to nine concurrent LISTs, before any data read | open questions 7 and 8 |
| the cache policy | section 3.2 | S10, S11 |
| the method and the adapter | below | S1, S9 |

**S12, a small step outside the table: stop the plan pass early under a
pushed LIMIT.** Q77, Q78, Q79 and Q83 plan every object, 0.45 GB in about
570 GETs, to return 100 rows that the first few objects hold. With exact
filters the scan already stops at the limit
(`crates/ravel-sql/src/logs_scan/scan.rs:1999-2001`); the plan pass does not
(`crates/ravel-sql/src/logs_scan/plan.rs:747-749`). Planning objects in
waves until the limit is met takes those four from 0.75 to 0.93 s to about
0.45 s (floor plus one wave; predicted), and Q76, Q80 and Q81 with them
after S1. Alone: `(0.45 / 0.80)^(4 / 57) = 0.96`, 6.99 s cold. After S1,
seven statements: 0.93 times. About 5 days. No format change. Its answers
are a legitimate subset only for a LIMIT with no ORDER BY, which is the
shape ADR-4991's amendment already treats as variable from try to try.

**What the method and the adapter cost that is not the read path.**

- *The declaration order.* `load` declares the typed columns after
  compaction, and declares no key index
  (`benchmarks/searchbench/ravel/load:65-73`). The eight class W statements
  then plan by reading 12.9 GB each. That is 17% of the log-sum, and it is
  the adapter's order of steps that selects the slow path. It is still a
  defect of the read path that an undeclared tenant pays it (S1's engine
  route).
- *The regex translation.* Eleven statements that are token-level by
  definition run as whole-body regexes because there is no token-level
  operator to translate to. That is 30% of the log-sum (S9).
- *Q09's expansion.* "At least two of four" is written as six ANDs under an
  OR, twelve `has_word` call sites. No other spelling is pushed either, so
  the fix is in the engine (S3).
- *`severity_num >= 13`.* A range on a fixed column is not pushed: declared
  resolution refuses fixed names (`crates/ravel-sql/src/logs_pushdown.rs:761-763`).
  Q69 therefore keeps a filter above the scan and takes 9.38 s where Q64
  takes 8.74 s for the same 12,153 MB. One statement, 0.64 s.
- *The time windows prune nothing.* The corpus spans 00:00:00 to 00:29:24
  (docs/adrs/4991-searchbench-on-s3.md:23), inside both the 30-minute and
  the 6-hour windows. That is the benchmark's design and costs Ravel only
  the `ts` it still fetches (S5).
- *Stream identity per pod.* ADR-5008 spread each service over every shard
  and object to fix the load. A consequence for reads is that no object can
  be pruned by service ("segments pruned" is 0 on every row), and a
  service's blocks are scattered through each object, so the bridge reads
  the whole object for a 43% service (Q73's 12.4 GB scan). A tenant
  clustering key exists (`services/ravel-cli/src/main.rs:510`, ADR-2135)
  and was not evaluated here (open question 9).
- *Not a cost.* The timing is curl's round trip
  (`benchmarks/searchbench/ravel/README.md:112-113`), results are at most
  100 rows or a few groups, and the audit pipeline is off by default. The
  restart before a cold try costs about 0.1 s (Q82: 0.39 s against 0.28 s).

## 4. Recommended first epics

One step serves both targets: the exact token index with row sets (S8). It
is also the step with a frozen-format change, a 50-day size and a size gate
it may fail. So the recommendation is three pieces of work that can start
now and do not wait on each other:

| | what | serves | predicted, cold / hot s | starts with |
|---|---|---|---|---|
| A | plan and match in the reader (S1, S3, S4) | cold, by gain per day | 7.28 to 5.01 / 7.07 to 4.82 | an epic now |
| B | the token index with row sets (S8, on S5) | cold and hot; the step each target depends on | 2.85 to 1.26 / 2.68 to 1.13 | its stage 0 now; the epic only if the census passes |
| C | a metadata cache tier and the ADR-4991 amendment (S10) | hot | hot 7.07 to 6.60 today; 1.13 to 0.91 after B | an epic now |

S2 and S7 are the next additions to A (4.42 s cold with S2, 4.16 s with S2
and S7; hot 4.24 s and 3.94 s). S5 with S6 is the epic after A, and B needs
S5 whichever order they land in. S9 follows B.

Neither target is reached by A or C. Stating that is the point of the
table: A is the cheapest fifth of the distance, and whether the rest exists
is decided by B's stage 0, which costs days, not an epic.

**Preconditions for every stage 0 below.** Each is stamped into the result
next to the figures, and the expected figures are posted on #5085 before
the first statement runs.

- The binary is built from one recorded `main` SHA and run from a path that
  names the SHA.
- The tenant is the kept `otel_logs_1b` tenant: catalog folded to the last
  write, typed columns declared, on-object RLOG version audited, and the
  object count, row-group count and live bytes read from `ravel-cli rlog
  footprint` (this report assumes about 280 objects and 13.68 GB).
- The server runs with the adapter's flags
  (`benchmarks/searchbench/ravel/start`) unless the item says otherwise,
  with a restart and a page-cache drop before each cold try.
- Each run records CPU busy and received MB/s per second beside the
  statement's `stats.phases[]`, because every prediction in section 3 turns
  on which of the two binds.

### 4.1 Epic A, cold: plan and match in the reader

**Intent.** Twenty-two of the 57 common searchbench statements take a slow
path that no persistent format forces on them. Eight filter on
`"service.name" = ...` and plan by reading every object whole, 12.9 GB
before the scan starts, because an equality arm with no KEY_IDX answer has
no tail-only plan. Eleven evaluate a body regex above the scan on a copied
Arrow string array, at about 313 core-seconds a statement. Three (Q09, Q28
and Q29) keep a boolean shape of `has_word` above the scan. Make each of
these a reader predicate planned from the object's tail. Plan an equality on
a declared resource attribute from STREAM_DIR and the tail sections, as
`has_word` has been planned since ADR-5009, and have the benchmark adapter
declare its typed columns and a `service.name` key index before the load
instead of after it. Push any AND, OR and NOT tree of `has_word` on one
column into the reader, with a bloom prune that treats NOT as unknown. Match
a body regex or LIKE in the reader on the decoded page behind an exact
literal pre-filter, keeping the builtin's regex library as the verifier.
Answers do not change, and each pushed form is accepted on a differential
test against the unpushed one. No frozen format changes. Predicted on
`otel_logs_1b`: cold geomean 7.28 to 5.01 s, hot 7.07 to 4.82 s. The three
parts move disjoint statements, so their log gains add:
`ln(7.276/6.07) + ln(7.276/7.01) + ln(7.276/6.23) = 0.181 + 0.037 + 0.155 =
0.373`, and `7.276 * exp(-0.373) = 5.01`. Size: about 22 days of executor
work in three independent tasks (7, 5, 10), plus 2 days and one reload for
the adapter.

**Stage 0.**

| # | measurement | expected (predicted) | if it misses |
|---|---|---|---|
| 1 | Q81 cold, `stats.phases[]` | `plan` wire bytes 12.9 GB (band 12.5 to 13.3); `plan_full_reads` within 10% of the object count; no KEY_IDX bytes | the class W reading in section 1.3 is wrong; re-derive S1 before any task |
| 2 | Q76 cold and hot, same fields | the same plan bytes on both tries; wall 8.31 s cold and 7.74 s hot as in the run (band 7.3 to 8.8) | the plan read is being cached or carried somewhere this report did not find |
| 3 | `perf` on Q16, whole server, cold try | self time: regex automaton 45% or more; Arrow string building, `memcpy` and UTF-8 checks 15% or more; zstd 25% or less; CPU busy 85% or more | regex under 25%: S4 is worth less than half its prediction and leaves the epic |
| 4 | Q09's plan (EXPLAIN) and CPU busy | a filter above the scan with 12 `has_word` call sites; every block scanned; CPU busy 90% or more | Q09 is bound by something else; S3 keeps only Q28 and Q29 |
| 5 | Q28 against Q01, Q29 against Q06, three cold tries each | Q28 slower by 1.05 s (band 0.7 to 1.4), Q29 by 1.35 s (band 0.9 to 1.8), at equal wire bytes | the extra is not the filter above the scan |
| 6 | the 100M slice loaded with the declaration first and `--key-index service.name --readers-rolled-out`, then Q81 | `plan` wire bytes under 5% of the slice's live bytes; `plan_full_reads` 0; hits equal to the slice's pinned band | the adapter route is dead; the engine route carries S1 alone |

The epic's own acceptance figures, to be posted with the stage 0 results:
on a full fresh run, cold geomean 5.01 s (band 4.6 to 5.5); Q81 0.80 s (band
0.6 to 1.1); Q16 9.7 s (band 8.5 to 11.5); Q09 8.7 s (band 7.5 to 10.5).
`check-hits` passes with no band changed.

### 4.2 Epic B, cold and hot: the token index with row sets

**Intent.** After every step that still scans bodies, the cold geomean is
predicted at 2.85 s, twice the cold target: 32 statements read between 2 and
13 GB each to answer a question about which rows hold a word. Build the
exact token index whose direction ADR-5060 decision 3 fixes: one derived
object per compaction output, holding a sorted dictionary, block postings,
per-block row counts and per-term row sets, written from the token stream
the bloom builder already stages, named by the compaction record and by
HEAD, and read under the coverage contract of ADR-5060 decision 4 so that a
row outside a pack is scanned as today and no answer changes. Plan
single-token counts from the counts, boolean shapes from row-set arithmetic,
and GROUP BY, TopK, LIMIT and phrase statements by reading only the pages of
candidate rows, which needs reads narrowed to the wanted columns (S5) to
land first. This is a frozen-format change on four boundaries (a
`sys/compat` family, a compaction-record field, a HEAD part field with its
HEAD version, and a new key prefix) and it runs under its own ADR and the
format-change procedure, with readers, sweeper protection, retention, holds
and erasure rebuild shipped before any writer. Predicted on `otel_logs_1b`:
cold 2.85 to 1.26 s and hot 2.68 to 1.13 s on top of the scan steps; 0.90 s
and 0.80 s with the token-level functions of S9; hot 0.91 s and 0.59 s with
epic C. Size: about 50 days in three waves, and 12 more for S9.

**Stage 0.** This is the census ADR-5060 already gates the pack on (issue
#5071), with the additions that decide whether row sets are affordable. It
is a measurement task, and it runs now.

| # | measurement | expected (predicted) | if it misses |
|---|---|---|---|
| 1 | `token_census --decide` with row sets on the kept tenant | base index share 3% to 10% of live bytes, against a go bound of 8% and a stop bound of 12% (`crates/ravel-bench/src/token_census.rs:805-808`); build cost at or under the go bound of 2.5 microseconds per row | a stop: no epic. Between the bounds: experimental only under ADR-5060, and the owner decides |
| 2 | new figure: distinct row sets per block, and their bytes with each stored once | under 10% of live bytes; uncompressed per-term row sets 30% to 150% | over 25% stored once: row sets need another representation or an amended gate before B is an epic; a pack with counts only is worth 2.61 s, not 1.26 s |
| 3 | `--term error` | blocks within 1% below the 53,445 the blooms keep; rows equal to Q01's count in the run | the census tokenizer and the reader's disagree; fix before any figure is used |
| 4 | dictionary encoded bytes; terms with prefixes `charg`, `ord`, `conn`; terms ending `tion`; terms containing `nnec` | dictionary under 300 MB; tens to a few thousand terms per prefix | over 1 GB: Q19, Q26 and Q27 stay above 1 s and S9's margin goes |
| 5 | timing probe: the encoded layers written to a scratch prefix, one cold read of dictionary block, postings and row sets for Q06's two words | 0.3 s or less on top of the 0.39 s floor; three dependent GETs per pack | over 0.6 s: every row of S8's table moves up by the excess, and 8 packs times the excess is the new floor |
| 6 | offline, from SKIP_IDX and the census: for Q54 and Q61, the candidate blocks whose pages a narrowed read would fetch, and their bytes | under 1 GB each | the GROUP BY rows of S8's table (0.90 and 1.00 s) are too low; recompute the 1.26 s |

Item 2 is the one figure in this report that can remove the route to the
cold target, and nothing in the tree reports it today. It also has a
decision attached that a measurement cannot make: row sets used to select
candidate rows are an alternative ADR-0049 and ADR-0849 rejected and
ADR-5060 kept rejected (see S8, Risk). Epic B's ADR has to reopen that, and
the stage 0 figures are the case for doing so.

### 4.3 Epic C, hot: a metadata cache tier, with ADR-4991 amended

**Intent.** The benchmark's hot try runs with `--cache-max-bytes 0`, which
ADR-4991 decision 3 describes as data off and metadata on. In Ravel the
footers, directories and blooms of a data object are cached nowhere but in
that data cache, so the hot try re-reads 0.45 GB of tail sections in about
570 GETs for every statement that plans, and hot is 0.97 of cold. Add an
admission scope to the read cache that keeps only extents outside BLOCKS and
no whole-object read, turn it on in the adapter, and amend ADR-4991 so the
policy is stated by what is cached and not by a flag value. The leak check
keeps its purpose and gets sharper: a hot try whose BLOCKS bytes are more
than 10% below its cold try's still fails; tail-section bytes are exempt,
which needs the split of plan bytes into tail-section and whole-object bytes
that ADR-5060 decision 2.1 authorises; and a new assertion fails a run whose
hot tail-section bytes are above 5% of its cold ones, so the cache is
measured and not assumed. The amendment also decides whether epic B's packs
count as metadata. No frozen format changes and no answer changes. Predicted
on `otel_logs_1b`: hot 7.07 to 6.60 s on today's code (0.30 s off the hot
try of 36 statements), cold unchanged; hot 0.91 s after epic B and 0.59 s
after S9, against 1.13 s and 0.80 s without it. Size: 5 days and the
amendment.

**Stage 0.** One session, the server started by hand, no code change.

| # | measurement | expected (predicted) | if it misses |
|---|---|---|---|
| 1 | Q77, Q01, Q11 and Q81 with the adapter's flags, one cold and two hot tries each | hot `plan` wire bytes equal to cold; Q77 hot 0.66 s, Q01 hot 7.00 s, as in the run | the session does not reproduce the run; stop |
| 2 | the same with `--cache-max-bytes` at 32 GiB | Q77 hot `plan` wire bytes 0 and hot wall 0.33 to 0.40 s | Q77 hot above 0.55 s with zero plan bytes: the plan pass is CPU, and C is worth a third of its prediction |
| 3 | same session, Q01 hot | 5.3 to 6.0 s with zero wire bytes, which is S11's figure and not C's; it bounds what any cache can give class H while the matching stays | under 4 s: matching is cheaper than section 1.2 says, and the bytes-only steps (S5, S7) are worth more than predicted |
| 4 | same session, Q81 hot | under 1 s: the whole-object plan read is served from the cache, which is the leak the amended check has to keep catching | if the amended check as drafted would pass this try, the draft is wrong |
| 5 | resident memory and cache occupancy after the four statements, and the tail-section bytes per object | tail sections total 0.45 GB (band 0.40 to 0.50) for the tenant, so a metadata tier of 1 GiB holds all of it | above 2 GB: size the tier from the measured figure |

## 5. Open questions only a measurement on the box can answer

Each question names the measurement, the figure this report expects
(predicted), and what the answer decides. The numbers are the ones the text
above cites. Questions 1, 2, 5 and 6 can each move the ranking; the rest
move a band.

1. **Is class H bound by CPU today?** ADR-5060's 80 core-seconds for Q01
   comes from the previous tenant and an older build. Measure CPU busy per
   second and a `perf` profile through Q01, Q08 and Q05 cold at `a5714c4af`
   or later. Expected for Q01: 10 to 12 of 16 cores busy (`80 / 7.21 =
   11.1`), which is 67% to 80% of the 15 read permits. Above 14 cores, the
   read gate binds: S5 and S7 are worth little alone and S6 goes first.
   Below 8, bytes bind alone and S5's value is its S5-alone figure or
   better.
2. **What is the usable network ceiling?** The fastest statements reach
   12.4 Gbit/s (Q76, Q80) against a rated 15. Fetch every object of the
   tenant whole and discard the bytes, at 32, 64 and 128 connections, and
   record received MB/s per second. Expected 1,550 to 1,850 MB/s. At
   1,550 MB/s the box is already at its ceiling on class W and every
   prediction of the form `0.604 * GB` is a floor, not an estimate. At
   1,850 MB/s there is 19% left that S7's concurrency could buy.
3. **What is the 0.7 s of class H's intercept that the table does not
   attribute?** Section 1.2 reads it from the code as the slowest object:
   one unit, fetched on one connection, matched on one thread. Measure the
   per-partition timeline of Q05 (the time each object's fetch ends and its
   decode ends). Expected: the last object ends 0.5 to 0.7 s after the plan
   pass, and the median object ends in half that. If the objects end
   together, the 0.7 s is somewhere else and S7's stripe buys nothing.
4. **What is the fresh tenant's shape?** This report assumes about 280
   objects of about 49 MB, 3,820 row groups, 122 thousand blocks, and `body`
   at 41% of stored bytes. `ravel-cli rlog footprint` on the tenant gives
   all four. Expected within 5% of each. The `body` share scales S5 and the
   class R figure after S4 directly: at 55% in place of 41%, S5's gain on
   Q01 falls by about a quarter.
5. **How do the 183 ns per row of a pushed `has_word` split?** `perf` on
   Q01. Expected self time: zstd 25% to 40%, tokenizer and matcher 40% to
   60%, the decode copy 10% or less. S6 is a bet that the tokenizer share
   can be halved by an exact byte pre-filter, and there is no measurement of
   that share at all.
6. **How large are row sets when each distinct set in a block is stored
   once, and how large is the dictionary?** The census with the addition in
   section 4.2. Expected under 10% of live bytes and under 300 MB. This
   decides whether epic B exists (row sets) and whether S9's wildcard
   statements land near 1.5 s (dictionary).
7. **What does the floor consist of, and what does a LIST round cost?**
   Q82's 0.39 s cold and 0.28 s hot are read from the code as one
   generation-history GET, the HEAD read, one to nine LISTs and the first
   block. Time Q82 with phase timings in two sessions, one before and one
   after the clock crosses the hour past the HEAD watermark (1 LIST against
   9). Expected: a LIST round of 0.03 to 0.08 s, and 0.10 s of the cold
   figure from the restart. The floor is 29% of the cold target, so after
   epic B this is the next bottleneck and it has not been profiled.
8. **What are the first-byte latency and the per-connection throughput of
   S3 from this box, and does S3 throttle above 32 concurrent GETs on one
   prefix?** The fetch policy prices a request at 70 ms and 90 MB/s
   (6.3 MB), but the plan pass's rounds take 20 to 23 ms (section 1.2).
   Measure time to first byte for 64 KiB, 1 MiB and 8 MiB ranges, MB/s for a
   49 MB GET, and the count of 503 responses at 64, 128 and 256 concurrent
   GETs. Expected: first byte 15 to 30 ms, 80 to 150 MB/s per connection, no
   503 at 128. If the first byte is 25 ms, the true request cost is about
   2.3 MB (`0.025 * 90`), the bridge is reading up to 4 MB too much per gap,
   and a cost profile measured on the box is a change of one constant that
   gives part of S5 for nothing.
9. **Does a tenant clustering key that leads with `service.name` let class W
   and the service-filtered TopK prune objects or blocks?** Not evaluated
   here. Load the 100M slice with and without it and compare Q73 and Q31:
   blocks scanned and wire bytes. Expected, if a service's rows become
   contiguous: Q73's scan bytes fall from 91% of live bytes toward the
   service's 43% share. It changes the load, so its cost on load time and on
   the ADR-5008 fix has to be measured in the same run.
10. **Which tries does the headline hot geomean use?** The table's hot
    medians give 7.073 s and the headline is 7.018 s. Recompute from the
    run's `stats.jsonl` with both rules (median of tries 2 and 3 pooled;
    median over rounds of the faster of the two). Expected: the second rule
    gives 7.018 s. Until then every hot figure here is against 7.07 s.
11. **Does `ravel-cli load` write KEY_IDX and declared-field statistics when
    the declaration is made just before it?** The in-process flush was not
    traced to the declaration read. The 100M load in section 4.1, item 6,
    answers it. Expected yes. If no, S1's adapter route is dead and the
    engine route (7 days) is the only one.
12. **How wide is the run-to-run spread of a statement?** The class H fit
    has an rms residual of 0.31 s, and several predicted gains (S3 on Q28,
    S7 on class F, S10 on Q77) are of that size. From the rounds in the
    run's `stats.jsonl`: the spread of each statement's cold try.
    Expected under 5% for statements above 3 s and under 0.1 s for class F.
    A wider spread means the small steps cannot be confirmed on one run and
    need their own repeated measurement.
13. **Why is Q73 4.0 s over the class H line, and Q19 9 s over Q16?** `perf`
    on each. Expected for Q73: the sort and the four-column materialisation
    of 43% of all rows above the scan, which S2 removes. Expected for Q19:
    the regex automaton. Its pattern has a character class in the middle of
    the word (`benchmarks/searchbench/ravel/queries.sql:63`), so the longest
    literal every match must contain is the three bytes `che`, and S4's
    pre-filter passes more rows to the verifier than it does for Q16. If the
    share of rows containing `che` is above 20%, Q19's row in S4's table
    (9.72 s) is too low.

One question the box cannot answer and a full clone can: whether the read
path at `a5714c4af`, the SHA of the run, matches `65270fe`, where every
`file:line` here was read. `git diff a5714c4af 65270fe -- crates/ravel-query
crates/ravel-sql crates/ravel-logseg` on a full clone settles it. The
stage 0 items re-check the code facts the largest predictions rest on (the
whole-object plan read, the regex above the scan, the unpushed boolean
shape), so a difference in those shows there first.

## Found while reading, reported and not fixed

- The help text of `ravel-cli`'s `--key-index` flag says "Queries do not
  read the index yet" (`services/ravel-cli/src/main.rs:1678-1679`).
  docs/query-engine.md:1059-1064 describes the keyed plan route that probes
  KEY_IDX, and `crates/ravel-query/src/log_fetcher.rs:7279-7285` is the
  probe's decline path. The help text is stale.
- ADR-4991 decision 3 is titled for data caches off and metadata caches on
  (docs/adrs/4991-searchbench-on-s3.md:104-108), and the flags it fixes also
  drop the footers, directories and blooms of every data object, because
  Ravel caches those only in the data-object read cache
  (`crates/ravel-query/src/log_fetcher.rs:7038-7041`, `:6661-6664`). Section
  3.2 and epic C treat it as a decision to amend, not as a defect.
- The run's headline hot geomean (7.018 s) is not what the table's hot
  medians give (7.073 s); see open question 10.
