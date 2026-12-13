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
| H: `has_word` planned from blooms, then scanned | Q01-Q08 less Q09, Q10-Q12, Q14, Q15, Q28-Q30, Q32, Q54-Q57, Q60-Q65, Q67, Q69-Q71, Q75 | 32 | 6.01 | 5.91 | 50.7% |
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
   intercept, 1.46 s, is what a `has_word` statement pays before bytes: it is
   2.6 times the 0.57 s mean of the three F statements that run the same
   plan and stop (Q77, Q79 and Q83 less the 0.39 s floor is 0.36 to
   0.41 s of plan). Section 1.2 splits the intercept.
3. **The same 13,682 MB takes 12.1 s to 53.2 s.** Q27, Q26, Q16, Q19 and Q09
   read the same bytes in the same 691 GETs. The spread is CPU above the
   fetch, not the fetch.

## 2. Arithmetic of the targets, cold and hot

## 3. Candidate steps, ranked

## 4. Recommended first epics

## 5. Open questions only a measurement on the box can answer
