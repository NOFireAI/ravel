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

## 2. Arithmetic of the targets, cold and hot

## 3. Candidate steps, ranked

## 4. Recommended first epics

## 5. Open questions only a measurement on the box can answer
