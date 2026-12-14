# Scatter route scratch on real shard-hours with lz4 pieces (issue #3853)

[scatter-scratch-2026-12-07.md](scatter-scratch-2026-12-07.md) measured
the lz4 scratch factors on the 57-field synthetic fixture: 3.148 times the
stored bytes at 4 GiB groups and 5.213 times at 256 MiB groups. The real
shard-hour figure was only predicted, at about 2.3 to 2.6 times, from the
1.62 times it spilled with zstd pieces (ADR-3853, lz4 scratch amendment).
This file records the real figure, from the scatter route's own log lines
in the def6 ceiling runs.

## Result

| Figure | Measured | Band | Source of the band | Verdict |
|---|---|---|---|---|
| Scratch over stored, real shard-hour, lz4, 256 MiB groups | 1.985 to 2.015 (14 units) | 2.3 to 2.6, predicted | ADR-3853, lz4 scratch amendment (2026-12-09) | **miss, below the band** by 0.29 to 0.32 |
| Same figure against the route's need | 1.985 to 2.015 | at most 3.0 (`rlog_scatter_scratch_need_percent`, 300; a unit past it is refused as `scratch_need`) | ADR-3853, scatter default amendment | in the band; no unit refused |

The def6 pre-registration (issue #3853 comment 7703573355) registered
ingest, CPU and backlog figures, not this one. The band of record is
therefore the ADR's prediction, written on 2026-12-09, before these runs.

The miss is low: the prediction scaled the zstd-piece factor by the
fixture's own growth with lz4 pieces (1.40 to 1.59 times), and real hours
grew by about 1.23 times (2.0 over 1.62). Missing low leaves the 300
percent need with more margin than planned, and changes no decision.

| Run | Ingest hour bucket | Shard | Rows | Stored bytes | Scratch bytes | Group memory | Scratch over stored |
|---|---|---|---|---|---|---|---|
| def6a | 499239 | 0 | 68539087 | 4769382488 | 9467545480 | 268435456 | 1.985 |
| def6a | 499239 | 3 | 70266355 | 4953739437 | 9906720798 | 268435456 | 2.000 |
| def6a | 499239 | 2 | 70487033 | 4882333581 | 9766271628 | 268435456 | 2.000 |
| def6a | 499239 | 1 | 71350635 | 4980798689 | 9971395186 | 268435456 | 2.002 |
| def6a | 499240 | 0 | 123091483 | 8560207433 | 17097902074 | 268435456 | 1.997 |
| def6a | 499240 | 3 | 126182135 | 8890675408 | 17884067626 | 268435456 | 2.012 |
| def6a | 499240 | 1 | 128125561 | 8938366913 | 17999489413 | 268435456 | 2.014 |
| def6b | 499239 | 0 | 64951065 | 4511443183 | 8970275940 | 268435456 | 1.988 |
| def6b | 499239 | 3 | 66588035 | 4686397657 | 9386464551 | 268435456 | 2.003 |
| def6b | 499239 | 2 | 66790694 | 4618850790 | 9252129777 | 268435456 | 2.003 |
| def6b | 499239 | 1 | 67608104 | 4712238142 | 9445806944 | 268435456 | 2.005 |
| def6b | 499240 | 0 | 140669274 | 9759630742 | 19522548682 | 268435456 | 2.000 |
| def6b | 499240 | 3 | 144200138 | 10137703265 | 20421136963 | 268435456 | 2.014 |
| def6b | 499240 | 2 | 144701042 | 9995248445 | 20142090746 | 268435456 | 2.015 |

The fields are:
- **Rows** and **stored bytes**: `rows` and `stored_bytes` on the "scatter route built the unit" line.
- **Scratch bytes**: `scratch_bytes` on the "scatter spill wrote the unit's rows to scratch" line. These are the bytes written to the scratch extents, lz4 frames included.
- **Group memory**: `group_memory_bytes` on the route line.

Bucket 499239 is ingest hour 15Z, which the runs started partway through. Bucket 499240 is 16Z, a full hour. Two of the 16 units are missing from the table, and neither was refused:
- def6b's shard 1 for 16Z was not built before the run was stopped.
- def6a's shard 2 for 16Z was built. Its unit ran from 19:01:03Z to 19:18:12Z, which is after the server logs were pulled at about 19:16Z, so its spill and route lines are not in the pulled set.

## Stamp

| What | Value |
|---|---|
| Date | 2026-12-14 |
| Image | `def6-5d026b306`, main at a3909e5e7, default flags |
| Load | def6a 140,000 lines/s, def6b 160,000 lines/s, logs benchmark corpus, 4 shards |
| Node | one n2d-standard-8 per run, scratch on local SSD |
| Pre-registration and readout | issue #3853, comments 7703573355 and 7711001564 |

## Caveats

- One corpus. A shard-hour with more distinct streams per input group
  writes more fragments per row and so more scratch; the synthetic
  fixture's 5.213 is the known worst case at 256 MiB groups.
- The factor depends on group memory: the fixture's falls from 5.213 at
  256 MiB to 3.148 at 4 GiB. These runs used only 256 MiB.
