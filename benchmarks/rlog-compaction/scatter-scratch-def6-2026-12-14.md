# Scatter route scratch on real shard-hours with lz4 pieces (issue #3853)

[scatter-scratch-2026-12-07.md](scatter-scratch-2026-12-07.md) measured
the lz4 scratch factors on the 57-field synthetic fixture: 3.148 times the
stored bytes at 4 GiB groups and 5.213 times at 256 MiB groups. The real
shard-hour figure was only predicted, at about 2.3 to 2.6 times, from the
1.62 times it spilled with zstd pieces (ADR-3853, lz4 scratch amendment).
This file records the real figure, from the scatter route's own log lines
in the def6 ceiling runs.

## Result

Every unit the route built in the two runs wrote 1.985 to 2.015 times its
inputs' stored bytes to scratch, at the default 256 MiB group memory. That
is below the predicted 2.3 to 2.6 and below the route's 3 times need
(`rlog_scatter_scratch_need_percent`, 300), so no unit was refused as
`scratch_need`.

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

Bucket 499239 is ingest hour 15Z, which the runs started partway through. Bucket 499240 is 16Z, a full hour. def6b's shard 1 for 16Z was not built before the run was stopped.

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
