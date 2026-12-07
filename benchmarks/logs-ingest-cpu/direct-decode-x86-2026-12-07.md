# Direct OTLP logs decode to columnar, x86_64 rerun with gzip bodies, 2026-12-07

Issue #4978 (part of #3853). Work in progress: step 1 of the rerun, the
three uncompressed arms with the prototype's code unchanged.

## Step 1: uncompressed arms, unchanged code

Host: x86_64, AMD EPYC 7R13, 16 vCPU, 30.6 GB. Commit `59e19bb`.

```sh
CARGO_BUILD_JOBS=4 cargo bench -p ravel-bench --bench logs_direct_decode -- \
  --lines 400000 --rounds 7
```

Run from 10:51:09 to 10:53:34 UTC.

| Arm | min | median | max |
|---|---|---|---|
| R | 19.127 | 19.265 | 19.321 |
| D-N | 15.951 | 16.122 | 16.259 |
| D-1 | 15.899 | 16.002 | 16.116 |

| Round | Load before (1, 5, 15 min) | Order | R | D-N | D-1 |
|---|---|---|---|---|---|
| 0 | 4.09 9.30 5.88 | R D-N D-1 | 19.321 | 15.951 | 16.081 |
| 1 | 3.21 8.76 5.77 | D-N D-1 R | 19.265 | 16.192 | 16.116 |
| 2 | 2.65 8.28 5.67 | D-1 R D-N | 19.306 | 16.069 | 16.045 |
| 3 | 2.18 7.80 5.57 | R D-N D-1 | 19.242 | 16.122 | 15.968 |
| 4 | 1.85 7.36 5.47 | D-N D-1 R | 19.280 | 15.999 | 15.899 |
| 5 | 1.61 6.95 5.38 | D-1 R D-N | 19.141 | 16.259 | 16.002 |
| 6 | 1.43 6.56 5.28 | R D-N D-1 | 19.127 | 16.138 | 15.952 |

Saving, paired: R - D-N 2.881 / 3.121 / 3.370, R - D-1 3.139 / 3.240 /
3.380 (min / median / max). Every check passed in every round.
