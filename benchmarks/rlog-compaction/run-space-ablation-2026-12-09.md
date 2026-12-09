# Stream-constant cell ablation on the scatter route (issue #3853)

Draft: results are added run by run.

## Runs

| Run | Exit | Rows in | Rows out | scatter_rows | fallback_rows | Fields/record | Constant share (before drop) | Rows/stream/object | CPU us/row | Pre-route | Spill | Build | After build | Wall s | L0 bytes | L1 bytes | Load before | Load after |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| A-1 | 0 | 8737484 | 8737484 | 8737484 | 0 | 29.89 | 0.819 | 7.75 | 20.39 | 0.25 | 6.18 | 13.96 | 0 | 178.2 | 961185534 | 849217141 | 0.86 | 3.96 |
| B-1 | 0 | 8737484 | 8737484 | 8737484 | 0 | 5.4 | 0.819 | 7.75 | 10.5 | 0.16 | 1.91 | 8.42 | 0 | 91.7 | 884559530 | 847128766 | 3.16 | 2.69 |
| C-1 | 0 | 8696208 | 8696208 | 8696208 | 0 | 29.89 | 0.819 | 49.31 | 19.07 | 0.05 | 4.47 | 14.55 | 0 | 166 | 872374011 | 840386757 | 2.80 | 5.46 |
| D-1 | 1 | 8696208 | 8696208 | 0 | 0 | 5.4 | 0.819 | 49.31 | 13.57 | 0.03 | - | - | - | 118.4 | 844361095 | 837959988 | 5.26 | 5.70 |
