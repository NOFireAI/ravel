# searchbench for Ravel

This directory runs searchbench (https://github.com/quickwit-oss/searchbench)
against Ravel.

| Path | What it is |
|---|---|
| `ravel/` | The engine adapter. Copy it unchanged into a searchbench checkout as `ravel/`. See [ravel/README.md](ravel/README.md) |
| `check-hits` | Compares Ravel's hits per statement with a reference round log |
| `hits-bands.toml` | The allowed ratio of Ravel's hits to the reference, per statement |
| `searchbench.test.sh` | The cases for the adapter and `check-hits`. CI runs them |
| `testdata/` | The test fixtures: upstream's tag list (tags and tasks only) and a stub of `/api/v1/sql` |

## Checking hits

```sh
benchmarks/searchbench/check-hits --reference REFERENCE.results.log.gz \
  results/ravel_otel_logs_1b.results.log
```

The Ravel input is either the result log that the driver writes
(`results/<engine>_<dataset>.results.log`) or the adapter's `stats.jsonl`.
The reference is a round log in the same `===== QN (rows: n) =====` format,
gzip or plain. The repository carries no reference answers. The tests use
synthetic fixtures.

For each statement, the hits follow the task in `ravel/queries.sql`:

- `count` and `join`: the value the statement returns.
- `group_by`: the sum of its last column (the count).
- Any other task: the rows it returns.

`check-hits` prints one row per statement with the reference hits, Ravel's
hits, the ratio and a verdict. A statement that either side marks
`UNSUPPORTED` is reported and not compared. So is one that either side logged
as `rows: timeout`, which has no rows to compare; `--max-timeouts N` (default
0) is how many Ravel-side timeouts a pass allows. A run that compared no
statement at all fails.

The exit codes are:

- 0: every compared statement is inside its band.
- 1: a statement is outside its band, missing or errored on either side,
  present on one side only, Ravel timed out on more statements than
  `--max-timeouts` allows, no statement was compared, or the reference parses
  to no statement.
- 2: a usage error, or an input or band file that cannot be read.
- 3: no reference, because the path does not exist or the file is empty. It
  never counts as a pass.

`hits-bands.toml` is exact by default: `min_ratio = max_ratio = 1` is an
integer equality, with no float tolerance. A statement gets its own band only
for a known difference, and the band must carry a one-line reason. No
statement has one yet. Reading the band file needs Python 3.11 or later
(`tomllib`).

## Tests

```sh
bash benchmarks/searchbench/searchbench.test.sh
```

The suite needs bash, `python3`, `jq` and `curl`. It needs no network beyond a
loopback stub, no cargo and no Ravel binary.
