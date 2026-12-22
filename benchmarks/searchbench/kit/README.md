# searchbench launch kit

This kit runs the searchbench log-search benchmark against Ravel on one AWS
instance, reading and writing S3 in us-east-1, then fetches and judges the
result (ADR-4991). The upstream driver runs unchanged. The box clones
https://github.com/quickwit-oss/searchbench at `1c980fe76da9`, copies this
repository's adapter (`benchmarks/searchbench/ravel/`) into the clone as
`ravel/`, and runs `ravel/benchmark.sh` from there. Round 1 loads and queries
(`--index`). Rounds 2 to N only query.

| File | What it does |
|---|---|
| `run.example.toml` | Every run key, documented. Copy it and fill it in. |
| `launch.sh RUN_TOML [--dry-run]` | Checks, uploads, launches, writes the teardown record. |
| `box/run.sh` | The box's step list, from NVMe mount to self-termination. |
| `box/body_precheck.py` | On `otel_logs_1b`, before the driver: counts `Body` values over `ravel-cli load`'s 65,536-byte cap. One over the cap fails the box at step `body-precheck`, since the loader would stop the whole load there. |
| `fetch.sh RUN_ID` | Downloads `out/`, refuses a failed run, runs `judge` and the hits check. |
| `judge` | Asserts the run's figures against `prereg.toml`. |
| `prereg.toml` | The pre-registered bands per dataset, and for `otel_logs_1b` the threshold-route statements and their per-statement band tables (ADR-5173). |
| `compare-rows FIRST SECOND` | Compares the rows two runs returned for the `ORDER BY ts LIMIT k` statements only, tie-aware (ADR-5173 decision 3). Not part of `fetch.sh`. |
| `compare-all RUN_A RUN_B` | Compares every statement of two runs: each answer row by row, each refusal by its text (ADR-5255 decision 11, experiment S3). Not part of `fetch.sh`. |
| `teardown.sh RUN_ID [--yes]` | Empties the data bucket and terminates a leftover instance. |
| `lanes.sh` | Runs named statements cold in several GET-permit and SQL-partition cells against a kept tenant, then runs `lanes-judge`. Not part of the launch flow. |
| `lanes-judge` | Asserts a lane session's figures against `lanes-prereg.toml` and prints the verdict. |
| `lanes-prereg.toml` | The pre-registered cells, bands and per-statement baselines of a lane session (issue 5194). |
| `kit.test.sh` | The kit's cases, with a stub `aws` and a stand-in adapter for `lanes.sh`. No network. |

## Prerequisites

- An AWS profile in us-east-1 that may:
  - read the instance profile and simulate its role's policy
    (`iam:GetInstanceProfile`, `iam:SimulatePrincipalPolicy`);
  - describe instance types and images, read the AMI parameter
    (`ec2:DescribeInstanceTypes`, `ec2:DescribeImages`, `ssm:GetParameter`);
  - launch, tag, describe and terminate instances and pass the role
    (`ec2:RunInstances`, `ec2:CreateTags`, `ec2:DescribeInstances`,
    `ec2:TerminateInstances`, `iam:PassRole`);
  - write the run prefix and read its `out/`, and list and empty the data
    bucket (`s3:PutObject`, `s3:GetObject`, `s3:ListBucket`, `s3:DeleteObject`).
- An instance profile whose role may get, put and delete objects in the data
  bucket and list it, get objects under the run's `in/` and put objects
  under its `out/`. `launch.sh` checks each of these with
  `aws iam simulate-principal-policy` before it uploads anything. With
  `ec2:TerminateInstances` as well, the box terminates itself through the
  API. Without it, the box shuts down, and the instance's
  shutdown behaviour terminates it.
- Two buckets in us-east-1: one for the run prefix (`bucket`) and one for
  Ravel's data (`data_bucket`). Ravel writes its objects at the bucket root.
  `teardown.sh --yes` empties the data bucket, so use a bucket that holds
  nothing else.
- `python3` (3.6 or later), `bash` and the AWS CLI on the operator's machine.
- The adapter directory `benchmarks/searchbench/ravel/` in the checkout.
  `launch.sh` refuses to launch without it.

## Running the three scales

Run `otel_logs_1m`, then `otel_logs_100m`, then `otel_logs_1b`. Each scale
gates the next: do not launch a scale until `fetch.sh` has passed on the one
before it. For `otel_logs_1m` and `otel_logs_100m` the driver writes a slice
of the first rows of the corpus file as its own Parquet file, so the load's
row check compares against the slice's own footer (1,000,000 or
100,000,000 rows).

Two optional `run.toml` keys tune the load's compaction:
`compact_bucket_concurrency` (1 to 64, `--bucket-concurrency`) and
`compact_cursor_budget_bytes` (1 to 1099511627776,
`--merge-cursor-budget-bytes`, per bucket). Neither has a default: unset,
`maintain compact-tenant` runs with its own. The box passes a key to the
adapter only when the file sets it, and records both in `environment.json`
(null when unset) and in the adapter's load document, `out/state/load.json`,
under `compaction`. The budget needs
a `ravel_sha` that has the flag; `run.example.toml` gives the sizing rule.

```sh
cp benchmarks/searchbench/kit/run.example.toml run-1m.toml   # fill it in
benchmarks/searchbench/kit/launch.sh run-1m.toml --dry-run   # checks only
benchmarks/searchbench/kit/launch.sh run-1m.toml             # prints RUN_ID
benchmarks/searchbench/kit/fetch.sh RUN_ID                   # once DONE is in out/
benchmarks/searchbench/kit/teardown.sh RUN_ID                # what --yes would delete
benchmarks/searchbench/kit/teardown.sh RUN_ID --yes
```

`fetch.sh` exits 3 if the box failed, and prints the failing step from the
`FAILED` marker. It exits 4 while the box is still running. It exits 7 on an
`otel_logs_1b` run whose local `run.toml` sets no `hits_reference`, after
judging it; on the smaller datasets it skips the hits check and says so. On
`otel_logs_1b`, `judge` asserts every band in `prereg.toml`. On the two
smaller datasets it asserts rows loaded, unsupported, errored and answered
statements (all 66 supported ones on 1M with no timeout, at least 60 on
100M), and prints every other figure as REPORT. The hot-cache leak check
leaves out each try's `resolve` phase bytes: a cold try follows a restart and
reads the catalog, which hot tries are served from the catalog cache. It
also leaves out statements with a LIMIT and no ORDER BY, whose read set varies
from try to try, and reports how many it left out as `leak_unchecked`
(ADR-4991, LIMIT leak-check amendment). It compares data bytes only, as
ADR-5087 decision 4 as amended on 2026-12-14 defines them: each try's S3 wire
bytes less its `resolve` bytes, less its plan phase's tail-section bytes
(`planTailSectionWireBytes`), less its probe phase's tail-section bytes
(`probeTailSectionWireBytes`: the tail sections a scan reads live, issue
#5121) and less its keyIndex phase's bytes (`keyIndexS3GetWireBytes`: KEY_IDX
and the catalog's key-index leaf ranges, issue #5132). Each of the three counts
0 where a stats line has none. A whole-object plan read served from a cache
is still a leak. Every other byte counts as data, including plan reads such as
`.cstat`, the probe phase's whole-object reads and its reads issued before
their footer was parsed, and the scan and fetch phases. The known remaining
gaps (issue #5133) are tail sections still counted as data: the fetch phase's
tail reads and a suffix probe the scan issues. While a hot try reads no more
of those bytes than `leak_ratio` of its cold try's (none, when the cache
serves them) they can only over-flag a leak, never hide one. A gap read live
on every try, such as a suffix probe that overlaps BLOCKS (issue #5115), adds
the same bytes to both tries and dilutes the drop. A LEAK on a TopK or
late-materialization statement is inspected per phase before it is believed.

One more exemption applies to a pair of compared tries, not to a statement
(ADR-5087 decision 4, threshold-scan text): when the hot try or its cold try
reports `segmentsSkippedByThreshold` or `blocksSkippedBeforeFetch` above 0,
the scan entry's bytes (`scanS3GetWireBytes`) are left out of both tries'
data bytes, and nothing else is. Which blocks a threshold scan skips depends
on when the bound rises, which varies from try to try, so its scan bytes say
nothing about a cache. Every other check stays, including the plan phase's
whole-object bytes: a hot try at half its cold try's plan whole-object bytes
is a LEAK whatever it skipped. The key is the stats line, never the
statement's text. The probe phase's tail-section bytes sit inside the scan
entry's bytes and are already left out, so they come off once. A compared
line with no `scanS3GetWireBytes` is an ERROR, not 0. `leak_scan_exempt`
counts, per round, the statements with such a pair (band on 1B: 0 to 24, Q68
to Q75 over 3 rounds). Such a statement is not counted in `leak_unchecked`.

## The threshold route (ADR-5173)

`prereg.toml`'s `[shape.<dataset>]` table names the statements whose plan is
pre-registered to take the threshold route (`Q68-Q75` on `otel_logs_1b`) and
the partition count P. `/api/v1/sql` returns no explain line, so `judge`
cannot read `topk_threshold=` from a plan: the table is the registration, and
the direction comes from the statement's text in the results log. A statement
the table names whose text is not `ORDER BY ts ... LIMIT k` fails.

The plan-shape rule (decision 6) runs on every try of those statements. A
`SHAPE` line fails the run and counts in `shape_failures`:

- `thresholdUnitsFetched` less `thresholdUnitsDecoded` outside 0 to 2 x P;
- `planWholeObjectWireBytes` above 0: the statement took the whole-object
  fallback, and a last `SHAPE` line lists every such statement by name;
- under `ORDER BY ts DESC`, `thresholdUnitGetRequests` above 2 x
  `thresholdUnitsFetched`, or `thresholdUnitWireBytes` above
  `thresholdUnitsFetched` x the tenant's largest row group;
- a stats line without a key the rule reads. A missing key is never 0.

An `ORDER BY ts ASC` try above the two descending budgets is printed as
`LISTED`, counted in `shape_listed` and not failed: its unit is a run of
several row groups.

The largest row group is `largest_row_group_bytes` in the `[shape.<dataset>]`
table, in wire bytes. No kit tool prints it: the operator reads it off the
loaded tenant and stamps it before judging. The shipped `prereg.toml` leaves
it unset, and `judge` then fails a run with descending threshold-route tries,
naming the key, so the unit-wire budget is never skipped in silence. A
unit-wire overrun also fails where the ADR allows one for an object in the
coverage crossover case; a stats line cannot show that case, so the line says
to check it by hand.

After the figure table `judge` prints one row per statement, try kind and
figure from the `[topk.<dataset>.cold.<Qnn>]` and `[topk.<dataset>.hot.<Qnn>]`
tables (`units_fetched`, `unit_wire_bytes`, `wire_less_unplanned_bytes`,
`wire_bytes`, `http_gets`, `wall_s`), an `all` row per kind that sums the
eight statements try for try, and the `[topk.<dataset>.every_try.<figure>]`
rows (`unplanned_segments_opened`, `rows`). A cold row reads each round's
first try and a hot row every later try, each against the band; the wall rows
read the first try and the faster later try of each round. The bands are the
predictions of ADR-5173's tables, in bytes, requests and seconds.

| Row | Meaning |
|---|---|
| `PASS`, `MISS` | Every try the row reads is inside the band, or one is not. |
| `ASSUMED` | The table carries an `assumption`. The row is reported as inside or OUTSIDE and never fails. Q74's tables carry one, and so the `all` rows that sum Q74 are reported the same way. |
| `MISSING` | A try the row reads has no stats line or no such key. It fails, on an assumed row too. |

`fast_path_rejected_topk_threshold`, the overlap depth and `plan_full_reads`
appear only in an explain line or a server metric, which a kit run does not
fetch. They are not judged here.

## Comparing two runs' rows

The adapter appends every answered statement's rows to `rows.jsonl`, and the
box keeps each round's slice as `out/round-N.rows.jsonl`. `compare-rows`
reads two fetched `out/` directories (or two `rows.jsonl` files) and, for each
`ORDER BY ts ... LIMIT k` statement, compares every answer of both runs with
the first answer of the first run:

```sh
benchmarks/searchbench/kit/compare-rows runs/RUN_A/out runs/RUN_B/out
benchmarks/searchbench/kit/compare-rows --statements "Q68-Q75" --answers 9 runs/RUN_A/out runs/RUN_B/out
```

Two answers are the same when they hold the same multiset of `ts` values and
the same rows for every `ts` value that is not at a cut. The cut is the last
`ts` value of an answer that holds its full LIMIT (and the first one under an
OFFSET): SQL does not say which of the rows tying there are returned. A row
whose `ts` is unique, or a tie wholly inside the answer, must match. A
statement with a further sort key is compared row for row. `--answers N`
fails a run that holds another number of answers for a statement (9 for three
rounds of three tries). It exits 0 when every statement is the same, 1 on any
`DIFF`, 2 on an input it cannot read.

### Every statement: `compare-all`

`compare-rows` covers the `ORDER BY ts ... LIMIT k` statements and nothing
else. `compare-all` covers every statement of two fetched `out/` directories,
answered or refused, as experiment S3 of ADR-5255 (decision 11) needs: every
statement and round of a run against a forced-scan reference on the same
tenant and build.

```sh
benchmarks/searchbench/kit/compare-all runs/REFERENCE/out runs/CANDIDATE/out
```

It reads every `round-N.results.log` with the `round-N.rows.jsonl` beside it.
The results log names each statement and its text, and a text that starts
`UNSUPPORTED:` is that statement's refusal: the adapter sends nothing and
writes no rows for it. Statements are matched by tag, and every answer and
refusal of both runs, in every round and try, is compared with the first one
RUN_A holds for the statement. A statement differs when:

- it is absent from one run, or from one round of a run, or the two runs hold
  different rounds;
- its text differs between the two runs;
- a round holds another number of answers for it in one run than in the
  other: a missing try is a difference;
- it is refused on one side and answered on the other, or its refusal text
  differs by any character;
- a round logged it with no answer (`rows: err`, `rows: timeout`);
- it has no ORDER BY and the answers hold different multisets of rows: how
  many times a row appears counts, the order does not. The one exception is
  `OPEN`, below;
- it has an ORDER BY and the answers differ in order. Consecutive rows that
  tie on every ORDER BY key form a group whose rows may come in any order. When
  both answers hold the full LIMIT, the last group (and the first, under an
  OFFSET) may hold other rows as long as it holds as many, which is the cut
  rule of ADR-5173 decision 3; such a statement is `TIED`, below. An ORDER BY
  key that is not an output column hides the ties, so the rows then compare in
  order.

Two outcomes are not differences, and each is named on its own line so it can
be checked by hand:

- `OPEN`: the statement has a LIMIT k and no ORDER BY, both answers are
  answers (not refusals), each holds exactly k rows, and they hold other rows.
  SQL leaves open which k rows such a statement returns. Any other difference
  on such a statement, such as an answer shorter than k against one of k rows,
  or an answer against a refusal, is a `DIFF`.
- `TIED`: the statement has an ORDER BY, both answers hold the full LIMIT, and
  the last tie group (or the first, under an OFFSET) holds other rows.

Cells compare the way `compare-rows` compares them: each row is parsed as JSON
and serialised again with `json.dumps`, with no tolerance. `7` and `7.0`
differ, as do `0.0` and `-0.0`; two spellings of one float value (`0.5` and
`0.50`) do not.

It prints one `DIFF Qnn: ...`, `OPEN Qnn: ...` or `TIED Qnn: ...` line per
statement that is not identical, naming the first difference and the two lines
it compared (a statement with a `DIFF` prints only its `DIFF` line), then
`compare-all: N statement(s) compared, I identical, T tied, O open, D different`.
A statement in one run only counts once in N and once in D. It exits 0 when no
statement differs (`OPEN` and `TIED` statements included), 1 on any `DIFF`, 2
on an input it cannot read (no `round-N.results.log`, a results log without its
rows file, a rows line that is not an answer or whose tag the round's log does
not name) and 64 on bad usage.

Validate the reference before using it, off against off: run the reference
configuration twice on the same tenant and build and compare the two runs.
The expected result is 0 differences. A difference there is the reference
disagreeing with itself, not a wrong answer of the candidate, and has to be
explained before an on-against-off comparison means anything. Q76 to Q83 carry
`LIMIT 100` and no ORDER BY, so SQL does not say which rows they return: two
answers of 100 rows each that hold other rows print as `OPEN` and do not fail
the comparison, while an answer of fewer rows against one of 100 is a `DIFF`.
This step shows whether the reference returns the same rows twice.

The tail-cache ratio is judged per phase: `hot_tail_section_ratio_plan`,
`hot_tail_section_ratio_probe` and `hot_tail_section_ratio_keyindex` each sum
the common-set statements' larger hot try's bytes for that phase, as a
fraction of the cold tries' same sum, so a large phase the cache served cannot
dilute a small one it did not. A 1B run fails any of them above 0.05. A phase
whose cold and hot sums are both 0 prints as `N/A` (not applicable: not judged,
not a failure, not 0); a phase whose cold sum is 0 but whose hot sum is not
fails as not computable. The pooled `hot_tail_section_ratio` over all three phases is printed as
REPORT and never judged. Any run fails when every phase's cold sum is 0, which
leaves no ratio computable.

A box that fails at step `body-precheck` has found a log body the loader
refuses. `out/body-precheck.json` holds the count and the longest length.
The run then needs an owner decision, because dropping or truncating rows
changes the corpus.

## Cost estimates

These are estimates, not measurements. The 1b figures come from ADR-4991's
Consequences section. The smaller ones are rough guesses.

| Dataset | Instance hours (one m8gd.4xlarge) | Stored in the data bucket until teardown |
|---|---|---|
| `otel_logs_1m` | about 1 (mostly the Ravel build) | under 1 GB |
| `otel_logs_100m` | about 2 | a few GB |
| `otel_logs_1b`, 3 rounds | about 6 to 10 | about 30 to 60 GB |

The user-data's first command arms `shutdown -h +<max_hours * 60>` (default
24 hours), and the instance terminates on shutdown, so a stuck run costs at
most `max_hours` plus the boot time.

## Teardown rule

The box never deletes the tenant's data: rounds 2 to N query it. Each run
needs its own empty data bucket, and `launch.sh` refuses one that holds any
object, so one run's teardown cannot empty another run's tenant.
After each scale's report is written, run `teardown.sh RUN_ID`, read what it
would delete, then run it again with `--yes`. It deletes the objects in
`data_bucket` and terminates the instance if it is still running. It never
deletes a bucket or anything under the run prefix. `launch.sh` writes the
teardown record (`runs/<run-id>/teardown.json` locally and `in/teardown.json`
in S3) before it reports success. If it cannot write the record, it
terminates the instance and exits 1.

A run's evidence (`out/`: result JSON, results logs, stats lines, each
round's returned rows, the load record, `body-precheck.json`, the server stamps, the environment) stays under
`s3://<bucket>/<prefix>/runs/<run-id>/`. No kit script deletes it, and the
bucket needs no lifecycle rule that expires it: a report cites that prefix,
and `fetch.sh` keeps a local copy under `runs/<run-id>/`.

## Lane session on a kept tenant

`lanes.sh` answers one question on a tenant a run already loaded: does raising
the GET permits (`--store-get-concurrency`), the SQL partitions
(`--sql-partition-count`) or both raise the rate the server receives bytes at
(issue 5194). It restarts the server before every try, so every try is cold,
and nothing in `launch.sh` or `box/run.sh` calls it.

Operator steps, on the box:

1. Restore `window.json` and `load.json` from the run prefix's `out/state/`
   into a new state directory. Do not run `install` or `load`: the tenant is
   already in the bucket, and a load would write a second one.
2. Post the table in `lanes-prereg.toml` on the issue before the session.
3. Export the adapter environment (the `RAVEL_SB_*` variables of
   `ravel/README.md`, with `RAVEL_SB_STATE_DIR` set to the new directory) and
   run `lanes.sh --adapter benchmarks/searchbench/ravel --out OUT`. Defaults:
   cells `32/32 64/64 64/32 32/64` (GET permits, then SQL partitions),
   statements `Q74 Q01 Q05`, 3 tries, the default-route interface, no base
   flags. `LANES_PREREG` names another prereg file.
4. Attach `OUT` to the issue.

Each try stops and starts the server with `--mode query` and the cell's flags
appended to `--base-extra-flags` (which must not carry `--mode`). Query mode
runs no maintenance loop. The adapter itself starts every server in query
mode (`ravel/start`; `--mode all` would run the loop that compacts, sweeps and
applies retention, see `Mode` and the `--mode maintain` and `--mode all` flag
docs in `services/ravel-server/src/config.rs`), and `lanes.sh` still passes the
flag and checks it. `lanes.sh` reads the `extra=` field of the start's line in `stamps.log` (`ravel/start`
writes it) and exits 69, before any query of the try, when it does not show
`--mode query`.
It then requires that the start's `settings-N.txt` resolved the
same two values, runs one statement and appends a line to `OUT/tries.jsonl`.
The rounds rotate the cell order left by one per try round. `OUT` also holds
`environment.json`, `stamps.log`, every `settings-N.txt`, `judge.txt` and, per
try, `query-ORDER.out` and `query-ORDER.err`. The adapter's `query` verb does
not expose the response body, so `lanes.sh` writes no `stats-ORDER.json`; the
fields of `stats.jsonl` are all it records.

The received-rate figure comes from `/proc/net/dev` sampled at 1 Hz while the
statement runs: the peak is the largest bytes-per-second figure over
sample intervals of at least half a second. A statement that ends within half
a second has no peak and reports N/A. `bw_in_allowance_exceeded`
comes from `ethtool -S` and is null, printed N/A, where the counter or
`ethtool` is absent.

Exit codes of `lanes.sh`: 0 or 1 is `lanes-judge`'s code; 64 is a usage error
or a refusal before anything started (`--out` exists and is not empty, a tag
is not in `queries.sql`, `window.json` is missing, a cell is not two positive
integers); 69 is a session that cannot be trusted (a start record without
`--mode query`, a start whose settings file does not show the cell's values, a
call that added more than one `stats.jsonl` line or no line while it
succeeded, a verb that failed). A query that failed and appended no
`stats.jsonl` line is recorded `ok` false with null figures and the run
continues, so the judge fails it. `lanes-judge` exits 0 with no FAIL line, 1
with any, 64 on usage and 69 when a file it needs is unreadable. It FAILs a
figure every try carries (`elapsed`, `hits`, `s3GetWireBytes`, `s3GetRequests`,
`rx_bytes`, `cpu_busy_fraction`, `vm_hwm_kb`) that is missing or null; only the
peak receive rate and the allowance delta print N/A. It also FAILs a baseline
cell with zero wire bytes or zero elapsed time, and a prereg whose
`baseline_cell`, `both_cell`, `permits_cell` or `partitions_cell` is not one of
its `cells`.

`LANES_PROC_ROOT` (default `/proc`) is a test hook: the directory `lanes.sh`
reads `net/dev`, `stat`, `meminfo` and `PID/status` from. `kit.test.sh` points
it at a temporary directory. A missing `ethtool` gives a null allowance
counter.

The judge classes each statement in each other cell by the ratio of the
cell's median rate (wire bytes over elapsed) to the baseline cell's: RISE at
`rise_ratio` or more when the cell's lowest try is above the baseline's
highest, FLAT between `flat_low` and `flat_high`, else INCONCLUSIVE. A cell
whose median wire bytes differ from the baseline's by more than
`bytes_tolerance` is reported as `bytes-moved` and still classed by rate. The
`VERDICT` line, which any FAIL turns into INCONCLUSIVE:

| Verdict | Meaning |
|---|---|
| `LANES PERMITS`, `LANES PARTITIONS`, `LANES BOTH` | The top-k statement rises at the both-raised cell. The suffix names the single-knob cell that also rises (BOTH when both or neither does). |
| `NETWORK_CAPS_TOPK` | The top-k statement is flat and the count statement rises: the network caps the top-k statement. |
| `NEITHER` | Both statements are flat: neither knob moves the rate. |
| `INCONCLUSIVE` | Anything else, or any FAIL. |
