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
| `prereg.toml` | The pre-registered bands per dataset. |
| `teardown.sh RUN_ID [--yes]` | Empties the data bucket and terminates a leftover instance. |
| `kit.test.sh` | The kit's cases, with a stub `aws`. No network. |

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

A run's evidence (`out/`: result JSON, results logs, stats lines, the load
record, `body-precheck.json`, the server stamps, the environment) stays under
`s3://<bucket>/<prefix>/runs/<run-id>/`. No kit script deletes it, and the
bucket needs no lifecycle rule that expires it: a report cites that prefix,
and `fetch.sh` keeps a local copy under `runs/<run-id>/`.
