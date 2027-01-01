# Measured request cost on real S3

This guide has two measurements against real S3: one run priced request by
request and compared with its bill, and the range of five weekly benchmark
runs. [The cost model](cost-model.md) has the formula and a worked example to
scale to your own deployment.

The first measurement is one short run at one load point. It says what each
kind of work costs per unit, and it does not say what share of your bill
requests will be.

## A measured run on real S3

`scripts/bench/cost-ledger-run.sh` starts one `ravel-server` against a
bucket, saves a scrape of `/metrics`, sends a fixed workload, waits for the
background work that follows it, saves a second scrape, and prices the
difference with [`ravel-cli cost ledger`](inspecting-data.md#cost-ledger). The
figures below are from GitHub Actions run 52660548772 of
`.github/workflows/cost-ledger-run.yml`, dispatched with `store` set to `s3`
on 2026-12-30, against S3 in eu-central-1. It is the second run on that
bucket; the first, run 52573695004 of 2026-12-29, is named where the two
differ.
[Repeating the measurement](#repeating-the-measurement) has the steps of a new
run, and says which of the tables below it produces.

The workload: 100 log requests of 640 records and 100 metric requests of 500
series, sent in 9.9 seconds to a server with `--shards 4` and the shipped
flush cadence, then 40 queries over HTTP. That is 114,000 rows and 24 data
objects. The script checks 22 figures of the workload against bands written
down before the run and fails outside them; all 22 passed, and so did the 8
figures of the run's `economics.md`.

The run is priced twice. The reference prices are the profile
`s3-intra-region-2026` of
[the store cost profile](operations/configuration.md): 5,000 nanodollars for a
PUT, COPY, POST or LIST, 400 for a GET or HEAD, nothing for a DELETE and
nothing for transfer. The region's prices are those of
`scripts/bench/cost-profiles/s3-eu-central-1.toml`, the rates of a bill of
eu-central-1: 5,400 and 430. The region's total is 8.0 percent above the
reference total. Use the reference column to compare runs and tasks with each
other, and price a bill with a profile of your region's rates.

| Task | PUT | LIST | GET | Reference | eu-central-1 |
|---|---:|---:|---:|---:|---:|
| ingest | 51 | 4 | 9 | $0.000278600 | $0.000300870 |
| resolve and plan (40 queries) | 0 | 200 | 95 | $0.001038000 | $0.001120850 |
| maintenance | 0 | 328 | 196 | $0.001718400 | $0.001855480 |
| fold | 9 | 35 | 539 | $0.000435600 | $0.000469370 |
| control | 16 | 16 | 2 | $0.000160800 | $0.000173660 |
| compaction | 0 | 4 | 4 | $0.000021600 | $0.000023320 |
| all | 76 | 587 | 845 | $0.003653000 | $0.003943550 |

The counts are attempts, the requests the server sent, retries included; the
run had none. LIST adds up the plain and the delimited listings.

### Unit costs

| Unit | Reference | eu-central-1 | Over |
|---|---:|---:|---|
| per billion rows | $2.443860 | $2.639211 | the `ingest` task; 114,000 rows admitted to shard buffers |
| per 1,000 queries | $0.025950 | $0.028021 | `resolve`, `plan`, `probe`, `scan`; 40 completed HTTP queries |
| per retained GiB-month | $0.023000 | $0.024500 | the profile's STANDARD price; the tenant held 62 objects and 2,788,810 bytes |

Both request unit costs are the same to the nanodollar in three runs: this
one, the first run on the bucket, and one on a local S3-compatible store (run
52453132457). Ingest and the queries sent the same requests in each.

Read each with its bias, which the ledger prints beside it:

- The request count is an upper bound on what is billed. An attempt is
  counted before it is sent, and AWS does not bill a request that it answers
  with a 5xx. The dollars are that count at the profile's prices, so they
  bound a bill only where the profile holds the bill's rates.
- The rows are those the shard buffers took, not committed rows.
- The queries are completed HTTP queries. Requests of failed queries and of
  alert rules are in the cost and not in the divisor.
- The cost per billion rows depends on rows per data object. This run put
  about 4,750 rows in an object, because it sent a small load for 10 seconds
  and every flush was by age. A load that fills objects pays less per row; see
  [Rows per object](cost-model.md#rows-per-object).

### What a query pays before it reads data

Each query's resolve issued 5 LISTs: one per shard over the hours that are
not yet folded into the catalog, and one of the tenant's pending erasures.
That is 200 of the run's 587 LISTs and 96 percent of the cost per 1,000
queries. The count follows `--shards`, not the query's time range. On a
window that is wholly folded only the erasure listing is left. Whether that
one can go is an open question, named under [Background](#background).

A client that checks whether its write is visible pays a resolve for each
check. The weekly bench harness does so for every commit token, which is why
its bucket's bill is mostly LIST; see [Measured envelope](#measured-envelope).

### The idle floor of background work

Maintenance, fold, control and compaction were $0.002336400 of the run's
$0.003653000 at the reference prices, 64 percent. Do not carry that share to
a deployment: the server was up for under two minutes and ran its maintenance
and fold loops every 10 seconds, where the shipped intervals are 300 seconds.
The first run on the bucket had 60 percent, with one maintenance pass fewer
between its scrapes.

The run also measured only part of the background work. Its rows were in an
hour that was not sealed yet, so no fold read their commit records and no
compaction merged them. Both of those grow with the objects written, and this
run has no figure for either.

What it does give is the floor: what one cycle costs when it finds nothing to
fold or merge. For one maintained tenant at 4 shards, read from the code and
fitted on this run, the first run on the bucket and the local one:

| Cycle | PUT | Delimited LIST | Plain LIST | GET |
|---|---:|---:|---:|---:|
| one maintenance pass | 0 | 15 | see below | T + 22 |
| one fold tick of one signal (three signals tick) | 0 | 1 | 1 for metrics, 0 for logs and spans | T + 4 |
| one admission reconcile cycle, per tenant and signal being written | 1 | 0 | 1 | 0 |

T is the number of tenant prefixes in the bucket, whether the server serves
them or not. The bucket held 27 in this run, of which the server maintained
one: every fold tick and every maintenance pass read the config record of all
27, and 501 of the 539 `fold` GETs were answered not found. On the local
store, with one tenant, `fold` sent 70 GETs for the same work.

The first fold of each new tenant adds one delimited LIST per shard and
signal, 12 at 4 shards, because the tenant has no catalog yet. Each run adds a
tenant, so each run paid it once.

- **Maintenance.** The 60 delimited LISTs and 196 GETs of this run are four
  passes at T = 27. The plain LISTs of a pass grow with the hours that hold
  data. The rules in the code predict 3 to 10 percent more of them than the
  three runs counted, and that gap is not explained; the
  [worked example](cost-model.md#worked-example) has the formula.
- **Fold.** This run counted 16 ticks that had ended, which is 496 GETs at
  T = 27. Its logs and metrics folds were under way at the second scrape, and
  the 43 other GETs of the 539 are theirs. All 18 ticks had sent their
  delimited LIST, which with the 12 of the first folds is 30. The other 5
  LISTs are the plain ones of the metrics ticks.
- **Control.** The admission reconcile loop shares each tenant's usage between
  ingest processes. These runs had it at its shipped interval of 10 seconds.

So a server pays this floor at any traffic, and pays for every tenant prefix
in its bucket on every cycle. Until
that changes, do not share a bucket between a deployment and tenants it does
not serve.

### What a start of the server costs

The ledger prices the difference of two scrapes, and the first scrape is taken
when the server is ready. What the server sent before that is in no table
above. The counters start at zero with the process, so the first scrape holds
it: 1,014 requests of the PUT and LIST class and 1,052 of the GET class,
$0.005490800 at the reference prices. That is more than everything the run
sent between its scrapes. The first run on the bucket had 845 and 756.

Of those requests, 1,006 LISTs and 998 GETs carry the task `resolve`, and no
query had been sent yet: they are the cache warmup, which goes
through the tenant prefixes of the bucket, those that this server did not
serve included. The warmup stops at a deadline of 10 seconds, and in both runs
it reached it. So the figure is what the warmup sent in 10 seconds on this
bucket, not what a warmup of all its prefixes sends, and it follows the speed
of the store. A deployment that restarts its processes often pays it each
time.

### The bill

`cost ledger --bill` joins a billing export of the bucket and reports, per
request tier, what the provider billed minus what the server counted
([Joining a bill](inspecting-data.md#joining-a-bill)). The export delivers a
usage hour six hours or more after it ends.

A bill of the run's hours holds more than the ledger: the start of the server
above, `ravel-cli store qualify` on a bucket that was never qualified, the
script's own listings through `ravel-cli`, and what the server sent between
the second scrape and its exit. The join names the first of these from the
first scrape and puts a band on the rest.

The second run is joined with its bill, by the `bill` job of the workflow,
over the hour from 02:00 UTC of 2026-12-30:

| Tier | Billed | Counted between the scrapes | Named by the bill | Counted at the first scrape | Left over | Band |
|---|---|---|---|---|---|---|
| 1, the PUT and LIST class | 1,684 | 663 | 4 | 1,014 | 3 | -5 to 80 |
| 2, the GET class | 1,924 | 845 | 8 | 1,052 | 19 | -5 to 350 |

The requests named by the bill are operations that no counted attempt maps
to. The 2 `ListBucketVersions` and 2 `ListMultipartUploads` match the script's
two calls of `ravel-cli store inventory`, which sends one of each. The 8
`ReadLocation` are not Ravel's. So the bill and the counters differ by 3
requests of 1,684 and by 19 of 1,924, and both are inside the bands the script
sets for a bucket that is already qualified.

The counts explain what is left over. The bill has totals per operation and no
single requests, so this is a fit and not a trace:

- **The 19 GETs** are the end of the two folds that were under way at the
  second scrape. They send 62 in all, and 43 were counted. The server's log
  shows both ending one second after the scrape.
- **The 3 LISTs** are the object page of each of the two inventory calls, and
  the plain LIST of the metrics fold of those two.

The fit assumes that S3 billed the 12 LISTs and 75 GETs that the warmup
cancelled at its deadline. If it did not, more is left over than 3 and 19.

The hour's requests were billed $0.009920920. The ledger's own
interval accounts for $0.003943550 of that at the same rates, and the rest is
almost all the start of the server. AWS can add rows to an hour until the
billing month closes, so these figures are not final.

The same hour has a charge the ledger does not join: $0.000594789 of data
transfer out, for 0.0066 GB. The run was on a hosted CI runner, and the bill
charges its transfer at the internet rate. The region's profile prices
transfer at zero, which is right for a server in the bucket's region. For this
hour it leaves out a charge equal to 6 percent of the billed request cost.

The first run is not joined: its artifact does not record its hours, and the
workflow refuses it. The script can join it when the hours are given by hand.

An earlier run was compared with a bill by hand: weekly bench run 52142122005
of 2026-12-27. Its report counted 144 PUTs, 62,755 LISTs and 102,948 GETs,
and the bill rows of the bucket for that hour hold 144 `PutObject`, 62,755
`ListBucket` and 102,948 `GetObject`. The hour's only other request rows were
8 `ReadLocation`, which Ravel does not send.

### Savings, ranked

Requests that Ravel sends and could do without, in the order of what they cost
in 30 days. The amounts use the symbols, inputs and prices of the
[worked example](cost-model.md#worked-example). The last column says what a row
needs: a row that is not for the example is no part of that tenant's sum. Each
count is from the code and each amount is modeled. None is a promise of a fix: what an item can save depends on how it is
built. Two items can count the same request, so do not add them up.

| Requests | Per day | 30 days | For |
|---|---|---:|---|
| A snapshot resolved again by each alert rule | `1,440 x 9 x (S + 1) x p` | $9.72 | 10 rules on one signal; none without rules |
| Admission reconcile of a tenant that stopped sending | `8,640 x 2p` | $2.59 | each signal and process, until the process restarts |
| The commit prefix of a recent hour, listed again by the sweep | `288 x M x G x S x 37/12 x p` | $1.07 | the example |
| One LIST per hour and shard in a fold that has work, where one per shard would do | `24 x M x G x S x 27 x p` | $0.78 | the example |
| Listings of a maintenance pass that could be shared or made less often | `288 x M x 16 x p` | $0.69 | the example, at most |
| Compaction records read a second time by a full sweep | `4 x M x G x S x 720 x g` | $0.28 | the example with 30 days of data |
| Requests repeated inside one fold tick or maintenance pass | `288 x ((2 + 2 x M x (3 - G)) x p + M x (3S + 9 + 2 x (3 - G)) x g)` | $0.25 | the example |
| The listing of pending erasures on every resolve | `Q x p` | $0.15 | the example |
| The config of a tenant prefix that the server does not serve | `288 x 4 x g` | $0.01 | each such prefix |

Two more do not fit the table:

- **With a retention window,** the repeated look at expired hours is the largest
  of all for this tenant: up to $40 per 30 days, as the worked example says.
- **Each start of the server** warms the cache from every tenant prefix.
  [What a start of the server costs](#what-a-start-of-the-server-costs) has the
  amount for this run, nearly all of it the warmup.

The server has no counter of maintenance passes yet, and its fold counter
counts tenants folded and not ticks, so a ledger cannot give the cost per
cycle directly once more than one tenant is maintained. Each of these has an
open issue, named under [Background](#background).

### Repeating the measurement

A run leaves the table of requests by task, the unit costs, the background
share and the requests before the first scrape in its files, so a new run
replaces those without arithmetic by hand. Five things above are not in
`economics.md`; read them by hand:

- the per-cycle floor, which was read from the code and fitted on the runs;
- the delimited and the plain LISTs of each task, which `economics.md` adds
  up, in the rows of `ledger.json`;
- the count of `fold` GETs that were answered not found, also in
  `ledger.json`;
- the folds that ended between the scrapes, the rise of
  `ravel_catalog_fold_cycles_total` from `before.prom` to `after.prom`;
- the split of a start's requests by task, in `before.prom`.

1. Dispatch `.github/workflows/cost-ledger-run.yml` with `store` set to `s3`,
   or run `scripts/bench/cost-ledger-run.sh` with the `RAVEL_S3_*` variables of
   a bucket of yours. The script's header says what it leaves in the bucket:
   it deletes nothing, so each run adds a tenant prefix, and the idle floor and
   the cost of a start grow with them.
2. Read `judged.md` of the run's artifact. It has the 22 figures of the
   workload with their bands. A run that fails one is not a measurement.
3. Read `economics.md`. Its first table judges figures that follow from
   the ledger and do not depend on how long the run lasted: the listings of one
   query's resolve (`--shards` + 1), the request cost of 1,000 queries, the
   share of it that is listings, and the attempts of ingest for each data
   object. It also checks that the ledger has no row twice. The run fails
   when one is outside its band. The first band is exact, so a change that
   adds a listing to every query's resolve fails here before a bill shows it.
   The other bands are wider: one more GET for each query, or one more request
   for each data object, stays inside them. The other tables are requests by
   task, the unit costs, the background share, and the requests before the
   first scrape. To put the run's figures on this page, commit its
   `economics.json` as `scripts/bench/cost-runs/<run id>.json`:
   `scripts/guards/check-cost-figures.py` compares the two.
4. Price with the region's rates. The script prices a second time when
   `COST_LEDGER_REGION_PROFILE` names a
   [store cost profile](operations/configuration.md); the workflow passes
   `scripts/bench/cost-profiles/s3-<region>.toml` when that file exists, and
   says so when it does not. `economics.md` then has a column for each profile.
5. Join the bill, six hours or more after the run: dispatch the same workflow
   with `bill_of_run` set to the run's id. It downloads the run's artifact and
   the billing export and runs `scripts/bench/cost-ledger-run.sh bill`, which
   calls `cost ledger --bill` over the hours in `run.txt`. The job fails when
   what is left of a residual is outside its band. The bands are in the
   script's header; they were predicted before the first join, which was inside
   both. The export has
   to be one that overwrites its files with each delivery: the job refuses a
   month that holds files in more than one directory. Join only hours
   in which nothing else used the bucket: the weekly bench does, on its
   schedule.

To measure the merge and the fold of an ingest hour too, dispatch the workflow
with `mode` set to `sealed-hour`, or set `COST_LEDGER_MODE=sealed-hour` for the
script. It sends for 10 minutes into one ingest hour, and then waits until that
hour is merged and folded and one more maintenance pass and fold have ended,
which takes hours and not minutes. `judged.md` then also has the figures of the
merges, the fold, one pass and one fold tick. `ledger-sealed.md` prices that
part, apart from `ledger.md`. The bucket must have the unkeyed tenant hash, and
the server must maintain no other tenant there. The script's header has the
predicted length, cost and size of such a run.

To compare two runs, compare the judged figures and the unit costs. Compare
the background tasks only between runs on a bucket with the same number of
tenant prefixes, and only as the per-cycle floor above: their totals follow
the length of the run. `cost-ledger-run.sh economics DIR` writes the tables of
a downloaded run again, and needs no store.

## Measured envelope

The weekly `bench-s3` workflow runs one load point against real S3 in
eu-central-1: `bench_report --store s3 --shards 4 --target-series 1000
--points-per-sec 50000 --duration-secs 10`, with a 500 ms flush delay, on a
shared `ubuntu-latest` hosted runner. The table gives the minimum and maximum
over five runs of it, all dispatched on 2026-12-27: runs 52134813132,
52137062592, 52138843618, 52140127708 and 52142122005. Latencies are in
milliseconds, rounded to the whole millisecond.

| figure | min | max |
|---|---:|---:|
| `ingest.strict_ack_latency_ms.p50` | 773 | 1,035 |
| `ingest.strict_ack_latency_ms.p95` | 1,043 | 1,585 |
| `ingest.strict_ack_latency_ms.p99` | 1,367 | 1,986 |
| `query.warm_latency_ms.p50` | 1,235 | 1,844 |
| `query.warm_latency_ms.p95` | 1,321 | 2,146 |
| `query.warm_latency_ms.p99` | 1,330 | 2,226 |
| `query.cold_latency_ms.p50` | 1,601 | 2,460 |
| `s3_requests.put` | 144 | 152 |
| `s3_requests.get` | 101,659 | 112,825 |
| `s3_requests.list` | 62,755 | 62,755 |

This is a range at one load point on a shared hosted runner, comparable only
to runs of the same lane. It is a range rather than one run because the five
runs disagree by up to 34 percent on strict-ack p50 at the same load point.

Do not read these request counts as what the product issues for this load.
Most of them are the bench harness's own: it checks that every acknowledged
write is visible, once per commit token and once per receipt, and it polls a
listing. Each run's report splits its requests by the task that issued them.
On every one of the five runs, 62,650 of the 62,755 LISTs are the harness's:
50,000 from the per-token check, 12,500 from the per-receipt check and 150
from the listing poll. The other 105 are not attributed to a task yet; they
are 5 LISTs for each of the run's 21 queries. Of the GETs,
99,911 to 111,017 are the harness's and 1,734 to 1,808 are not. Every PUT is
ingest's. The earlier envelope, of 2026-09-07 to 2026-10-05, left open why
about 50,135 LISTs sat beside 128 PUTs. Its reports carry no split, but the
per-token check alone issues 50,000 LISTs on each of these runs.

Three things in it are unexplained and tracked as an open issue, named under
[Background](#background); do not read them as expected behaviour:

- PUT differs from run to run at one load point: 144 to 152 on these five
  runs, and 128 on each of the five scheduled runs of 2026-09-07 to
  2026-10-05.
- The harness's per-token check issues about 9.0 to 9.9 GETs per resolve on
  these runs, and more on the runs with more PUTs. The first three runs of
  September 2026 issued 47,205 to 50,285 GETs in all, which is at most about
  4.7 to 5.0 per resolve if they made the same 10,000 resolves.
- 506 matched series against `--target-series 1000` on every run.

The runs, the computed envelope and its provenance are in
[bench/baselines/s3-envelope.json](../../bench/baselines/s3-envelope.json).
Each weekly run is compared against it by `scripts/bench-s3-compare.py`. The
job fails when an exact, count or byte figure is outside its band, missing or
present twice; the latency figures warn and never fail it.

## Background

The cost ledger, the task that each store request is counted under, the run on
real S3, and the rule that savings are ranked only after a run's bill residual
is explained, with the decision that it is: ADR-5559. The fit of the 3 LISTs and 19 GETs that the bill has
over the counters: issue #5663. The three
unexplained items in the measured envelope: issue #2686. The config read of
every tenant prefix on every cycle, and the cache
warmup of every tenant prefix at a start: issue #5683.
Requests repeated inside one fold tick or maintenance pass: issue #5684. The
erasure listing on every resolve: issue #5685. Counters of maintenance passes
and fold ticks: issue #5686. The admission reconcile loop's requests: issue
#5890. The metrics fold's plain LIST: issue #5903.
The other ranked savings: alert rules, issue #5894; the sweep's repeated
listings, issue #5893; the fold's listings, issue #5895; the fixed listings of a
pass, issue #5892; compaction records read twice, issue #5908; expired hours,
issue #5891.
