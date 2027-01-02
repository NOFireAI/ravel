# Scripts reference

Full reference for the scripts under `scripts/` and `bin/`. `CLAUDE.md`
lists each one in a line; read the entry here before you rely on a
script's exit codes, flags or environment variables.


Use these instead of retyping the same shell each time; they exist
because the ad-hoc version of each has broken in practice (a stale SSE
connection, a pushed-but-broken main).

- `bin/agent-cli`: use agent-cli first, and prefer it over re-reading
  files or guessing commands. It answers the lookups sessions here kept
  repeating, one subcommand each, with terse output and `--json`:
  - PR state, findings, replies, review requests and merge lines: `pr`,
    `pr-findings`, `pr-reply`, `pr-review`, `pr-wait`, `pr-landed`,
    `merge-line`, `fresh`.
  - Issues and epic ledgers: `issue`, `issue-tick`, `issue-note`, `epic`.
  - Fleet tasks: `task` (status and the full final report), `dispatch`,
    `spec-lint`.
  - Local checks: `docs-check`, `authorship`, `box`, `wt`, `main`, `adr`.

  `bin/agent-cli <command> --help` gives the details of each, and
  `scripts/test_agent_cli.py` pins its parsing.
- `scripts/gates.sh [-p CRATE ...] [--dry-run]`: the Gates list above. No
  args runs the full workspace gate; `-p CRATE` (repeatable) scopes
  clippy/test/doc to the named crates and every workspace crate that
  depends on them, transitively (the closure `affected-tests.sh -n`
  prints). It also runs the `sql`, `flight-sql`, `esql`, `agents` and
  `mcp` feature lanes, always in workspace mode, and in scoped mode `sql`,
  `agents` and `mcp` when `ravel-server` is in the closure, `flight-sql`
  when `ravel-sql` or `ravel-server` is, and `esql` when `ravel-esql`,
  `ravel-sql` or `ravel-server` is; the agents lane's page-size-2 run
  follows `ravel-agents-runtime` or `ravel-agents-sim`. The `invariants`
  lane (clippy and tests with
  `--features ravel-invariant/capture,ravel-invariant/antithesis-mutants`,
  then a clippy with `--features ravel-invariant/antithesis` alone and tests
  that way; the executor tier leaves those tests to CI) runs when
  `ravel-invariant`, `ravel-commit`, `ravel-ingest`, `ravel-catalog`,
  `ravel-maintain` or `ravel-fleet` is in the closure, and the
  `invariants-services` lane, the capture and mutants clippy and tests for
  `ravel-server` and `ravel-cli`, when either of those is. That lane also runs
  the server library tests with Antithesis and mutants enabled and capture
  off. The executor tier leaves this separate run to CI. In workspace
  mode it also runs `scripts/gates-sdk.sh` (node 22;
  `RAVEL_GATES_SKIP_SDK=1` skips it).
  That is `--tier merge`, the default and the merge gate.
  `--tier executor -p CRATE` is the executor's gate in fleet specs: fmt
  and the source guards, clippy, tests and doctests for the named crates,
  one `cargo check` of the rest of the closure with the lane features it
  reaches, and the clippy and tests of each lane covering a named crate.
  A scoped run writes no
  gates-pass receipt in either tier. `--dry-run` prints the closure and every cargo
  command the same arguments would run, then exits 0 without building;
  `scripts/gates.test.sh` pins that selection. In a dispatched fleet clone (a checkout under
  the fleet work root) an unscoped run is refused with exit 64: the
  executor's gate is the scoped form, and `RAVEL_GATES_ALLOW_UNSCOPED=1` is
  the escape hatch for a deliberate workspace gate, which
  `verify-dispatch-gates.sh` and `fleet-result-merge.sh` set for their
  own runs. The merge tier refuses with exit 64 on a host without
  cargo-nextest (install it with
  `cargo install cargo-nextest@0.9.152 --locked`), because CI runs each
  test in its own process and `cargo test` runs a
  binary's tests in one, so a test that reads process-global state can fail
  under `cargo test` with no defect (#4567 did, three gate runs in a row).
  `RAVEL_GATES_ALLOW_CARGO_TEST=1` runs it under `cargo test` anyway. The
  executor tier and `--dry-run` fall back to `cargo test` with one printed
  line.
- `scripts/check_docs.py`: the documentation gate, run by `gates.sh` and CI;
  its rule `ADRLINK` holds each ADR's `Amends`/`Supersedes` lines to the lines
  back, the index row, and the prose of headers and index rows. ADR-2023's row
  is frozen by owner ruling: only the names of its `Amended-by` line are
  exempt (`ADRLINK_FROZEN_ROWS`). The prose check reads four verbs, "amends",
  "supersedes", "amended by" and "superseded by" (up to five words may stand
  before "by"), and only an ADR number that follows the verb in its sentence.
  "Companion to ADR-0013; amends its subset", "Replaces ADR-0091" and
  "amending ADR-0055's table" state no relation it can see. A verb denied by
  "not", "never", "no longer" or "nor" states none and names nothing in a
  status cell; only "yet", "been", "being", "itself" or "formally" may stand
  between the negation and the verb, and a contraction ("isn't") is not read.
  A "not" or "never" directly before "by" denies the verb too ("amended but
  not by"); before a second participle it does not ("amended but not
  superseded by" states the amendment). A later object the sentence denies
  is not named, and the denial holds for the rest of its list: "amended by
  ADR-0051, not by ADR-0052 or ADR-0053" names ADR-0051 only.
  Its rule `PIN` holds each default a document states to the generated
  manifests, `docs/reference/ravel-server-defaults.tsv`,
  `docs/reference/ravel-cli-defaults.tsv`,
  `docs/reference/ravel-operator-defaults.tsv`,
  `docs/reference/ravel-mcp-defaults.tsv` and
  `docs/reference/ravel-sql-defaults.tsv`. It reads `docs/guides/`,
  `docs/consistency-model.md`, `docs/ingest.md`, `docs/catalog-and-mvcc.md`,
  `docs/deletion-and-gc.md`, `docs/query-engine.md`,
  `docs/object-store-contract.md` and `docs/reference/mcp.md`.
  - **Markers.** `<!-- pin: KEY -->` goes directly after the figure, on its
    line, and names a manifest key (`server:--shards`,
    `cli:cluster status:--claim-hours`, `const:clock_skew_allowance`,
    `crd:spec.gateway.replicas`).
    `<!-- pin-allow: REASON -->` says why a default has no pin. A marker that
    is wrapped, malformed, in a heading or inside a code span is a finding,
    and so is an unknown key or an empty reason. Leave no blank between the
    figure and the marker when punctuation follows, or the page shows it.
  - **What needs one.** Every data row of a table with a column headed
    `Default`, `Default (...)` or one word and `default` (`Shipped default`):
    a pin in that cell, or an allow anywhere in
    the row. In prose, every "default" or "defaults" followed in its sentence
    by a number, where the number is one of the next six words. The paragraph
    is joined first, so a wrapped sentence is one sentence. Each match needs
    its own marker, after its number and before the next match; a pin beside
    another number does not cover it. A word joined to a hyphen, a dot or a
    colon (`--default-ingest-mode`) is not the word "default". Issue
    references, ADR numbers and dotted versions are not numbers. Fenced code,
    headings and generated blocks are not read.
  - **Reasons.** Start with one of: `no manifest key: <const or flag>`,
    `derived: <rule>`, `not a default of this system: <whose>`,
    `no default: <what an unset field does, or that it is required or retired>`, `example value`,
    `historical: <what>`, `disputed: <both figures>`. A reason that starts with none of these
    classes is a finding, and so is a class with nothing after its colon
    (`example value` may stand alone). The script cannot tell that a reason
    is true or that a key exists for an allowed figure; the reviewer checks
    both.
  - **How a figure is read.** The value is compared exactly, in the unit of
    the key. Time: `ns`, `us`, `ms`, `s`, `sec`, `secs`, `m`, `min`, `h`, `d`
    and the words second, minute, hour and day, also joined from larger to
    smaller (`25 h 5 min`, `25h5m`). Size: `byte`, `bytes`, `kB`, `MB` and
    `GB` in powers of 1000, `KiB`, `MiB` and `GiB` in powers of 1024; a
    figure that would agree in the other family is reported with that hint.
    Share: `%`, `percent`, `ppm`, and a bare number is a fraction (`0.375`)
    unless the key ends in `-ppm`. Count: the number, with at most one word
    after it; a count beside a percentage or a size unit is a finding. A
    count whose key ends in `hours` or `days` may carry a time unit, and the
    figure must then come to that many hours or days (`26 hours`, `3 days`
    for 72); beside any other count a time unit is a finding. A number may
    have a leading minus after a blank, a backtick or an opening parenthesis
    (`-1`) and no digit before its point (`.5`). A bare number beside
    a time or size key needs a unit, 0 included, unless the flag name ends in
    `-secs`, `-ms`, `-bytes`, `-mb` or `-mib`, which gives it. After a
    `_per_second` key's figure, `/s` or `per second` is ignored. For a text
    key the nearest code span before the marker is the value.
  - **Count line and floor.** It prints
    `PIN: N pins checked, A allowed, over F files` once, where F counts the
    files that hold a marker, and fails at zero pins, below `PIN_FLOOR`, and
    when a manifest is missing or unreadable. Raise `PIN_FLOOR` when you add
    pins; lower it only with the pins you remove. It also fails when the
    count of allows differs from `PIN_ALLOW_CEILING`: an allow skips the
    check, so a new one needs that number raised in the same change, where
    the reviewer sees it and asks why the figure is not pinned. A count below
    the number fails too and says what to lower it to, so the number cannot
    sit above the tree and let a later allow in unseen.
  - **Limits.** It finds a default only where the word default precedes a
    number within six words, or in a Default column. "4 shards by default",
    "defaults to four" and a default stated without the word pass unseen, and
    so does a second number after the first of a match. A table cell outside
    a Default column is read as prose, so "the default is 7" there needs a
    marker; a column headed `Default value` or `Defaults` is not a Default
    column, and a bare figure in it passes.
- `scripts/disk-reap.sh [-y]`: reclaims disk from merged clean worktrees
  and orphaned cargo target dirs (dry run by default; `-y` applies). Run
  it when free space drops below ~20 GB, and after a land worktree's PR
  merges. A volume filled to zero bytes free stops every Bash command
  and makes gates fail with fake errors; the script encodes the cleanup
  heuristics that reclaim the space safely.
- `scripts/fleet-watch.sh <watch-url> [poll-interval-seconds]`: waits on
  a `fleet_dispatch`/`fleet_status` task by polling its watch endpoint in
  a loop. The SSE stream it wraps drops the connection almost immediately
  in this environment, so a single long-lived `curl -N` never sees the
  terminal event; this retries instead. Prints the terminal event and
  exits 0 once one arrives. Prefer `fleet-watch-managed.sh` below when a
  harness lifetime cap applies (it always does in Claude Code sessions).
- `scripts/fleet-watch-managed.sh <watch-url> [budget-s] [poll-s]`: the
  same polling, in bounded runs sized to survive the harness's 10-minute
  background cap. Exit 0 = terminal event printed; exit 75 = budget
  elapsed, relaunch (arm it under a Monitor until-loop that relaunches
  on 75). Prefer `fleet-watch-loop.sh` below, which is that loop.
- `scripts/fleet-watch-loop.sh <watch-url> [budget-s] [poll-s]`: the
  relaunch loop around `fleet-watch-managed.sh`, so a Monitor command is
  the script name and nothing else. Arm this rather than hand-writing the
  loop: a command that reports the 75 instead of relaunching ends the
  watch, and every later terminal event is lost with nothing to say the
  watch died. One stdout line per event, each worth a notification:
  `TERMINAL <data: line>`, `WATCH-ERROR code=N`, or `WATCH-GAVE-UP` once
  `FLEET_WATCH_MAX_SECONDS` (default 18000) elapses.
- `scripts/epic-status.sh <epic-issue> [--fresh]`: one-call "where are we
  at?": reads the epic ledger (cached 60 s) and reconciles every task id
  in it against `refs/heads/task/*` on origin and the task-branch PRs.
  This is the mandatory pre-dispatch ledger reconciliation as a single
  command.
- `scripts/fleet-dispatch-intent.sh intent|record|failed ...`: intent-first
  dispatch bookkeeping on the epic ledger. `intent <epic> <ticket> <sha>`
  refuses while a previous intent for the ticket is unresolved, runs the
  fresh-ref guard, and posts a marker comment; `record`/`failed` close it
  out after the `fleet_dispatch` call. A start push lost to a 5xx then
  leaves a record instead of a ghost task, and a retry cannot
  double-dispatch. Use it around every dispatch. An unreadable intent
  history exits 69: UNKNOWN is not the same as no dangling intent, and the
  moment GitHub is unreliable is the moment a dispatch is most likely to be
  a retry of one that already started. `intent` also runs the
  duplicate-work guard, so a ticket another pull request already addresses
  refuses here (65/66/69) rather than depending on someone remembering to
  check: this is the one chokepoint every dispatch passes through. Pass
  `DISPATCH_PATHS="a,b"` with the files the task is predicted to touch so
  an open pull request already on them refuses too, and
  `DISPATCH_SKIP_DUPLICATE_CHECK=1` for a deliberate second dispatch (a fix
  round, a continuation after a ceiling kill).
- `scripts/epic-orchestrator.sh <command> <epic>`: the per-epic state index
  behind a resumable orchestration, at `.claude/epic-state/<epic>.json` in
  the PRIMARY checkout (a wave's worktree is deleted at the end of its
  wave). `record <kind>` writes each transition; `task-dispatched` also
  appends the ledger line to the epic issue BODY and reads it back, because
  `epic-status.sh` parses the body and nothing else. `reconcile` rewrites
  the index from live GitHub and fleet control-plane state and blocks the
  next dispatch (65) on any drift. It finds each task's merge PR by its
  exact branch, so an old landed task reads LANDED however far back it
  merged. A task with a start ref and no result ref is settled by the
  control plane's `GET /v1/tasks/<id>`: RUNNING does not block; DEAD blocks
  unless another task on the same ticket landed, completed, or is running
  (SUPERSEDED); an unreachable control plane leaves it UNRESOLVED, which
  blocks. The URL comes from `FLEET_CP_URL`, else `FLEET_PUBLIC_URL`, else
  `~/.fleet/cp.env`. `resume-set --reason` parks
  a recoverable interruption with the next backoff delay (900, 1800, 3600;
  below 900 the PreToolUse guard refuses the wakeup) and exits 69, or exits
  75 on a fatal error or an exhausted budget. `classify` and `backoff` are
  the same decisions on their own, for a caller that only needs one.
- `scripts/ci-sweep-cancelled.sh [-y]`: finds cancelled ci runs on open PR
  head SHAs and reruns them (dry run by default). A cancelled required
  check blocks auto-merge the same as a red one, and nothing retries it.
  It refuses to rerun a run whose job ran within a minute of that job's own
  `timeout-minutes`, since rerunning a timeout only times out again and
  hides a budget problem; it prints the job and both numbers and exits 3.
- `scripts/nextest-partition-sim.py hash|replay|simulate`: a copy of
  nextest's `--partition hash:M/N` rule (`xxh64(test name, 0) % N`, the
  name without its binary id), for sizing the `check-shard` and
  `flight-sql-shard` matrices (epic #4583). It reads one downloaded
  CI job log per leg, in leg order. `replay` exits 1 when any test ran on a
  leg the rule does not give it, which is how a bump of CI's pinned nextest
  that changed the rule shows up; run it on the logs before trusting
  `simulate`.
  `simulate --legs 4,5` prints each leg's summed test seconds at each count
  and the slowest leg's estimated wall time (summed seconds over
  `--parallelism`, 3.8 by default for a four-vCPU runner), and `--band
  N:LO:HI` exits 1 when the slowest leg at N legs falls outside the band.
  Every terminal status nextest prints with a duration counts (PASS, FAIL,
  TIMEOUT, a signal). Exit 2 is a leg log with no result line: an empty or
  missing log, the wrong job's log, or one cut off before its first result.
  A log cut off partway through still passes, with its later tests missing
  from the sums. Cases in
  `scripts/nextest-partition-sim.test.sh`, run by CI's `doc-scripts-rest`.
- `scripts/bench-s3-compare.py --envelope FILE --report FILE`: compares one
  `bench_report` run on real S3 with `bench/baselines/s3-envelope.json`, a
  range over five runs. The weekly `bench-s3` job runs it, and its exit code
  is the job's. Of its 17 figures, two must equal the envelope and eight
  request and byte counts must lie between 10% below its min and 10% above its
  max; one of these ten that is outside its band, zero, missing or present
  twice exits 1 with an `::error::` line. The seven latency figures have an
  upper limit only, and a finding on one is a `::warning::` line that leaves
  the exit code alone. Exit 2 is not a comparison: the environments differ, or
  an input is unreadable. Cases in `scripts/bench-s3-compare.test.sh`, run by
  CI's `doc-scripts-rest`, and `scripts/test_bench_s3_compare.py`, which also
  checks the committed envelope.
- `scripts/bench/cost-ledger-run.sh [--out DIR]`: one run of the S3 cost ledger
  (issue #5663, ADR-5559 decisions 7 and 8). It starts one `ravel-server --mode
  all` on the bucket the environment names, under a tenant of the run's own,
  scrapes `/metrics`, sends 100 OTLP log requests (64,000 records), 100 OTLP
  metric requests (50,000 points) and then 40 PromQL and series queries, waits
  until the rows are flushed and two maintenance passes and two folds of its own
  tenant have ended since, scrapes again, stops the server, and runs `ravel-cli
  store inventory` and `ravel-cli cost ledger`. The fold counter of `/metrics`
  counts the folds of all tenants, so with N maintained tenants it waits for
  3N - 1 folds of each signal, which hold two of each tenant. That count starts
  again after a failed or refused fold or a restart of a fold loop, and a
  maintenance pass that did not scan every unit does not count, so a tenant whose
  units fail in each pass makes the run fail. It prints 22 figures with band and
  formula before the server starts. A figure that is outside its band, missing or
  present twice fails the run. Request counts per task and dollars are recorded in
  the same table and not judged. `figures` prints the figures and runs nothing;
  `judge DIR` judges a finished run again.
  After the judge it writes `economics.md` and `economics.json`: five figures
  that follow from the ledger, each with a band (the listings of one query's
  resolve, the request cost of 1,000 queries, the share of it that is listings,
  the attempts of ingest for each data object, and rows the ledger has twice,
  which is none), then requests by task and unit
  costs at each profile, and the requests of the server before the first scrape.
  A figure outside its band fails the run. `economics DIR` writes both again.
  With `COST_LEDGER_REGION_PROFILE` set to a store cost profile, such as
  `scripts/bench/cost-profiles/s3-eu-central-1.toml`, the run is priced a second
  time into `ledger-region.json` and `ledger-region.md`, and three more figures
  are judged; without it the script says that it priced with the reference
  profile only.
  `bill DIR FILE...` joins the files of one delivery of a billing export with a
  finished run: `ravel-cli cost ledger --bill` over the hours of `run.txt` (or
  `COST_LEDGER_BILL_FROM` and `COST_LEDGER_BILL_TO`) and the bucket of
  `RAVEL_S3_BUCKET`, with the region profile when the run has one. It names the
  requests before the first scrape as a part of each residual, and puts a band
  on the rest: tier 1 from -5 to 80 and tier 2 from -5 to 350, or 1000 to 2300
  and -5 to 500 when the run qualified its bucket. `COST_LEDGER_BILL_BAND_TIER1`
  and `COST_LEDGER_BILL_BAND_TIER2` replace them. It writes `bill.json` and
  `bill.md`, sends nothing to the store, and exits with the code of `ravel-cli`,
  non-zero when a residual is outside its band.
  Environment: `RAVEL_S3_BUCKET`, `RAVEL_S3_REGION`, `RAVEL_S3_ACCESS_KEY` and
  `RAVEL_S3_SECRET_KEY` (required), `RAVEL_S3_ENDPOINT` for a store other than
  AWS, `COST_LEDGER_SERVER` and `COST_LEDGER_CLI` (the binaries; release builds
  by default), `COST_LEDGER_COMMIT`, `COST_LEDGER_RUN_ID`,
  `COST_LEDGER_TENANT_HASH_KEY_FILE` (for a bucket with a keyed tenant hash) and
  `COST_LEDGER_PORT`. `DIR` (default `.gate-logs/cost-ledger/<run id>`) gets both
  scrapes, the inventory, the price profile, `ledger.json`, `ledger.md`, the
  server log, `run.txt` and `judged.md`, which repeats `run.txt`: the UTC times of
  the start, both scrapes and the end, and `bill from:` and `bill to:`, the whole
  hours (the end exclusive) to look up in a bill for what the script and its child
  processes sent to the store. Exit 0 every figure passed, 1 a step failed or a
  figure did not pass, 64 bad usage or environment.
  The script deletes nothing from the bucket: the tenant's objects stay, and on a
  bucket that was never qualified so do about two thousand small objects under
  `sys/qualify/<its run id>/`. There `ravel-cli store qualify` deletes five scratch
  objects of its own, so the credential needs `s3:DeleteObject` on that prefix. The
  server it starts maintains any other tenant of the bucket that has a config
  record, so use a bucket whose tenants do not matter.
  `COST_LEDGER_MODE=sealed-hour` (default `short`) also measures the merge and
  the fold of the hour the run writes, and prints 39 figures. It sends for 10
  minutes into one ingest hour, waiting for the next hour when this one has less
  than 12 minutes left, then waits until that hour is merged and folded and one
  more maintenance pass and fold have ended: up to 3 hours in all. The server
  has the shipped 300 s intervals and `--idle-tenant-state-ttl 30m`. The mode
  adds the scrapes `fold-before.prom`, `folded.prom`, `pass-start.prom`,
  `pass-end.prom` and `sealed.prom` (`last.prom` when the wait gave up), and
  `ledger-sealed.json` and `ledger-sealed.md`, which price what came after the
  second scrape. It needs a bucket with the unkeyed tenant hash on which the
  server maintains no other tenant, and refuses a tenant hash key file. What is
  said above of the 22 figures, and of the wait for two passes and two folds, is
  of `short`.
  `cost_ledger_run.py` holds the client and the judge.
  `.github/workflows/cost-ledger-run.yml` runs it on dispatch, with `store` set to
  `local` (RustFS in the job) or `s3` (the bench bucket, skipped without its
  secrets) and `mode` to `short` or `sealed-hour`, and on a pull request that touches its path filter, `local` and `short` only. A
  dispatch with `bill_of_run` set to the id of an earlier `s3` run does no run:
  it downloads that run's artifact and the billing export under the variable
  `RAVEL_S3_BILLING_EXPORT`, runs `bill`, and uploads the joined report, not the
  export. It
  first runs the cases, `scripts/bench/cost-ledger-run.test.sh`, on canned
  scrapes and ledgers and a fake server.
- `scripts/drill/check-store-fault-drill.py --bands FILE --bands-sha256 HEX
  --run DIR --cells LIST --arms LIST`: judges a run of the store fault drill
  (issue #6006, task 9d of ADR-5567) against
  `scripts/drill/store-fault-drill.bands.toml`, the cell table of that ADR's
  "Measured first" as a file. All five flags are required, and the lists are
  comma-separated names of the band file.
  The SHA-256 of the band file is posted on the tracking issue before the first
  cell runs, and that value is the one to pass: a file with another hash is
  refused before it is parsed. The head of the band file says what an entry
  means, and a comment that starts with `Choice:` marks each place where the
  ADR's text left a figure open.
  The run directory holds `figures.tsv` (cell, arm, step, server, figure, value)
  and, for each cell with a fault, the report and the log of `store_fault_proxy`
  for each server; the head of the script has the layout. Every figure has to be
  there once for each of the 3 servers, the reported ones too. Whether a server
  was clean, refused, or is void is worked out from the counters and the proxy's
  files and is refused as an input. A void server neither passes nor misses a
  band, and a lost acknowledged row prints `STOP` in any cell, void or not
  selected. The summary names the cells and arms that were not selected.
  Cells M and K are not in the band file: their figures are fixed with the
  runner.
  Exit 0 every selected cell passed; 1 a figure is outside its band, missing,
  repeated, unknown or not a number, a row was lost, or a proxy file is missing
  or contradicts the block schedule; 3 nothing failed and a cell is void; 64 bad
  usage, another hash, or a cell that the band file does not have. It needs
  Python 3.11 and nothing outside the standard library.
  `store-fault-drill-run.py` calls it at the end of a run. Cases in
  `scripts/drill/check-store-fault-drill.test.sh`, on canned runs, run by CI's
  `doc-scripts-rest`.
- `scripts/drill/store-fault-drill-figures.py --bands FILE --raw DIR --out FILE
  --cells LIST --arms LIST`: writes the `figures.tsv` that
  `check-store-fault-drill.py` reads, from the raw record of a run of the store
  fault drill (issue #6029, task 9d of ADR-5567). All five flags are required.
  It covers cells A, B, S, O, N1 and N4.
  The raw directory has one directory for each server of each cell, arm and step:
  the scrapes of `/metrics`, the load generator's own metrics, the server's log
  and the proxy's report. The head of the script has the layout and, for each
  figure, the metric, log line or file it comes from.
  The band file says which figures a cell needs, and a figure that the script has
  no rule for is refused. So is a missing second, a counter that falls, an absent
  series, and a server that started again. Each refusal is a line with the cell,
  arm, step, server and figure.
  When the load generator sent a request again or gave one up, its metrics do not
  say how many answers other than 2xx it got. That number is then read from
  `writer-answers.json` in the server's directory, and without the file the
  figure `client_answers_other_than_2xx` is refused.
  Exit 0 the file was written whole; 1 the input was refused and there is no
  output file; 64 bad usage, an output file that exists, or a cell that it does
  not cover. It needs Python 3.11 and nothing outside the standard library.
  `store-fault-drill-record.py` writes the raw directory of one server, and
  `store-fault-drill-run.py` calls this script at the end of a run. Cases in
  `scripts/drill/store-fault-drill-figures.test.sh`, on raw directories typed
  there, run by CI's `doc-scripts-rest`.
- `scripts/drill/store-fault-drill-run.py`: runs cells A, B, S, O, N1 and N4 of the
  store fault drill on a Kubernetes cluster and judges them (issue #6032, task 9d
  of ADR-5567). No run has been made yet: the cases use a fake `kubectl`, and a
  person starts the drill (task 9c). The head of the script has every argument and
  the layout of its output directory. `--dry-run` prints the steps with their
  rules, flags and lengths and the total time, and starts nothing.
  For each step it makes three pods from
  `scripts/drill/store-fault-drill-pod.yaml.tmpl`, one for each server, and three
  load generators from a manifest that the operator keeps outside this repository.
  A load generator has to count the answers it gets by status code, in
  `logbench_answers_total{system,code}`; without that count no step starts.
  It runs the recorder in the three pods at the same time, fetches what they wrote,
  and deletes what it made, by name, also after a failure or an interrupt. Cells A
  and B are one run.
  A lost acknowledged row, or a count of them that cannot be read, prints `STOP`
  and ends the run before the next step. A step with a server that the checker
  calls void is run once more on all three servers and both records are kept.
  `--resume` goes on in an output directory without the steps that are complete.
  The operator supplies the server image and the drill image
  (`scripts/drill/Dockerfile`) by digest, three GCS buckets, a node
  selector for each server, a service account with access to the buckets, a Secret
  with the tenant token file, the tenant's key prefix, and a file with the server
  flags that are the same in every arm. The namespace has to allow a `hostPath`
  volume and a container that runs as root, because the recorder reads the server's
  log files on the node.
  Exit 0, 1 and 3 are the checker's; 1 is also a lost row, a step that could not be
  run or recorded, and a record that the converter refused; 64 bad usage, another
  hash of the band file, or an output directory that exists without `--resume`; 128
  and the signal's number after an interrupt. It needs Python 3.11 and `kubectl`.
- `scripts/drill/store-fault-drill-record.py`: records one server of one step, in
  the container beside that server (issue #6032). The driver starts it. It scrapes
  `/metrics` each second through a warm-up, checks that the buffer is in its quiet
  band, that nothing was refused, that the load generator counts its answers, and
  that the server's startup line has the refund rule and the logs permits of the
  arm, arms `store_fault_proxy`, scrapes to the
  cell's end, and writes the raw directory that `store-fault-drill-figures.py`
  reads. A scrape that fails is left out and not made up, and the converter refuses
  the cell for it. The head of the script has the order of the steps.
  Exit 0 recorded; 1 it could not be; 3 the cell may not start and the proxy was not
  armed; 64 bad usage.
  Cases of both in `scripts/drill/store-fault-drill-run.test.sh`, run by CI's
  `doc-scripts-rest`: the real recorder against an HTTP fake on loopback with a
  faked clock, and its directories through the real converter and checker.
- `scripts/fleet-result-inspect.sh <task-id>`: fetches a dispatched
  task's result branch and prints its commits and diff scope vs `main`,
  for review before merging. Never trust an executor's own "gates green"
  claim; look at what actually landed.
- `scripts/fleet-result-merge.sh <task-id> <message-file> [-p CRATE ...]`:
  cleans `wip:`/fixup commits out of the reviewed result branch, runs
  `gates.sh`, runs `scripts/guards/assert-struct-literals-current.sh`
  against the branch it is about to push (any non-zero exit refuses the
  PR; `ALLOW_STALE_SHAPE_SITES=1` passes exit 1 only), and opens a PR
  against `main` (`main` is protected; the
  script never pushes or merges it directly). The PR opens WITHOUT
  auto-merge by default (standing rule, 2026-08-26): a bot review posts as
  a comment, not a required status check, so `--auto` used to merge before
  that review landed (#749/#750 shipped with 6 real findings unaddressed
  this way). After opening the PR it posts `@claude-fleet review` on it,
  which is the trigger for the fleet review (ADR-1586). Wait for the
  `claude-fleet[bot]` review and fix or answer every finding not marked
  `nit`. A review whose findings are all nits is clean: do not push for
  the nits and do not ask for another round, since a push moves the head
  and needs a fresh review. After pushing fixes, ask for the next round
  with `bin/agent-cli pr-review <pr> --scope delta`
  (`@claude-fleet review delta`): it looks for new findings only in the
  change since the last completed review, unless a rebase, a merge of the
  base branch or a large fix makes the bot read the whole diff. The
  merge-fleet-result skill has the rules. After 3 review rounds on
  one PR, stop and hand it to a person. Check with
  `scripts/pr-review-status.sh <pr-number>`, then run the exact merge
  command it prints once clean (it pins `--match-head-commit` to the SHA
  it just checked, so a stale check can't land unreviewed code).
  `FLEET_MERGE_AUTO=1` restores the old auto-merge behavior for the rare
  case that genuinely does not need the wait. Task refs are left on
  origin until the PR is confirmed
  merged; see the merge-fleet-result skill for that step. Write the PR
  message to `<message-file>` first (trailers included; line 1 is the
  title, the body starts at line 3); this script does not construct one
  for you. Run `fleet-result-inspect.sh` first: this script does not
  pause for review, it assumes you already decided the scope is correct.
  `FLEET_MERGE_SKIP_GATES=1` skips the local `gates.sh` run and lets the
  PR's required checks be the gate; the cost is learning about a red PR
  from CI instead of immediately. The precondition is mechanical:
  `gates.sh` writes a receipt keyed by tree hash on every full
  clean-tree run, and the merge script refuses the skip unless the
  history about to be pushed has a receipt younger than 24 h. An amend,
  conflict resolution, or manual edit changes the tree and voids the
  receipt: rerun the gates. The script also runs `assert-gh-auth.sh`
  first and `assert-clean-authorship.sh` on the rewritten history before
  it pushes. A receipt written by `verify-dispatch-gates.sh --with-gates`
  satisfies this same check: the authorship rewrite and wip-fold change
  commit ids, not the tree, so the tree-hash-keyed receipt still matches.
- `scripts/pr-review-status.sh <pr-number>`: one-line status for the
  wait-for-the-review-then-merge-by-hand flow -- `mergeStateStatus`, the
  CI check rollup (pass/pending/fail counts, a skipped count when it is
  nonzero, and failing check names), and the state of the fleet review:
  the `claude-fleet[bot]` review at the head commit, its inline-comment
  count, and the bot's task comment classified as
  none/running/done/dead/unknown so a missing review says whether to wait,
  to re-trigger, that nobody asked, or that the state needs reading by
  hand. A push never starts a review, so a head that moved after the last
  request needs a fresh `@claude-fleet review` comment (`review delta`
  after a fix push; the task comment then carries a `Scope:` line, which
  the task-state parser ignores). Freshness is `review.commit_id` against `headRefOid`, and the
  bot never approves, so COMMENTED is the success state. The REST
  comments endpoint carries no resolved/unresolved field (that's a
  GraphQL review-thread concept), so a nonzero comment count needs a
  human/session read of `gh api repos/.../pulls/<n>/comments` to judge
  whether each was already fixed or answered; the script only tells you
  there's something to read. A review the bot could not parse (body starting
  `Review task finished without a structured result`) has no findings to
  count, so it is refused with no merge line rather than called clean, and
  `--confirm-addressed` does not clear it: read the body, re-trigger the
  review, or re-run with `ALLOW_UNSTRUCTURED_REVIEW=1` if the body is a
  complete review.
- `scripts/verify-dispatch-gates.sh [--with-gates] <ref> <scratchpad-dir>`:
  the tier-1 gate check behind the `verify-dispatch` skill: an isolated
  worktree outside the repo, a cold `CARGO_TARGET_DIR`, and the full
  workspace gate list, regardless of which crate the branch touched. Run
  this (via the `verify-dispatch` skill, which adds narrow adversarial
  checks on top) before merging any fleet result: a crate-scoped or
  warm-cache gate run can let a broken branch through. `--with-gates` (or
  `VERIFY_WITH_GATES=1`) runs `scripts/gates.sh` itself inside that cold
  worktree instead of five hand-listed cargo commands, which also covers
  the `sql`/`flight-sql`/`ravel-bench` feature lanes and leaves a
  gates-pass receipt that `FLEET_MERGE_SKIP_GATES=1
  scripts/fleet-result-merge.sh` can then reuse to skip its own second
  full build.
- `scripts/affected-tests.sh [-n] -p CRATE [-p CRATE ...]`: runs tests
  for the named crates plus every workspace crate that depends on them
  (transitively), with the `ci` cargo profile; `-n` prints the affected
  set without running. When ravel-server is in the closure it also runs
  `-p ravel-server --features sql` and `-p ravel-server --features
  esql`, and when ravel-sql or ravel-server is, `-p ravel-server -p
  ravel-sql --features flight-sql`, on the same profile. Full-workspace tests still run at merge time
  (verify-dispatch-gates.sh and PR CI), so executors only pay for the
  blast radius of their change; fleet specs gate with `scripts/gates.sh
  --tier executor -p`, which reads its closure from this script's `-n`. Doctests included
  (nextest skips them, the script runs them separately).
- `scripts/compat/released-binary-drill.sh <phase>`: the released-binary
  fence drill of ADR-4233 decision 9 (issue #4243). It runs the published
  v0.33.0 server against isolated buckets on a local RustFS process (never
  a shared bucket), raises the compat fence with the
  `compat_fence_bucket` example of ravel-catalog, and lists the bucket
  over time to find every key a v0.33.0 process wrote or removed under
  the tenant after the fence. Phases: `preflight` (asset sha256 and
  cosign check, stamps), `start`, `warm-start`, `warm-fence`, `warm-snap`
  (one listing while the warm bucket runs; a key written and removed
  between two listings is otherwise unseen, and `all` takes one every
  10 min), `warm-finish` (refused until the ingest horizon, which is the
  fence's hour plus 3 h plus a 60 s request margin, and then one 61 min
  scrub rotation have passed; `DRILL_WARM_EARLY=1` stops sooner and fails
  the warm observation row), `cold`, `cold-judge`, `read`, `all`,
  `verdict` and `stop`. Every figure is checked present exactly once and
  inside its band. Each post-fence event falls in exactly one class of
  `drill_post_fence_class` in `drill-lib.sh`, and each class count is a
  figure: `alerts-late`, `l0c-after-horizon`, `maintenance` and
  `unclassified` must be zero; `root`, `exempt-advisory` (keys matching
  `EXEMPT_PATTERNS` at the top of the script, and admission snapshot
  removals), `audit-unfenced` (per-query audit records written under
  `u/l0/` and `u/c/`), `prerequisite-only`, `alerts-grace`,
  `ingest-grace`, `teardown-data` and `idem` are recorded. Every teardown
  data write and idem write must carry the trailer v0.33.0 writes (RSEG 7,
  RLOG 5, RSPAN 5; an idem object has no trailer rule and fails). Whether
  main's `certify` census and late-write pass flag such a pair is tested
  by `crates/ravel-compat-tests/tests/certify_flags_teardown_pair.rs`,
  not by the drill. `verdict` also exits 1 on an ingest 2xx requested
  after its router's trust limit (for a warm process the hour of the
  router's last provisioning refresh before the fence plus 2 h, that
  refresh bounded from below by the last 2xx write ending before the
  fence began minus the 60 s refresh interval and the 30 s request bound;
  the fence for a cold restart), a query 2xx requested after the fence, a zero
  positive-control prefix, a read diff between v0.33.0 and main, a read
  figure outside its band, or a missing phase verdict. State goes to
  `DRILL_RUN` (default `.dd-tools/drill-run`); the script header lists
  the other variables. `scripts/compat/released-binary-drill.test.sh`
  runs the decision logic (`drill-lib.sh`) on recorded listings in CI.
- `scripts/compat/ack-upgrade-drill.sh <phase> --leg default|required`: the
  acknowledgement upgrade drill of ADR-5479 decision 6 (issue #5487). It
  writes with the published 0.38.1 server, upgrades to the build under test
  on the same bucket, SIGKILLs that build at an acknowledgement while a
  stream of metrics, logs and traces runs, restarts it with an empty working
  directory, HOME, cache and temporary directory, and compares every
  acknowledged id with what `/api/v1/sql` returns. Phases: `preflight`,
  `old`, `upgrade-kill`, `restart`, `reconcile`, `verdict`, `all` and
  `stop`. The `default` leg changes no setting at the upgrade and fails on a
  headerless response that does not say `buffered`, on a missing id that was
  acknowledged as strict (0.38.1's included), and on a missing buffered id
  acknowledged more than 50 s before the kill: the 40 s idle flush delay plus
  a 10 s allowance the drill chose for the flush itself. The `required` leg
  adds `--required-ingest-mode strict` and fails on any response that does
  not say `strict` and on any acknowledged id that is missing. Both fail on
  an id stored twice (logs and traces only: metrics duplicates collapse at
  query time), on a verdict row that is absent, and as `vacuous` when the
  kill proved nothing: no buffered id was lost on the `default` leg, or no
  request that had reached the server was unanswered at the kill on the
  `required` leg. The read-back covers the last six hours. `preflight` stops
  on a 0.38.1 binary whose sha256 is not the pinned one, unless
  `DRILL_ALLOW_UNPINNED_OLD=1`, which the verdict prints. It needs a RustFS
  endpoint in `DRILL_S3_ENDPOINT` with its credentials; the script header
  lists every variable and what differs from the shipped configuration.
  `verdict` exits 1 on any failed or missing row. `ack_drill.py` holds the
  writer, the reader and the judge. `.github/workflows/ack-upgrade-drill.yml`
  runs both legs weekly and on a pull request that touches the drill;
  `scripts/compat/ack-upgrade-drill.test.sh` runs its cases in CI against
  canned records and a fake server.
- `scripts/compat/drill_iam.py adapt ROLE_FILE BUCKET OUT`: turns a role file
  of `deploy/iam` into the policy RustFS 1.0.0 loads (ADR-5558 decision 2,
  issue #5568). It substitutes `BUCKET` for `my-ravel-bucket`, removes the
  condition keys `s3:if-none-match` and `s3:if-match`, which that store
  refuses, and drops a statement whose every action starts with `kms:`. Each
  removal is one line on stdout: the statement's Sid, `condition-key` or
  `statement`, and the key or `kms`. `s3:prefix` is the one condition key it
  passes through. Any other is a refusal that names the statement and the
  key, so that a new key in a role file is probed on a real store before a
  drill relies on it. Exit 0 written, 1 refused with nothing written, 64 bad
  usage.
- `drill_iam_user` and `drill_iam_preflight` in `scripts/compat/drill-lib.sh`:
  functions, not a command. `drill_iam_user DIR USER ROLE_FILE BUCKET` creates
  a store user and attaches the adapted file. `drill_iam_preflight DIR BUCKET`
  proves that a store enforces the role files, because a drill on a store
  that ignores policy passes and proves nothing. `DIR` must not
  exist and `BUCKET` must hold no object; it writes to the bucket, so a drill
  uses another one for its own objects. It creates one user per role (the maintain role twice: the v0.39.0
  file, a pinned copy under `scripts/compat/fixtures/iam-v0.39.0/`, and the
  file of this checkout) and makes the calls listed in `DRILL_IAM_CALLS`. Its
  rows, also in `DIR/verdict`, are one per removal, one per loaded policy and
  one per call. It returns 1 when the pinned copy has another sha256, a file
  is refused, or a row is missing, repeated, unexpected or failed; a removal
  that is not in `DRILL_IAM_REMOVALS` stops it before it contacts the store.
  A call counts as denied only on a 403 with the code `AccessDenied`.
  Environment: `DRILL_S3_ENDPOINT`, `DRILL_S3_ACCESS_KEY` and
  `DRILL_S3_SECRET_KEY` (the store's root credential, never a shared store),
  and `DRILL_MC`, a MinIO client binary to run instead of the image pinned in
  `DRILL_MC_IMAGE`, which needs docker.
  `.github/workflows/retention-upgrade-drill.yml` runs the preflight against
  RustFS 1.0.0 weekly and on a pull request that touches `deploy/iam/`,
  `drill-lib.sh`, `drill_iam.py`, `drill_s3.py`, the pinned copy, the workflow
  or another path of its filter, and uploads the rows and the store's log when
  the job fails or is cancelled. `scripts/compat/drill-iam.test.sh` runs the cases in
  CI on canned results and against a fake store. Its case
  `the_old_fixture_differs_from_head_by_the_known_grants` fails on any
  other change to `deploy/iam/maintain.json` too; update the expected
  difference in the case then, not the pinned copy.
- `scripts/compat/retention-upgrade-drill.sh <phase> --leg walk|corrected|walk-fold|walk-index|corrected-index|late-write|erasure`:
  the retention upgrade drill of ADR-5558 (issues #5570, #5598, #5590 and #5571),
  in seven legs. It exists because v0.39.0 deletes no expired logs
  under the maintain role it shipped: the unit tests inject that denial, and
  this shows what a store does with the role files themselves. The `walk` leg takes v0.39.0
  through the three retention steps under the old role, which has to end with
  nothing deleted and the LIST denied, then runs the build under test under
  the same role, then under the corrected one. Between those two, its phase
  `inert` activates the count index under the old role: new logs are compacted,
  the index PUT is refused and the output is published without an index. The
  `corrected` leg runs the build under test under the corrected role from its
  first pass. The `walk-index` and `corrected-index` legs build a count index
  under the corrected role, in a bucket written after the upgrade, and then
  expire it. In `walk-index` the old role comes back first, so the data goes and
  the `.cidx` object stays until the corrected role returns; that leg is
  constructed and stands for a role that lost the grants, not for the upgrade
  path. In `corrected-index` nothing is refused and the index goes with its
  bucket. The `late-write` leg is `corrected` with three writes that land in the
  bucket of an expired hour, after its tombstone, after its marker and after its
  deletion: the first two go with the bucket, the third is retired like any
  expired bucket. The S3 helper lands them, because the gateway abandons a
  flush that late. Those five run with `--disable-fold`. The `erasure` leg has the fold on:
  its phase `erasure` takes a request through the rewrites, a
  `ravel-cli catalog fold`, the completion and `ravel-cli erase verify`, which has
  to exit 0, and then deletes what the rewrites replaced; its phase
  `missing-part` removes the part of a live rewrite, and two passes have to
  refuse the completion and delete nothing; both run inside the protection
  horizon, so the rows say nothing about the sweep after it. The `walk-fold` leg is `walk` with the scheduled
  catalog fold on in both builds: its rows first require that the catalog HEAD
  v0.39.0 left names the objects that will expire, and its phase `head-blocked`
  shows the build under test deleting nothing of a bucket HEAD still names,
  and deleting it once its own fold has dropped the bucket and the
  pinned-query window has passed. HEAD is read with v0.39.0's
  `ravel-cli catalog inspect --entries`. No leg covers a held bucket that HEAD
  still names past its horizon, or a HEAD that names a bucket again after its
  marker has aged. Phases: `preflight`, `old`, then by leg `old-retention`,
  `upgrade-refused`, `inert`, `access-returns` (`walk`); `corrected`
  (`corrected`); `old-retention`, `upgrade-refused`, `head-blocked`,
  `access-returns` (`walk-fold`); `index-built`, `index-refused`,
  `access-returns` (`walk-index`); `index-built`, `corrected`
  (`corrected-index`); `late-write` (`late-write`); `erasure`, `missing-part`
  (`erasure`); then `verdict`. `all` runs a leg whole and `stop` stops
  what a phase left running; `figures` prints what the verdict wants and `plan` the steps, and
  both run nothing. Every figure is stated in the script from its fixture and
  compared for equality; a row that is missing, repeated or unexpected fails.
  The clock is moved with libfaketime through
  `scripts/compat/drill-faketime-run.sh`, seven jumps in `corrected`, eight in
  `walk` and `erasure`, nine in the others, and a `clock-*` row per jump compares the store's and each server's `Date` header with the
  offset, 5 s apart at most. The drill starts its own RustFS on an empty
  directory from `DRILL_STORE_BIN` (required), a glibc build copied out of the
  image the workflow pins. Other variables: `DRILL_OLD`, `DRILL_NEW`,
  `DRILL_NEW_CLI` (the `erasure` leg runs the `ravel-cli` under test),
  `DRILL_NEW_SHA`, `DRILL_RUN`, `DRILL_PORT`, `DRILL_FAKETIME_LIB`,
  `DRILL_RULES`, `DRILL_MC` and `DRILL_ALLOW_UNPINNED_OLD=1`, which the
  verdict prints; the script header has the defaults, the rules that read a
  store's `last_modified`, and what differs from a shipped deployment. An
  arm64 host needs the last one: only the amd64 binaries have a recorded
  sha256. Exit 0 passed, 1 refused or any row failed, 64 bad usage.
  `retention_drill.py` holds the writer, the clock reading and the judge,
  which evaluates the expression of `RavelMaintainCountIndexListRefused` as
  read from the shipped rule file and refuses any expression that is not
  `sum by (labels) (increase(metric[window]))` compared with a number.
  `.github/workflows/retention-upgrade-drill.yml` runs the seven legs weekly
  and on a pull request that touches its path filter, in three jobs that each
  build the server, the two index legs in the second and `late-write` and
  `erasure` in the third;
  `scripts/compat/retention-upgrade-drill.test.sh` runs the cases in CI on
  canned runs, with no store.
- `scripts/compat/drill-faketime-run.sh PROGRAM [ARGS]`: runs a program under
  libfaketime, or refuses. libfaketime fails open, so a program that misses
  the jump would run on the real clock and say nothing. It exits 70 when
  `LD_PRELOAD` is not a readable library, `FAKETIME_TIMESTAMP_FILE` is not
  readable, a one-day offset does not move `date` by a day, or the program
  does not load through the glibc loader; otherwise it becomes the program.
- `scripts/compat/check-corpus-identity.sh RELEASE_DIR`: the release-time
  byte-identity check of a frozen corpus (ADR-4233 decision 9, issue
  #4399). `RELEASE_DIR` is a directory name under
  `crates/ravel-compat-tests/corpus/` (`v0.34.0`) or its path. Run it on
  a checkout of the release tag. It moves the committed release directory
  aside, seeds a fresh one with the committed `PROVENANCE` (which
  `generate_corpus` reads back and never writes), runs
  `RAVEL_COMPAT_CORPUS_RELEASE=<release> cargo test --manifest-path
  crates/ravel-compat-tests/Cargo.toml --test corpus -- --ignored
  generate_corpus`, and diffs the two with `diff -r -x PROVENANCE -x
  VERIFIED`, printing any difference. An EXIT trap puts the committed
  directory back on every exit path, INT and TERM included; after a
  SIGKILL the committed copy is left under
  `crates/ravel-compat-tests/.corpus-identity-<release>.*/`, and `git
  checkout -- <release dir>` restores it. Exit 0: byte-identical, with
  the count of files compared. 1: a difference, a failed generator run or
  other step, a committed directory with nothing to compare, or a failed
  restore. 64:
  bad usage, no such directory, no `PROVENANCE`, or uncommitted changes
  under the directory. On a pass, record the result in a new `VERIFIED`
  file in the release directory (tag, commits, method, result), as
  `corpus/v0.34.0/VERIFIED` does.
- `scripts/build-pgo.sh check-tools|record|build`: the sample-PGO build of
  ravel-server that ADR-4523's R3 measured, kept as its reproduction
  (issue #4527); docs/internal/pgo-runbook.md has the procedure and the
  decision record. Opt-in: no release or image path calls it, only its
  test suite does (ADR-4523 decision 4, DEFER). Linux x86_64 only: every
  subcommand exits 6 on any other host. Each subcommand takes `--help`.
  `check-tools` reads rustc's LLVM major from `rustc -vV` and finds
  `llvm-profgen` (`LLVM_PROFGEN`, then the rustup sysroot's
  `lib/rustlib/x86_64-unknown-linux-gnu/bin`, then
  `/usr/lib/llvm-<major>/bin`) and `llvm-profdata` (`LLVM_PROFDATA`, then
  the sysroot, from the `llvm-tools` component), and refuses an
  `llvm-profgen` of another LLVM major, naming both. `record --pid PID
  --binary PATH --seconds N --out DIR [--event EVENT]` probes
  `cpu/branch-brs/`, `br_inst_retired.near_taken:u` and `cycles:u` in
  that order (or only `--event`) with `perf record -b -e EVENT -- true`,
  keeps the first perf can open, and runs `perf record -b` with it on a
  running unstripped ravel-server. It fails when that perf exits non-zero
  (showing its stderr tail) or `perf report --stats` counts zero samples.
  It converts with `llvm-profgen` to `DIR/profile.prof`, then requires
  each of the binary's top 20 self-time symbols in `perf report` (clone
  suffixes `.llvm.N`, `.constprop.N`, `.isra.N`, `.part.N` and `.cold`
  stripped) to be a function of the profile with nonzero samples, and the
  20 to include a `ravel_` and a `datafusion` symbol. It writes
  `DIR/top-symbols.txt` and `DIR/provenance.txt` (source SHA, binary
  hash, rustc and llvm-profgen versions, event, host, CPU, time, profile
  hash, hottest Ravel crate, top-symbols file).
  `build --profile FILE [--features LIST] [--target-dir DIR]` needs
  `top-symbols.txt` beside the profile, runs `cargo build --release
  --locked -p ravel-server` with `-Cprofile-sample-use=<absolute path>`
  appended to the caller's `RUSTFLAGS`; the default features are read
  from the root Dockerfile's ravel-server build line. It then emits LLVM
  IR for the profile's hottest Ravel crate (else ravel-sql) with the same
  flags and requires a `SampleProfile` summary, a nonzero
  `function_entry_count` and a top-20 symbol defined with `!prof`, warns
  when the profile's source SHA is not HEAD, and writes
  `<binary>.provenance.txt`. Exit 0 success; 1 a cargo command failed;
  2 bad usage; 3 a tool missing or an LLVM major mismatch; 4 perf record
  failed or was refused by `perf_event_paranoid`, perf recorded zero
  samples, `perf report` shows fewer than 20 symbols of the binary,
  `llvm-profgen` failed or wrote an empty profile, a top-20
  symbol is missing or has zero samples, the top 20 hold no `ravel_` or
  no `datafusion` symbol, or (build) the profile is missing, empty, lists
  no functions or has no `top-symbols.txt`; 5 the build could not be
  shown to use the profile (no `.ll`, no summary, no nonzero count, or no
  top-20 define with `!prof`); 6 not Linux x86_64, or no perf event can
  be opened. On 5, and on a failed IR `cargo rustc` (1), the binary is
  moved to `<target>/release/ravel-server.pgo-unproven`. Environment:
  `LLVM_PROFGEN`, `LLVM_PROFDATA`, `RUSTFLAGS` (appended to, never
  replaced) and `CARGO_TARGET_DIR` (where `build` writes without
  `--target-dir`). `scripts/build-pgo.test.sh` runs it against stubs in
  CI; `BUILD_PGO_SCRIPT=<path under scripts/>` points the suite at
  another copy, for a mutation check.

- `scripts/brig.sh new|run|shell|plan|stop|rm|update|path NAME`,
  `scripts/brig.sh login`: the host side of the `make brig*` targets
  (docs/internal/dev-in-brig.md). `new` clones origin/main into
  `$RAVEL_BRIG_CLONES/NAME` (default `../store-brig/NAME`) on branch
  NAME and marks it `ravel.sandboxCheckout=true`; the other commands run
  the Brigfile's `dev` target on that clone with `brig ... -f
  <clone>/Brigfile`. It exits 1 when run from inside a sandbox clone,
  when brig has no `run --target` (it names `brew install --cask
  brig-sh/brig/brig@main`), or when NAME has no clone; 64 on bad usage.
  `new`, `run`, `shell` and `update` also exit 1 when the clone's volume
  has less than `RAVEL_BRIG_MIN_FREE_GB` free (default 70) for a clone
  with no `target/brig/` yet, or less than `RAVEL_BRIG_WARM_FREE_GB`
  (default 20) for one that has built. `run`, `shell` and `update`, not
  `new`, also exit 1 when another sandbox whose project is under the
  clones directory is running, or when `brig --json ls` cannot say
  (`RAVEL_BRIG_ALLOW_PARALLEL=1` skips that check). `update` checks
  before it removes anything.
  `update` passes on brig's exit code when `brig rm` fails with anything
  but 3 (no sandbox). `IMAGE=<ref>` runs another build of the guest
  image. It sets `BRIG_HYPERVISOR=hvi` on macOS, which the routes need.
  `scripts/brig.test.sh` holds the cases, against a stub brig.
- `scripts/brig-dev.sh [--shell [bash args]] [claude args]`: the guest
  side, which the target runs inside the sandbox. It trusts the project
  share for git, sets the toolchain environment, sends cargo output to
  `target/brig/`, defaults `CARGO_BUILD_JOBS` to 4, and execs
  Claude Code or a login shell. It exits 1 outside a Brig sandbox or in a
  linked worktree.
- `scripts/brig-review.sh --commit SHA --base-ref REF --prompt-url URL
  --git-remote-url URL --model-base-url URL -- [claude args]`: the guest
  side of the Brigfile's `review` target, also in the guest image as
  `/usr/local/bin/brig-review`. `FLEET_SESSION_TOKEN` and
  `ANTHROPIC_AUTH_TOKEN` come from the environment. It exits 2 on a bad
  option, 1 on a missing value or no merge base, and otherwise with claude's
  code. `scripts/brig-review.test.sh` holds the cases
  (docs/internal/dev-in-brig.md, "The review target").
