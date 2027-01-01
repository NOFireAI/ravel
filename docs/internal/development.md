# Development loop and CI gates

This guide is for contributors who change Ravel's code. It covers the fast
local iteration loop and how CI accelerates the same gates.

## Running Ravel from your own build (`make demo`)

The container-first quickstart in the [README](../../README.md) and the
[getting started guide](../guides/getting-started.md) runs a published image and needs no
toolchain. That is the right path for evaluating Ravel; it is the wrong path
when you are changing Ravel's code, because it does not run your build.

`make demo` is the from-source path for contributors:

```sh
make demo
```

It first runs `make build`, a release build of the whole workspace with no
cargo features. Then [scripts/demo.sh](../../scripts/demo.sh) builds debug
`ravel-server` and `ravel-cli`, also with no features, starts
`ravel-server --store s3` against the local RustFS stack, ingests one
generated OTLP export, and queries it back by commit token. The demo runs the
debug binaries, not the release build.

The published image is built with `--features sql,flight-sql,otap,agents,mcp`.
`make demo` builds none of those features, so the demo server serves no SQL,
Flight SQL, OTAP, Agents, or MCP routes. PromQL and ingest behave the same on
both paths. To exercise a feature from source, run `ravel-server` yourself
with that `--features` list, or use the compose quickstart.

## Fast local iteration

While you iterate, use a tight loop on the crate you are changing:

```sh
cargo check -p <crate>            # fast type/borrow feedback on one crate
cargo check --workspace           # only when the change is genuinely cross-crate
cargo test -p <crate>
```

Before you commit, run the gate script once, not after every edit:

```sh
scripts/gates.sh -p <crate>       # the crate and everything that depends on it
```

[CONTRIBUTING.md](../../CONTRIBUTING.md#run-the-checks-before-a-pull-request)
lists what the script runs, its workspace form, and the documentation checks.
A plain `cargo fmt`, `cargo clippy`, and `cargo test` list is not equivalent:
it skips the `sql`, `flight-sql`, `esql` and other feature lanes. CI runs the
full gates on every push, except a push of prose; see
[When CI skips the cargo lanes](#when-ci-skips-the-cargo-lanes).

## What CI does to keep those gates fast

CI runs the same gates, but it shares build work. The six workspace-compiling
jobs then do not each recompile the overlapping crates from scratch.

- `Swatinem/rust-cache@v2` restores the dependency registry and build cache
  keyed on `Cargo.lock`.
- `sccache` (installed via `mozilla-actions/sccache-action`) wraps `rustc`
  with `RUSTC_WRAPPER=sccache`. It stores compiled objects in the GitHub
  Actions cache backend (`SCCACHE_GHA_ENABLED=true`). That action also
  exports the GHA cache auth tokens (`ACTIONS_RESULTS_URL` /
  `ACTIONS_RUNTIME_TOKEN`) that the backend needs; a plain binary installer
  does not. One job compiles the objects, and the others reuse them. No repo
  secret or setting beyond those two environment variables is necessary.
- Tests run under `cargo nextest run` (installed by `taiki-e/install-action`
  with `tool: nextest@0.9.152`) instead of `cargo test`, for faster
  parallel execution and clearer output.
- The jobs that reclaim runner disk before compiling share one composite
  action, `.github/actions/free-disk-space`, instead of copying the same
  shell block. A lane that pulls no container image passes
  `background: "true"`: the same deletes run in a detached process and the
  job does not wait. A lane that does pull an image must keep the default,
  because the image prune would run beside the pull.
- Those lanes also run `.github/actions/disk-usage` twice: `phase: start`
  before the cleanup, which prints free space and samples it every 15
  seconds, and `phase: report` as the last step, which prints the lowest
  sample, what the background cleanup freed, a lower bound on the lowest
  free space without the cleanup, and fails the job when the lowest sample
  is under a 3 GiB floor. The cache save that runs after a job's last step
  is outside the measurement.

You do not need sccache or nextest on your machine. `cargo check` and the gate
list above are enough for the local loop.

## When CI skips the cargo lanes

The `changes` job in `.github/workflows/ci.yml` decides which lanes a run
needs. It skips every cargo lane in two cases:

- Every file the pull request changes is `.md` or `.svg`, or part of the TLA+
  models. This applies in the merge queue too.
- On a pull request only: the pull request already has a green run in which the
  lanes ran, and the pushes since then changed only prose. The new run then
  stands on that result.

For the second case the job looks for the newest successful `ci` run of the
same head repository and branch in which `lint`, `check-shard`, `compat-tests`,
every `doc-scripts-suite` leg and the job of every area lane the pull request
needs now ran and passed. It reuses that run only when all of these hold:

- That run's commit is an ancestor of the new head, with the same merge base. A
  rebase, or a merge of `main` into the branch, means a full run.
- No newer run of the branch failed. A cancelled run counts as failed when one
  of its lanes had already failed.
- Every file changed since that commit is `.md` or `.svg`, and none of them is
  read by a test: not in the `test_read_docs` list in the workflow, and its
  file name appears in no `.rs` file.
- The pull request was never pointed at another base, and no other pull request
  has used the branch.

Everything else, and any API or git error, runs the lanes as before. A push to
`main` and a merge queue run never look for an earlier run. `doc-scripts`,
`doc-scripts-rest` and `actionlint` run every time, and the `tla` models run
when the new prose is under `formal/`. The notice on the `changes` job names the
run it reused.

To force a full run, close and reopen the pull request, use "Re-run all jobs",
or push a change to any other file.

The reused result was tested against `main` as it was then. If `main` has moved
since, the pull request's checks do not show whether the two still work
together. The merge queue runs the lanes the change reaches on the merged tree,
and that is the check against current `main`.

A test that builds a Markdown path from parts, so that the file name appears in
no `.rs` file, needs its document added to `test_read_docs`.

### What else CI skips for prose

When the cargo lanes are skipped, the `changes` job also sets `prose_only` if
all of these hold:

- The event is `pull_request` or `merge_group`. A push to `main` runs
  everything.
- Every file in the diff is an added or edited `.md` or `.svg` outside
  `formal/`. When the job reused a green run, the diff is the one since that
  run. A deleted or renamed document does not qualify.
- No script or job that would be skipped names one of those files or has it in a
  directory it uses. `scripts/ci-prose-gate.tsv` lists them.

With `prose_only` set, CI skips:

- `doc-scripts-suite`: the metricsbench-1, metricsbench-2, clickbench-kit and
  investigations legs. The first two are parts 1 and 2 of
  `deploy/metricsbench/tests/run.test.sh`.
- `compat-tests`.
- 23 steps of `doc-scripts-rest`: the slower script self-tests, and the
  test-hygiene guard, which reads only Rust sources and seed files. Some of the
  self-tests also read Dockerfiles, workflows, compose files or Rust sources,
  which prose does not change. Every check that reads documents, the changelog
  or the pull request still runs.

`doc-scripts` accepts a skipped suite only when `changes` succeeded and
`prose_only` is `true`.

To skip another step of `doc-scripts-rest`, give it
`if: needs.changes.outputs.prose_only != 'true'` and add a row to
`scripts/ci-prose-gate.tsv` with the documents it names, the files it uses and
the reason. `scripts/guards/check-ci-prose-gate.py` fails when a skipped step
has no row, or when a listed script starts to name another document. It finds
names, not reads: list the directory when a script walks one without naming a
`.md` file.
