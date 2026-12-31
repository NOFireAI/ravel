# Ravel TLA+ verification

Machine-checked models of Ravel's concurrency and durability contracts, and
the harness that runs them. Decided by ADR-1113. The harness, the shared
object-store module, and the CI lane are shipped, covering the eight areas
below with eleven specification modules in all: one per protocol area except
agents, which holds three, and maintenance, which holds two, `MaintenanceOwnership.tla` (ADR-0065, shipped
behaviour) and `CompactionClaims.tla` (ADR-1029, the advisory compaction
claim, which the server maintenance tick and the CLI take through
ravel-maintain's `ClaimGuard`). The agents area (ADR-3331) models a runtime
that is not built yet, so it is checked as a design. The rollup area (ADR-0118)
models a builder, a fold, an erasure check and a sweep that are in the code, and a
reader that is not built yet. `REPORT.md` is the suite-wide
report over the six areas ADR-1113 planned; `TRACEABILITY.md` indexes every
area's Rust traceability table.

## Layout

```
formal/tla/
  README.md                this file
  common/                  shared object-store contract (the first area)
    RavelObjectStore.tla   the contract module (operators, no config)
    MCRavelObjectStore.tla  model-check entry: drives the contract, states invariants
    smoke.cfg              fast safety config (symmetry-reduced)
    exhaustive.cfg         full safety + liveness config (nightly)
    bands.tsv              per-config distinct-state and depth bands (optional)
    traceability.md        requirement -> invariant -> Rust source table
    results.md             recorded figures and the bands they must stay in
    counterexamples/       prose note per adversarial module mutant
    negative/              negative-control configs (must fail)
      <name>.cfg           a config with exactly one broken-behavior switch
      <name>.expect        the exit code and property that config must violate
      counterexamples/     prose note per negative: what breaks and why
```

An **area** is any directory under `formal/tla` that carries a smoke config,
either a bare `smoke.cfg` or a per-module `MC<Spec>.smoke.cfg`. Every `MC*.tla`
in the directory is a model-check entry module, and an area may hold more than
one. For each module and kind (smoke, exhaustive) the harness prefers the
per-module `MC<Spec>.<kind>.cfg` and falls back to the bare `<kind>.cfg` (valid
only where the area has a single spec); it fails when a smoke module has no
config. All areas planned by ADR-1113 are shipped, ADR-3331 adds agents, and ADR-0118
adds rollup:

| Area | Contract modeled | Specification(s) | Config lanes | Status |
|---|---|---|---|---|
| [common](common/) | object-store put/get/delete/list/multipart | `RavelObjectStore.tla` | smoke, exhaustive, 3 negative | shipped |
| [commit](commit/) | commit publication, acknowledgement, retry, read-your-write | `CommitProtocol.tla` | smoke, exhaustive, live, 11 negative, plus an ungated dedup config | shipped |
| [catalog](catalog/) | catalog fold, snapshots, compaction, MVCC | `CatalogMVCC.tla` | smoke, exhaustive, carryforward, overlap, 1 positive, 25 negative (15 broken-behavior, 10 reachability probes), plus an ungated config of an open finding (a commit record create that lands after the sweep) | shipped |
| [lifecycle](lifecycle/) | retention, erasure, legal holds, physical GC | `LifecycleGC.tla` | smoke, exhaustive, 7 negative, plus an ungated rejected-design candidate | shipped, with ADR-0064's out-of-window case open |
| [resharding](resharding/) | generation-versioned online resharding | `OnlineResharding.tla` | smoke, exhaustive, 5 negative, plus several ungated liveness and simulation configs | shipped |
| [maintenance](maintenance/) | maintenance ownership and advisory compaction claims | `MaintenanceOwnership.tla`, `CompactionClaims.tla` | smoke, exhaustive (per spec), 12 negative | shipped |
| [agents](agents/) | agent HEAD enqueue, request identity, takeover, turn completion, cancellation, timers, the effect journal and dispatch policies, one agent end to end (ADR-3331) | `AgentProtocol.tla`, `AgentEffects.tla`, `AgentIntegrated.tla` | smoke, live, exhaustive (safety-only for the effects and integrated models; the protocol exhaustive config at MaxTimerGen 1; the integrated exhaustive config is unenrolled because it does not finish in 3000 s), 3 positive, 42 negative (24 broken-behavior, 18 reachability probes) | kernel, store and runtime rows traced against the landed crates; 14 test-debt rows; figures in [results.md](agents/results.md) |
| [rollup](rollup/) | the exact metrics rollup day: build, fold supersession, erasure, retention, catalog sweep, read (ADR-0118) | `RollupLifecycle.tla` | smoke, exhaustive, live, 7 positive (the late commit, three with an erased record above the first watermark, a sweep that re-verifies once per batch, two for the second liveness property), 12 negative, 8 unenrolled (2 assumptions, 3 reachability probes, 3 liveness findings, each expected to fail) | the builder, fold, erasure check and sweep follow the code, the reader the ADR; its two assumptions bound a cached HEAD's life and the time a fold is in flight ([README](rollup/README.md)); figures in [results.md](rollup/results.md); traceability table owed by #5735 |

Each area's own `README.md` explains its abstraction boundary and what it
does and does not model; `results.md` carries its recorded figures;
`REPORT.md` (this directory) is the suite-wide report across the six
ADR-1113 areas; its section 5 also carries the agents area.

## Running

Requires Java 17 or newer (Temurin 21 is what CI uses). The harness resolves
Java from `RAVEL_TLA_JAVA` if set, else `java` on `PATH`, and exits 2 if none
is usable. It needs network access on first run only to fetch the TLC jar,
unless you supply one with `RAVEL_TLA_TOOLS_JAR` (see below). The
traceability lane runs no TLC and needs no Java at all.

The per-model wall-clock ceiling requires a `timeout(1)` whose
`--kill-after` works. Linux ships one as `timeout` (GNU coreutils, or uutils
on Ubuntu 26.04); on macOS install it with `brew install coreutils`, which
provides it as `gtimeout`. The harness resolves the binary once at startup,
before any model runs, by running a two-second probe: a command that ignores
TERM under a 1 s budget and a 1 s `--kill-after` must end killed. It exits 2
with a one-line refusal if neither `timeout` nor `gtimeout` passes, so a
look-alike that rejects or ignores `--kill-after` is refused the same as no
binary at all. Every TLC invocation runs under
`timeout --kill-after=30 <budget>`: TERM at the budget, KILL 30 seconds
later if TERM was ignored. Either way the run is reported as a timeout, not
left running and not read as a pass. CI runs on Ubuntu, which ships a
`timeout` that passes the probe, so it needs no extra setup.

TLC's worker count and JVM heap cap default to small, laptop-safe values
rather than `-workers auto` (which claims every core on the host) or an
uncapped `-Xmx`: `RAVEL_TLA_WORKERS` (default `2`) and `RAVEL_TLA_XMX`
(default `2g`) control them. CI overrides `RAVEL_TLA_WORKERS` to `auto` on
its dedicated runners, where claiming every core is fine and the default of
`2` is too slow for the budget. Both are validated before any model runs --
`RAVEL_TLA_WORKERS` must be `auto` or a positive integer, and
`RAVEL_TLA_XMX` must be digits then `k`, `m`, or `g` for a nonzero size (not
the full JVM `-Xmx` grammar, so `2048` and `1t` are rejected even though the
JVM accepts them) -- and a bad value exits 2 with a one-line refusal rather
than reaching TLC as a silently wrong flag. An empty or unset value takes
the default. The resolved values are printed once per run (`check-tla:
resources: workers=<n> xmx=<size>`), next to the figures they produced.

```sh
scripts/check-tla.sh smoke            # fast safety, every area (budget 300s/cfg)
scripts/check-tla.sh negative         # every negative control must fail correctly
scripts/check-tla.sh traceability     # every traceability.md source ref resolves
scripts/check-tla.sh live             # each area's banded live.cfg (budget 300s/cfg)
scripts/check-tla.sh ci               # smoke + negative + live + traceability, one run id (the CI lane)
scripts/check-tla.sh all              # ci, then exhaustive, under one run id
scripts/check-tla.sh exhaustive       # full safety + liveness (nightly; 3600s/cfg unless bands.tsv sets budget_s)
scripts/check-tla.sh smoke -a common  # scope any subcommand to one area
```

`ci` and `all` record every model under a single run id, so `last-run.tsv` is
one coherent run rather than a config's rows overwriting the previous config's.
Exit codes: `0` pass, `1` a check failed, `2` no usable Java, no timeout(1)
with a working `--kill-after`, or an invalid `RAVEL_TLA_WORKERS`/`RAVEL_TLA_XMX` value. A
subcommand or `-a` area that does not exist, and `-a` with no value, fail
immediately.

### The TLC jar

Fetched once into `.cache/tla/tla2tools-<version>.jar` (gitignored) and pinned
by sha256. A cached jar whose checksum does not match the pin is refused
rather than used, and a fresh download that fails the checksum is deleted:

```
check-tla: cached .../tla2tools-1.7.4.jar has sha256 <got>, expected <pin>; refusing to run (delete it to re-fetch)
```

For an air-gapped or reproducible build, set `RAVEL_TLA_TOOLS_JAR` to an
operator-supplied jar. It is used as-is after its sha256 is verified against
the same pin, and it is never downloaded: a mismatch refuses to run rather
than silently fetching a different jar.

```
check-tla: RAVEL_TLA_TOOLS_JAR sha256 <got> != expected <pin>; refusing to run (not downloading)
```

### Logs and figures

Per-config TLC output goes to `.cache/tla/logs/<area>-<kind>.log`. Every
model-check run truncates and rewrites `.cache/tla/last-run.tsv`, one row per
config:

```
run-id  area  cfg  states  distinct  depth  seconds  workers  xmx  result
```

`workers` and `xmx` are the resolved `RAVEL_TLA_WORKERS` / `RAVEL_TLA_XMX`
that produced the row, so the artifact carries the configuration alongside
the figures. `run-id` is a UTC timestamp joined to the working tree hash
(`git rev-parse HEAD^{tree}`), so a row names the exact source it measured.
`result` is `PASS`, `FAIL`, `TIMEOUT`, `BAND` (a PASS run whose figures fell
outside its band), or `VIOLATED` (a negative control that failed as intended).

Bands are optional and live in each area's `bands.tsv`, one row per config
(`cfg`, `min_distinct`, `max_distinct`, `min_depth`, `max_depth`, and an
optional sixth column `budget_s`). When a row exists the harness enforces
the distinct/depth band on a PASS run and fails outside it; a run outside
the band is a regression to investigate, not a band to widen. Negative
controls stop at the first counterexample TLC finds, which under multiple
workers is not deterministic, so they carry no band. `results.md` records
the figures a run produced and the bands they must stay in.

`budget_s` overrides the exhaustive lane's per-configuration wall-clock
budget (`check_one_model` reads it via `cfg_budget`, the same awk-by-cfg-name
lookup the distinct/depth band uses): a row that sets it replaces
`EXHAUSTIVE_BUDGET` (3600 s) for that one config; a row with no `budget_s`,
or no row at all, keeps the 3600 s default. `budget_s` has no effect on
smoke or live, which always run at `SMOKE_BUDGET` (300 s) regardless of
`bands.tsv`. Use it when one configuration is measured to need more time
than the rest of its area's configs on the lane's actual runner (see
`formal/tla/maintenance/bands.tsv` and its `results.md` for the worked
example: a hosted-runner timeout measurement projecting 4,000 to 4,200 s
justifies `MCMaintenanceOwnership.exhaustive.cfg`'s `budget_s = 5400`),
rather than raising `EXHAUSTIVE_BUDGET` for every config in the lane.

## Negative controls

Each area proves its invariants are load-bearing by shipping configs that
must fail. A negative config is the correct model plus exactly one CONSTANT
switch that breaks one behavior (never an edited copy of the module). Its
`.expect` file pins the outcome, two lines:

```
exit=12
property=LostResponseEffectApplied
```

`exit=12` is a safety (invariant) violation; `exit=13` a temporal (liveness)
one. `property=` names the invariant or property that must be the one
reported violated, so a config that fails for the wrong reason still fails
the check. If the `.expect` names an invariant the config does not actually
violate, the harness reports the mismatch, for example:

```
check-tla: common negative cas-accepts-stale-version: expected exit=12 violating WrongName, got exit=12
```

For a safety negative the harness matches `Invariant <property> is violated`
in the TLC log. TLC 1.7.4 prints no property name on a temporal violation
(only `Temporal properties were violated.`), so for an `exit=13` negative the
harness generates a config that declares exactly the expected property (every
other `PROPERTY` line stripped, the expected one appended) and runs that: a
violation can then only be that property, and a wrong `property=` name fails
to resolve the operator instead of passing.

A negative config's entry module is named on its first line with the
`\* module: MC<Spec>` convention; where the area has a single MC module that
line may be omitted and the harness uses it.

## Traceability

`traceability.md` is a five-column table (ADR-1113 D8; six columns in an area
enrolled in Antithesis, below): the TLA+ action or
property, its meaning, the Rust path and symbol it pins, an existing test, and
any new test still needed. The third column is required and resolved: it is a
repo-relative `crates/<...>.rs::Symbol::...` reference, and `check-tla.sh
traceability` fails if the `.rs` path is missing or any `::`-separated symbol
is absent from that file. A `.tla` reference in that column is rejected, since
a row must cite the Rust implementation, not the model. Any further
`crates/...` reference in the other columns (an existing test, a symbol named
in the new-test note) is resolved the same way, so a renamed operator or moved
test breaks the check instead of drifting silently.

A table's first row is its header, recognised by its exact first cell,
`TLA+ action or property`; a table whose first cell differs fails, and every
data row must have as many cells as the header. Only the row directly under
the header may be its separator: a later row of pipes, spaces, dashes and
colons is a data row, and fails like any other row whose cells are not a
valid entry (a `-` in the symbol column is not a Rust path, for example).

### The Antithesis property column

An area whose directory holds `antithesis-mutants.tsv` is enrolled in
Antithesis (ADR-4326 decision 6, ADR-1113's Antithesis property column
amendment). Every table in an enrolled area's `traceability.md` carries a
sixth column, `Antithesis property`, and every data row's cell takes one of
three forms:

- `sut: <path.rs> -- <message>`: the repo-relative `.rs` file exists and holds
  `"<message>"` as a string literal, the one its `inv_*!` assertion reports;
- `driver: <workload> -- <message>`: a `.rs` file under
  `antithesis/<workload>/` holds `"<message>"`; markdown there does not count;
- `none: <reason>`, a space and then a non-empty reason.

The message must be the whole double-quoted literal: a substring of a longer
literal or an unquoted occurrence does not count. A literal counts only on a
line that is outside comments (a line starting with `//`, the text after a
`/*`, and every line up to the matching `*/`) and outside `#[cfg(test)]`
items (the item after the attribute: its first line when that line ends in
`,`, as a field does; else through the first line ending in `;` when no brace
opened before it; else through the line where its braces balance; never past
a closing brace of the enclosing scope). The scan is textual, so a `/*` or a brace inside a string is taken
at face value. Files under a `tests/` directory are skipped, and a
`sut:` path under one fails. The path and the
message may each be wrapped in one backtick code span. The
` -- ` separator keeps the path a whole token, so the `crates/...` sweep above
resolves it too. A five-column table in an enrolled area fails, and so does a
six-column table in an area with no `.tsv`. Six areas are enrolled:
common, commit, catalog, lifecycle, resharding and maintenance; agents and
rollup are not.

`antithesis-mutants.tsv` has one tab-separated line per `negative/*.cfg` of
the area; blank lines and `#` comments are skipped:

```text
<negative cfg stem>	<area>/<stem>	<message of a sut: or driver: cell>
<negative cfg stem>	none: <reason>
```

The mutant `<area>/<stem>` must occur in a `.rs` file under `crates/`,
`services/` or `antithesis/*/driver/` (the driver-side broken store of
ADR-4326 decision 3) as the literal `inv_mutant!("<area>/<stem>")`, under the
same comment, `#[cfg(test)]` and `tests/` rules, and the message must be one
a `sut:` or `driver:` cell in the area's tables carries. `none:` takes a space
before its reason, as in the cell. A `negative/*.cfg` with no line, a second
line for one, or a line naming no config fails.

### Mutants

The `counterexamples/` note beside the negative switches records the CONSTANT
controls. The area-level `counterexamples/` directory records **mutants**: a
one-line edit to the module text (not a switch) that deletes a precondition,
run once to prove the invariant catches it, then reverted. Each note quotes
the edit and the exact `Invariant <name> is violated` line TLC printed, so a
reviewer can see which invariant is load-bearing for which clause without
rerunning it.

## What the common model establishes

`RavelObjectStore.tla` models the object-store contract
(`docs/object-store-contract.md`) as a single-key-space store with per-key
presence, content, and a global monotonic version. `MCRavelObjectStore.tla`
drives it with two clients over a small key set. Each mutating client action
calls the store operator and records, in a single witness `lastOp`, the
caller-visible outcome alongside the store record before and after the step;
the invariants read that witness and the store, never a switch or a ghost that
merely restates one. The invariants:

- **CreateIfAbsentWinnerUnique**: at most one CreateIfAbsent wins per presence
  interval (a second create on a present key gets AlreadyExists).
- **CreateOutcomeMatchesEffect**: a create's outcome matches its store delta
  (an Ok create made an absent key present; an AlreadyExists create changed
  nothing).
- **CasOutcomeMatchesEffect**: a CasVersion put succeeds only against the
  current version of a present key; any other outcome leaves the record
  unchanged, so a stale or absent-key version is a no-op.
- **ReadAfterWrite**: a durable write (including one whose response was lost)
  is visible to a later read.
- **LostResponseEffectApplied**: a write whose response was lost still applied
  its effect even though the caller saw Failure.
- **TransientLeavesNothing**: a transient failure applied nothing and the
  caller saw Failure.
- **DeleteIdempotent**: after a delete the key is absent, and a delete of an
  absent key changed no observable state.
- **VersionsNeverReused**: every version the global counter mints is new
  (a minted-version set never falls behind the mint count), so a delete never
  resets the counter, create/delete/create mints a fresh version, and a CAS
  holding a pre-delete token cannot succeed against the new object.
- **MultipartInvisibleUntilComplete**: no part of an in-progress multipart
  upload is visible before Complete (the target key still equals the record
  captured at begin).
- **ListingConsumersConsistent**: the deduplicating consumer equals the
  delivered support and the counting consumer equals the total number of
  deliveries, so a repeated delivery is observable and a counting consumer
  that silently deduplicates is caught.
- **ListEventuallyComplete** (liveness, exhaustive only): every started
  listing eventually returns every key present when it began.

Per ADR-1113 D12, this establishes the object-store contract's put-mode,
delete, multipart-visibility, and listing-completeness properties hold under
concurrent clients, lost responses, and transient failures, for the bounded
configuration in `results.md`. It is a bounded model check, not a proof for
all key-space and client sizes.

### Modeled state versus Ravel

| Model | Ravel |
|---|---|
| `store[k].present / .content / .version` | an object key's existence, bytes, and ETag/generation |
| `PutOverwrite / PutCreateIfAbsent / PutCasVersion` | `PutMode::Overwrite / CreateIfAbsent / CasVersion` |
| AlreadyExists / PreconditionFailed no-op | `ObjectStore` put error variants |
| `lastModified` (advisory, only claim-expiry reads) | object last-modified time, advisory per the contract |
| `uploads[client]` | an in-flight multipart upload handle |
| `listState.snapshot / .delivered` | a paginated `list` that may repeat keys (delivered is a per-key bag) and need not show keys created mid-scan |

`lastModified` and `uploads` are ephemeral modeling state, not part of the
durable object model (ADR-1113 D2 names store and version); they exist so the
advisory-timestamp and multipart-visibility properties can be stated.
