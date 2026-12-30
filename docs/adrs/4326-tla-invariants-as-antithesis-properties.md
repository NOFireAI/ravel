# ADR-4326: TLA+ invariants as Antithesis properties

- Status: Accepted (2026-11-16)
- Date: 2026-11-16
- Refs: #4326, #4325, #4308, ADR-1113 (D8, edited by this epic's checker
  task; 1113's own status line reads Accepted, while its index row in
  `docs/adrs/README.md` still says Proposed, corrected by #4330: see the
  #4330 amendment below), ADR-0002, ADR-0020, ADR-0052,
  ADR-0064, ADR-0065

Amends: ADR-1113 (D8, the traceability columns)
Amended-by: ADR-4561

## Context

`formal/tla` proves seven protocol designs in small models. Its 202
traceability rows (as `scripts/check-tla.sh traceability` counts them;
`formal/tla/TRACEABILITY.md` still says 199, corrected by #4330: see the
#4330 amendment below) name the Rust symbol behind each action and invariant, and
each area's `negative/` configs show that a broken switch violates the
invariant it names. Nothing checks the real binaries against those invariants
under crashes, pauses and partitions.

The ingest-durability workload (branch `antithesis/ingest-durability`, not yet
a pull request) runs two `ravel-server --mode all` processes over RustFS with a
driver that models acknowledged writes. Its first completed run held every
durability property and found #4325. The Antithesis SDK is linked only into
ravel-server, behind the off-by-default `antithesis` feature, while most rows
cite ravel-commit, ravel-ingest, ravel-catalog, ravel-maintain and
ravel-fleet, and some sites run in ravel-cli.

Two facts bound the design. Fold seal, compaction and retention work on whole
ingest hours and a reshard needs a two-hour lead, while a run lasts minutes: a
run uses 48 cores, so a cap of 12 compute hours is 15 minutes. And the task's
budget, raised by the owner for this epic from 200 to about 490 compute hours,
has about 452 left (38 billed before this epic; the gap-mutants amendment
below records the later 1200-hour ceiling).

## Decision

```mermaid
flowchart LR
    S[TLA+ spec and negative cfg] --> R[traceability row]
    R -->|invariant with one Rust site| A[inv_always! at that site]
    R -->|action| X[inv_reachable! or inv_sometimes!]
    R -->|invariant seen only from outside| D[driver model or store audit]
    S -->|broken switch| M[inv_mutant! in mutant image]
    A --> P[Antithesis property]
    X --> P
    D --> P
    M -->|must fail its property| P
    P --> RUN[local loop, smoke, mutant control, weekly]
    R -->|sixth column, check-tla.sh| P
```

### 1. One invariant, one carrier

- **SUT site.** An invariant whose row names one Rust site becomes
  `inv_always!` there. Its predicate reads evidence the guarded step did not
  itself produce: the store call's result or a re-read, never a flag the same
  code just set. `assert_always` also fails when never reached, so it is the
  default; that guarantee is judged per workload (see the per-workload
  amendment below). `inv_always_or_unreachable!` is allowed only on a guard that only a
  fault reaches, and its row then also names an `inv_reachable!`. A site
  whose re-read can fail to tell uses `inv_always_if_known!` (see the #4335
  amendment below).
- **Driver.** An invariant that no single site sees is checked in the driver:
  against the acked-record model, or by a store audit that lists the bucket
  and decodes HEAD, parts and records through `ravel-cli`.
- **Actions** become `inv_reachable!` or `inv_sometimes!`. A `*-reachable` or
  `*-nonvacuity` negative config maps to one of these, not to a mutant.

The macros live in a new crate, `ravel-invariant`, with no dependencies unless
its `antithesis` feature is on; then it links `antithesis_sdk`. The five
crates above depend on it. ravel-server's feature forwards to it, ravel-cli
gains the same feature, and the workload image builds both instrumented.
Without the feature every macro expands to nothing. A `capture` feature
records evaluations in process, so crate tests in a new gates lane show each
site holding and each mutant breaking it.

### 2. Rows in scope

| Area | In scope | Out of scope, and why |
|---|---|---|
| commit (21 rows) | SUT: `NoCommitWithoutData`, `OneIdentityOneContent`, `MarkerImpliesAllShardsDurable`, `NoPublishAfterAbandon`, `TokenNeverServesStale`. Driver (exists): `StrictAckImpliesDurable`, the duplicate and deadline obligations. Reachable: the put, retry, ack, abandon and marker actions | `TombstoneBucket`, `SupersedeRecord` (maintain, area 2); token identity and `PinFlush` (pure values, unit tested) |
| catalog (25) | Driver model: `CompactionPreservesMultiset`. Store audit: `HeadNamedObjectNeverDeleted` (also an SUT site at the sweep, see the #4335 amendment below), `HeadNamesOnlyCompleteParts`. SUT: `NoLiveCommitOmittedByLostCas`, `CorruptHeadFailsClosedOnDeletePaths`, `CompactionRecordImmutable` | Query rows and `SignalDedupContract` (differential tests own them); the offline oracle row |
| common (9) | All nine, from a raw S3 contract driver against RustFS | none |
| lifecycle (29) | SUT and audit: the delete gates, hold, refresh-failure, rewrite and completion rows, including `CompletionImpliesNoPreRewriteExposure`. Driver: `ErasedSubjectNeverServedAfterRequest` | Flight ticket and cached-HEAD pin rows (the driver holds no long-pinned query); the horizon `ASSUME` (startup validation) |
| resharding (19) | SUT: `OneCasWinner`, `CasAppendNeverDiscards`, the reader fence. With clock control (decision 5): `StaleWriterFailsClosed`, `EveryAdmittedWriteInScanSet`, `TokenResolvesAcrossReshards` | constants and CLI lead enforcement (unit tested) |
| maintenance (45) | SUT, ownership model: `MergeAttemptsConverge`, `DivergentInputSetNeverMutates`, `OwnershipIsNotPublicationAuthority`, the heartbeat and memo rows | The compaction-claim rows (no shipped caller; ADR-1029 is a proposal; both corrected by the third-kind amendment below, and the rows stay out of scope); type invariants |
| agents (54) | none | the runtime does not exist yet |

The row counts above are as of this decision; `formal/tla/TRACEABILITY.md`
holds the current ones (see the none-reason amendment below).

### 3. Mutant controls

A broken-switch negative config whose invariant decision 2 puts in scope
becomes a test-only mutant at the same Rust site; one outside that scope is
recorded `none: <reason>` in the area's `.tsv` (decision 6); so is one whose
switch another line's mutant already carries (see the none-reason amendment
below); so is an in-scope switch admitted under the rule of the third-kind
amendment below. The mutant form: `if inv_mutant!("commit/commit-before-data") { ... }`, named
`<area>/<negative cfg stem>`. One cargo feature, `antithesis-mutants`,
compiles every mutant in; `RAVEL_ANTITHESIS_MUTANT` selects at most one at
start, and an unknown name refuses to start. Without the feature the macro is
the constant `false`. Only `<workload>-mutants` image tags build the feature.
`check-release-profile.sh` refuses `antithesis` and `antithesis-mutants` in
the published build, in any `default` and in any workspace dependency edge,
as it does `format-drill`.

| Area | Mutants (negative cfg stem); each also runs in Antithesis |
|---|---|
| commit | `ack-before-commit`, `commit-before-data`, `mismatched-identity-idempotent` (also pins the identity RNG), `marker-before-all-shards` |
| catalog | `lost-cas-proceeds`, `compaction-swaps-record`, `sweep-superseded-no-head-gate`, `corrupt-head-ignores-delete-gate`; the #4335 amendment below adds `compaction-loser-overwrites` and names the property each compaction mutant breaks; the late-fence mutant amendment below adds `plan-takes-late-record`; the gap-mutants amendment below adds `head-names-unwritten-part` |
| common | `lost-response-not-applied`, `cas-accepts-stale-version`, `list-never-progresses` (bounded page count), in a driver-side broken store, since RustFS cannot be mutated |
| lifecycle | `refresh-failure-is-no-hold`, `delete-before-horizon`, `rewrite-keeps-erased-records`, `complete-ignores-served-set` (it switches off both completion gates, and the completion-mutant amendment below names the property it breaks) |
| resharding, maintenance | `mo-diverge-overwrites-record`, `mo-missing-part-reports-converged`, `no-writer-fence`, `token-validated-against-count` |

Pass rule, two levels. Every mutant must make its named property false in the
local loop on the build box (mutant image, real server, real driver; no
Antithesis hours), and then fail its property in its own Antithesis run, with
a counterexample whose condition is false. Never reached does not count; a
mutant whose situation faults rarely produce gets a driver action that
forces it (see the forced-situation amendment below). A mutant whose property passes, or that fails only
another property, means the property is vacuous and blocks the wave. One
mutant must make two properties false, not either one (see the late-fence
mutant amendment below).

### 4. Workloads

One config directory per topology, not one compose for everything. Each
workload documents itself in its directory and opts into the weekly run with
a marker file there.

- `ingest-durability`: unchanged topology; the commit area adds only
  assertions and the mutant image.
- `catalog-maintenance`: RustFS, init, two `--mode all`, two `--mode
  maintain`, and a driver that also runs `ravel-cli` (seeded load, fold,
  compact and sweep on demand, HEAD corruption through raw S3, the audit),
  and an `s3proxy` container between the servers and RustFS (see the
  forced-situation amendment below).
  Lifecycle and reshard are profiles of this driver, each with its own config
  directory and test name: holds, erasure requests and minimum GC horizons;
  `provision reshard` and a third maintain worker.
- `store-contract`: RustFS and a driver over `S3Store`, with no ravel-server.

### 5. Whole hours inside a short run

Sealed hours come from `ravel-cli load --ingest-hour-stride <HOURS>
--ingest-hour-start <unix hour>`, which writes backdated ingest hours the
driver's model knows. That lane refuses a tenant whose signal catalog HEAD
already exists, and nothing may fold or maintain the tenant while it runs
(`services/ravel-cli/src/load/hour_stride.rs`, the HEAD refusal and the
no-fold precondition). So each profile seeds a fresh tenant during setup,
before setup complete: the maintain workers and the driver's fold and compact
actions start only once the load has finished, which the driver signals by
writing a marker the workers' entrypoints wait for. Rows that need the clock to
move (a live hour sealing, reshard activation, erasure completion) get one
spike in the local loop: libfaketime with one offset in every container (the
clock-jump amendment below moves it into the Antithesis config). If
it fails, those rows are recorded `none: needs clock control`. This ADR adds
no clock seam to production code.

### 6. The traceability column

Each area table gains a sixth column, "Antithesis property". An area is
enrolled when its directory holds `antithesis-mutants.tsv`. For an enrolled
area, `check-tla.sh traceability` fails unless each data row's cell is one of:

- `sut: <path.rs> -- <message>`: the file exists and holds the literal
  message;
- `driver: <workload> -- <message>`: the literal occurs under
  `antithesis/<workload>/`;
- `none: <reason>`, with a non-empty reason.

The #4330 amendment below narrows what counts as the literal, where a mutant
may occur, and which table rows are separators.

The ` -- ` separator keeps the path a whole token: the checker's sweep
already resolves every `crates/...` token in a row
(`scripts/check-tla.sh`, `check_traceability`'s trailing loop), and a
`<path>:` form would leave a trailing colon that the resolver rejects.

A five-column table in an enrolled area fails, and so does a six-column table
with no `.tsv`. A header is recognised by its exact first cell, not by a
pattern. The `.tsv` has one line per `negative/*.cfg`, naming a mutant that
occurs as a literal in Rust and a property the table carries, or `none:
<reason>`. Each child epic's last task enrolls its area. Where one Rust guard
carries the switches of two configs, the completion-mutant amendment below
says which line names the mutant.

### 7. Budget

| Run class | Cap, compute hours | Band | Basis |
|---|---|---|---|
| Clean smoke, per workload config (5) | 12 | completes; every guarantee passes; every new SUT assertion reached | predicted; the 12-hour smoke run 4d85276e32085a10291c9eddd59d34b3-67-0 billed 13.0 compute hours over 16 minutes of billable time (`snouty runs usage`), measured 2026-11-16 |
| Overshoot above the cap, per run | about 1 (about 3 per the gap-mutants amendment below) | billed hours within cap + 1 (cap + 3.5 per the gap-mutants amendment below) | measured 2026-11-16: run 4d85276e32085a10291c9eddd59d34b3-67-0 billed 13.0 under a cap of 12, run 5bafcae0c50b1efc354cb19c89294955-67-0 billed 25.0 under a cap of 24 (`snouty runs usage`); later runs overshoot by 2.6 to 3.2, see the gap-mutants amendment below |
| Mutant control in Antithesis, every mutant (19; 20 per the #4335 amendment below; 21 per the late-fence mutant amendment below; 22 per the gap-mutants amendment below) | 12 each | named property fails with a counterexample | predicted |
| Mutant control, local loop, every mutant | 0 | named property false in the SDK's local output | predicted |
| Long run, per workload config (5) | 24 | no new guarantee failure, or one issue per failure | predicted |
| Whole epic | caps of 423, plus about 29 overshoot, about 452 of about 452 remaining | 5 smokes (60), 19 mutant runs (228; the twentieth the #4335 amendment below adds is not priced), 5 long runs (120), 15 for reruns; 29 runs at about 1 hour of overshoot each; one smoke and one long run per workload config, not per area | predicted; budget raised by the owner 2026-11-16 from 200 to about 490, then to 1200 (the gap-mutants amendment below); 38 compute hours billed before this epic (13.0 and 25.0), measured 2026-11-16 (`snouty runs usage`, runs.md) |

A cap is not a hard ceiling: the billed hours of both runs as of 2026-11-16
came in about one hour above it. Twenty-nine runs at that rate cost about 29 hours beyond
their caps, so the rerun reserve is 15 hours, not 24, and the epic plans to the
whole of the raised budget. Later runs came in 2.6 to 3.2 hours above their
caps, so this paragraph's overshoot and reserve understate the cost; the
gap-mutants amendment below gives the measured rate and prices its runs from
the free pool instead. A further rerun beyond that reserve needs the
owner's go. The #4335 amendment below brings the mutant count to 20; the
twentieth mutant's Antithesis run is not priced here. The late-fence mutant
amendment below adds a twenty-first mutant and records the owner's go for its
run. The gap-mutants amendment below adds a twenty-second, with the owner's go
for its run and its own budget. "Every new SUT
assertion reached" counts only the areas a workload owns (see the
per-workload amendment below).

Runs are priced per workload config, of which decision 4 defines five
(ingest-durability; catalog-maintenance and its lifecycle and reshard
profiles; store-contract), not per area: the maintenance-ownership rows ride
on the reshard profile, which runs the third maintain worker, so maintenance
has no smoke or long run of its own. Each config's long run is inside the
task's budget. Once enrolled, a clean
workload also joins the weekly workflow, whose 240-hour cap is split across
workloads, not multiplied.

### 8. Sequencing

The ingest-durability pull request lands first and is this epic's base; #4308
lands after it, and the first workload task waits for both. The contract
workload (area 3) is built beside the commit runs, ahead of catalog, because
it touches no SUT code. Images build on a replacement c6a.4xlarge in
nf-sandbox us-east-1, self-terminating after 12 hours, one per wave that
builds images; approving this ADR approves those boxes. Config images are
built with buildx, OCI media types, for the tenant registry.

Until #4325 is fixed, the entrypoint wait stays and "no unexpected container
exits" is expected to fail. A container exit whose log shows a startup
refusal after a store error is recorded against #4325 and does not block a
wave; any other exit does. The fix for #4325 removes both.

## Rejected alternatives

- **One workload for every area.** Faults spread over more services reach
  each property less often, and one broken service fails every run.
- **Driver-only checks.** A black box cannot see publish order, a lost CAS or
  a delete gate, only their late symptoms.
- **Assertions generated from the TLA text.** Model state has no mechanical
  map to Rust state; ADR-1113 D8 refuses refinement by shared vocabulary.
- **TLA trace validation.** It needs a trace exporter in every protocol path
  and checks runs already seen; it does not search faults.
- **One cargo feature per mutant.** CI's `all-features` job would turn every
  mutant on at once, and each would cost an instrumented build.
- **Mutants proven in the local loop only.** A local run is one fault-free
  timeline; an Antithesis run shows the property fails under the same fault
  search that is meant to find a real bug, so every mutant gets one.
- **A clock seam in ravel-server.** It changes production time handling.

## Consequences

- Five library crates gain a dependency on `ravel-invariant` and assertion
  sites on durability paths. They compile to nothing by default; the tasks
  that add them are high risk anyway. `antithesis_sdk` moves from ravel-server
  to `ravel-invariant`, and no published build links it.
- `NoPublishAfterAbandon` and `TokenNeverServesStale` have no negative config,
  so they are reached and checked but have no mutant control. The
  third-kind amendment below adds a property with no falsification control
  and three in-scope switches that are gaps.
- Unproven after this epic: agents; the claim rows; query pinning rows;
  liveness beyond "eventually after faults stop"; hour-bound rows if the clock
  spike fails; and anything RustFS gets wrong beyond the nine contract rows.
  A held property is evidence over the explored timelines, not a proof.

## Amendment (2026-11-16): #4330 corrections to Context and decision 6

<!-- amendment-applies: sections="Context|6. The traceability column" pointer="#4330 amendment" -->

Two facts the Context states were corrected by #4330, the checker task: the
ADR-1113 row in `docs/adrs/README.md` now says Accepted, as ADR-1113's own
status line does, and `formal/tla/TRACEABILITY.md` now gives 202 rows, the
count `scripts/check-tla.sh traceability` resolves.

Decision 6 is narrowed as #4330 implements it:

- A message counts only as a double-quoted string literal: the `sut:` file,
  or a `.rs` file under `antithesis/<workload>/` for `driver:`, holds
  `"<message>"`. A substring of a longer literal, an unquoted occurrence and
  markdown under the workload do not count.
- A mutant from decision 3 occurs as `inv_mutant!("<area>/<stem>")` in a
  `.rs` file under `crates/`, `services/` or `antithesis/*/driver/`, the last
  for the common area's driver-side broken store.
- For a message and a mutant alike, a literal in a comment (a line starting
  with `//`, or inside a `/* ... */` block) or inside a `#[cfg(test)]` item
  does not count, and neither does one in a file under a `tests/`
  directory; a `sut:` path under `tests/` fails.
- `none:` is followed by a space and a non-empty reason, in the cell and in
  the `.tsv`.
- Only the row directly under a table's header may be its separator; any
  later row of pipes, spaces, dashes and colons is a data row and fails.

## Amendment (2026-11-17): the clock jump runs in the Antithesis config (#4334)

<!-- amendment-applies: sections="5. Whole hours inside a short run" pointer="clock-jump amendment" -->
<!-- amendment-supersedes: phrase="recorded `none: needs clock control`" pointer="clock-jump amendment" -->

Decision 5 put the clock spike in the local loop only. That leaves the
Antithesis run unable to reach compaction: `ravel-cli load` writes one object
per (shard, hour), and compaction skips a bucket with fewer than two inputs,
so a seeded hour folds but never compacts. Only hours ingested live, which
the short flush cadence fills with many level-0 objects, give compaction its
inputs, and a live hour seals only once its end plus `max_flush_lifetime +
clock_skew_allowance + fold_safety_margin` (4800 s with the defaults) has
passed. A timeline does not last that long, so the clock has to move where
the faults are.

For the catalog-maintenance workload and its lifecycle and reshard profiles,
the clock jump therefore runs in the Antithesis config itself, not only in
the local loop:

- Every container, the object store included, runs under libfaketime and
  reads one offset file on a shared volume (all but `s3proxy`, and the three
  jumps below are not the only clock moves; see the forced-situation
  amendment below). The offset starts at `+0`; each
  process rereads it at most every `FAKETIME_CACHE_DURATION` (2 s), so a
  jump lands in every process within about 2 s of the offset write. Inside
  that window a process that has not reread is a whole jump behind one that
  has, far beyond SigV4's 900 s skew limit, so a request between two such
  processes (a server's background request to the store included) may be
  refused or fail. The driver holds its write gate from before the offset
  write until the reread interval has passed, so none of its own writes or
  checks falls in the window. Monotonic clocks are not faked.
- After seeding and some acknowledged live writes, the driver moves every
  clock forward once per timeline, as one of its actions, and records the
  jump in its assertions. This sealing jump is at least one hour plus
  `max_flush_lifetime + clock_skew_allowance + fold_safety_margin`, 8400 s
  with the defaults, which seals the ingest hour of every write acknowledged
  before it, wherever in its hour the write landed. The config uses 9000 s.
- It fails closed. A container whose binary libfaketime cannot reach (a
  statically linked one) or that cannot read the offset file refuses to
  start, so setup never completes over a clock that would not move, and a
  row that needs the clock fails instead of being recorded as `none: needs
  clock control`. The store therefore runs RustFS's glibc build; its default
  build is a static-pie musl binary that no preload reaches.
- Once that jump has landed and a compaction record has been seen, the
  driver moves every clock forward twice more, the same way and under the
  same write-gate hold, so the sweep can delete a superseded compaction
  input. The first sweep jump passes the record's protection horizon
  (`max_query_duration + grace + clock_skew_allowance`, 90300 s with the
  defaults); the driver then folds and sweeps, which writes each input's
  unnamed-since marker (ADR-1133). The second passes the marker's
  pinned-query window (`max_query_duration + head_cache_ttl + 4 *
  clock_skew_allowance`, 4830 s), after which a sweep deletes the input.
  One jump cannot do both, since the marker records the time of the pass
  that wrote it. Both minimums come from the shipped defaults, which the
  run keeps; the config uses 91200 s and 5400 s.
- `clock: an hour ingested live was sealed by a fold`, `catalog: a
  compaction record was published` and `catalog: sweep deleted a
  superseded compaction input` are reachable in a plain run, and the local
  loop gates on all three.

Production code still has no clock seam: the jump is test infrastructure
around unmodified binaries.

## Amendment (2026-11-17): #4335 catalog mutants and the sweep site

<!-- amendment-applies: sections="1. One invariant, one carrier|2. Rows in scope|3. Mutant controls|7. Budget" pointer="#4335 amendment" -->

#4335, the catalog task, corrects the catalog rows of decisions 2 and 3 to
match the TLA model's negative configs and the sites it shipped, and adds one
macro to decision 1.

Decision 1 gains `inv_always_if_known!`, an always-property over an
`Option<bool>`: `Some` is evaluated as `inv_always!` evaluates its condition,
`None` records nothing, and without the feature it expands to nothing. It
carries `NoLiveCommitOmittedByLostCas`, "catalog: a fold reports as folded
only a HEAD the store holds", in `ravel-catalog`'s fold, which re-reads HEAD
after its CAS. After an acknowledged CAS the property is false only when the
re-read returns the version the CAS was conditioned on, or no HEAD after an
acknowledged create; any other version is this write or a later one, such as
a rebuild over a corrupted HEAD, whatever watermark it holds. After a refused
CAS, reached only under the `lost-cas-proceeds` mutant, it holds only when the
stored HEAD is this fold's. A failed re-read, a HEAD that does not decode
where it is compared, and no HEAD after an acknowledged overwrite cannot
tell, and record nothing.

This property assumes a store does not reuse a version for a different write.
A CAS conditioned on a corrupt HEAD breaks that assumption and so records
nothing (the `None` arm): the catalog-maintenance driver corrupts HEAD with a
fixed body, and RustFS reuses a content-derived ETag for identical bytes
(#4389), so when the driver re-corrupts with the same body between the acked
CAS and the re-read, the re-read returns the very version the CAS was
conditioned on even though the write landed. A Valid HEAD's bytes carry the
fold's `folder_id` and `created_unix_ns`, so its version does not recur and
its arm still evaluates. One case stays uncovered: a retry within a single
fold call that rewrites byte-identical HEAD bytes over its own applied write
could still read as not applied; closing it needs a nonce in the HEAD, a
format change that is out of scope here.

Decision 3's catalog row has five mutants, not four. The model has two
compaction switches, and each breaks a different invariant
(`formal/tla/catalog/results.md`):

| Mutant | Model switch | Property it makes false |
|---|---|---|
| `compaction-swaps-record` | `CompactionSwapsRecord` | `CompactionPreservesMultiset`, the driver property "catalog: compaction preserves the acked multiset" |
| `compaction-loser-overwrites` | `CompactionLoserOverwrites` | `CompactionRecordImmutable`, the SUT property "catalog: a published compaction record is never replaced" |

`compaction-swaps-record` moves the last input identity of a compaction to the
writer id `ffffffff-ffff-ffff-ffff-ffffffffffff`, which no writer is issued
(writers get version 4 UUIDs), before the parts are built. The record and its
parts are built under the hash of the identities it names, so it decodes, its
key matches, its declared `input_set_hash` is the hash of its own inputs (the
seal-divergence check passes), every part footer carries that hash (the query
path's L1 identity check passes), and the identity count and every sample
count are kept (the counts-only conservation gate in `ravel-maintain`'s
publish path passes). Only the driver's check of the acked multiset sees it.
The mutant is compaction's: a format migration rewrite, which publishes
through the same path, is untouched. `compaction-loser-overwrites`
is the switch an earlier draft shipped under the `compaction-swaps-record`
name: a publisher that loses the record's create-only PUT writes its own
payload over the winner's.

Decision 2's catalog row lists `HeadNamedObjectNeverDeleted` under the store
audit. It also has an SUT site, "catalog: a sweep never deletes an object the
current HEAD names", in the superseded sweep of `ravel-maintain`, judged from
one fresh HEAD read per cleared group before that group's first delete; the
`sweep-superseded-no-head-gate` mutant makes it false there. The store audit
stays.

Decision 7 prices 19 mutant runs. With this correction there are 20, and the
twentieth run (a 12-hour cap and about one hour of overshoot) is not in the
plan of about 452 hours. It comes out of the rerun reserve or needs the
owner's go, as a rerun beyond the reserve does. The gap-mutants amendment
below records the later 1200-hour ceiling and the measured overshoot.

## Amendment (2026-11-18): per-workload expected set (#4336)

<!-- amendment-applies: sections="1. One invariant, one carrier|7. Budget" pointer="per-workload amendment" -->

The workload images build one ravel-server binary, and since #4444 it carries
the instrumentation of every area. So `assert_always`'s guarantee that a
property is reached (decision 1), and the clean-smoke band "every new SUT
assertion reached" (decision 7), are judged per workload, against the areas
that workload owns: an area is owned by the workload its
`formal/tla/<area>/antithesis-mutants.tsv` mutants run on, and a workload's
own driver assertions are its own. An always-assertion of an area the
workload does not own is expected to go unreached there. It is listed, apart
from the gated ones, and is never counted as a failure, in the local loop and
in the triage of an Antithesis report alike. The workload that owns that area
answers for reaching it. Owner decision, 2026-11-18.

## Amendment (2026-11-18): forced situations for silent mutants (#4336)

<!-- amendment-applies: sections="3. Mutant controls|4. Workloads|Amendment (2026-11-17): the clock jump runs in the Antithesis config (#4334)" pointer="forced-situation amendment" -->

Decision 3 counts a mutant only when its property goes false, and never
reached does not count. Four catalog mutants change what a server does only
in a situation that faults and the planned clock jumps rarely or never
produce: `lost-cas-proceeds` needs a fold that loses its HEAD CAS to a HEAD
it did not build, `compaction-loser-overwrites` a compaction record PUT that
loses its create-only PUT to a concurrent compaction of the same bucket,
`sweep-superseded-no-head-gate` a full sweep pass past a compaction record's
protection horizon and pinned-query window while HEAD has not folded the
record, and `corrupt-head-ignores-delete-gate` a server sweep past the
protection horizon while HEAD does not decode. A mutant like these gets a
driver action that forces its situation, and each such action:

- uses only steps the system must survive in production: every clock moving
  forward together, a concurrent `ravel-cli` maintenance run, one store
  request delayed in the network or refused, HEAD overwritten with garbage
  through raw S3 as the driver's `corrupt_head` rule already does;
- runs in the plain config as well as in the mutant run, and asserts that it
  reached its situation with a sometimes-assertion the local loop requires,
  so a plain run that never got there fails instead of passing every mutant
  that needs it. Where the driver cannot see the server act, as with the
  unreadable-HEAD sweep, the local loop also requires the SUT's own
  reachability of that branch (`catalog: delete pass refused on an
  unreadable HEAD`);
- runs again in the `eventually` until it was reached once (the
  unreadable-HEAD sweep runs there once).

The step list in the first bullet gained two raw-S3 tampers on a compaction
record the driver's own `ravel-cli` run just published; see the
record-tamper amendment below. It also gained a late delivery of a commit
record a server sent and abandoned, and the `s3proxy` rule list below gained
the rule that refuses and captures that record's PUT; see the late-replay
amendment below.

Two parts of the catalog-maintenance topology change with it. Decision 4's
topology gains an `s3proxy` container between the ravel-server containers
and the store. It forwards every byte unchanged until the driver sets a rule
over its control port (hold the next compaction record PUT or one key's next
PUT and report the store's answer to it, refuse record PUTs, refuse one key's
PUTs), and it is a container of its own because the
driver is excluded from faults. It signs nothing and keeps no wall-clock
state, so it is the one container that does not run under libfaketime. And
the clock-jump amendment's three planned jumps are no longer the only clock
moves: a forced action moves every clock forward too, the same way and under
the same write-gate hold, and logs each move so the local loop's offset check
adds it. The sequences, and why each is legitimate, are in
`antithesis/catalog-maintenance/README.md`, "The forced races".

## Amendment (2026-11-19): fault switches for ingest answers a store fault cannot reach (#4496)

<!-- amendment-applies: none reason="adds a fault-switch macro and two ingest switches beside the mutant controls of decision 3, which stand as written; it retires and narrows no earlier wording" -->

Approved by the owner 2026-11-19, as Phase B1 of the ingest-durability
coverage variant (#4326).

A store fault does not reach three ingest answers: the `ShardUnavailable`
answer of a flush whose write-gate encode returned no result, the
partial-shard commit that answer leaves when a sibling shard committed, and
the metrics and logs `Abandoned` answer of a data PUT that ended without
landing. A store outage retries inside `object_store` for up to 180 s, so the
10 s strict-ack timeout answers the write first. This amendment adds a switch
that takes each of those paths on demand (two switches, per the two-switches
correction below).

- `inv_fault!("<area>/<name>")`, in `ravel-invariant`, is a `bool`. It is
  compiled in under the `antithesis` feature (the workload images) and under
  `capture` (the invariants lane, so its tests run in CI); with neither it is
  the constant `false`, as `inv_mutant!` is without `antithesis-mutants`. A
  name outside `fault::FAULTS` does not compile where the switch is compiled
  in.
- `RAVEL_ANTITHESIS_FAULTS` sets the rates, as `name=rate,name=rate` with each
  rate a decimal in `[0, 1]`. `init` reads it once; unset or empty enables
  nothing. An unknown name, a rate that does not parse or lies outside
  `[0, 1]`, an entry that is not `name=rate`, a name given twice, or a value
  that is not UTF-8 is a typed `InitError`, and the process refuses to start.
  Rate 0 does not fire and rate 1 fires at every evaluation, neither with a
  draw; a rate between draws from `antithesis_sdk::random` under
  `antithesis` and from a std-only generator under `capture` alone. Each
  firing records the reachable `fault: <name> fired`. A test sets a rate on
  its own thread with `fault::scoped`.
- `ingest/encode-cancelled`, in `WriteGateSlot::encode_on`, returns the gate's
  `Cancelled` error without running the encode, before the slot's gate-less
  inline return, so it reaches a flush with or without a write gate. The
  metrics, logs and spans flush encodes all pass through `encode_on`. The
  flush answers it as case five of the buffered-drop list in
  `docs/consistency-model.md` answers a gate fault: no store call, the strict
  waiter gets the retryable `ShardUnavailable`, and `flush_gate_faults`
  counts it.
- `ingest/data-put-refused`, in the metrics and logs
  `put_data_object_with_retry`, returns `PutAbort::Exhausted` before the
  first data PUT; the flush has already made its fencing call
  (`ensure_fenced`) by then. The flush answers it as case one of that
  list: the strict waiter gets the retryable `Abandoned`, and
  `abandoned_retry_exhausted` counts it. The spans twin carries no switch.

A switch is not a mutant. A mutant run expects its named property to go
false; a fault run expects every property to hold, since the switch only
takes a failure path the SUT already answers. The two keep separate macros,
environment variables, registries and `InitError` variants, and a fault
needs no mutant image.

The switches weaken no durability. Each answer they produce is one
`docs/consistency-model.md` already defines; on both paths the flush ends
before its data object is written, so that shard gives the strict waiter no
token and writes no commit record. A write whose other shards committed
answers `PartialWrite` with their tokens: the partial-shard commit named
above. A buffered write was
acknowledged at enqueue, before either switch, as it is for the store
faults these switches stand in for. `check-release-profile.sh` refuses
`antithesis` and `ravel-invariant/capture` in the published image build (the
Dockerfile and `publish-images.yml`) and in every workspace manifest, except
`antithesis` forwarded by a feature of the same name, so a published binary
compiles neither switch in.

## Correction (2026-11-20): the fault-switch amendment defines two switches (#4499)

<!-- amendment-supersedes: phrase="This amendment adds a switch that takes each of those paths on demand" pointer="two-switches correction" -->

This is the two-switches correction. The #4496 amendment says it "adds a
switch that takes each of those paths on demand", but it defines two
switches, as its own marker says: `ingest/encode-cancelled` and
`ingest/data-put-refused`. The amendment adds two switches that between them
take those three paths on demand. Nothing else in it changes.

## Amendment (2026-11-24): record tampers for the maintenance loser mutants (#4340)

<!-- amendment-applies: sections="Amendment (2026-11-18): forced situations for silent mutants (#4336)" pointer="record-tamper amendment" -->

This is the record-tamper amendment. The forced-situation amendment's step
list gains two steps. The catalog-maintenance workload's divergent-record
and missing-part races use them (`antithesis/catalog-maintenance/README.md`,
"The forced races"):

- a compaction record that the driver's own concurrent `ravel-cli` run just
  published, rewritten through raw S3 with the last byte of its
  `input_set_hash` flipped (the key carries only the first 8 bytes, so the
  record still verifies against its key);
- one part that record names, deleted through raw S3.

A step of this kind is legitimate only when all of these hold:

- It changes only an object that the driver's own concurrent maintenance run
  published inside the race, never a server's in-flight write. No fold,
  query or audit reads the tampered state. The driver holds its write gate
  for the whole race. The race ends, undo included, before its hour can
  seal for the fold, counting the time the clocks advance on their own.
  The driver bounds every wait, request timeout and undo retry the race
  makes, and checks their sum against the fold safety margin less the slack
  its clock nudge already used. Every clock move is refused while an undo is
  pending.
- The change is one that the system's contract requires a reader to detect
  and fail closed on, and every assertion the tamper can falsify is named.
  For the first step these are `maintenance: a loser observing a divergent
  input-set hash fails closed and never overwrites the record`, plus
  `catalog: a published compaction record is never replaced` under the
  `mo-diverge-overwrites-record` mutant. For the second step it is
  `maintenance: a loser reports Converged only when the winner part is
  observed present in the store`.
- The tamper is undone before the race ends. If the store refuses the undo,
  it stays pending and every clock move is refused until the store accepts
  it.
- Reaching the tampered situation is a sometimes-assertion that the local
  loop requires, as with the other forced rules.

The deleted part models environment steps that the maintenance TLA model
carries (`VanishPart` and `TombstonePart`: a tenant tombstone or the
unreferenced-part sweep). The system answers it with the typed
`ConvergedWinnerPartMissing`. The forged record models store corruption or a
record-key prefix collision, the case `DivergentInputSetNeverMutates` exists
for. The system answers it with `InputSetHashDivergence`. Neither situation
has a tamper-free route in this workload: the plain record race meets the
winner over the same inputs with every part present. That is the
silent-mutant condition the forced-situation amendment exists for.

Under faults, two windows remain in which a clean build could read the undo
as an overwrite. A tamper PUT can be slower than the 8 s left before the
hold cap, or a loser's requests can be retried near the store client's
180 s bound. A false evaluation carries the race in the assertion's details
(`tamper_in_place_at_release`, `released_at_age_ms`, `undo`), so triage can
tell it from a mutant. Owner decision (delegated), 2026-11-24 (#4340).

## Amendment (2026-11-25): a late commit record by replay (#4561)

<!-- amendment-applies: sections="Amendment (2026-11-18): forced situations for silent mutants (#4336)" pointer="late-replay amendment" -->

This is the late-replay amendment. The forced-situation amendment's step
list gains one step: a level-0 commit record PUT that a server sent and then
abandoned is delivered late by the driver. The proxy answers every attempt
with 503 and forwards none. After a clock move, the driver sends the same
bytes, to the same key, through raw S3: byte-identical, create-only, and with
the server's checksum. The catalog-maintenance workload's late-records race
uses it (`antithesis/catalog-maintenance/README.md`, "The forced races").

The `s3proxy` gains one rule for it, beside the rules the forced-situation
amendment lists. The rule refuses the next level-0 commit record PUT from any
server: the key shape `t/<tenant>/l/c/<shard>/<hour>/<writer>.<epoch>.<seq>.cmt`,
which the driver cannot know before the flush. It reads that request's whole
body and its checksum header, answers it with the proxy's existing 503, and
forwards nothing. It refuses every later PUT of the same key while the rule
stands. It reports the key, the checksum and the body to the driver over the
control port. This is the one proxy rule that reads a request's payload.

The step models a PUT that the store applies after its sender gave up.
ADR-4561 says nothing bounds when that can happen. A server cannot itself send
such a PUT across the 3900 s late-commit cutoff on this rig: SigV4 refuses a
request more than 900 s from the store's clock, and the server abandons the
flush rather than re-sending. So the harness supplies the delivery, never the
bytes.

A step of this kind is legitimate only when all of these hold:

- The replayed record belongs to a logs or spans shard, whose flush does
  not record abandoned keys. On the metrics shard the replay would make
  `commit: an abandoned flush's commit record never lands past the fold's
  seal margin` false on correct code, because that assertion judges an
  abandoned key's landing time against the seal point
  (`formal/tla/commit/traceability.md`, the NoPublishAfterAbandon row).
- The data object the record names is stored before the replay.
- The replay is create-only, and a refusal because the key exists (412)
  reports the situation as not reached, with nothing to undo.
- The server's write was never acknowledged, and the replay is a single
  create-only attempt. So the driver's model allows zero or one copy of the
  write, and no token read reads it.
- The race ends before its hour can seal for the fold, and the driver bounds
  every leg it holds the write gate across:
  - the abandonment wait, which is the ingest flush's whole commit-PUT
    budget. `ravel-ingest` retries the commit-record PUT up to
    `put_retry_max_attempts + 1` times (5 by default), and each attempt is
    one store-client operation of up to its 180 s retry budget plus one
    20 s request, with backoff between attempts. The flush deadline bounds
    the whole leg. The driver caps its wait for the server's abandonment at
    that budget and reports not reached past it;
  - the clock move, with its HEAD-quiet wait;
  - the replay and the LIST;
  - the wait for the servers' compaction record, which the driver caps.

  The capture happens while hour H still has time left. The abandonment
  wait can run past the end of H, but it ends before the clock move, and
  the driver's clock is then still before C(H). The legs after the clock
  move start at the late-commit cutoff C(H) and must end before the hour's
  fold seal. The driver checks their sum against the fold safety margin,
  which is the gap between the two, less the seconds the move lands past
  C(H).
- There is no undo. ADR-4561's R6 keeps a late record on every read, hold,
  retention and sweep path exactly as before, so deleting it would be a
  tamper those paths observe.
- The driver's write gate is held from the capture to the end of the race,
  the compaction-record wait included.
- Reaching the situation is a sometimes-assertion that the local loop
  requires, as with the other forced rules.

The assertions it makes reachable are the late-commit fence's
`maintain: a plan left a late commit record out` and
`maintain: a published record names no late commit record`, plus the
driver's own check that a server's compaction record names no late commit
record. Owner decision (delegated), 2026-11-25 (#4561).

## Amendment (2026-11-27): a mutant for the late-commit fence (#4561)

<!-- amendment-applies: sections="3. Mutant controls|7. Budget" pointer="late-fence mutant amendment" -->

This is the late-fence mutant amendment. Decision 3's catalog row gains a
sixth mutant, `plan-takes-late-record`. Under it,
`BucketListing::planning_commit_keys` in `crates/ravel-maintain/src/read.rs`
returns every listed commit record, so a plan takes a record stamped at or
after its bucket's late-commit cutoff, which ADR-4561 R4 forbids.

Decision 3 makes a mutant the Rust form of a broken-switch negative config.
`formal/tla/catalog/CatalogMVCC.tla` gains the fence for that config to
switch off: a commit record that lands after its bucket's maintain seal is
marked late, a compaction's inputs leave late records out, and an invariant
says no compaction record names a late record. The config
`negative/plan-takes-late-record.cfg` turns the switch on and must violate
that invariant. Until the model has the fence, its `DoCompact` takes every
level-0 record of the hour, which contradicts R4.

The named property is the catalog-maintenance driver's `catalog: a server's
compaction record names no late commit record`. It judges the compaction
record as the store holds it, decoded. The SUT's `maintain: a published
record names no late commit record` must go false in the same run. This
mutant passes only when both properties are false, in the local loop and in
its Antithesis run. Either one alone does not count. The catalog
`antithesis-mutants.tsv` row names the driver property, as decision 6's one
property per line requires, and the workload's local loop requires the SUT
property beside it.

Both properties go false only through the late-records race. A plan
publishes only from at least two commit records
(`DEFAULT_MIN_COMPACTION_INPUTS`). The seeded hours' records are all late,
but each seeded bucket holds one record, so no plan of it publishes, with the
mutant or without it. The live hours' records are on time. The race builds
the one bucket that holds two on-time records and a late one. Under the
mutant, the server's plan of that bucket takes all three. The SUT property
goes false at the publish, because it compares the record's inputs with the
listing's classification, which the mutant leaves alone. The driver property
goes false when the driver decodes the stored record.

The two properties check the same fact from two sides: the server, from the
listing it planned from, and the driver, from the stored bytes. A rule that
accepted either one would pass this mutant if one of the two checks could
never fail, which is the vacuous-property case decision 3 exists to catch.
Requiring both shows that each check can fail. If the SUT property fails and
the driver property holds, the driver's audit missed what the server
published. If the driver property fails
and the SUT property holds, the server's classification broke.

The Antithesis band, to be pre-registered on #4561 before the run: both
properties fail with a counterexample, and the race's `catalog: a server
planned a bucket holding a late commit record` is reached. A run where only
one of the two fails blocks, and is not rerun blind.

Decision 7 does not price this mutant's Antithesis run. It is a mutant run as
decision 7 defines one: a 12-hour cap and about one hour of overshoot. A run
outside the plan needs the owner's go, and the owner gave it. The local loop
comes first and costs no Antithesis hours. The Antithesis run starts only
after both properties went false there. Owner decision (delegated),
2026-11-27 (#4561).

## Amendment (2026-11-28): the completion mutant covers both completion switches (#4552)

<!-- amendment-applies: sections="3. Mutant controls|6. The traceability column" pointer="completion-mutant amendment" -->

This is the completion-mutant amendment. It changes which property decision
3's lifecycle mutant `complete-ignores-served-set` must make false, and how
decision 6's lifecycle `.tsv` records it.

`formal/tla/lifecycle/LifecycleGC.tla` guards `CompleteErasure` with two
switches. `CompleteIgnoresServedSet` drops the served-set check, which
`CompletionImpliesNoPreRewriteExposure` judges. `CompletionIgnoresOpenBucket`
drops the open-bucket check, which `CompletionCoversEveryBucketOpenAtRequest`
judges. Each has its own negative config. The Rust code has one guard for
both: `ravel_maintain::bucket_erasure_completion` returns one blocked set,
which holds a request blocked by a bucket it may not judge yet (unsealed, or
not yet plannable under the late-commit fence) and a request still served by
a judged bucket. The guard in `services/ravel-server/src/maintain.rs` reads
that union. The mutant drops the guard, so it switches off both checks.
Decision 3 makes a mutant the Rust form of a broken-switch config at the same
site. Here the site holds two switches, so the mutant is both configs at
once.

Until now, the `.tsv` mapped the mutant to the served-set property only. That
property's evidence judges only buckets the gate may judge, which matches the
model: an open bucket's records are outside `ServesNow`. In the lifecycle-gc
workload the mutant changes a completion only while the request's ack-open
hour is unsealed. The served-set property was evaluated there and passed,
because the open-bucket check is not its invariant. The workload's local loop
on origin/main d23dbb245 showed this: two evaluations emitted, both true,
and one mutant-affected tick per maintain node (#4552). The mutant is real:
in the same loop, the driver's erasure property read the erased records back
after the `.dreq` sweep. But the mutant's named property could never go
false, which decision 3 calls vacuous.

The change:

- `CompletionCoversEveryBucketOpenAtRequest` gains an SUT property at the
  `.done` write in `maintain.rs`: `erasure: a completion is written only once
  every bucket open at its acknowledgement is judged`. Its evidence is a fresh
  listing, together with the hour open at each request's acknowledgement. For
  each bucket the gate may not judge yet, the evidence is whether that bucket
  had opened by the request's acknowledgement, within the clock-skew
  allowance, which is the scope the gate itself applies.
- The lifecycle `.tsv` maps the mutant to that property. The mutant stays on
  the `complete-ignores-served-set` line, because decision 3 names a mutant
  `<area>/<negative cfg stem>` and `check-tla.sh` refuses any other name on a
  line. That line now names the open-bucket property. The
  `completion-ignores-open-bucket` line stays `none`, and its reason says the
  Rust guard unions both checks and the mutant is counted on the other line.
  This retires that line's earlier reason, that decision 3 ships no mutant
  for `CompletionCoversEveryBucketOpenAtRequest`. Decision 6's one property
  per line still holds.
- The served-set property keeps its SUT site and its evidence. The mutant's
  break of that property is shown by the capture-lane test
  `completion_waits_for_the_served_set`, Part B, in
  `services/ravel-server/src/erasure_e2e.rs`, as decision 1 allows. That test
  is the only place the served-set check is switched off by itself.

The pass rule for this mutant, in the local loop and in its Antithesis run:

- The open-bucket property goes false, with a counterexample.
- The served-set property holds.
- The driver's `erasure: an erased subject is never returned after its
  request` may go false. It is reported and does not decide the run.

A run where the open-bucket property holds blocks, and is not rerun blind.
So does a run where the served-set property goes false. That is a choice,
not an accident of one loop: in this workload the mutant reaches only the
open-bucket gate, so a served-set failure means the run reached a situation
this amendment does not describe, and it is looked at before it counts.

The mutant's Antithesis run was already one of decision 7's 19 mutant runs,
so the budget does not change. The local loop comes first. Owner decision
(delegated), 2026-11-28 (#4552).

## Amendment (2026-11-28): a second kind of `none:` reason, and current row counts (#4552)

<!-- amendment-applies: sections="2. Rows in scope|3. Mutant controls" pointer="none-reason amendment" -->

This is the none-reason amendment. It changes two things.

First, decision 3 records `none: <reason>` for a negative config whose
invariant decision 2 puts out of scope. The `.tsv` files already hold
`none:` lines of a second kind: a config whose invariant is in scope, but
whose switch another line's mutant already turns off. Five lines are of this
kind:

- lifecycle `superseded-sweep-ungated`: the catalog mutant
  `catalog/sweep-superseded-no-head-gate` switches off the same gate;
- lifecycle `completion-ignores-open-bucket`: `complete-ignores-served-set`
  switches off both completion gates (the completion-mutant amendment above);
- maintenance `diverge-overwrites-record` and
  `missing-part-reports-converged`: the CompactionClaims twins of the
  `mo-diverge-overwrites-record` and `mo-missing-part-reports-converged`
  lines, whose mutants break the same properties;
- maintenance `ownership-as-publication-authority`: the catalog mutant
  `catalog/compaction-loser-overwrites` makes the property of its row,
  `catalog: a published compaction record is never replaced`, false.

Decision 3 now admits that kind too. Such a line names the mutant that
carries its switch, and the line that counts it. It is not a gap to fill: a
second mutant at the same site would duplicate the first. `check-tla.sh`
accepts any non-empty reason, so the rule is enforced in review, not by the
checker.

Second, decision 2's per-area row counts are as of the decision. Later
amendments added rows: the late-fence mutant amendment added
`PlanLeavesLateRecordsOut`, so the catalog table has 26 rows, not 25.
`formal/tla/TRACEABILITY.md` is where the current counts live, and the
decision 2 table is not updated each time.

Owner decision (delegated), 2026-11-28, from the review of #4724 (#4552).

## Amendment (2026-11-29): a third kind of `none:` reason, and the claim rows' scope (#4552)

<!-- amendment-applies: sections="2. Rows in scope|3. Mutant controls|Consequences" pointer="third-kind amendment" -->
<!-- amendment-supersedes: phrase="no shipped caller; ADR-1029 is a proposal" pointer="third-kind amendment" -->

This is the third-kind amendment. It changes three things.

First, decision 3. Beside the two kinds of `none:` line that decision 3 and
the none-reason amendment admit, the `.tsv` files hold a third kind: a broken
switch whose invariant decision 2 puts in scope, that no other line's mutant
carries, and that has no mutant. A mutant must pass decision 3's two-level
pass rule. A switch that no run reaches, or that no property sees, cannot
pass it. A switch that a run reaches and a property sees has no such excuse.
Consequences already accepts properties with no mutant control.

The rule: an in-scope broken switch may read `none:` only when its reason
names the owning crate test, as file and function, and states one ground:

- (a) no observer: no shipped property would go false, and the row's cell is
  `none:`;
- (b) no situation: no shipped workload reaches the state where the switch
  changes behaviour, and the reason says what prevents it;
- (c) a named capture-lane test shows the row's property can go false.

"Decision 3 ships no mutant" is not a reason. A switch that a shipped
workload reaches and a shipped property would observe is a gap. So is ground
(a) for an invariant that decision 2 names and no row carries. A gap's
`none:` line names the issue that tracks it. As for the second kind,
`check-tla.sh` accepts any non-empty reason, so the rule is enforced in
review, not by the checker.

The 46 `none:` lines on this date, by kind:

- Not a broken switch, decision 1 (15): catalog's eight `*-nonvacuity`
  lines; commit's five `*-reachable` lines and `no-cross-shard-atomicity`;
  maintenance `zero-ownership-phantom`, a liveness limit.
- First kind, out of scope (15): catalog `fold-includes-tombstoned-entries`,
  `fold-names-entry-above-watermark`, `metrics-dedup-dropped`,
  `query-fails-closed-on-missing-index`, `reconcile-on-tick` and
  `snapshot-changes-mid-attempt`; commit `query-reads-uncommitted-data`;
  lifecycle `pinned-query-ungated`, `window-no-cache-delay` and
  `window-three-skew`; maintenance `claim-as-publication-authority`,
  `claim-completion-without-cas`, `claim-delete-unconditional` and
  `guarded-publish-ignores-claim`; resharding `lead-one`.
- Second kind (5): the five the none-reason amendment lists.
- Third kind, admitted (8; seven since the memo-overstamp correction below):

| Line | Ground | Owning crate test |
|---|---|---|
| catalog `entry-corruption-ignores-delete-gate` | (b): the workload corrupts only HEAD | `crates/ravel-maintain/tests/superseded_head_gate.rs`, `an_undecodable_covering_entry_blocks_the_superseded_sweep_fail_closed` |
| catalog `part-corruption-ignores-delete-gate` | (b): the workload corrupts only HEAD | `crates/ravel-maintain/tests/superseded_head_gate.rs`, `an_unreadable_covering_part_blocks_the_superseded_sweep_fail_closed` |
| lifecycle `dreq-ignores-held-inputs` | (a) | `crates/ravel-maintain/tests/erasure_sweep.rs`, `dreq_sweep_keeps_request_markers_whose_chain_is_legally_held` |
| lifecycle `marker-ignores-anchor` | (b): the workload's jumps pass each window whole | `crates/ravel-maintain/tests/pinned_window.rs`, `a_stale_marker_does_not_count_for_a_replacement_tombstone` and `a_marker_for_another_record_is_replaced_and_restarts_the_window` |
| lifecycle `rewrite-identity-omits-requests` | (a): a pure function of the request ids | `crates/ravel-commit/src/erasure.rs`, `compute_rewrite_input_set_hash_differs_on_request_ids` |
| maintenance `heartbeat-memo-cas` | (c): `heartbeat_never_cas_is_false_when_the_store_refuses_an_overwrite` shows the heartbeat property false | `crates/ravel-fleet/src/worker_set.rs`, `heartbeat_and_memo_puts_use_overwrite_not_cas`; `crates/ravel-maintain/src/memo_snapshot.rs`, `memo_snapshot_write_uses_overwrite_not_cas` |
| maintenance `memo-overstamp` | (b): the model's `FutureEntry` step has no Rust transition (the maintenance traceability row); a gap instead, see the memo-overstamp correction below | `crates/ravel-maintain/src/scan.rs`, `future_dated_entry_is_clamped_to_snapshot_time` |
| resharding `appender-skew-unbounded` | (b): every container reads one shared clock offset, and the driver's reshard and admitted writes run under its write gate, which it holds from before each offset write until the reread interval has passed (the clock-jump amendment) | `crates/ravel-catalog/src/provisioning.rs`, `nf3_default_scan_slack_hours_includes_clock_skew_term` |

- Third kind, gaps (3; four since the memo-overstamp correction below):
  - catalog `head-names-unwritten-part`: its row's cell is the store audit's
    `driver:` property `catalog: every object HEAD names exists`, and the
    workload's folds reach the switch. Tracked on #4326; the gap-mutants
    amendment below gives it a mutant.
  - lifecycle `compaction-ignores-rewrite`: its row names the driver
    property that would see two live record sets, `lifecycle: no read
    returns a record more often than it was written`, and the lifecycle-gc
    workload compacts and rewrites the same tenants
    (`antithesis/lifecycle-gc/README.md`). Tracked on #4326; the
    gap-mutants amendment below sets the local loop that decides its run.
  - resharding `scan-slack-zero`: decision 2 names
    `EveryAdmittedWriteInScanSet`, no row carries a property for it, and the
    reshard profile's decrease cycles already produce stragglers
    (`antithesis/reshard-ownership/README.md`). Tracked on #4520; the
    gap-mutants amendment below defers its mutant until #4520 ships the
    property.

This amendment builds and prices no mutant. Each line's reason in its `.tsv`
now names its ground and its owning test, or the issue that tracks its gap.
Two lines that gave the same "ships no mutant" phrase as a reason are
reworded: maintenance `zero-ownership-phantom` now says it is not a broken
switch, and commit `query-reads-uncommitted-data` now rests on decision 2's
scope alone.

Second, Consequences. Two more items have no control that shows they can
fail:

- The three gaps above (four, see the memo-overstamp correction below),
  each with no mutant control until its issue lands one. `head-names-unwritten-part` and `compaction-ignores-rewrite` are
  switches a run reaches and a shipped property would see.
  `scan-slack-zero` is the other route: decision 2 names its invariant, and
  no shipped property carries it yet.
- `maintenance: a seeded memo entry is never fresher than its snapshot`, the
  SUT property of the maintenance `SeedMemo` row in
  `crates/ravel-maintain/src/scan.rs`, has no falsification control. No
  crate test shows it false: `memo_never_extends_freshness_past_snapshot_holds`
  asserts that it holds, and `memo-overstamp`, whose switch would make it
  false, is admitted on ground (b). It is a gap instead (see the
  memo-overstamp correction below).

Third, decision 2's maintenance row gives the reason the compaction-claim
rows are out of scope as "no shipped caller; ADR-1029 is a proposal". Neither
holds on main. ADR-1029 has been Accepted since 2026-09-01, and the server
maintenance tick and `ravel-cli maintain` take the claim by default (the
CLI takes none under `--no-claim` or `--dry-run`). The rows stay out of scope for the reason the
maintenance `.tsv` and traceability rows give: the claim is advisory
(ADR-1029), publication correctness never reads it, so no shipped assertion
carries it.

Owner decision (delegated), from the #4552 review follow-ups (#4552, #4326,
#4520).

## Correction (2026-11-29): `memo-overstamp` is a gap, not ground (b) (#4326)

<!-- amendment-applies: sections="Amendment (2026-11-29): a third kind of `none:` reason, and the claim rows' scope (#4552)" pointer="memo-overstamp correction" -->

This is the memo-overstamp correction. The third-kind amendment above admits
maintenance `memo-overstamp` on ground (b): its table row says the model's
`FutureEntry` step has no Rust transition. No single Rust step makes that
state, but a sequence of steps the workload takes does. So by the
amendment's own rule the line is a gap, the fourth.

The sequence, traced from the code at 9a91d902a and not yet seen in a run:

1. A drawn nudge moves the clocks forward by less than 900 s. Not every
   nudge is that small: `fold_race_nudge_s` in
   `antithesis/catalog-maintenance/driver/src/clock.rs` ranges from about
   76 s to about 3510 s (0 when a race already starts in its window), and
   `seal_nudge_s` can be larger. A fold-race nudge can be
   small enough. The bound matters twice. Under 900 s, the lagging worker's
   requests stay inside SigV4's skew limit, so its snapshot PUT in step 3
   succeeds. Under an hour, the seed's `too_future` guard in
   `crates/ravel-maintain/src/scan.rs` (the snapshot staleness bound,
   `DEFAULT_MEMO_SNAPSHOT_STALENESS_NS`) lets it seed the newer snapshot at
   all. The planned 9000 s jump is too large for either. The driver freezes
   only the HEAD key around a move, not the maintain workers.
2. A maintain worker that has reread the offset re-verifies a bucket and
   persists its memo snapshot stamped on the new clock.
3. A sibling that has not reread yet seeds that snapshot during a pending
   reseed and persists its own snapshot with an older header, all inside
   the 2 s before it rereads the offset (`FAKETIME_CACHE_DURATION`, the
   clock-jump amendment).
4. A later reseed with no fresher verdict for the bucket seeds the sibling's
   snapshot. The seed clamp in `crates/ravel-maintain/src/scan.rs` fires
   there, and `maintenance: a seeded memo entry is never fresher than its
   snapshot` would go false without it.

Production is not affected: the clamp makes the entry read as older, so the
bucket is re-verified sooner. The line's `.tsv` reason now names the gap,
and the Consequences item for the seeded-memo property stands: it has no
falsification control until the gap's issue lands one (the gap-mutants
amendment below accepts this gap with no Antithesis mutant). The gaps tracked on
#4326 are now `head-names-unwritten-part`, `compaction-ignores-rewrite` and
`memo-overstamp`; `scan-slack-zero` stays on #4520.

Found by a code reading of the clock nudge and the memo seed path, done
after the third-kind amendment landed.

## Amendment (2026-11-29): mutants for the four gaps (#4326)

<!-- amendment-applies: sections="Context|3. Mutant controls|7. Budget|Amendment (2026-11-17): #4335 catalog mutants and the sweep site|Amendment (2026-11-29): a third kind of `none:` reason, and the claim rows' scope (#4552)|Correction (2026-11-29): `memo-overstamp` is a gap, not ground (b) (#4326)" pointer="gap-mutants amendment" -->

This is the gap-mutants amendment. It decides what happens to each of the
four gaps the third-kind amendment and the memo-overstamp correction list:
one mutant now, a second only if its local loop shows it can fail its
property, one gap accepted, and one deferred to #4520. The code was read for
this decision. Nothing was built or run for it.

### Gap 1: catalog `head-names-unwritten-part`, a mutant now

Decision 3's catalog row gains a seventh mutant,
`catalog/head-names-unwritten-part`, and decision 7's mutant count goes from
21 to 22. The 21 are every mutant decision 3 and its amendments ship, in all
areas: the mutant lines of the six `.tsv` files (commit 4, catalog 6, common
3, lifecycle 4, maintenance 2, resharding 2). That is the 18 names
`ravel-invariant` registers and the common area's three, which live in the
store-contract driver's broken store. Until the pull request that adds the
mutant lands, the `.tsv` files still hold 21 mutant lines.

- **Site.** The fold's snapshot part PUT in
  `crates/ravel-catalog/src/fold.rs`, the `create_if_absent` PUT of
  `part_key`. Under the mutant the fold skips the PUT and still adds the
  part's `SnapshotPartRef` to the HEAD it publishes. This is the Rust form of
  the model's `HeadNamesUnwrittenPart` switch, which waives `partWritten` in
  the fold's CAS step (`formal/tla/catalog/CatalogMVCC.tla`).
- **Property.** The store audit's `catalog: every object HEAD names exists`,
  in `antithesis/catalog-maintenance/driver/src/main.rs`. Two catalog
  traceability rows carry it, `HeadNamesOnlyCompleteParts` and
  `SweepablePart`, and no `.tsv` line names it as a property to fail yet. It
  is the one check that HEAD's references resolve.
- **Situation.** No forced action. Every fold that builds a new part issues
  the PUT; only a part whose exact bytes the previous HEAD already names is
  carried by reference and skips it. The local loop shows this before the
  run: if the property does not go false there, the mutant blocks and is not
  widened.
- **The `.tsv` line** moves from `none:` to the mutant in the pull request
  that adds the mutant, not in this amendment.

The owner gives the go for its Antithesis run: a mutant run as decision 7
defines one, cap 12. The bands are pre-registered on #4326 before it starts.

### Gap 2: lifecycle `compaction-ignores-rewrite`, local loop first

The mutant `lifecycle/compaction-ignores-rewrite` goes in `listing_gate` in
`crates/ravel-maintain/src/compact.rs`, at the `RewritePresent` refusal.
`listing_gate` serves both the plan and the re-list before publish. Two
risks decide whether it earns a run.

- **It may be silent.** `listing_gate` checks `AlreadyCompacted` before the
  `RewritePresent` refusal, and the server tick compacts before its erasure
  pass, so a sealed bucket is normally compacted before it is rewritten. The mutant then changes nothing
  unless a rewrite lands on the raw level-0 inputs first. Expect a forced
  action: a `ravel-cli` erasure rewrite ahead of the server's compaction,
  which is a concurrent `ravel-cli` maintenance run, a step the
  forced-situation amendment allows. As that amendment requires, the action
  also runs in the plain config and asserts that it reached its situation
  with a sometimes-assertion the local loop requires.
- **It may fail another property.** The code says the pair "resurrects the
  erased records" through query-time dedup (the `listing_gate` comment;
  `formal/tla/lifecycle/README.md`). Dedup may collapse the duplicate, so
  the lifecycle-gc over-count property, `lifecycle: no read returns a record
  more often than it was written`, could hold while the erasure property
  fails. Decision 3 makes that a block.

Its local loop has three pre-registered outcomes:

- The over-count property goes false: go to the Antithesis run.
- Only the erasure property goes false: stop, and amend the row
  (`formal/tla/lifecycle/traceability.md`, the `AtMostOneLiveRecordSetServed`
  row) before any run.
- The forced action needs more than one driver pull request: stop, write a
  capture-lane test, and admit the line on ground (c).

The over-count property has no control today; no `.tsv` line names it. The
amendment that adds this mutant takes decision 7's count to 23 and names the
property its local loop confirmed.

### Gap 3: maintenance `memo-overstamp`, accepted with no Antithesis mutant

The owner accepts this gap. Its situation needs one maintain worker still on
the old clock offset inside libfaketime's 2 s reread window (the
memo-overstamp correction). A forced action may only move every clock
together (the forced-situation amendment), so it cannot force one worker to
lag. Unforced, it is a race that a 12-hour run may never hit. Production is
not affected: the clamp makes the entry read as older, and the bucket is
re-verified sooner. Its `.tsv` line keeps naming the gap and #4326. A
capture-lane control in `crates/ravel-maintain`, which costs no Antithesis
hours, is optional and comes last.

### Gap 4: resharding `scan-slack-zero`, deferred to #4520

No property carries `EveryAdmittedWriteInScanSet` yet, so a mutant would
have nothing to fail. When #4520 ships that property, the mutant goes where
the slack is used: the `scan_count(.., DEFAULT_SCAN_SLACK_HOURS)` calls in
`crates/ravel-catalog/src/fold.rs` and `crates/ravel-ingest/src/generation.rs`.
The constant is `DEFAULT_SCAN_SLACK_HOURS` in
`crates/ravel-catalog/src/provisioning.rs`. Its run is priced then, not here.

### Order and budget

The order is this amendment, then gap 1, then gap 2. Gap 3's optional
control goes last. Gap 4 is outside this plan. Each mutant's `.tsv` line
lands with its mutant.

Decision 7's overshoot band, about one hour above the cap, came from the
two runs of 2026-11-16. Later runs overshoot more. Five cap-12 runs billed
14.6 to 15.2 compute hours, 2.6 to 3.2 above the cap:
a24b9bef81cfd009d7867accab47792d-67-29 (15.2, 2026-11-21),
fe4abcfa6d7f5a4429d801c8da9439e2-67-29 (15.2, 2026-11-24), c831d4475aed3939ff82a646d64360b1-67-29 (14.7),
78b9b1312235fb7bf7bfac335e1c393a-67-29 (15.0) and
ec3149f084963ca8008d5e3b7723e2a1-67-29 (14.6, all three 2026-11-28). The
cap-24 run 8532623cd79865a4ac4040da2315c709-67-29 billed 27.2 on
2026-11-28, 3.2 above. So decision 7's overshoot band, about 1 and billed
hours within cap + 1, is now about 3 and billed hours within cap + 3.5 for a
run of either cap. At that rate decision 7's 15-hour rerun reserve and its
"about 29 overshoot" understate the epic's cost.

Decision 7's whole-epic row plans to a budget of about 490 compute hours,
"about 452 of about 452 remaining". On 2026-11-16 the owner raised the
ceiling for all Antithesis work, this epic included, to 1200 compute hours.
The status comments on #4326 count every Antithesis run against it, not
only this epic's (issue comment 6994220571: "about 235 of 1200 hours"). The
192.9 below is that shared ledger drawn down: 1007.1 hours were billed by
2026-11-28 (issue comment 7245174565). This amendment does not split those
hours between this epic and other work, so it makes no claim about what is
left of decision 7's 452, and it does not re-derive the whole-epic row,
which also leaves the twentieth to twenty-second mutant runs unpriced. It
prices each of its own runs at the worst measured cap-12 bill, 15.2. The
45.6 is a plan against a pool that other Antithesis work also draws on, so
the free hours are checked again before each run starts.

| Item | Compute hours | Status | Basis |
|---|---|---|---|
| Gap 1 run | 15.2 | the owner's go, given here | measured 2026-11-21 and 2026-11-24: cap-12 runs a24b9bef81cfd009d7867accab47792d-67-29 and fe4abcfa6d7f5a4429d801c8da9439e2-67-29 each billed 15.2, the worst of the five cap-12 runs above |
| Gap 2 run | 15.2 | a go only once the over-count property is false in the local loop | as above |
| One rerun reserve | 15.2 | any further rerun needs a new go | as above |
| Ceiling | 45.6 | would leave about 147 of the 192.9 free in the shared 1200-hour ceiling on 2026-11-28 | 192.9 free after run ec3149f084963ca8008d5e3b7723e2a1-67-29, measured 2026-11-28 (issue comment 7245174565) |

A run whose named property passes is not rerun blind. Owner decision
(delegated), 2026-11-29 (#4326).
