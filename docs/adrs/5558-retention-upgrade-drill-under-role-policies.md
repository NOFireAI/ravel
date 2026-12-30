# ADR-5558: The retention upgrade is drilled under the role policies operators deploy

Status: Accepted (2026-12-27); implemented, except the AWS run of decision 9,
which was struck on 2026-12-28. Epic #5558. The number is the
epic issue number. It changes no persistent format and no retention rule. It adds one
alert rule and one dashboard panel to the shipped set.

Amends: none

## Context

The engineering review of 2026-12-25 puts this first: prove that expired,
unheld logs leave the bucket after the upgrade.

- **The defect.** v0.39.0's retention pass lists `cidx/` before its first
  delete, for every tenant, with or without a count index. v0.39.0's
  `deploy/iam/maintain.json` grants nothing on `t/*/l/cidx/*`. Under that
  role the LIST is denied, the pass returns the error, and no object is
  deleted (#5464).
- **The fix on `main`.** #5465 and #5470 added four grants on
  `t/*/l/cidx/*` to the maintain role (list, read, write, delete); the query
  role has list and read. A denied LIST is now a refusal, not a failure:
  the pass deletes everything else, keeps the retention tombstone, reports
  `SweptPartial`, and adds one to
  `ravel_maintain_count_index_list_refused_total{signal,site}` per pass, per
  tenant, signal and shard.
- **What pins it today.** FaultStore tests in
  `crates/ravel-maintain/src/count_index_gc/tests.rs` inject the denial.
  `crates/ravel-commit/tests/iam_templates.rs` reads the role JSON with a glob
  matcher of our own, in process.
- **What nothing pins.**
  - No test runs a v0.39.0 bucket through the upgrade.
  - No store has ever enforced a role file from `deploy/iam` in this
    repository. The acknowledgement drill says so about itself: it "runs on
    RustFS with one credential for every role" (ADR-5479, drill correction).
  - No alert rule names the refusal counter. `deploy/prometheus/ravel.rules.yaml`
    and the dashboards do not mention it, so an operator who copied the old
    role sees a WARN line and nothing else.
  - Deployment exposure is unknown: nobody has counted copies of the old role.

The review's acceptance criteria are the epic's, and they are listed in the
epic body.

## Decision

```mermaid
flowchart LR
  subgraph store["Object store that enforces policy"]
    B[(one bucket)]
  end
  subgraph roles["One store user per role file"]
    G[gateway.json]
    Q[query.json]
    M0["maintain.json at v0.39.0 (old)"]
    M1["maintain.json at HEAD (corrected)"]
  end
  P[preflight probe] -->|denied and allowed calls, per role| store
  O["v0.39.0 server (published, sha256 pinned)"] -->|writes the fixture| B
  O -->|retention under old role: stops, deletes nothing| B
  N["build under test"] -->|retention under old role: refusal counted, tombstone kept| B
  N -->|retention under corrected role: deleted, tombstone cleared| B
  G -.-> O
  M0 -.-> O
  M0 -.-> N
  M1 -.-> N
  N --> V[verdict: one row per rule, each exactly once]
```

### 1. A second drill, on the first one's library

`scripts/compat/retention-upgrade-drill.sh` is a new script. It reuses the
helpers of `scripts/compat/drill-lib.sh` unchanged (`spawn`, `wait_ready`,
`row`, `drill_rows_pass`, `drill_check_pin`, `drill_count_prefix`,
`drill_check_figure`) and the verdict rule of the acknowledgement drill: each
named row is present exactly once and passes, or the run fails. The policy
helpers of decision 2 are added beside them. The two drills that use the
library today keep passing unchanged.

The old side is the published v0.39.0 `ravel-server` and `ravel-cli`, checked
against sha256 pins in the script, as the acknowledgement drill pins 0.38.1.

### 2. The store enforces the role files

Each role runs as its own store user, and the policy attached to that user is
the file from `deploy/iam`, with the bucket name substituted and the changes
the store forces, which are listed below and nothing else: the maintain role
from the v0.39.0 tag for the old legs, from the tree under test for the
corrected legs.

A preflight phase proves the store enforces them before any server starts.
It issues, per role, calls the file allows and calls it denies, and writes one
row for each. The rows that carry the drill:

- old maintain role, LIST of `t/<tenant>/l/cidx/`: denied;
- corrected maintain role, the same LIST: allowed;
- query role, PUT under `cidx/`: denied.

If the store allows a call the file denies, the drill stops with a non-zero
exit before the first write. A drill on a store that ignores policy would
pass every leg and prove nothing.

Which store: RustFS 1.0.0. A probe on 2026-12-27, against both the image the
acknowledgement drill pins and the `1.0.0-glibc` image of decision 6, settled
it (the output is on the epic):

- A user with no policy is denied every call.
- RustFS refuses to load the role files as shipped: it rejects the condition
  keys `s3:if-none-match` and `s3:if-match`. The drill therefore loads each
  file with those two keys removed (four statements in `maintain.json`, three
  in `query.json`, four in `gateway.json`, two in `admin.json`) and without
  its one KMS statement, and changes nothing else. The probe loaded the two
  maintain files and the query file; the first task loads the other two.
  A row lists what was removed, by statement, and the drill fails if it had
  to remove anything else. Conditional writes are not what this drill
  tests.
- With that, the three rows above came out as stated, and so did seven
  more: the old role can list `l0/` and cannot read, write or delete under
  `cidx/` or list the whole bucket; the corrected role can read and write
  there; the query role can list there.

Users and policies are created through the store's admin interface, which
needs a client; the first task pins one.

### 3. Four legs, and the old build's failure is shown first

A leg is one run on one bucket of the store. Retention works on a time bucket
in steps, and the legs are ordered around them:

1. A pass that finds a sealed bucket expired writes its tombstone and deletes
   nothing. A tombstoned bucket is never compacted again.
2. Once the tombstone is older than the protection horizon, a pass starts the
   physical sweep. Its first visit writes an unnamed-since marker and still
   deletes nothing. (Only once no catalog HEAD names the bucket: see the
   2026-12-27 fold-leg correction below.)
3. Once the marker is older than the pinned-query window
   (`max_query_duration + head_cache_ttl + 4 * clock_skew_allowance`), the
   sweep lists `cidx/` and deletes.

So the old build's failure appears only at step 3, and a count index can
exist only in a bucket that was compacted before step 1. The two legs without
an index and the two with one therefore have different orders. (What the
`inert` phase and the legs with an index do differently from the lists below is
in the 2026-12-27 index-leg correction at the end.)

**`walk`, no index.** The operator who copied the old role. This is the
upgrade the review describes.

1. `preflight`: pins, versions, the policy probe of decision 2.
2. `old`: v0.39.0 writes logs that will expire, logs that will not, and logs
   that will expire under a legal hold (`ravel-cli hold set`). Every leg is
   keyed from this phase on (`--tenant-hash-key-file`, the same file for both
   builds): a store's scheme is fixed by its first write, and the phases that
   activate families refuse an unkeyed store.
3. `old-retention`: v0.39.0's own maintain loop under the old role, taken
   through the three steps. Rows: the tombstones are written; at step 3 the
   pass reports the denied LIST; expired objects deleted is 0. This is the
   defect, reproduced. Without these rows a green drill could not tell a fix
   from a store that never denied.
4. `upgrade-refused`: the build under test under the old role. Rows:
   - every expired, unheld commit record, data object and L1 part is gone, as
     an exact count, and the tombstone and the unnamed-since marker remain.
     This deletion is what the fix added, and no other row would notice its
     loss;
   - the outcome is `SweptPartial`;
   - the refusal counter rose by a figure stated per `site`. The `retention`
     site counts one per shard on each pass whose sweep reaches the LIST; the
     unreferenced-part sweep counts under `site="sweep"` on its own;
   - the alert expression read from the shipped rule file is firing
     (decision 5).
5. `inert`: #5464's claim that the old role leaves the count index build
   inert, which nothing pins end to end. Under the admin role,
   `ravel-cli compat init` creates `sys/compat` and `ravel-cli compat
   activate` activates `compaction-record` 3, `rewrite-record` 2, then
   `didx` 1 (one version at a time: see the 2026-12-27 correction below).
   The server is restarted, because the build decides at startup
   whether it can publish an index. New unexpired logs are then written,
   sealed and compacted: the buckets of phase 2 were compacted during phases
   3 and 4, and a compacted bucket is not compacted again. Rows: the active
   versions; compaction of the new buckets completes; an index PUT was
   attempted and refused; nothing exists under `cidx/`.
6. `access-returns`: the corrected policy replaces the old one on the same
   user (not on the same user: see the 2026-12-27 drill correction below).
   Rows: the tombstone and the marker are gone; the counter did not
   rise again.
7. `held`: objects deleted under the hold is 0, in every phase.
8. `late-write`, `erasure`, `missing-part`: decision 4.
9. `verdict`.

**`corrected`, no index.** The operator who updated the role first: phases 1
and 2, then the build under test under the corrected role from its first
pass. Rows: the refusal counter stays 0 at both sites, every expired, unheld
object is gone, the tombstone and the marker are gone, the held objects
remain.

**The two legs with an index.** v0.39.0's server writes no `.cidx` object,
and the old maintain role cannot write one. So these legs build the index
after the upgrade, under the corrected policy, in buckets written after the
upgrade:

1. `preflight`, then `old`: v0.39.0 writes logs and runs its maintain loop,
   so the bucket has a v0.39.0 history as in the other legs.
2. `index-built`: `sys/compat` is created and the families are activated as
   in `inert`, and the server is restarted with `--count-index-build`. The
   build under test then writes new unexpired logs, seals them and compacts
   them. Logs that v0.39.0 compacted cannot carry an index, because a
   compacted bucket is not compacted again. Rows: the active versions, and
   the exact number of `.cidx` objects.
3. Then the legs part:
   - `walk`: the old file is attached to the maintain user, and the clock is
     moved until those buckets expire and reach step 3. Rows as in
     `upgrade-refused`, plus: every `.cidx` object is still present. Then
     `access-returns`: the `.cidx` objects, the tombstone and the marker are
     gone.
   - `corrected`: the role stays corrected. Rows: the counter stays 0, and
     everything is gone, the `.cidx` objects included.

The `walk` leg with an index is constructed. It stands for a role that lost
the grant after an index existed, not for the upgrade path. The `walk` leg
without one is the leg that follows a real upgrade.

Every count is stated as an exact figure the fixture defines, not as "more
than zero".

### 4. The three repeat cases use the shipped commands

- **Late writes.** A write that lands in an already expired bucket after the
  first pass. The rows follow the late-write rule of
  `docs/deletion-and-gc.md`; the task quotes the rule it asserts.
- **Verified erasure after a fold.** An erasure request, then
  `ravel-cli catalog fold --signal logs`, then `ravel-cli erase verify` must
  exit 0 (#5136). That pull request's own tests check hand-built HEADs.
- **A missing live rewrite part.** One part of a live rewrite is removed from
  the bucket. Completion is refused with `RewriteLiveRecordPartMissing` on
  that pass and on the next one (#5411).

(A late write reaches the bucket through the drill's own helper, the second case
needs two maintain passes beside its three commands, and the log prints the
refusal's message and not its name: see the 2026-12-27 repeat-case correction
below.)

### 5. The refusal has an alert, and the drill reads the shipped rule

`deploy/prometheus/ravel.rules.yaml` gets one rule on an increase of
`ravel_maintain_count_index_list_refused_total`, and the maintenance
dashboard gets one panel for it
(`shipped_rules_name_emitted_metrics.rs` requires an alerted metric to be
graphed). The drill evaluates the expression it reads from the shipped file
against the samples it scraped. It does not carry its own copy of the
expression.

### 6. The clock is moved, and the drill proves it moved

Retention's floors are in hours. The retention window is at least ingest lag
plus flush lifetime plus skew plus one hour. The protection horizon is at
least 1 h 20 min. The pinned-query window of decision 3's step 3 comes on top
of both. In real time one leg takes hours.

The drill moves the clock with libfaketime, as the Antithesis
catalog-maintenance stack does, and it moves it once per step of decision 3:
past the expiry, past the protection horizon, past the pinned-query window.
One jump past the horizon deletes nothing. (The first phase needs jumps of its
own, and the admin client named below stays on the real clock: see the
2026-12-27 drill correction below.)

Every process that signs a request runs under the same offset: the servers,
the store, `ravel-cli`, the drill's own S3 helper and the admin client. A
request is signed with the sender's time, and the store refuses one more than
900 s away from its own, so a helper left on the real clock could not even
count objects after the first jump.

- Each process starts through the checks of
  `antithesis/catalog-maintenance/ravel/faketime-run.sh`: the library is
  preloaded, a one-day offset moves `date` by one day, and the binary loads
  through the glibc loader. The release binaries are glibc builds. A process
  that would miss the jump does not start.
- The store is `ghcr.io/rustfs/rustfs:1.0.0-glibc`, pinned by the digest that
  stack already uses. RustFS's default build is static and cannot be
  preloaded; the acknowledgement drill's image is that default build, so this
  drill pins the other one.

RustFS enforces the role files (decision 2), and the `1.0.0-glibc` image
does too, so the clock is moved, a leg takes minutes, and the drill runs on
pull requests (decision 7).

One kill criterion remains. The tombstone and the unnamed-since marker are
anchored on the writer's own clock, so they follow the jump with the server.
A rule on this path that reads a store `last_modified` follows it only
because the store moves too. The drill task lists every such rule the legs
cross. If one of them refuses or passes wrongly under the moved clock, or the
store does not follow the jump, the drill runs in real time on the same
store, on the weekly schedule only, and the pull-request trigger of decision
7 is dropped.

### 7. Where it runs

Its own workflow: weekly, and, when the clock is moved (decision 6), on a
pull request that touches `crates/ravel-maintain/src/retention.rs`,
`count_index_gc.rs`, `deploy/iam/`, `deploy/prometheus/ravel.rules.yaml` or
the drill's files (and `sweep.rs`: see the 2026-12-27 fold-leg correction
below; and `reachability.rs`: see the 2026-12-27 index-leg correction below; and
the files of the erasure path: see the 2026-12-27 repeat-case correction below). It
is not a required check. Its case suite (`retention-upgrade-drill.test.sh`) is
named in `ci.yml` and in `scripts/ci-prose-gate.tsv`, and the script has an entry
in `scripts/README.md`.

### 8. Operators get a check for a copied role

`deploy/iam/README.md` and the upgrade notes gain a short procedure: the four
`cidx/` statements a maintain role needs, the two a query role needs, and an
`aws iam simulate-principal-policy` command that answers yes or no for a
deployed role. This is the review's "inventory copied roles", in the form an
operator can run.

### 9. One run on AWS, on request

The role files are AWS policy documents, and only AWS evaluates them exactly.
The drill takes its endpoint and credentials from the environment, so a
`workflow_dispatch` input can point it at a sandbox bucket with real roles.
That run is manual, pre-registered on the epic before launch, and not part of
the weekly schedule. It is the last task and can be struck without changing
the rest. (It was struck: see the 2026-12-28 AWS-run correction below.)

## Rejected alternatives

- **More FaultStore tests.** They exist and stay. They inject the denial we
  expect; they cannot show what a store does with the file an operator
  deploys, and they cannot run a published v0.39.0 binary.
- **A policy-evaluating proxy of our own in front of RustFS.** It would prove
  our reading of the policy language a second time. `iam_templates.rs`
  already does that.
- **AWS only.** Needs credentials and a cloud bucket on every run, so it
  cannot run on a pull request. Kept as the manual run of decision 9. (That
  run was struck: see the 2026-12-28 AWS-run correction.)
- **More legs on the acknowledgement drill.** A different old release, a
  different verdict and a different clock. Two behaviours in one script share
  every red run.
- **Real time by choice.** Hours a leg. It
  would run weekly and never on the change that breaks it. It is the fallback
  of decision 6, not the plan.
- **A clock flag on the server for tests.** A production flag that exists for
  a test, and v0.39.0 does not have it.
- **A docs note alone.** The fix is merged; the review asks for proof on an
  upgraded bucket, and the alert is missing either way.

## Consequences

- An upgrade from v0.39.0 under the old and the corrected role is exercised
  weekly and on changes to the retention path.
- The repository gains its first store-enforced use of `deploy/iam`. The
  preflight and the per-role users sit in `drill-lib.sh`, so the
  acknowledgement drill can adopt them later; this epic does not change it.
- One new alert and panel ship to operators. The changelog names them.
- A pinned client image for the store's admin interface enters the tree, and
  the `1.0.0-glibc` store image gains a second user.
- The drill's policies are the shipped files less two condition keys and the
  KMS statement. Only AWS evaluates the files whole (decision 9; no drill run
  does so: see the 2026-12-28 AWS-run correction).
- The drill depends on libfaketime in the workflow image, with a stated way
  out.
- Not covered: Object Lock and bucket versioning, the operator, and any
  customer bucket.

## Task decomposition

Predicted files in brackets. Tasks that share a file are one fleet task or
separate waves.

- **R1, store policy enforcement** (low). Per-role users from `deploy/iam`,
  the adapted policy load, the preflight probe. [`scripts/compat/drill-lib.sh`,
  new `scripts/compat/drill_iam.py`, their `.test.sh`, `ci.yml`,
  `scripts/ci-prose-gate.tsv`]
- **R2, alert and panel** (low). [`deploy/prometheus/ravel.rules.yaml`, the
  maintenance dashboard, `shipped_rules_name_emitted_metrics.rs`,
  `docs/guides/observability.md`, changelog]
- **R3, the drill: four legs, every phase but `late-write`, `erasure` and
  `missing-part`** (medium, after R1 and R2). The reachability task: it drives the shipped server binaries. Carries
  the clock kill criterion. [new `scripts/compat/retention-upgrade-drill.sh`,
  `retention_drill.py`, `.test.sh`, new workflow, `ci.yml`,
  `scripts/ci-prose-gate.tsv`, `scripts/README.md`]
- **R4, late write, erasure and missing part** (medium, after R3; same
  files, so its own wave).
- **R5, operator check** (low). [`deploy/iam/README.md`, upgrade notes]
- **R6, the AWS run** (low, after R4, manual). Needs a sandbox bucket and
  role from the owner.

R1, R2 and R5 are wave 1. R3 is wave 2. R4 is wave 3. R6 is last. (R6 was
struck: see the 2026-12-28 AWS-run correction.)

## Correction (2026-12-27): a family is activated one version at a time

<!-- amendment-applies: sections="3. Four legs, and the old build's failure is shown first" pointer="2026-12-27 correction" -->

Decision 3 lists the activation in the `inert` phase as `compaction-record`
3, `rewrite-record` 2, then `didx` 1, and the two legs with an index
activate "as in `inert`". Right after `ravel-cli compat init`,
`compaction-record` is at 1, and `ravel-cli compat activate` refuses a
request for any version but the active one plus 1 (`VersionJump`). A drill
that followed the list would stop there.

The order is: `compaction-record` 2, then `compaction-record` 3, then
`rewrite-record` 2, then `didx` 1, then the restart. That is the order
`docs/guides/operations/maintenance.md` gives under "Activating the count
index", and the test `didx_activate_inserts_entry_at_1` in
`crates/ravel-maintain/src/compat_activate.rs` activates in it. Nothing else
in decision 3 changes.

## Correction (2026-12-27): access returns with another user, and the clock moves in `old` too

<!-- amendment-applies: sections="3. Four legs, and the old build's failure is shown first|6. The clock is moved, and the drill proves it moved" pointer="2026-12-27 drill correction" -->
<!-- amendment-supersedes: phrase="the corrected policy replaces the old one on the same user" pointer="2026-12-27 drill correction" -->

Building the two legs without a count index (#5570) showed three statements
of decisions 3 and 6 that cannot hold.

- **Access returns by a restart with other keys.** Decision 3's
  `access-returns` attaches the corrected policy to the user the server
  already runs as. That is a call of the admin client, after the clock has
  moved, and the store refuses a request signed more than 900 s away from its
  own time. The drill creates every user and policy before the first jump, one
  user for the old maintain role and one for the corrected one, and restarts
  the maintain process with the second user's keys. An operator who updates a
  policy in place does not restart anything, so the drill does not show that a
  running process recovers.
- **The admin client is not under the offset.** Decision 6 lists it among the
  processes that are. It is a Go program, which reads the clock without libc,
  so a preloaded library does not move it. The drill makes
  no admin call after the first jump. A row counts the admin steps the drill
  itself records at or after that jump; it is the drill's own bookkeeping,
  and it would not see a client call made outside those steps.
- **The clock moves in the `old` phase as well.** Decision 6 moves it once per
  retention step. The fixture needs a compacted bucket, so that an L1 part
  expires, and the superseded-input sweep runs before the LIST the old role is
  denied (`sweep_shard_with_holds` in `crates/ravel-maintain/src/sweep.rs`).
  Inputs still present at expiry would be deleted by v0.39.0 itself, and the
  row "expired objects deleted is 0" would be false for a reason that is not
  the defect. That order is read from this repository's `main`, not from the
  v0.39.0 tag; the drill's fixture rows fail if v0.39.0 leaves the inputs. So the `old` phase moves the clock four
  times: to five minutes past an hour, past the seal, past the inputs'
  protection horizon and past their pinned-query window. A leg has seven
  jumps, each with its own clock row. (These two legs as built then: `walk` has
  an eighth since the 2026-12-27 index-leg correction below.)

The store runs as a process of the drill, from the binary of the pinned
`1.0.0-glibc` image and not in a container: each leg needs a store whose clock
has not moved yet. The legs with a count index attach the old file to the
maintain user after a jump (`walk`, step 3), so they need the same
arrangement.

**What these two legs do not prove.** Decision 3 calls the `walk` leg
without an index "the leg that follows a real upgrade". The drill runs every
server with `--disable-fold`, so the bucket has no catalog HEAD, and a shipped
maintain process folds by default. Retention's HEAD blocker therefore never
applies in the drill. The two legs do not show that expired data leaves a
bucket whose catalog HEAD still names it, that the fold clears that blocker
after the upgrade, or that an unreadable HEAD is handled. A leg with the fold
on is owed (#5590); it is the subject of the 2026-12-27 fold-leg correction
below.

## Correction (2026-12-27): a leg with the fold on, and what HEAD does to step 2

<!-- amendment-applies: sections="3. Four legs, and the old build's failure is shown first|7. Where it runs|Correction (2026-12-27): access returns with another user, and the clock moves in `old` too" pointer="2026-12-27 fold-leg correction" -->

**A third leg without a count index, `walk-fold` (#5598).** It is `walk` with
the scheduled catalog fold on in v0.39.0 and in the build under test. `walk`
and `corrected` stay as they are, with `--disable-fold`.

**What decision 3 has wrong.** Step 2 says that the first visit past the
protection horizon writes the unnamed-since marker. That holds only when the
catalog HEAD does not name the bucket. While HEAD names it, `physical_sweep` in
`crates/ravel-maintain/src/retention.rs` returns `BlockedBySnapshot`, writes no
marker and deletes nothing. The marker is written by the first pass after a
fold has dropped the tombstoned hour, and the pinned-query window starts there.
So a bucket needs a fold between steps 1 and 2.

It follows that a bucket for which v0.39.0's retention reported the denied
LIST is one that HEAD does not name: the LIST comes after the HEAD check and
the marker. The v0.39.0 tag has that order (`marker_gate` before the `cidx/`
LIST in its `crates/ravel-maintain/src/retention.rs`), and the run's logs
show the denial for the hour its HEAD no longer named. For those buckets
the build under test waits for no fold. It meets the blocker on buckets that
v0.39.0 had tombstoned and not yet folded away.

**What the leg does.** The jumps of `walk-fold` differ from those of `walk`, so
that the fixture's two expired hours are one step apart at the upgrade.

- The rows before any retention row require a logs HEAD for both tenants, and
  that it names the data object and the L1 part that will expire.
- The first hour takes the path above: v0.39.0 folds it away and is refused the
  LIST, and the first pass of the build under test deletes it.
- The second hour is tombstoned and still named by HEAD at the upgrade. A new
  phase, `head-blocked`, with two more jumps, takes the build under test through
  it under the old role: a pass that is blocked and deletes nothing, its own
  fold, a pass that writes the marker, and a pass that deletes.
- At the end, HEAD names no expired object and still names the log that has not
  expired, and no snapshot part that named an expired object is left.

**What the leg adds to what the drill proves.** Its rows passed in the
workflow with the real binaries (run 52147400843): expired data leaves a
bucket whose catalog HEAD named it, under the old role, and the fold of the
build under test clears the blocker. In the blocked pass the HEAD stops the
unnamed-since marker from being written, not a delete: the bucket had no
marker yet, so the rows that show the gate are the marker count of 0 and the
blocked count of 1. A HEAD that names a bucket again after its marker has
aged is not exercised.

**What it does not prove.** An unreadable HEAD is not exercised. The order of
fold and pass is arranged with `--fold-interval-secs`, so the leg does not show
how long a bucket stays blocked at the shipped 300 s. It covers one replica.

**The blocked count has no metric and no log field.** `MaintainReport` counts
the buckets blocked by HEAD in `blocked_by_snapshot` and
`blocked_by_unreadable_head` (`crates/ravel-maintain/src/scan.rs`), and the
server's pass line logs neither. The leg derives the figure from the pass line's
`retired` and `blocked_by_pinned_window` and from a listing, and reads HEAD
itself beside it. It cannot tell a named HEAD from an unreadable one by the
count alone; the HEAD reading does.

**One more path in decision 7.** The pull-request filter also holds
`crates/ravel-maintain/src/sweep.rs`: `list_cidx_scoped` there issues the LIST
that the `site="sweep"` refusals count. (And one more after it: see the
2026-12-27 index-leg correction below.)

## Correction (2026-12-27): the inert phase and the two legs with a count index

<!-- amendment-applies: sections="3. Four legs, and the old build's failure is shown first|7. Where it runs|Correction (2026-12-27): access returns with another user, and the clock moves in `old` too|Correction (2026-12-27): a leg with the fold on, and what HEAD does to step 2" pointer="2026-12-27 index-leg correction" -->

Building the `inert` phase and the legs `walk-index` and `corrected-index`
(#5590) changed these points of decision 3. The five legs passed with the real
binaries in run 52165232458.

- **What v0.39.0 kept expires in the legs with an index.** Decision 3 has
  v0.39.0 write its logs, and the build under test then write the logs that get
  an index. Those are younger than everything v0.39.0 wrote, and retention goes
  by the newest event of a bucket, so once they expire so has the log that was
  to stay. In these two legs it counts as expired data, and the build under test
  writes the log that has to stay after the first retention step.
- **The index bucket has an hour of its own.** The clock moves one hour before
  its logs are written. In the hour of the kept log, the three commits would be
  one bucket and one compaction.
- **`walk` gets an eighth jump.** The logs of the `inert` phase have to seal
  before they are compacted. The legs with an index have nine: four in `old`, two
  for the index bucket, three retention steps.
- **The old file is not attached again.** Decision 3's `walk` with an index
  attaches it to the maintain user. The drill restarts the maintain process with
  the old role's user, as `access-returns` does with the corrected one's.
- **The families are activated with v0.39.0's `ravel-cli`.** It writes the same
  versions. The legs show nothing about `compat init` and `compat activate` of
  the build under test.
- **A refused index PUT has no metric of its own.** `ravel_store_errors_total`
  counts it as it counts any refused PUT. The rows read the WARN lines of
  `stage_count_index` and `note_publication` in
  `crates/ravel-maintain/src/publish.rs`, which name the index. The counter and
  the alert of decision 5 are about the refused LIST only.

**The fold stays off in these legs.** Compaction builds the index and names it in
its record, and retention finds it by a LIST, so neither needs a catalog HEAD.
The legs therefore do not show how an index that HEAD names is handled
(`crates/ravel-maintain/src/reachability.rs`), and no query reads an index in the
drill.

**Paths and jobs of decision 7.** The pull-request filter also holds
`crates/ravel-maintain/src/reachability.rs`, which decides whether HEAD blocks a
bucket's deletes in `walk-fold`, and `crates/ravel-maintain/src/publish.rs`,
whose refused index PUT and its two WARN lines the `inert` rows read.
`crates/ravel-catalog/src/fold.rs`, which drops
the bucket from HEAD, is left to the weekly run because it changes often. The
five legs run in two jobs, the two with an index in the second, and each job
builds the server. (Two more legs run in a third job: see the 2026-12-27
repeat-case correction below.)

## Correction (2026-12-27): the three repeat cases need more than their commands

<!-- amendment-applies: sections="4. The three repeat cases use the shipped commands|7. Where it runs|Correction (2026-12-27): the inert phase and the two legs with a count index" pointer="2026-12-27 repeat-case correction" -->

Building the three cases of decision 4 (#5571) changed these points of it. The
seven legs passed with the real binaries in run 52180985383.

- **No shipped command lands a late write on demand.** The build under test
  abandons a flush granted its permit past its ingest hour's end plus
  `max_flush_lifetime`, before any store call (`abandon_hour_bound`,
  `crates/ravel-ingest/src/log_shard.rs`), and the hour expires a retention
  window after it. A writer paused inside its contract can still land an object
  late (`crates/ravel-maintain/src/late_writes.rs`), and the drill cannot arrange
  that pause. v0.39.0's gateway writes the logs in their own hour, the drill's S3
  helper takes the commit records and data objects out of the bucket under the
  root credential, and puts the same bytes back after the first pass of
  retention. So the object that lands late keeps its original key and the
  creation time in its name, was written by v0.39.0, and is late only by the
  store's modification time. With the fold off, no catalog HEAD names it.
- **The rule for a late write is the retention row of the sweep rules.**
  `docs/deletion-and-gc.md` has no rule by that name for retention. The row
  targets "everything in a tombstoned bucket" from the tombstone's
  `retired_at_ns`, so a late write has no horizon of its own. The leg lands one
  inside the horizon and one past it, which go with the bucket, and one after the
  tombstone is gone, which gets a tombstone, a marker and the two waits anew.
- **The request, the fold and the verification are not enough.** With those three
  alone `ravel-cli erase verify` answers that the request is pending, exit 5. A
  maintain pass has to rewrite the buckets before the fold, and a later pass of
  the same process writes the completion, on a HEAD version other than the one
  that process first read (ADR-4747). The hour open at the request has to seal
  before either.
- **The fold names its hours, and runs under the maintain role.** It re-lists 26
  hours below its last watermark, and the fixture's first hours are older, so the
  drill passes `--refold-from-hour` and `--refold-to-hour`. The admin role may not
  write `t/*/catalog/`, so the fold runs with the maintain role's user, and the
  request and its verification with the admin role's.
- **`ravel-cli` is the build under test's in this case,** as the servers are. The
  job builds it beside the server. The other legs run v0.39.0's only.
- **The refusal is read by its message.** The maintain loop logs "erasure rewrite
  of a bucket failed" with the text of `RewriteLiveRecordPartMissing`, which holds
  the record's key and the part's but not the variant's name. The part is removed
  while the request is pending: once no pending request is named by the live
  rewrite, a pass does not check its parts.

**Legs, jobs and paths.** The late writes are a leg of their own, `late-write`,
with the fold off. The erasure and the missing part are two phases of the leg
`erasure`, with the fold on. Both run the build under test under the corrected
role, in a third job of the workflow. As phases of the five other legs they would
change what those legs' rows count. The pull-request filter also holds
`crates/ravel-maintain/src/erasure_rewrite.rs`,
`crates/ravel-maintain/src/error.rs` and `services/ravel-cli/src/erase.rs`, whose
behaviour and texts the rows of `erasure` read.
`services/ravel-server/src/maintain.rs`, which logs the lines, is left to the
weekly run: it holds the whole maintain loop. So is
`services/ravel-cli/src/catalog.rs`, whose fold report and HEAD listing the rows
of `erasure` read: it holds every catalog command.

## Correction (2026-12-28): the AWS run of decision 9 is struck

<!-- amendment-applies: sections="9. One run on AWS, on request|Rejected alternatives|Consequences|Task decomposition" pointer="2026-12-28 AWS-run correction" -->

The owner struck the manual run on AWS on 2026-12-28 (#5573). Decision 9 said
it could be struck without changing the rest.

The means decision 9 describes were not built either. The drill does not take
its endpoint and credentials from the environment: it starts the store itself,
on loopback, and sets the endpoint and the keys of every process from that
store (`scripts/compat/retention-upgrade-drill.sh`), and the workflow's
`workflow_dispatch` has no input. The legs also move the store's clock
(decision 6), which a bucket on AWS does not allow. So the drill runs only
against the store it starts, and a run on AWS needs a different drill, not a
bucket.

What stands in its place is narrower than a run. On 2026-12-27 AWS's IAM policy
simulator evaluated the role files whole, with their condition keys and the KMS
statement (comment on #5558). `maintain.json` as shipped at tag `v0.39.0` was
denied `s3:ListBucket` on a `cidx/` prefix and `s3:GetObject`, `s3:PutObject`,
`s3:DeleteObject` and `s3:DeleteObjectVersion` on a key under it. The corrected
`maintain.json` was allowed all five, and `query.json` was allowed the list and
the read and denied the write and the deletes.

What no run covers: the drill has run only on RustFS, which loads the role files
less the `s3:if-none-match` and `s3:if-match` condition keys and the one KMS
statement of each file. The statements that carried a condition are still
loaded, without it, so on those keys the drill's policies allow more than the
shipped ones. No drill has had AWS evaluate a request against a bucket, so the
conditions of the conditional-write statements and the KMS statements are not
exercised by any leg. The simulator calls above are all on `cidx/` and reach
neither.
