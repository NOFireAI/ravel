# ADR-5558: The retention upgrade is drilled under the role policies operators deploy

Status: Accepted (2026-12-27); not implemented. Epic #5558. The number is the
epic issue number. It changes no persistent format and no retention rule. It adds one
alert rule and one dashboard panel to the shipped set.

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

`scripts/compat/retention-upgrade-drill.sh` is a new script. It reuses
`scripts/compat/drill-lib.sh` as it stands (`spawn`, `wait_ready`, `row`,
`drill_rows_pass`, `drill_check_pin`, `drill_count_prefix`,
`drill_check_figure`) and the verdict rule of the acknowledgement drill: each
named row is present exactly once and passes, or the run fails.

The old side is the published v0.39.0 `ravel-server` and `ravel-cli`, checked
against sha256 pins in the script, as the acknowledgement drill pins 0.38.1.

### 2. The store enforces the role files

Each role runs as its own store user, and the policy attached to that user is
the file from `deploy/iam`: the maintain role from the v0.39.0 tag for the
old legs, from the tree under test for the corrected legs.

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
  in `query.json`) and without the KMS statement, and changes nothing else.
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

A leg is one run on one bucket. There are four:

- `walk`, no index. The operator who copied the old role: every phase below,
  in order. This is the upgrade the review describes.
- `corrected`, no index. The operator who updated the role first: phases 1
  and 2, then the build under test under the corrected role from its first
  pass. Rows: the refusal counter stays 0, every expired, unheld object is
  gone, the tombstone is gone.
- `walk`, index present, and `corrected`, index present. The same two, with
  `.cidx` objects in the expiring buckets.

The index legs rest on three facts:

- v0.39.0's server writes no `.cidx` object, so the index is built after the
  upgrade, by the build under test with `--count-index-build`.
- The build needs a keyed tenant (`--tenant-hash-key-file`) and `sys/compat`
  with `didx` and `compaction-record` active. The drill activates them with
  `ravel-cli compat activate` under the admin role, and a row states the
  active versions.
- The old maintain role cannot write `cidx/`. So in the `walk` index leg the
  index is built under the corrected policy, and only then is the old file
  attached to the maintain user. That order is constructed: it stands for a
  role that lost the grant, not for the upgrade path. The no-index `walk` leg
  is the one that follows a real upgrade.

One more row, on the no-index `walk` leg: under the old role, with the count
index build on by default, compaction completes and writes nothing under
`cidx/`. That is #5464's "inert" claim, and nothing pins it end to end.

Phases of a `walk` leg, in order:

1. `preflight`: pins, versions, the policy probe of decision 2.
2. `old`: v0.39.0 writes logs that will expire, logs that will not, and one
   bucket that gets a legal hold (`ravel-cli hold set`).
3. `old-retention`: v0.39.0's own maintain loop under the old role. Rows:
   expired objects deleted is 0, and the pass reports the denial. This is the
   defect, reproduced; without this row a green drill could not tell a fix
   from a store that never denied.
4. `upgrade-refused`: the build under test under the old role. Rows: the
   refusal counter rose by the exact number of passes times shards; the
   outcome is `SweptPartial`; the tombstone is present; the shipped alert
   rule is firing (decision 5).
5. `access-returns`: the corrected policy replaces the old one on the same
   user. After the protection horizon, rows: every expired, unheld object is
   gone; the tombstone is gone; the counter did not rise again.
6. `held`: objects deleted in the held bucket is 0, in every phase.
7. `late-write`, `erasure`, `missing-part`: decision 4.
8. `verdict`.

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

### 5. The refusal has an alert, and the drill reads the shipped rule

`deploy/prometheus/ravel.rules.yaml` gets one rule on an increase of
`ravel_maintain_count_index_list_refused_total`, and the maintenance
dashboard gets one panel for it
(`shipped_rules_name_emitted_metrics.rs` requires an alerted metric to be
graphed). The drill evaluates the expression it reads from the shipped file
against the samples it scraped. It does not carry its own copy of the
expression.

### 6. The clock is moved, and the drill proves it moved

Retention expires a bucket when its newest event is older than `now - R`, and
the floors are in hours: the retention window is at least ingest lag plus
flush lifetime plus skew plus one hour, and the protection horizon at least
1 h 20 min. In real time one leg takes about three hours.

The drill moves the clock of the servers and of the store together, with
libfaketime, as the Antithesis catalog-maintenance stack does. The store has
to move too: requests are signed with the client's time, and a store refuses
one more than 900 s away from its own.

- The servers start through the checks of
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

One kill criterion remains on the moved clock: retention's HEAD and
unnamed-since gate compares against times the store stamps. If the jump makes
that gate refuse or pass wrongly even with the store moved, or the store does
not follow the jump, the drill runs in real time on the same store: about
three hours a leg, on the weekly schedule only, and the pull-request trigger
of decision 7 is dropped.

### 7. Where it runs

Its own workflow: weekly, and, when the clock is moved (decision 6), on a
pull request that touches `crates/ravel-maintain/src/retention.rs`,
`count_index_gc.rs`, `deploy/iam/`, `deploy/prometheus/ravel.rules.yaml` or
the drill's files. It is not a required check. Its case suite (`retention-upgrade-drill.test.sh`) is named
in `ci.yml` and in `scripts/ci-prose-gate.tsv`, and the script has an entry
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
the rest.

## Rejected alternatives

- **More FaultStore tests.** They exist and stay. They inject the denial we
  expect; they cannot show what a store does with the file an operator
  deploys, and they cannot run a published v0.39.0 binary.
- **A policy-evaluating proxy of our own in front of RustFS.** It would prove
  our reading of the policy language a second time. `iam_templates.rs`
  already does that.
- **AWS only.** Needs credentials and a cloud bucket on every run, so it
  cannot run on a pull request. Kept as the manual run of decision 9.
- **More legs on the acknowledgement drill.** A different old release, a
  different verdict and a different clock. Two behaviours in one script share
  every red run.
- **Real time by choice.** About three hours a leg, twelve for the four. It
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
  KMS statement. Only AWS evaluates the files whole (decision 9).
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
- **R3, the drill: four legs, phases 1 to 6 and 8** (medium, after R1 and
  R2). The reachability task: it drives the shipped server binaries. Carries
  the clock kill criterion. [new `scripts/compat/retention-upgrade-drill.sh`,
  `retention_drill.py`, `.test.sh`, new workflow, `ci.yml`,
  `scripts/ci-prose-gate.tsv`, `scripts/README.md`]
- **R4, late write, erasure and missing part** (medium, after R3; same
  files, so its own wave).
- **R5, operator check** (low). [`deploy/iam/README.md`, upgrade notes]
- **R6, the AWS run** (low, after R4, manual). Needs a sandbox bucket and
  role from the owner.

R1, R2 and R5 are wave 1. R3 is wave 2. R4 is wave 3. R6 is last.
