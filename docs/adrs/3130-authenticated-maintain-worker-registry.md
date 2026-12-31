# ADR-3130: Authenticated maintain-worker registry records

Status: Accepted (2026-10-21). Applies the ADR-1918 decision to the
maintain-worker registry of ADR-0065, and amends ADR-0065 decision 1 (the
heartbeat payload and the live-set admission rule). Changes the frozen `WorkerHeartbeat`
message in `proto/ravel/sys.proto` (additive field, `format_version` 1 to 2).
Issue #3130, epic #1918.

Amends: ADR-0055 (maintenance in `--mode all`), ADR-0058 (decision 4's runbook step), ADR-0063 (maintenance in `--mode all`), ADR-0065 (decision 1), ADR-0066 (`WorkerHeartbeat` version 2), ADR-1693 (decision 3, maintenance in `--mode all`), ADR-4233 (maintenance in `--mode all`), ADR-4561 (the flush-lifetime refusal follows the maintenance loop)
Amended-by: ADR-5812

## Context

Every `--mode maintain` process writes a `WorkerHeartbeat` protobuf to
`sys/maintain/workers/<process_id>` every H (60 s) with `PutMode::Overwrite`
(`crates/ravel-fleet/src/worker_set.rs`). The live set built from those
records decides, by rendezvous hash, which process owns each maintenance unit:
per-shard retention and compaction, sweeps, subject erasure, query-audit and
alert retention, scrub rotation, the catalog fold, and the query-worker reap
(`services/ravel-server/src/maintain.rs`, `owns_unit`; `scrub.rs`; `fold.rs`).
Two readers build it: the maintain heartbeat task and scrub, each with its own
LIST and GETs.

The record carries no MAC, and `deploy/iam/maintain.json` grants the maintain
role `s3:PutObject` on `sys/maintain/*` (statement `MaintainWrite`) and
`s3:DeleteObject` on `sys/maintain/workers/*`. Any principal holding that role
can write a fresh record and join the live set. The reader also never checks
the body's `process_id` against the key (`sys.proto` says "the reader takes
identity from the key").

The effect is starvation, not a crash. ADR-0065 rejected per-unit leases on
purpose (`docs/adrs/0065-leased-distributed-maintenance.md`): a unit is taken
over only when its owner's heartbeat goes stale. A forged member that keeps its
stamp fresh owns its units, and nobody does that work: retention, compaction,
erasure, the fold. `ravel_maintain_units_stalled` counts only units a real
process owns and fails, so a phantom owner never shows up there. The only sign
is an inflated `ravel_maintain_workers_live`. Tenant hashes are listable under
`t/`, so a forger can try UUIDs offline until one wins chosen units. A single
real maintain process is exposed the same way: the phantom takes units away
from it.

Unlike the query tier, a maintain process holds no cluster key that fits.
`Cli::validate` refuses `--fragment-key-file` and `--sql-ticket-key-file`
outside query mode (`services/ravel-server/src/config.rs`). The deployment key
(`--tenant-hash-key-file`) is accepted in every mode, but it is absent on an
unkeyed bucket, which is the operator default without
`deploymentKeySecretRef`, and its fingerprint is pinned in `sys/tenancy`, so it
can never rotate. The operator generates no Secrets: every key is a
user-supplied Secret ref, because its RBAC grants Secrets `get` only.

Two constraints differ from ADR-1918:

- The record is protobuf in the frozen `sys.proto`, classified
  `("WorkerHeartbeat", Immutable(&[1]))` in
  `crates/ravel-catalog/tests/sys_proto_format_version_classification.rs`.
  Adding a field goes through the format-change procedure.
- `WorkerSet` is built in every mode, because its `process_id` also names the
  SQL spill root (`services/ravel-server/src/lib.rs`). A key required by the
  `WorkerSet` constructor would force gateway and query processes to hold a
  maintain key they never use.

## Decision

1. **A maintain key file.** New flag `--maintain-key-file`, in the same file
   format as `--fragment-key-file` and parsed by the same
   `parse_fragment_keys`: 64-hex-character keys, one per line; the first key
   mints and any key verifies.
   `Cli::validate` requires it with `--mode maintain` and refuses it in every
   other mode, since no other mode reads the registry. That includes
   `--mode all`: it keeps a solo live set for its whole life
   (`services/ravel-server/src/lib.rs`, the `Mode::All` branch) and spawns
   neither the maintain heartbeat task nor scrub, so it never writes or reads
   a registry record. Every maintain process in a cluster reads the same file.
   (For `--mode all` this is superseded by the default-mode maintenance
   amendment below: `all` now runs the maintenance loop, accepts the flag,
   and without it signs under a key it generates at startup.)

   Rotation takes three steps. A one-step swap to a file holding only the new key
   splits the live set for the length of the rollout: old-key pods reject
   new-key MACs and the reverse, and each side owns units the other also owns.
   So: (1) append the new key after the old one everywhere and roll the pods;
   (2) move the new key to the first line (the minting key) and roll again;
   (3) remove the old key and roll a third time. Steps 2 and 3 each must wait
   until the previous step has finished on every pod: a pod minting with the
   new key before every pod verifies it is rejected by the pods that do not,
   and a pod dropping the old key before every pod mints with the new one
   rejects the pods still minting with the old. Step 3 can happen any time
   after step 2 has finished, but until it does, the old key still verifies.

2. **`WorkerHeartbeat` gains `bytes mac = 5`, and `format_version` moves to
   2.** The MAC is `blake3::keyed_hash(record_key, claim)`, where
   `record_key = blake3::derive_key("ravel maintain worker record v1",
   file_key)`. ADR-1918 (PR #3152) derives its query-worker record key under
   the context `"ravel query worker record v1"`, so even a deployment that
   reused one key file for both would never have a query record MAC verify as
   a maintain one. `claim` is built from field values, not
   encoded protobuf bytes, since protobuf encoding is not canonical:
   `format_version` (u32 BE), `process_id` (u64 BE length prefix, then the
   bytes), `started_unix_ns` (i64 BE), `heartbeat_unix_ns` (i64 BE). Before 1.0
   there is one supported version (ADR-0027's regime), so readers accept
   exactly `{2}`. A version-1 record is rejected as `missing_mac`, not decoded
   through a dual path. Migration class C (an immutable metadata record,
   additive change). The classification table entry becomes `Immutable(&[2])`.
   `docs/catalog-and-mvcc.md` and the `WorkerHeartbeat` row of ADR-0066's R1
   classification table (`docs/adrs/0066-format-migration-machinery.md`,
   whose read set `{1}` would otherwise contradict this decision) are amended
   in the implementation commit, the row in place with an ADR-3130 note as the
   ADR-1746 and ADR-2135 rows there already are. The drained-stamp amendment
   below adds fields 6 and 7 with no version change.

3. **Keys are required where membership happens, not where identity is
   made.** `WorkerSet::new` keeps building identity in every mode. Writing a
   heartbeat and reading the live set both require a non-empty
   `MaintainRecordKeys`, either as an argument or through a membership handle
   that can only be built from one. Building one from an empty list is a typed
   error, and nothing defaults to no keys. The production maintain spawn
   (`maintain::spawn`, with its heartbeat task) and scrub pass the keys loaded
   from `--maintain-key-file`. No production code path can publish or admit an
   unsigned record.

4. **The reader verifies identity and MAC before admitting.** Both live-set
   readers, the maintain heartbeat task and scrub, run these checks in this
   order and count a record under the first one it fails, as
   `ravel_maintain_worker_record_rejects_total{reason}`:
   - The key is this process's own: skipped, not counted (the reader always
     includes its own record).
   - The key does not parse as a UUID: skipped, not counted.
   - The object's LIST mtime is outside the liveness window: skipped before
     the GET, not counted. A dead worker leaves such a record in normal
     operation.
   - The record GET is a range read of 4096 + 1 bytes. A response longer than
     4096 bytes is `oversize`, rejected without being decoded.
   - The body does not decode, or its `process_id` does not equal the key's
     UUID: `malformed`. A garbage overwrite lands here.
   - `format_version` is not 2, or the `mac` field is empty: `missing_mac`.
     A version-1 record from an older process lands here. A MAC that is not
     32 bytes, or verifies under none of the reader's keys (compared in
     constant time): `bad_mac`.
   - The MAC verifies but `heartbeat_unix_ns` is outside the liveness window:
     `stale_stamp`. The object's mtime was fresh and a live process stamps
     every write with its current clock, so this is a replayed older record
     or a clock skewed past the window. The maintain registry has no drained
     stamp, so nothing is exempt here. (The drained-stamp amendment below adds
     that stamp and exempts it, and adds a block that these checks do not
     read.)

   These are the reasons and the order ADR-1918 decision 4 uses for the query
   registry, restated so this ADR stands on its own. A rejected record is
   skipped. A transport error on a GET keeps each reader's behaviour today:
   the heartbeat task fails the read and keeps its last live set, and scrub
   falls back to the solo live set for that cycle. The counters are
   per-reason `AtomicU64`s in a handle owned in `ravel-fleet`, snapshotted by
   the server and rendered from zero on the maintain process's /metrics, and
   the family is added to `docs/guides/observability.md`.

5. **The operator renders the mount from a required Secret ref.** The
   `RavelCluster` CRD gains `spec.maintain.keySecretRef` (a `LocalSecretRef`
   holding the key file under `keys`, like `fragmentKeySecretRef`). The
   maintain Deployment mounts it, passes `--maintain-key-file`, and includes
   the Secret's resourceVersion in its pod-template checksum, so a rotation
   rolls the pods. A cluster with `spec.maintain.enabled` (the default) and no
   `keySecretRef` withholds the maintain tier at apply time, the way the
   query tier's `query_tier_apply_target` does
   (`services/ravel-operator/src/controller.rs`): any live maintain
   Deployment is left exactly as it is, not updated and not deleted, and the
   cluster gets a `Degraded` condition naming the field. The render must not
   express this as `maintain_deployment: None`, because the controller reads
   `None` as "maintain disabled" and deletes the live Deployment, which would
   stop retention, compaction, erasure, scrub and the fold on every cluster
   that upgrades without the Secret. The error is not propagated out of
   `desired_objects` either, so an existing cluster keeps its gateway and
   query tiers reconciling until the Secret exists. A fresh cluster on
   per-role storage credentials creates no `ravel-server` Deployment until
   the Secret exists, because its gateway and query tiers wait for maintain to bootstrap
   `sys/gc`; its `Degraded` reason stays the withheld tier's once that wait
   goes stale. A missing Secret behind a set ref withholds the tier the same
   way. A cluster upgrading this way keeps its previous maintain Deployment
   until the Secret is created; its pods keep running only while they keep
   the previous image, which a mutable tag does not guarantee. No pod
   is rendered with a flag set that fails `Cli::validate`. The operator still
   generates no Secrets. `deploy/docker-compose` needs no key file: its only
   ravel-server runs `--mode all`.

6. **Land as one pull request.** The server half makes the flag mandatory, and
   the operator half renders it. Landed apart, either an operator-managed
   maintain tier refuses to start, or the operator renders a flag the server
   rejects. The two tasks are stacked and merged together.

```mermaid
flowchart LR
    subgraph members [Maintain processes: hold --maintain-key-file]
        M1[maintain A]
        M2[maintain B]
    end
    subgraph bucket [Object store, maintain-role writable]
        R[(sys/maintain/workers/uuid: WorkerHeartbeat v2 + mac)]
    end
    X[maintain-role principal without the key file]
    M1 -->|PUT record + MAC| R
    X -.->|PUT forged record: no valid MAC| R
    R -->|bounded GET, identity + MAC checked| M2
    M2 -->|rendezvous ownership over admitted members only| U[maintenance units]
```

## Rejected alternatives

- **Derive the record key from the deployment key.** Unkeyed buckets, the
  operator default and docker-compose, have no deployment key, so those
  clusters would get no protection. The key's fingerprint is pinned in
  `sys/tenancy`, so it can never rotate, and a leaked key would stay valid for
  the life of the bucket. It is also held by every tier and by the operator,
  which widens the set of holders for no benefit.
- **Reuse the fragment key file.** It is query-tier material, and maintain mode
  refuses it on purpose. Mounting it on maintain pods would hand them the key
  that mints query capabilities, which maintain processes have no other reason
  to hold.
- **Narrow the IAM grant.** S3 cannot scope a PUT to the writer's own UUID,
  the same reason as in ADR-1918.
- **Operator-generated key Secret.** This would need Secrets `create`/`patch`,
  and issue #126's `get`-only posture refuses that on purpose.
- **Put the MAC in a sibling object.** Two objects cannot be written
  atomically. A reader would see a record without its MAC, or a MAC without
  its record, on every heartbeat race, and would have to treat that as
  rejected.
- **Add the field without bumping `format_version`.** The classification test
  and the single-version regime both require the bump. The bump also makes an
  old reader skip a new record under its existing `format_version > 1` guard,
  instead of decoding it and ignoring the MAC.
- **A per-unit work lease, so a phantom owner's units are taken over.**
  ADR-0065 rejected this because a live but wedged worker starves its own
  units under any lease that a fresh heartbeat renews. Authenticating
  membership removes the phantom without reopening that decision.

## Consequences

- A principal holding maintain-role S3 write but not the key file can no
  longer add a member to the maintain live set. This closes the starvation
  path in Context.
- **Eviction remains, and it is cheaper than on the query tier.** The maintain
  role can overwrite or delete a legitimate member's record. Other members
  then drop it and take over its units. The evicted process still counts
  itself as a member, so it keeps working its own units too. The result is
  duplicated, idempotent work (ADR-0065's stated failure mode), not lost work.
- Every maintain deployment must provision a key file (a `--mode all`
  process need not; see the default-mode maintenance amendment below). Under the operator,
  that means creating a Secret and naming it in `spec.maintain.keySecretRef`;
  a cluster with the maintain tier enabled and no ref keeps its existing
  maintain pods unchanged and reports `Degraded` until the Secret exists
  (decision 5). Unchanged means the old pod template, so this holds only
  while those pods keep running their old image: with a mutable image tag
  and `imagePullPolicy: Always`, a restarted old pod pulls the new binary and
  fails `Cli::validate`. There is no default key, because a key shipped with
  the code authenticates nothing.
- During a rolling deploy, old processes skip version-2 records (their
  `format_version > 1` guard) and new processes reject version-1 records. Each
  side sees a partial live set and may own units the other side also owns, so
  work is duplicated, idempotently, until the rollout completes.
- `sys/maintain/memo/<process_id>` sits under the same `sys/maintain/*`
  PutObject grant. A forged memo snapshot seeds verdicts for owned units
  (`seed_memo_from_snapshots`). It is the same class of exposure on a
  different record, and it is filed as its own issue (#3155) rather than folded in
  here. The memo snapshot amendment below closes it with a MAC under the same
  key file.
- Docs updated with the implementation: `docs/catalog-and-mvcc.md` (the
  heartbeat record), the `WorkerHeartbeat` row of ADR-0066's R1 table (read
  set `{2}`), an inline pointer to this ADR in ADR-0065 decision 1 at its
  payload and admission rule (the precedent is ADR-0065's existing pointers
  to ADR-1693), `docs/reference/ravel-server-flags.md` (regenerated),
  `docs/guides/kubernetes.md`, `docs/guides/operations/deployment.md` (with
  the three-step rotation from decision 1), `docs/guides/observability.md`,
  the doc comments in `worker_set.rs` that call the key "self-owned" or
  "single writer per key", and the ADR index.

## Amendment (2026-10-22): memo snapshot amendment (issue #3155)

<!-- amendment-applies: sections="Consequences" pointer="memo snapshot amendment" -->

A maintain memo snapshot at `sys/maintain/memo/<process_id>` (ADR-0065
decision 3) now carries a keyed BLAKE3 MAC under the same `--maintain-key-file`
keys as the registry record. Without it, any principal holding the
`sys/maintain/*` PutObject grant could write a snapshot that seeds terminal
verdicts for units it does not own, and the owner would skip those buckets
until each verdict aged past its re-verify interval.

With the MAC, a principal without the key file cannot seed verdicts that no
key holder wrote. A principal with read and write grants can still replay
one: put a process's own earlier honest snapshot back at that process's key,
reinstating a verdict from before an invalidation. The 1-hour staleness bound
(`DEFAULT_MEMO_SNAPSHOT_STALENESS_NS`) limits a replay to snapshots under an
hour old, so it defers a bucket's re-evaluation by at most that hour.

- **Key.** `memo_key = blake3::derive_key("ravel maintain memo snapshot v1",
  file_key)`, one per file key. The context differs from the registry
  record's, so a registry MAC never verifies as a memo MAC or the reverse. As
  in decision 1, the first key mints and any key verifies; the comparison is
  constant time, and a MAC that is not 32 bytes verifies under no key.
- **Frame.** Tag 2, `[tag u8][snapshot_unix_ns i64 LE][body][mac 32]`. The
  MAC covers the claim `tag || process_id (16 raw bytes) || snapshot_unix_ns
  LE || body`, where `process_id` is the writer's own. The smallest frame is
  41 bytes (tag, timestamp and MAC); a snapshot of an empty memo is 45 (its
  body is a zero unit count). The #3199 byte cap counts the whole frame, MAC
  included.
- **Process id from the key.** The reader takes `process_id` from the object
  key's UUID suffix, not from anything inside the object. A snapshot copied
  verbatim under another process's key fails its MAC.
- **Check order.** For each listed object, before any byte of the body is
  decoded: a key whose suffix is not a UUID in the lowercase hyphenated form
  the writer uses is `non_uuid_key`, rejected without a GET, so one process
  has one key; a LIST modification time more than 2 hours before the
  reader's clock is `stale`, rejected without a GET; a listed size over the
  cap, then a fetched length over the cap (range GET of the cap plus one
  byte), is `oversize`; an empty object or one shorter than 41 bytes is
  `malformed`; a tag other than 2 is `unknown_tag`; a MAC that verifies
  under none of the reader's keys is `bad_mac`. A seventh reason,
  `over_budget`, comes from the reseed budget amendment below. Seeding and
  decoding accept only a snapshot that passed all of them, so a forged object costs one GET and
  one MAC computation per configured key and is never decoded, whatever
  counts its body claims. The seed-time staleness gate reads the verified
  timestamp and runs before the body is decoded.
- **Stale objects.** Each process start takes a fresh id, and its snapshot
  stays under the prefix after it exits, so the tag-1 objects of processes
  gone since the upgrade and the snapshots of processes gone since a key
  rotation stay listed. The 2-hour bound is the 1-hour staleness bound
  widened by the worker registry's clock-skew margin (`reap_horizon_ns`, the
  window times `REAP_WINDOW_FACTOR`, 2). An object a backend lists with no
  modification time (`<= 0`) goes on to the checks after it.
- **Logging.** Each reseed counts rejects per reason and logs one warning
  carrying every count when any `oversize`, `unknown_tag` or `bad_mac` reject
  occurred (or an `over_budget` one, per the reseed budget amendment below); `non_uuid_key`, `stale` and `malformed` alone log at debug, so
  leftovers older than the 2-hour bound do not raise the warning. No metric
  is added.
- **Rollout.** Tag 1, the unauthenticated frame earlier releases write, now
  reads as `unknown_tag`, and an earlier release reads a tag-2 frame as an
  unknown tag in the same way. During a rolling upgrade old and new processes
  therefore seed nothing from each other's snapshots, so each unit starts
  cold once: a rescan of its buckets, never a correctness issue, because the
  memo is advisory (ADR-0065 decision 3).

## Amendment (2026-11-16): the reseed budget amendment (issue #3211)

<!-- amendment-applies: sections="Amendment (2026-10-22): memo snapshot amendment (issue #3155)" pointer="reseed budget amendment" -->

The check order above still left one reseed's work unbounded: every object
that passed the unread checks was fetched and MAC'd, so a principal holding
the `sys/maintain/*` PutObject grant could plant thousands of fresh,
canonically keyed objects at the byte cap and make each reseed fetch them all.

A reseed now fetches at most 256 objects and 1 GiB of listed size
(`MemoReseedBudget::DEFAULT` in `crates/ravel-maintain/src/memo_snapshot.rs`;
256 is 64 processes times 4 incarnations inside the 2-hour window, and 1 GiB
is 32 snapshots at the 32 MiB cap). Objects that pass the unread checks are
admitted in this order: writers in the reader's live set first (the live set
comes from MAC-verified registry heartbeats, so a forged object cannot take a
live writer's place), then newest LIST modification time, then listing order.
An object too large for the bytes left is skipped and smaller ones after it
are still admitted. Every admitted object goes through the existing checks;
every object left unread is a seventh reject reason, `over_budget`, and an
`over_budget` reject raises the reseed's single warning like `oversize`,
`unknown_tag` and `bad_mac` do.

Accepted cost: enough fresh forged objects can push a recently departed
writer's snapshot, which is not in the live set, past the budget. Its units
then start cold, a rescan of their buckets and never wrong maintenance,
because the memo is advisory. Reading only live and recently departed writers
was considered and not done: the worker registry keeps no departed set.

## Amendment (2026-12-11): the default-mode maintenance amendment (issue #3853)

<!-- amendment-applies: sections="Decision|Consequences" pointer="default-mode maintenance amendment" -->

`ravel-server` started in its default mode, `--mode all`, ingested and
folded but never compacted, applied retention, swept or scrubbed: the
maintenance task was enabled only for `--mode maintain`, although the mode's
own documentation said the default mode included compaction. A deployment
run the default way never reclaimed a byte. This amendment changes which
processes run the loop, and so which hold a maintain key; the record format,
the MAC, the reject reasons and the reader's check order are unchanged.

1. **The default mode runs the maintenance loop.** `Cli::runs_maintenance`
   decides it: always in `maintain`, in `all` unless the new
   `--disable-maintenance` flag is set, never in `gateway` or `query`. `main`
   writes it into `MaintenanceTaskConfig::enabled`, and the maintain-only
   startup checks and defaults read it: the `sys/gc` maintain validation, the
   `multipart` capability check, the fenced `--gc-max-flush-lifetime`
   refusal, the fallback memory-target warning and `--background-migrate`.
   `ServerConfig::runs_maintenance` gates, in `start`, the maintenance
   membership, metrics, merge tracker, compat write policy, scrubber and the
   compat late-write and finalization metrics. An `all` process that runs
   the loop runs the same loop a `maintain` process does.
2. **`--maintain-key-file` is accepted in `all`.** `--mode maintain` still
   requires it. It is refused in `gateway`, `query` and `all
   --disable-maintenance`, which never write or read the registry. With the
   file, an `all` process signs and verifies exactly as decision 1 describes
   for a maintain process, and divides the units with every process holding
   the same file.
3. **Without the file, an ephemeral key.** `start` generates one 32-byte key
   from the system random source, once per process, keeps it in memory and
   never writes it anywhere, and logs one `WARN` line
   (`EPHEMERAL_MAINTAIN_KEY_WARNING`) saying the key is ephemeral and that
   two processes maintaining one bucket need a shared `--maintain-key-file`.
   The key signs only this process's registry record and memo snapshots.
   Decision 3 still holds: no production path publishes or admits an
   unsigned record. No other process can verify the key's MACs, so other
   processes reject this one's record as `bad_mac`, this process rejects
   theirs the same way, its live set is itself, and it owns every unit. A
   restart generates a new key, and the previous process's record is
   rejected until it leaves the liveness window and reaped past the reap
   horizon, as a dead worker's record is.
4. **Two processes on ephemeral keys over one bucket.** Each counts itself
   as the only live worker and owns every unit, so both run retention,
   compaction, the sweeps, the scrubber and the fold over everything. This is
   ADR-0065's membership-transition overlap held for the life of the two
   processes, and ADR-0065's argument for why correctness survives that
   overlap applies unchanged. For compaction the atomic step is the
   compaction record's `CreateIfAbsent` PUT: its key
   (`l1.<input_set_hash16>.cmt` in the bucket's prefix) is derived from the
   sealed bucket's input set, so both runs race for one key and exactly one
   PUT lands. The loser reads the winner's record, verifies that it names the
   same input set and that every part it names is present, and reports
   `Converged` without publishing; parts it wrote that the record does not
   name are collected by the unreferenced-part sweep. The ADR-1029 bucket
   claim is keyed by the bucket alone
   (`sys/maintain/claims/compaction/<work_id_hex>`, the work id a keyed
   blake3 over tenant hash, signal, shard and ingest hour;
   `crates/ravel-fleet/src/claim.rs`, `compaction_claim_key`). The process id
   is a field inside the claim record, not part of the key, and the claim
   carries no MAC, so the maintain key plays no part in it. Both processes
   contend for the one claim object, and with claims on (the default) the
   one that does not hold it finds a live claim held by another process id
   and skips the bucket: the claim still keeps the second process from
   building a bucket the first holds and still fences a compaction against
   an erasure rewrite. A key that included the process id would give each
   process its own uncontended claim, and both would build. What is lost is work: every listing, scrub read, sweep pass and
   fold runs in both, a claim-refused contender still pays the bucket listing
   and one GET per input commit record each pass, and with `--maintain-claims
   off` both merge every bucket in full. The operator's remedy is a shared
   `--maintain-key-file` on every maintaining process of the bucket, or
   `--disable-maintenance` on all but one.
   `services/ravel-server/tests/maintain_mode_all_two_processes_e2e.rs` pins
   it: two such processes with claims off both issue the record PUT for one
   sealed bucket under one key, one lands and the other converges, and the
   one record's parts hold every input sample; with claims on, the process
   without the claim skips the bucket and one record results.
5. **`--disable-maintenance`** turns the loop off in `--mode all` and is
   refused at parse time in every other mode. It is the flag for an `all`
   process beside a separate `--mode maintain` tier, and the way to keep the
   behaviour of earlier releases.

Consequences. A server started with no `--mode` now spends CPU, memory and
object-store requests on maintenance, needs the `multipart` capability, and
under per-role storage credentials needs the Maintain grants for the writes
and deletes the loop makes. `deploy/docker-compose`'s one `--mode all`
process maintains under an ephemeral key, which is correct for one process.
The operator renders no `all` process, so decision 5 is unchanged.

Rejected: requiring `--maintain-key-file` in `all` would make the default
mode refuse to start until an operator provisioned a file a single process
does not need. Deriving the key from a value every process already shares,
such as the deployment key, was not done: it would make processes admit
each other without the operator choosing to, and decision 1 keeps the
maintain key a separate, deliberately provisioned secret.

## Amendment (2026-12-31): the drained-stamp amendment (ADR-5812, issues #5838 and #5841)

<!-- amendment-applies: sections="Decision" pointer="drained-stamp amendment" -->

**Decision 2: two fields, no version change.** `WorkerHeartbeat` gains
`info = 6` (`WorkerInfo`: `info_version`, `build_version`, `mode`,
`advertised_address`, `process_started_unix_ns`) and `info_mac = 7`.
`info_mac` is `blake3::keyed_hash(info_key, info_claim)` with
`info_key = blake3::derive_key("ravel maintain worker info v1", file_key)`, and
the claim binds the record's id and both stamps (ADR-5812 decision 1).
`format_version` stays 2, and the claim that `mac` covers does not change. For
`mac`, an added field with no version change was rejected, because an older
reader that ignored it would admit a forged member. This block decides nothing,
so an older reader that ignores it computes the same live set.

**Decision 4: the drained stamp.** The checks and their order stand, with one
more case before `stale_stamp`: the MAC verifies and `heartbeat_unix_ns` is
`DRAINED_STAMP_NS` (`i64::MIN`). The record is then out of the live set and is
not counted. A worker that stops on purpose writes it (the planned-stop
amendment of ADR-0065). A reader of an earlier release counts the same record
as `stale_stamp` on each read while the key's modification time is inside the
window.

The checks read none of the block. A block that is missing or does not verify
rejects no record and is counted under no reason. The cluster status shows the
row without those fields, and with `info_rejected` when a block is there and is
not accepted.

A holder of the maintain role without the key file cannot sign a drained
record.
