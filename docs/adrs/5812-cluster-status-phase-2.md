# ADR-5812: Cluster status phase 2: version, mode, address, draining, gateways

Status: Accepted (2026-12-31); implemented (#5838 to #5843).
Adds an authenticated information block to the two worker registry records
with no `format_version` change, a drained stamp for maintain workers, a
record for gateway processes under a new key prefix, and one new flag.
Migration class C (ADR-0066 decision 4), additive. Two IAM templates change.
Epic #5812.

Amends: ADR-0055 (the Gateway and Maintain templates, `sys/gateway/workers/`), ADR-0065 (decision 1, the heartbeat payload and the planned stop), ADR-0066 (a `GatewayHeartbeat` row in the R1 table), ADR-1918 (decision 1, the record object), ADR-3130 (decisions 2 and 4), ADR-5647 (decisions 2, 3, 5, 7 and 8, Consequences)

## Context

ADR-5647 shipped `GET /api/v1/admin/cluster` and `ravel-cli cluster status`
from records that exist today. Four facts are in no record: the build
version, mode and address of a process; whether a process stopped on purpose;
that a gateway exists at all (`docs/reference/http-api.md:954-955`); and when
a query worker started (`docs/reference/http-api.md:1015-1018`). Pressure
figures (CPU, buffer share, backlog) stay on `/metrics` and are out of scope.

What the readers do today decides which rollouts are possible. Each
statement below was read from the tree at `69932f27c`.

1. **A maintain reader that holds keys admits `format_version` 2 only.**
   `decode_record` returns `missing_mac` for any other version
   (`crates/ravel-fleet/src/worker_set.rs:582-585`). The check is the same in
   the last release (`v0.41.0`, `worker_set.rs:583`). A reader with no keys,
   which is `ravel-cli` without `--maintain-key-file`, checks no version
   (`worker_set.rs:582`). The heartbeat task and scrub both use this decoder
   (`services/ravel-server/src/maintain.rs:2458`,
   `services/ravel-server/src/scrub.rs:519`).
2. **The same reader admits a version-2 record that carries unknown fields.**
   The prost decode skips them (`worker_set.rs:577`), and the MAC claim is
   built from four field values, not from the bytes
   (`worker_set.rs:256-265`). A test pins it: a signed record padded with
   unknown field 15 to 4096 bytes is admitted
   (`crates/ravel-fleet/tests/maintain_worker_record_auth.rs:369-386`). One
   byte more is `oversize` (`crates/ravel-fleet/src/record_auth.rs:20`).
3. **A verified stamp outside the window drops the member at once.**
   `is_stale` saturates (`worker_set.rs:346-350`), and the scan counts such a
   record as `stale_stamp` and leaves it out of the live set
   (`worker_set.rs:522-525`). At the default interval the window is 180 s
   and the reap horizon 360 s (`worker_set.rs:116`, `:122`, `:357`); every
   figure of 180 s or 360 s below is at that default.
4. **`QueryWorkerRecord` is JSON and has no version field**
   (`crates/ravel-fleet/src/query_workers.rs:170-175`). The reader decodes a
   `SignedRecord` that flattens it and denies no unknown field
   (`query_workers.rs:270-276`, `:423-424`). A test pins that the plain record
   decoder ignores an unknown string member (`query_workers.rs:866-884`). No
   test pins the envelope against an unknown member, or against one that is
   an object. The MAC claim is four fixed fields (`query_workers.rs:255-267`),
   so a fifth field added to the claim makes a released reader answer
   `bad_mac` (`query_workers.rs:432-434`). `started_unix_ns` is the heartbeat
   stamp (`query_workers.rs:542-548`).
5. **A maintain process writes nothing when it stops.** The heartbeat task
   returns on the shutdown signal (`maintain.rs:2497`). `run_loop` joins it
   on the shutdown path and on the caught-panic path alike
   (`maintain.rs:2703-2711`), and the supervisor restarts the loop after a
   panic. A shutdown during the supervisor's backoff finds no loop running
   (`maintain.rs:2279-2283`). Server shutdown joins the fold, maintenance and
   scrub tasks in that order (`lib.rs:1988-1995`). A query worker overwrites
   its record with `DRAINED_STAMP_NS`
   (`services/ravel-server/src/distrib.rs:2532-2539`,
   `query_workers.rs:114`).
6. **Which processes write a record.** The maintenance loop runs in
   `maintain`, and in `all` without `--disable-maintenance`
   (`services/ravel-server/src/config.rs:10013-10019`). The query worker
   heartbeat is built only with `--distributed-query` (`lib.rs:5326-5331`).
   `gateway`, `all --disable-maintenance` and `query` without
   `--distributed-query` write no
   registry record. A gateway does write admission snapshots per tenant and
   signal (`crates/ravel-ingest/src/reconcile.rs:19`), only for tenants it
   has served. Every mode builds a `WorkerSet` id
   (`services/ravel-server/src/lib.rs:4047`).
7. **One address flag exists.** `--advertise-fragment-endpoint`
   (`config.rs:5238`) refuses the wildcard address (`config.rs:8860-8864`).
   Without it the bound fragment address is advertised (`lib.rs:5348-5350`).
   No flag names an address for a gateway or a maintain process.
8. **`sys/compat` does not cover these records.** `KNOWN_FAMILIES` lists 14
   data and catalog families and no registry record
   (`crates/ravel-catalog/src/compat.rs:176-191`). The inventory row for the
   heartbeat has class `advisory` and compat family `none`
   (`docs/compatibility.md:72`, `:104`).
9. **Grants.** Maintain gets and puts `sys/maintain/*` and deletes under
   `sys/maintain/workers/*` and `sys/query/workers/*`
   (`deploy/iam/maintain.json:57`, `:77`, `:151-152`). `GatewayWrite` names no
   registry prefix (`deploy/iam/gateway.json:60-77`). Admin reads `sys/*`
   (`deploy/iam/admin.json:11`, `:21`).

The epic says a version bump is rejected "as `missing_mac`", which holds for
the heartbeat (point 1). It asks the same question of `QueryWorkerRecord`,
which has no version to bump (point 4). It says gateways write nothing; they
write admission snapshots (point 6), which decision 4 does not use.

## Decision

### 1. The maintain heartbeat gains an information block with its own MAC

`WorkerHeartbeat` stays at `format_version` 2. Fields 1 to 5 and the claim
that `mac` covers are unchanged. Two fields are added:

| Field | Type | Content |
|---|---|---|
| `info = 6` | `WorkerInfo` (new message) | below |
| `info_mac = 7` | `bytes`, 32 | `blake3::keyed_hash(info_key, info_claim)` |

| `WorkerInfo` field | Type | Content |
|---|---|---|
| `info_version = 1` | `uint32` | 1 |
| `build_version = 2` | `string`, at most 64 bytes | the crate version the route's `responder.version` reports |
| `mode = 3` | `string`, at most 16 bytes | `all`, `gateway`, `query` or `maintain` |
| `advertised_address = 4` | `string`, at most 255 bytes | decision 6; empty when not set |
| `process_started_unix_ns = 5` | `sfixed64` | the process start; equal to `started_unix_ns` in this record |

`info_key = blake3::derive_key("ravel maintain worker info v1", file_key)`
for each `--maintain-key-file` key (or the ephemeral key). The first key
mints and any key verifies, as for `mac`. `info_claim` is built from field
values: `process_id` (u64 BE length, then the bytes), `started_unix_ns` and
`heartbeat_unix_ns` (i64 BE each), then `info_version` (u32 BE), the three
strings (each a u64 BE length, then the bytes) and
`process_started_unix_ns` (i64 BE). Binding the id and both stamps means a
block cannot be moved to another process's record or kept from an earlier
write. Field 15 stays unassigned: the tests use it as the unknown field.

The reader decides membership first, from fields 1 to 5 alone, exactly as
today. Only then does it look at the block:

- no `info`: the row has no version, mode or address;
- `info` with `info_version` 1 and an `info_mac` that a key of the reader
  verifies: the row carries them;
- `info` with `info_version` 1 and a reader that holds no key: the row
  carries them too, under the `verified: false` that the row has already
  (ADR-5647 decision 7), and `info_rejected` is not set;
- anything else: the row carries none of them and `info_rejected: true`.

A bad block does not reject the record, and no reject counter counts it.
Startup refuses a value over its cap. At the caps the record is under 512
bytes, inside the 4096 bytes past which every reader rejects it (Context 2).

This is the no-bump case of the format rules. A released reader that ignores
fields 6 and 7 computes the same live set, and no writer rewrites another
process's record (ADR-0066 R1 lists the heartbeat as never rewritten). Query
answers, durability, retention and fencing do not read the block. ADR-3130
rejected "add the field without bumping" for `mac` because an old reader that
ignored it would admit a forged member. The block gates nothing, so that
reason does not apply. The classification test keeps `Immutable(&[2])` for
`WorkerHeartbeat`. It lists messages that carry a field named
`format_version`, so `WorkerInfo` is not one of them. `info_version` gets a
row in the inventory of `docs/compatibility.md`.

### 2. A maintain worker that stops on purpose writes a drained stamp

Server shutdown writes the record once more with `heartbeat_unix_ns =
i64::MIN`, the value of `DRAINED_STAMP_NS`, signed as any heartbeat is. It
does so in a process that runs the maintenance loop, after the fold,
maintenance and scrub tasks are joined (Context 5): those are the tasks that
read the live set to pick units. The write belongs to the shutdown sequence
and not to `run_loop`, so it is not made after a caught panic, where the loop
restarts under the same id, and it is made when shutdown arrives during the
supervisor's backoff. It runs under the bound that `heartbeat_stop_budget`
gives the query worker's drain write (`lib.rs:1472-1474`), because the PUT
has no deadline of its own.

- A reader of this release reports the record as `drained`, leaves it out of
  the live set and counts no reject.
- A released reader leaves it out of the live set on the same read and
  counts one `stale_stamp` per read (Context 3) while the key's modification
  time is inside the window. Its route shows the row as `stale` and
  verified, with `heartbeat_unix_ns` of `i64::MIN` and an `age_ns` that
  saturates (`services/ravel-server/src/cluster.rs:379-381`).
- Both drop the member on their next registry read, which for the heartbeat
  task is at most one interval later. Neither release waits for the window,
  so the two do not disagree on owners for 180 s.

The write runs inside the drain that `--shutdown-timeout` bounds
(`lib.rs:2044`). Today the joins of the three tasks have no bound of their
own (`maintain.rs:1877-1884`), and the loop sees the shutdown only between
cycles, so a stop during a long cycle would use up the whole drain and the
write would not be attempted. The three joins therefore get a shared
deadline that leaves one `heartbeat_stop_budget` before the outer one. When
it passes, the joins are abandoned with a warning, the heartbeat task is
stopped so that it cannot write a later live stamp, and the drained stamp is
written. The total stays inside `--shutdown-timeout`, so the grace-period sum
that `default_shutdown_timeout_is_below_the_kubernetes_grace_period` pins
does not change.

An abandoned task could still be working a unit when a sibling takes it, until
the process exits. That is the overlap ADR-0065 decision 1 already accepts
for a slow worker. If an earlier step of the drain uses up the time, if
the write is cut off, or the process crashes, nothing changes from today: the
member is `stale` after 180 s and its key is reaped after 360 s. `drained` is
shown only while the key's modification time is inside the window, as
ADR-5647 decision 3 states for query workers.

A holder of the maintain role without the key file gains nothing. The stamp
is inside the MAC claim, so it cannot sign a drained record. Replay needs a
drained record under a live process's id, and a process writes one only as
it exits, under an id made at its start (`worker_set.rs:613`). Overwriting or
deleting a record evicts a member today (ADR-3130, Consequences) and still
does. A key holder is a member.

### 3. The query worker record gains the same block

The heartbeat object gains two JSON members beside `mac`: `info`, an object
with `info_version`, `build_version`, `mode` and `process_started_unix_ns`
(the process start, written once and not re-stamped), and `info_mac`, 64 hex
characters. The key is `blake3::derive_key("ravel query worker info v1",
file_key)` over the `--fragment-key-file` keys. The claim is laid out as in
decision 1, with the record's `process_id` string and its `started_unix_ns`
in the place of the id and the two stamps, and an empty address: the record
already names `fragment_endpoint`.

The four record fields, their claim and `protocol_version` do not change. A
released reader ignores both members and verifies `mac` as before (Context
4), by serde's default for a struct that denies no unknown field. That is
read from the code and not pinned, so the first implementation task adds a
test that decodes a release N object through the envelope shape of the last
release before N (`v0.41.0` when this was written),
and the writer does not land before it passes. `started_unix_ns` keeps its
name and stays the heartbeat stamp: it is in the claim, and renaming it or
adding a field to the claim is `bad_mac` on every released reader. A drained
record carries the block too. The reader treats the block as decision 1
does.

### 4. Gateways write a record under a new prefix

A process that serves ingest and runs no maintenance loop (`--mode gateway`,
and `all --disable-maintenance`) writes a `GatewayHeartbeat` (new message in
`proto/ravel/sys.proto`) to `sys/gateway/workers/<process_id>` (new prefix)
every 60 s with `PutMode::Overwrite`. The id is the `WorkerSet` id, which is
`responder.id` on the route.

| Field | Type | Content |
|---|---|---|
| `format_version = 1` | `uint32` | 1 |
| `process_id = 2` | `bytes`, 16 | must equal the key's UUID |
| `heartbeat_unix_ns = 3` | `sfixed64` | write time; `i64::MIN` when drained |
| `info = 4` | `WorkerInfo` | with `process_started_unix_ns` |
| `mac = 5` | `bytes`, 32 or empty | over every field above, from field values |

A gateway holds neither the maintain key nor the fragment key. When it has
the deployment key (`--tenant-hash-key-file`), `mac` is keyed by
`blake3::derive_key("ravel gateway worker record v1", deployment_key)`, the
way `CompatRecord` is authenticated (`proto/ravel/sys.proto:1004-1006`). On
an unkeyed bucket `mac` is empty and every reader shows the row with
`verified: false`, the label the command already puts on a record it has no
key for (ADR-5647 decision 7). ADR-3130 rejected a key derived from the
deployment key for the maintain registry: unkeyed buckets get no protection,
the key cannot rotate, and every tier holds it. Those hold here too. They
are accepted because no process acts on a gateway record, so a forged row
misleads a reader of the status and changes no ownership or routing. The
message is `Immutable(&[1])` in the classification test and gets a row in
ADR-0066's R1 table and in the inventory of `docs/compatibility.md`.

- **Not membership.** The maintain live set is built from
  `sys/maintain/workers/` and nothing else (`worker_set.rs:269`, `:498`). No
  code path may pass a gateway id to `owner()` or to query routing.
- **Grants.** `GatewayWrite` gains `s3:PutObject` on `sys/gateway/workers/*`.
  `MaintainList` gains the prefix and the Maintain delete statement gains the
  resource. The gateway gets no list, get or delete there. This is a
  deployment change: an operator with hand-written policies has to add the
  three grants. Without the first, the heartbeat PUT is refused, logged, and
  the gateway serves as before. Without the others the prefix grows.
- **Reaping.** The maintain process that owns the rendezvous unit named by
  the prefix deletes keys past 360 s by LIST modification time, with no GET,
  as `reap_query_worker_heartbeats` does (`maintain.rs:2735-2744`).
- **Drain.** On shutdown the gateway overwrites its record with the drained
  stamp, under the same bound as decision 2.
- **Who reads it.** `ravel-cli cluster status`, under the Admin role. No
  server reads the prefix.

```mermaid
flowchart LR
  M["maintaining process<br/>Maintain role"] -->|"PUT, LIST, GET, DELETE"| MW[("sys/maintain/workers/<br/>WorkerHeartbeat v2 + info")]
  Q["query worker<br/>Query role"] -->|"PUT, LIST, GET"| QW[("sys/query/workers/<br/>JSON record + info")]
  G["gateway<br/>Gateway role"] -->|"PUT only (new grant)"| GW[("sys/gateway/workers/<br/>GatewayHeartbeat (new)")]
  M -->|"LIST, DELETE"| QW
  M -->|"LIST, DELETE (new grant)"| GW
  CLI["ravel-cli cluster status<br/>Admin role, read only"] --> MW
  CLI --> QW
  CLI --> GW
  MW -->|"fields 1 to 5 only"| OWN["owner(): maintenance units"]
```

### 5. Rollout: one release, no flag day, no activation

Release N writes and reads everything above. There is no second step and no
`sys/compat` family: nothing here needs every process to understand it
before one process writes it (Context 8).

```mermaid
sequenceDiagram
  participant O as maintain, release N-1
  participant S as bucket
  participant W as maintain, release N
  participant W2 as maintain, release N (new pod)
  W->>S: PUT v2 heartbeat, fields 1-5 + info + info_mac
  O->>S: LIST, GET W
  Note over O: fields 6, 7 skipped, mac good<br/>live set {O, W}
  O->>S: PUT v2 heartbeat, fields 1-5
  W->>S: LIST, GET O
  Note over W: mac good, no info<br/>live set {O, W}, O's row has no version
  Note over W: SIGTERM, loop stopped
  W->>S: PUT v2 heartbeat, stamp i64::MIN
  O->>S: LIST, GET W
  Note over O: stale_stamp counted<br/>live set {O}
  W2->>S: LIST, GET W, GET O
  Note over W2: W is drained, no reject<br/>live set {O, W2}
```

The IAM grants of decision 4 go in before the gateways are upgraded. While
maintain processes of both releases run, a release N-1 process may be the
rendezvous owner of the gateway reap unit, which it does not know, so the
gateway prefix is reaped only once the owner runs release N.

A downgrade to N-1 needs no step. Its writers leave the block out and its
readers ignore one. A drained record is `stale_stamp` to them. Gateway
records stop being written and, with no release N maintain process left, stay
until a lifecycle rule or a later upgrade removes them.

### 6. The address is one the operator sets

New flag `--advertise-address <HOST[:PORT]>`, accepted in every mode, parsed
by the rules of `--advertise-fragment-endpoint` and refusing the wildcard
address. Unset, `advertised_address` is empty and the row has no address. A
bind address is not recorded: `0.0.0.0` names nothing, and a loopback admin
listener names nothing another host can reach. No Ravel process dials the
value. The guide says to set it to where an operator reaches this process's
admin listener.

The value and the build version are readable by anyone who reaches an admin
listener, which takes no credential, and by any principal that can GET the
registry prefix. ADR-5647 decision 1 already makes network placement the
access control for process ids and fragment endpoints. This adds one address
per process and the release each process runs.

### 7. The route and the command: additive fields

`schema` becomes 2. The new fields and the new section are additive, but the
new `state` and `reason` values are not: the status types parse both as
closed enums, and `Schema` refuses any number it does not know
(`crates/ravel-fleet/src/cluster_status.rs:24-27`, `:152-159`). In the tree
only tests parse an answer. A field with no value is left out, as today
(`http-api.md:986-987`). It is not `null`, and no value is guessed.

- `responder` gains `advertised_address`.
- A `maintain_workers` row gains `version`, `mode`, `advertised_address` and
  `info_rejected`, and the state `drained`. A record written by release N-1,
  and a key not fetched, has none of the first three. A `drained` row leaves
  out `heartbeat_unix_ns` and `age_ns`, as a drained query row does, so
  `age_ns` becomes optional in this row type.
- A `query_workers` row gains `started_unix_ns` (the process start),
  `version`, `mode` and `info_rejected`.
- A new section `gateways`: `liveness_window_ns`, `rejects`, and rows of
  `id`, `state` (`live`, `drained`, `stale`), `verified`, `started_unix_ns`,
  `heartbeat_unix_ns`, `last_modified_unix_ns`, `age_ns`, `version`, `mode`
  and `advertised_address`. As in the other two registries, a key whose
  modification time is past the window is not fetched: its row is `stale` and
  has only `id`, `last_modified_unix_ns` and the age since then (as built, a
  few more fields: see the as-built amendment below). The command
  fills the section. The route returns it `unavailable` with the new reason
  `admin_role_only`.
- `ownership` gains the reason `cycle_panicked`. Today a discovery cycle that
  panics publishes nothing, so the section keeps its status and only `age_ns`
  grows (ADR-5647, as-built amendment, decision 5). With schema 2 such a cycle
  leaves the section `degraded` on the previous enumeration, or `unavailable`
  when there is none, with this reason. A panic is not `store_error`.
- The command verifies gateway records when given its existing
  `--tenant-hash-key-file` (`services/ravel-cli/src/main.rs:91-98`). Its
  text output prints `-` for a field that is absent.

### 8. Not decided here

- Pressure figures per server.
- A record for `--mode query` without `--distributed-query`.
- An operator CRD field that renders `--advertise-address`.
- Any decision that reads the block: version-gated ownership, routing by
  mode, a skew alarm. Each needs its own ADR, because the block's MAC is
  checked after admission and a bad block does not reject the record.

## Rejected alternatives

- **`format_version` 3 with the new fields inside the claim.** A released
  reader answers `missing_mac` (Context 1), drops the writer and takes over
  its units, for as long as releases are mixed. Reading {2, 3} in one
  release and writing 3 in the next avoids that only when no deployment
  skips the first release, and a downgrade past it splits the live set
  again.
- **A sibling object beside the heartbeat with its own MAC.** It leaves
  version 2 untouched, as decision 1 does. It costs a second PUT per process
  and a second GET per sibling, and two objects are not written atomically,
  the reason ADR-3130 gave against a sibling MAC. Under
  `sys/maintain/workers/` a non-UUID key is skipped by released readers
  (`worker_set.rs:499-501`) but is reaped by none of them.
- **New fields outside any MAC.** A holder of the maintain role without the
  key file could copy a member's signed record and attach a version and an
  address of its choice. The record would verify, and the status would show
  an operator a false address on a row marked `verified: true`. An
  unverified gateway row (decision 4) carries its label.
- **Gating a new version on `sys/compat`.** The policy needs the deployment
  key, which an unkeyed bucket does not have, and decision 1 needs no gate.
- **Draining as a flag inside the block.** A released reader would keep the
  member for 180 s while a new reader dropped it, so the two would disagree
  on owners after every planned stop.
- **Draining by deleting the process's own key.** Both releases would agree,
  and the Maintain role has the grant. The process would be absent, which
  reads the same as a reaped crash and shows no planned stop.
- **Deriving gateways from admission snapshots.** They exist per tenant and
  signal, only for tenants with traffic, and hold no version or address.
- **A gateway key file.** One more secret on the tier the internet reaches,
  for a record nothing acts on.
- **Recording the bind address.** See decision 6.
- **Renaming the query record's `started_unix_ns`.** See decision 3.

## Consequences

- An operator sees the release and mode of every maintaining process, query
  worker and gateway, a planned stop as `drained`, and a real start time for
  query workers. A mixed-version cluster shows which rows are old by the
  fields they lack.
- The block changes no live set at any step of a rolling upgrade or
  downgrade. The drained stamp removes a member early, on both releases.
- Release N-1 readers count `stale_stamp` for each drained maintain record
  on every read made while its key is inside the 180 s window: about three
  heartbeat ticks at defaults, and scrub's reads in that time. The
  observability guide says so.
- The version, mode and address are authenticated apart from membership. A
  role holder without the key can strip or spoil a block, which shows as
  `info_rejected` or as missing fields, and cannot change one.
- Gateway rows are unverified on an unkeyed bucket.
- Two IAM templates and `deploy/iam/README.md` change. A deployment that
  does not apply them gets no gateway rows and a warning in the gateway log.
- Each gateway issues one PUT per 60 s. One maintain process issues one more
  LIST per maintenance pass. `ravel-cli cluster status` issues the LIST pages
  of `sys/gateway/workers/` and one GET for each key inside the liveness
  window, on top of the count ADR-5647 decision 8 gives. The route still
  issues none. Heartbeat and registry read counts for maintain
  and query workers do not change; tests pin them as ADR-5647 decision 8
  does.
- Tests: property tests for both decoders with and without the block and
  with a corrupt one; a released-shape fixture (fields 1 to 5 only) that a
  release N reader admits; a record with the block that a reader built
  without fields 6 and 7 admits; a reader with no key, which shows the block
  and sets no `info_rejected`; the drained stamp on both paths, including a
  stop during a cycle that outlasts the join deadline, and no drained write
  after a caught panic.
- Docs updated with the code: `docs/catalog-and-mvcc.md` (both records, the
  new prefix), `docs/compatibility.md`, `docs/reference/http-api.md`,
  `docs/reference/ravel-server-flags.md`,
  `docs/reference/ravel-cli-flags.md`, `docs/guides/observability.md`,
  `docs/guides/operations/deployment.md`, `docs/guides/kubernetes.md`,
  `docs/architecture.md`, and the comments on `WorkerHeartbeat` in
  `sys.proto`.

## Amendment (2027-01-01): the as-built amendment, the rows of the gateways section

<!-- amendment-applies: sections="7. The route and the command: additive fields" pointer="as-built amendment" -->

This is the as-built amendment. The decisions stand. It completes the text of
decision 7 on the `gateways` section (#5843).

- A row of a key that was not fetched also has its `state`, `stale`, and
  `"verified": false`.
- A `drained` row has no `heartbeat_unix_ns` and no `age_ns`, as in the other
  two registries.
- A row also has `info_rejected`, which is present only when it is true. The
  MAC of a gateway record covers its information block, so a reader with the
  key may be unable to check the MAC of a record whose block it cannot decode
  or whose block has another version. Without the field, such a row looks like
  one that was read without a key.
