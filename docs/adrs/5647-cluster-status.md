# ADR-5647: Cluster status from records that exist today

Status: Accepted (2026-12-29); implemented: route (#5651), command (#5652).
Adds a read-only `GET /api/v1/admin/cluster` on a new listener and a
`ravel-cli cluster status` command. No persistent
format changes: no proto field, no object key, no IAM grant. Phase 2 of the
issue (new heartbeat fields) is out of scope and needs its own ADR.
Epic #5647.

Amends: none
Amended-by: ADR-5812

## Context

Nothing says which servers form a Ravel deployment. `/metrics` has
`ravel_maintain_workers_live`, a count that covers maintaining processes and
names none of them. To learn which process compacts a shard, an operator
lists `sys/maintain/workers/` in the bucket and recomputes the rendezvous
hash by hand.

The records needed for a first answer already exist:

- `sys/maintain/workers/<process_id>` holds a `WorkerHeartbeat` (ADR-0065,
  authenticated by ADR-3130): process id, start time, heartbeat time, MAC.
- `sys/query/workers/<process_id>` holds a `QueryWorkerRecord` (ADR-1918):
  process id, fragment endpoint, protocol version, heartbeat stamp, MAC.
- `sys/maintain/claims/compaction/<work_id>` holds a `CompactionClaim`
  (ADR-1029): owner, attempt, state, renewals, lease.
- `owner()` in `ravel-fleet` maps a unit `(tenant_hash, signal, shard)` to
  one member of a live set.

Reading the code against the issue found these constraints. Each one shapes a
decision below.

1. **There is no operator credential.** Every `TenantResolver` returns exactly
   one tenant and `Principal.tenant` is not optional. `POST
   /api/v1/admin/fold` accepts any tenant credential and acts for that tenant.
   ADR-0048 states that an admin authorization plane is its own decision.
2. **No process can read everything.** A gateway or query process refuses
   `--maintain-key-file` and its storage role has no grant on
   `sys/maintain/`. The maintain role may not LIST the claims prefix and may
   not GET a query worker record. Only the Admin role, which `ravel-cli`
   uses and a running server must never hold, reads all of `sys/*`.
3. **The live set in memory is a list of ids.** The heartbeat task publishes
   `Vec<Uuid>` on a `watch` channel. Heartbeat times, the time of the read and
   the rejected records are dropped. `live_set_read` returns ids and reapable
   keys; rejects go to a counter and a debug log.
4. **A record that looks old is never fetched.** A key whose LIST mtime is
   past the liveness window (180 s at defaults) is skipped without a GET, and
   the heartbeat tick deletes it past 360 s. A stopped process is therefore
   visible as stale for about three minutes, by key and mtime only, and its
   MAC is not checked in that time.
5. **A claim does not name its unit.** The key is a one-way hash of tenant,
   signal, shard and hour, and the payload carries none of them. Nothing
   deletes a claim, so the prefix holds completed and dead claims until a
   lifecycle rule ages them out. There is no read-only claim reader:
   `acquire` writes first. A claim owner may have no heartbeat (the
   background migrate id, `ravel-cli maintain`).
6. **There is no unit list in memory.** The maintenance loop lists `t/` once
   a cycle and reads each tenant's shard count from the store.
7. **`--mode all` without a key file signs with a random key made at start.**
   Its records verify under no key file, and it admits no sibling.
8. **A process has three unrelated ids** (maintain worker, query worker,
   on-demand folder) and no getter for its start time.

Three statements in the issue do not hold and are corrected here:

- "Started at" for a query worker is not available. `started_unix_ns` in
  `QueryWorkerRecord` is re-stamped on every heartbeat. Phase 1 reports it as
  the heartbeat time. A real start time is a Phase 2 field.
- The issue cites a two-server test from #5644. No such test is in the tree;
  #5644 is a manual load measurement. The pattern to follow is
  `services/ravel-server/tests/maintain_worker_registry_auth_e2e.rs`, which
  starts two maintaining servers on one store and recomputes ownership.
- "With different key files, each names the other's record as `bad_mac`" is
  also what two keyless `--mode all` processes see. The answer has to tell
  the two cases apart (decision 4).

## Decision

### 1. The route lives on its own listener and takes no credential

A new flag `--admin-listener <addr>`, unset by default, binds a plain HTTP
listener that serves `GET /api/v1/admin/cluster` and nothing else. The route
is not mounted on `--listen-http`, the mTLS listener or the health listener.
A request for it on any of those gets 404, whatever credential it carries.

Network placement is the access control, as it is for `/metrics` in practice.
The response names process ids, fragment endpoints and tenant hashes, so the
flag's help text and the deployment guide say to bind it to loopback or to an
address only operators reach, behind a network policy.

Startup refuses, before any listener binds, when `--admin-listener` equals
the address of another listener (`--listen-http`, `--listen-grpc`,
`--mtls-listener`, `--fragment-listener`, `--listen-health`). This follows
ADR-0050 decision 1, where a listener misconfiguration is a refusal and not a
warning. A non-loopback address is accepted, because a Kubernetes pod has to
bind one to be reached, and the server logs one line at start that names the
address and says the route takes no credential. (The check also covers
addresses that overlap without being equal: see the as-built amendment below.)

Every mode accepts the flag. What a process can answer depends on its mode
(decision 2).

### 2. The answer is made of sections, and each section says whether it is complete

The response is one JSON object with `"schema": 1` and these sections:

| Section | Content | Answered by |
|---|---|---|
| `responder` | maintain worker id, query worker id if any, mode, version, start time, uptime | every process |
| `maintain_workers` | each record: id, started at, last heartbeat, age, `live` or `stale`; rejects by key and reason; when the set was read; key source | a process that runs the maintenance loop |
| `query_workers` | each record: id, fragment endpoint, protocol version, last heartbeat, `live`, `drained` or `stale`; rejects by key and reason | a process with `--distributed-query` |
| `ownership` | units per worker, largest share over the mean; unit rows on request (decision 5) | a process that runs the maintenance loop |
| `claims` | compaction claims this process holds now: unit, hour, age, lease, renewals | a process that runs the maintenance loop |

(`schema` is now 2, and there is a sixth section, `gateways`: see the phase 2
amendment below.)

Each section has a `status`, one of three values:

- `ok`: the content comes from the latest read and that read succeeded.
- `degraded`: the latest read failed and an earlier one succeeded. The
  section keeps the content of the last good read, with the time of that
  read, and carries the `reason` and the error.
- `unavailable`: there is no content. The section carries a `reason`.

`reason` comes from a fixed list: `not_maintaining`,
`not_distributed_query`, `not_read_yet`, `store_error` (the command adds two:
see the as-built amendment below; the phase 2 amendment adds
`cycle_panicked` and `admin_role_only`). A section that could
not be read is present and marked. It is never an empty list that reads as
"none".

No IAM grant changes. A gateway answers `responder` only. The whole picture
from one place is the CLI's job (decision 6), because only the Admin role can
read every prefix.

`responder.id` is the maintain worker id (`WorkerSet.process_id`), which
every mode builds. The query worker id is a second field. `WorkerSet` gains a
getter for its start time.

### 3. The handler issues no store request

Each registry already has a task that reads it once per interval: the
maintain heartbeat task for `sys/maintain/workers/`, and the query worker
heartbeat loop in `distrib.rs` for `sys/query/workers/`. Each now publishes
what it read, and the handler serves a `ClusterSnapshot` assembled from those
parts with the age of each. A `--mode query` process has only the second
task, a `--mode maintain` process only the first.

```mermaid
flowchart LR
  subgraph trusted["Operator network"]
    OP[operator or scraper]
    CLI["ravel-cli cluster status<br/>Admin storage role"]
  end
  subgraph public["Public network"]
    T[tenant client]
  end
  subgraph proc["ravel-server process"]
    PUB["--listen-http<br/>tenant credential"]
    ADM["--admin-listener<br/>no credential, no store request"]
    HB["maintain heartbeat task and<br/>query worker heartbeat loop<br/>one read per interval each"]
    ML[maintenance loop]
    SNAP[(ClusterSnapshot<br/>in memory)]
  end
  S3[("bucket<br/>sys/maintain/workers/<br/>sys/query/workers/<br/>sys/maintain/claims/compaction/")]
  T -->|"/api/v1/admin/cluster: 404"| PUB
  OP -->|GET /api/v1/admin/cluster| ADM
  ADM -->|read| SNAP
  HB -->|"records, rejects, read time"| SNAP
  ML -->|"last unit enumeration, held claims"| SNAP
  HB -->|"LIST + GET, role-scoped"| S3
  CLI -->|"LIST + GET, read only"| S3
```

(No `ClusterSnapshot` type was built: see the as-built amendment below.)

`ravel-fleet` gains a detail read for each registry that returns what the
existing read computes and throws away: the verified records, the keys
skipped as stale by mtime, and each reject with its key and reason.
`live_set_read` and `QueryWorkers::live_set` become wrappers over it, so a
tick issues the same LIST and GET requests as today and the reject counters
count each record once per tick, as today. Scrub keeps its own read.

A maintain record is reported as:

- `live`: MAC verified and stamp inside the window.
- `stale` with `"verified": true`: MAC verified and stamp outside the window
  (the `stale_stamp` reason). The entry carries the record's own times. This
  is the only stale form on a backend that reports no mtime, where the mtime
  skip is off.
- `stale` with `"verified": false`: skipped by LIST mtime without a GET. The
  entry carries the id from the key and the mtime.
- rejected: listed under `rejects` with key and reason (`bad_mac`,
  `missing_mac`, `malformed`, `oversize`).

`stale_stamp` still counts in `ravel_maintain_worker_record_rejects_total`
as today. A stale entry leaves the answer when its key is reaped. (A maintain
record can now be `drained` too: see the phase 2 amendment below.)

A query worker record has the same states, plus `drained` for a record that
carries the drained stamp: a worker that stopped on purpose. A query worker
that crashed is `stale`, verified or not by the same two rules, until the
maintain role reaps its key. `drained` is read from the record, so it is
reported only while the key's LIST mtime is inside the liveness window. After
that the key is skipped without a GET and a drained worker shows as `stale`
and unverified, like a crashed one, until it is reaped.

The snapshot also carries the time of the last successful read, the last
error if the latest read failed, and whether the set in use is the process
alone because no read has succeeded yet.

### 4. `bad_mac` gets a plain message that names the cause

`maintain_workers.key_source` is `file` or `ephemeral`. When there is at
least one `bad_mac` reject the section carries a `hint`:

- `ephemeral`: this process was started without `--maintain-key-file`. It
  signs with a key made at start, admits no other process, and compacts every
  unit itself.
- `file`: a record is signed under a key this process does not hold. The
  process that wrote it has a different key file or none. Each side leaves
  the other out of its live set, so both sides maintain the same units.

### 5. Ownership comes from the loop's last enumeration

At the end of each discovery cycle the maintenance loop publishes the units
it enumerated: tenant hash, signal, shard count. The handler runs `owner()`
over them with the snapshot's live set, in memory.

A cycle can fail to enumerate part of the deployment: the loop skips a
tenant and signal whose shard count it could not read (one of several causes:
see the as-built amendment below). The published
enumeration therefore carries the (tenant, signal) pairs the cycle left out,
and `ownership` carries `"complete": false` with the number of those pairs
and of the tenants they belong to when there is at least one. The unit counts
and the skew then cover the enumerated units only, and the section says so.

A cycle whose `t/` listing failed publishes no enumeration, only the failure.
The section is then `degraded` on the previous cycle's enumeration, or
`unavailable` with `store_error` when there is none. `not_read_yet` means no
cycle has finished since the process started. (A cycle that panics is
reported in the same way with its own reason: see the phase 2 amendment
below.)

The default answer holds per-worker unit counts and the largest share over
the mean. Unit rows are returned only for `?tenant_hash=<32 hex>`, so one
tenant's rows are at most three signals times its shard count. The parameter
is the hash and not the tenant id, because the maintenance loop knows tenants
only as the hashes it lists under `t/`, and the route must not depend on a
`--mode maintain` process holding the tenant hash key. `ravel-cli cluster
status --tenant <id>` prints the hash. A signal the cycle left out for that
tenant is returned as a row marked `not_enumerated` with no owner. A hash the
last enumeration neither held nor left out gets an empty row list marked
`unknown_tenant`, not an error. There is
no all-units mode in Phase 1.

`ownership` names the cycle its enumeration came from and its age. It covers
the `(tenant, signal, shard)` units of the discovery loop, and the section
says so in a `scope` field. The query-audit shard, the alerts shard, the
query-worker reap key and the compat late-write keys are owned the same way
and are not listed.

### 6. Claims: a server lists its own, the CLI lists the prefix

A server knows the unit and hour of every claim it holds while it holds it,
but today that knowledge is local to each `ClaimGuard`. This ADR adds a
shared table of held claims, owned by the maintenance state in
`ravel-server` and handed to each guard: a guard adds its entry when it
acquires, updates it on renewal and removes it when it completes, is stolen
from or is dropped. `claims` lists that table at no store cost. The server
does not list the prefix: the maintain role has no LIST there and the listing
cannot name units.

`ravel-fleet` gains a read-only claim listing (LIST, then one GET per key
whose mtime is inside the 24 h lease cap) used by the CLI alone. It reports
owner, state, age, lease, renewals and whether the lease has run out. A claim
is named when its work id matches one recomputed for `--tenant <id>` over
that tenant's signals, shards and the last `--claim-hours` hours (default
72). Any other claim is shown with its work id as `unidentified`. None is
dropped. Completed claims of the last 24 h are fetched too, so the listing
has two caps, one on LIST pages and one on GETs, and says `truncated` with
the count of keys it did not fetch when it reaches either. (The count can be a
lower bound, and claims past the lease cap are left out: see the as-built
amendment below.)

### 7. `ravel-cli cluster status` reads the bucket and writes nothing

- It uses the detail reads of decision 3 through an entry point that takes no
  `WorkerSet`, so the CLI does not count itself, writes no heartbeat and
  reaps nothing. It is classified as a read in `command_is_write`.
- It takes `--maintain-key-file` and `--fragment-key-file`. The key file
  parser moves from `ravel-server` config to `ravel-fleet` so both binaries
  share one. Without a key a record is decoded and shown as `unverified`,
  never as `bad_mac`. With a key, a deployment of one keyless `--mode all`
  server shows that server's record as `bad_mac`, and the text output adds
  that a server started without a key file produces this.
- Liveness is judged against the CLI host's clock. The output prints that
  time and the window.
- Ownership is computed for `--tenant <id>` only, from the members that
  verified, and is marked as computed from unverified members when no key was
  given.
- `--json` emits the same section shape as the route, with the same
  `status` and `reason` fields. A prefix the credential cannot read is
  `unavailable` with `store_error`.
- With `--store` unset it refuses instead of reporting an empty in-memory
  store.
- The sections it cannot answer carry their own reasons: see the as-built
  amendment below.
- It reads the gateway process records too, and verifies them with the key of
  `--tenant-hash-key-file`: see the phase 2 amendment below.

### 8. Store requests, pre-registered

| Caller | Requests |
|---|---|
| `GET /api/v1/admin/cluster`, any mode, any query string | 0 |
| maintain heartbeat tick | unchanged: LIST pages of `sys/maintain/workers/`, one range GET per sibling with a fresh mtime |
| query worker heartbeat tick | unchanged: LIST pages of `sys/query/workers/`, one range GET per sibling with a fresh mtime |
| `cluster status`, workers | LIST pages of each registry prefix, one range GET per key with a fresh mtime, the caller's own key not excepted |
| `cluster status`, claims | LIST pages up to the page cap, one GET per key with mtime inside 24 h up to the GET cap |
| `cluster status --tenant` | plus that tenant's shard count reads |

Tests pin each row as an exact count on a recording store. (The command's
workers row now covers a third prefix: see the phase 2 amendment below.)

## Rejected alternatives

- **An operator credential on the public listener.** It needs a principal
  with no tenant, a way to mint and rotate it, and a rule for every existing
  route that assumes a tenant. ADR-0048 already ruled that this is its own
  decision. Taking it here would put an authorization design under a status
  endpoint.
- **A capability word on a tenant token, as `agents_admin` is.** The token
  would still belong to a tenant, so a cross-tenant answer would hang off one
  tenant's credential, and the durable `sys/auth` map could grant it to any
  tenant token.
- **A tenant-scoped view on the public listener beside the operator view.**
  It would show a tenant the ids and count of the servers that maintain it.
  No tenant need for that is stated, and it doubles the surface to test.
- **Unauthenticated on `--listen-http`, as `/metrics` is.** `/metrics`
  exposes counts. This exposes process ids, internal endpoints and tenant
  hashes on the address tenants reach.
- **Mounting on `--listen-health`.** That listener runs on its own thread to
  stay up when the runtime is stalled and serves probe routes only. Kubelets
  and load balancers reach it.
- **Reading the registry in the handler.** Each call would cost a LIST and a
  GET per member, and each call would add to
  `ravel_maintain_worker_record_rejects_total`, so the counter would measure
  how often someone looked.
- **Widening the storage roles so any server can answer everything.** It
  amends ADR-0055 and gives every gateway read access to maintenance records
  to serve a view the CLI already gives under the Admin role.
- **Listing the claims prefix from the server.** The maintain role cannot
  LIST it, nothing deletes claims so the listing grows without bound, and the
  result cannot name a unit.
- **All unit rows in one answer.** Tenants times signals times shards has no
  bound. Counts and skew answer "is the work even", and one tenant's rows
  answer "who compacts this".
- **Adding version, mode and address to `WorkerHeartbeat` now.** Readers
  accept `format_version` 2 exactly and the MAC covers a fixed field list.
  That is Phase 2 and a format-change ADR.

## Consequences

- An operator gets membership, rejects with reasons, ownership and running
  claims from one request to a maintaining process, at no store cost, and the
  whole deployment from the CLI with no server up.
- A deployment has one more address to place. Left unset, nothing changes.
- Anyone who can reach the admin listener can read the view. This is stated
  in the flag help, the deployment guide and the trust-boundary section of
  `docs/architecture.md`.
- The view is as old as the last heartbeat tick (60 s at defaults) and the
  last discovery cycle. Every section carries its age. (An `unavailable`
  section has none: see the as-built amendment below.)
- Two processes agree on owners only when their live sets agree. The route
  reports each process's own view; comparing two answers is how a split is
  seen.
- A stale record is shown only until its key is reaped, and unverified when
  it was skipped by mtime. At the default interval a maintaining process
  stopped for more than six minutes is absent, not stale.
- Gateways appear nowhere: they write no record. That stays a Phase 2 gap
  and the guide says so. (No longer true: see the phase 2 amendment below.)
- The `watch` channel of ids becomes a channel of snapshots; fold, compat
  maintain and the discovery loop read the id list from it.
- `ravel-fleet` gains three read-only entry points and the key file parser.
  `ravel-cli` gains two key file flags. `ClaimGuard` gains a handle to the
  held-claims table.
- Docs updated with the code: `docs/reference/http-api.md`,
  `docs/reference/ravel-server-flags.md`,
  `docs/reference/ravel-cli-flags.md`, `docs/guides/observability.md`,
  `docs/guides/operations/maintenance.md`,
  `docs/guides/operations/deployment.md`,
  `docs/guides/operations/configuration.md`, `docs/guides/kubernetes.md`,
  `docs/guides/operations/troubleshooting.md`, `docs/architecture.md`.

## Amendment (2026-12-29): the as-built amendment, what the route does and what the command adds

<!-- amendment-applies: sections="1. The route lives on its own listener and takes no credential|2. The answer is made of sections, and each section says whether it is complete|3. The handler issues no store request|5. Ownership comes from the loop's last enumeration|6. Claims: a server lists its own, the CLI lists the prefix|7. `ravel-cli cluster status` reads the bucket and writes nothing|Consequences" pointer="as-built amendment" -->

This is the as-built amendment. The route, its listener and the read-only
readers in `ravel-fleet` are built (#5651), and so is `ravel-cli cluster
status` (#5652). The decisions stand. These points correct or complete their text.

- **Decision 1.** Startup refuses an `--admin-listener` that has the same
  non-zero port as another listener when the two IP addresses are equal, or
  when they are of one address family and either is the unspecified address,
  such as `0.0.0.0:9000` beside `127.0.0.1:9000` (#5673; as first built, the
  check was for an equal address only). Port 0 on either side is not refused.
  An IPv4 address beside an IPv6 address on one port is left to the bind. The
  check compares configured addresses, so it also refuses an overlap with a
  listener that the process's mode does not bind.
- **Decision 2.** The command has no server to describe and no unit list of
  its own, so it adds two reasons to the fixed list. Its `responder` is
  `unavailable` with reason `no_server`. Its `ownership` is `unavailable` with
  reason `needs_tenant` when no `--tenant` is given. The route returns neither.
- **Decision 3.** There is no `ClusterSnapshot` value. Each loop publishes its
  own part, and the handler assembles the answer from those parts on each
  request. A process lists itself without reading its own key: its row carries
  the time of the read as its heartbeat, so it is `live` even while its
  heartbeat writes fail.
- **Decision 5.** A cycle leaves a (tenant, signal) pair out for any of these
  causes:
  - The refresh of the tenant's legal holds failed. The cycle skips the
    tenant, so all three signals are left out.
  - The check of the pair's durable shard count failed. Either the
    provisioning record could not be read or written, or was read and refused,
    or there is no record and either the listing of the shard directories
    failed or the bucket holds a shard index at or above `--shards`.
  - The history of the pair's shard-count generations could not be read.

  The shard count of a pair that is not left out is the largest one in that
  history. A tenant that the process does not maintain is not a left-out pair:
  it is not counted, and asking for it returns `unknown_tenant`. A cycle that
  panics publishes nothing, so the section keeps the enumeration it had.
- **Decision 6, the server.** The table holds every bucket claim the process
  takes: compactions, erasure rewrites and background migrations. A row also
  carries the work id and the attempt id. It carries no owner id, because the
  background migrate claims under an id of its own and the table does not say
  which of the two holds a claim.
- **Decision 6, the listing.** Two fields say what is missing. `not_fetched`
  counts the claims inside the 24 h lease cap that the GET cap left unread. It
  is exact for the pages that were listed. `list_incomplete` says that the
  listing stopped at the page cap, and `not_fetched` is then a lower bound.
  `truncated` is true when either applies. A claim whose modification time is
  past the lease cap is left out without a GET and is not a truncation. The
  same holds for a key that names no work id. The command (#5652) adds three
  counts for those: `past_lease_cap`, `foreign_keys`, and `vanished` for a
  claim deleted between the LIST and its GET. Each is omitted when zero.
- **Decision 8, the command with `--tenant`.** Beyond the shard count reads,
  the binary reads `sys/tenancy` first, and the command lists the tenant's
  prefix once when none of its provisioning records exists, to tell a tenant
  without data from one whose signals have no recorded shard count.
- **Consequences.** An `ok` or `degraded` section carries `age_ns`. An
  `unavailable` section has no content and so no age.

## Amendment (2027-01-01): the phase 2 amendment (ADR-5812, issues #5838 to #5843)

<!-- amendment-applies: sections="2. The answer is made of sections, and each section says whether it is complete|3. The handler issues no store request|5. Ownership comes from the loop's last enumeration|7. `ravel-cli cluster status` reads the bucket and writes nothing|8. Store requests, pre-registered|Consequences" pointer="phase 2 amendment" -->

This is the phase 2 amendment. ADR-5812 adds fields to the records that the
status reads, and a record for gateway processes. The route still takes no
credential and still issues no store request.

- **Decision 2.** `schema` is 2. A sixth section, `gateways`, lists the
  records of processes that serve ingest and run no maintenance loop. The
  fixed list of reasons gains `cycle_panicked` and `admin_role_only`. The route
  returns `gateways` as `unavailable` with `admin_role_only` in every mode:
  of the shipped storage roles only Admin may read those records. The command
  fills it. A process still answers `responder` in every mode, and `responder`
  gains `advertised_address`.
- **Decision 3.** A maintain record can be `drained`, as a query worker record
  can: the worker stopped on purpose and is in no live set. Its row has no
  heartbeat time and no age. A worker row also carries `version` and `mode`,
  and a maintain row `advertised_address`, out of an information block in the
  record. A block that the reader refuses leaves those fields out, sets
  `info_rejected` and changes nothing else in the row. The process start of a
  query worker, which this ADR's Context calls unavailable, comes from the same
  block.
- **Decision 5.** A discovery cycle that panics is published as a failure with
  the reason `cycle_panicked`. The section is then `degraded` on the last
  enumeration, or `unavailable` when there is none. This replaces the last
  sentence of the as-built amendment's point on decision 5.
- **Decision 7.** The command also reads `sys/gateway/workers/`, and verifies
  those records with the deployment key of its top-level
  `--tenant-hash-key-file`. It reads that flag without `--tenant` too. Without
  the key a gateway row is `"verified": false`. A row can be unverified with the
  key as well: when the information block does not decode or has another
  version, the record's MAC may not be checkable. The row then has
  `info_rejected`, which ADR-5812 decision 7 does not list for gateways.
- **Decision 8.** The workers row of the command covers three prefixes:
  `sys/gateway/workers/` costs its LIST pages and one range GET per key with a
  fresh mtime. The two heartbeat ticks and the route are unchanged.
- **Consequences.** A gateway process is visible to the command, and not to the
  route of any other process. A process with `--mode query` and without
  `--distributed-query` still writes no record and appears nowhere.
