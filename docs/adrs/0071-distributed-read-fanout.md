# ADR-0071: Distributed read fan-out and cross-cluster federation

Status: Accepted

Amends: none
Amended-by: ADR-0096, ADR-0103, ADR-1295, ADR-1689, ADR-4802

Amended by ADR-0096: per-sample dedup provenance columns on `Run` and
`HistogramRun`, typed histogram records, and a `PROTOCOL_VERSION` bump to
carry both over the distributed and federated fan-out paths.

Amended by ADR-1295: each `--remote-cluster` credential is keyed by the one
local tenant it belongs to and `Federation::fetch` selects remotes by the
caller's tenant before dispatch, so the one-credential-per-process model
described below is one credential per local tenant.

Amended by ADR-1689: the dedicated fragment listener also serves Flight SQL
slice `DoGet`, the SQL slice ticket is the capability under its own key file,
`PROTOCOL_VERSION` moves to 5, and the `Combined` listener role is removed one
release after the operator renders the dedicated listener.

## Context

Ravel's compute is stateless and disposable over an S3 source of truth. A
query executes entirely inside one process: `Catalog::resolve` pins one
immutable snapshot, a bounded fan-out fetches and decodes segments
(`fetch_concurrency`, per-fetcher GET semaphores), a lazy k-way merge dedups
under one total order, and evaluation runs materialized and sequential
(PromQL) or single-partitioned (SQL, where every DataFusion repartition knob
is deliberately off so aggregation order is bit-stable). Budgets, deadline,
accounting, and tracing are per query and explicitly threaded.

Consequences of the single-process shape:

- One node's NIC, CPU, and memory bound the largest serviceable query, even
  though the data layer imposes no such bound: any process can read any
  segment.
- There is no way to query data held by an independent Ravel deployment
  (different bucket, different trust domain) through one surface.

Everything a distributed plan needs already exists as durable metadata:
segment keys embed the ingest shard, commit records and snapshot entries
carry event-time bounds, sample/series counts, and object sizes, and the
provisioning record gives the shard domain per hour. All cross-process
coordination in the codebase today is object-store mediated (admission
reconciliation, maintain ownership by rendezvous hashing over heartbeat
keys, one CAS lease); no peer RPC exists yet.

## Decision

Two capabilities, one invariant: distribution changes where bytes are
fetched and decoded, never what the query computes.

**Intra-cluster fan-out.** The query node that receives a request is the
coordinator for that query, a per-query role, not a process type. It
resolves one pinned snapshot exactly as today, partitions the snapshot's
segment set by ingest shard into slices, and dispatches each slice to a peer
query node over an internal gRPC surface: Arrow Flight for the SQL lane
(extending `FlightInfo` to N endpoints whose tickets each carry a slice),
a protobuf `SeriesFetch` service for the PromQL lane (Arrow stays isolated
to the crates that already use it). Workers execute the existing fetch path
over only the listed segments: suffix-GET footers, verify identity, prune by
matchers, fetch and decode selected pages, apply erasure predicates,
pre-merge per slice, and stream series runs back with f64 values as raw bit
patterns. (A metrics SQL slice applies no matcher and no time bound; see the
SQL slice amendment below.) The coordinator k-way merges all slices under the existing total
order and then runs the unchanged PromQL evaluator or the unchanged
single-partition SQL aggregation. Aggregation and evaluation do not move in
v1; results are byte-identical to local execution, and a differential test
enforces that property for arbitrary partitions. This lane is metrics only;
the log and span fan-out amendment below extends it to Logs, Alerts, Audit,
and Spans.

Dispatch is cost-gated: the existing pre-execution estimate decides local
versus distributed, so a cheap query runs today's path untouched. Worker
membership is a heartbeat key per process (`sys/query/workers/<id>`, same
shape as maintain heartbeats) with rendezvous hashing of
`(tenant_hash, signal, shard)` over the live set; no leader, no assignment
object, no new durable state. Rendezvous affinity also makes the per-process
content-addressed read caches behave as one aggregate cache with no
invalidation protocol, because segments are immutable.

**Cross-cluster federation.** The same fetch RPC in a second mode: instead
of segment references, the request carries matchers, a time window, and
budgets, and the remote cluster resolves its own snapshot and enforces its
own admission, limits, tenancy scheme, and erasure. Segment references and
S3 credentials never cross a trust boundary. The coordinator authenticates
to each remote with a per-remote operator-configured credential (a normal
tenant credential of that remote); client credentials are never forwarded.
Remote failures fail the query by default; a per-remote `skip_unavailable`
opt-in (consent-gated by the amendment below) returns partial results marked
in the response `warnings` plus a `partial` stats block naming the skipped
clusters. Intra-cluster execution never returns partial results.

## Architecture

```mermaid
flowchart TB
    C[Client] --> N["Coordinator (any query node)\nauth, admission, plan,\nCatalog::resolve -> ONE pinned snapshot\ncost gate: cheap query -> fully local"]
    N -->|"slice: shards {0,3}"| W1["Worker A\nexisting SegmentFetcher path\nover listed segments only"]
    N -->|"slice: shards {1}"| W2[Worker B]
    N -->|"slice: shards {2}"| W3[Worker C]
    W1 --> S3[(S3 bucket\nimmutable segments, commits,\nsnapshot HEAD/parts, sys/gc,\nsys/query/workers heartbeats)]
    W2 --> S3
    W3 --> S3
    W1 -->|series runs + accounting| M["Coordinator merge\nsame k-way merge, same total order\nthen unchanged evaluator /\nsingle-partition aggregation"]
    W2 -->|series runs| M
    W3 -->|series runs| M
    M --> C
    N -.->|"Resolve mode: matchers + window\n(no segment refs, no S3 creds)"| R["Remote Ravel cluster\nresolves own snapshot,\nown admission/limits/erasure"]
    R -.->|series runs| M
```

Slice atomicity: a slice contributes to the merge only after its terminal
summary frame arrives; partial frames from a failed attempt are discarded
whole. That rule makes re-dispatch safe with no dedup bookkeeping.

Protocol (new `proto/ravel/queryfrag.proto`, versioned from day 1,
reject-unknown like commit tokens): request carries protocol version, query
id, tenant hash, signal, scope (pinned segment identities, reconstructed and
verified by the worker per the reconstruct-don't-trust rule, or resolve-mode
matchers), matchers, padded window, the query's budgets (the whole budget,
not a per-slice share; see the budget amendment below), absolute deadline,
erasure predicates, and trace context. Response streams per-series frames
(labels once, then per-run timestamp deltas and value bits, preserving NaN
payloads, -0.0, and the staleness marker) and ends with a summary frame
carrying the worker's accounting snapshot and typed status. This is a
transient wire contract between processes, not a persistent format; no
stored byte changes. The response oneof gained log-record and span frames
under the log and span fan-out amendment below.

How a worker turns a pinned segment identity into the segment it reads is
decided by the pinned-record amendment below (issue #1721): it reads that
segment's own commit, compaction, or rewrite record, not its catalog.

## Failure semantics

- Worker unreachable or mid-stream loss: re-dispatch the slice to the next
  rendezvous worker once, then run the slice on the coordinator, then fail
  typed. Never partial.
- `SnapshotInvalidated` from any worker: one coordinator re-resolve and full
  re-dispatch, mirroring the existing single-retry rule; a second occurrence
  fails.
- `Corrupt`: fail immediately, no retry, matching local semantics.
- Budget trip on a slice or on the merged total: the same typed errors the
  local path produces, never a transport error. A worker's own refusal is
  parsed back into its typed form by the coordinator, so it renders as the
  same 422 a local budget trip does (the budget amendment below re-decided
  what a slice is allowed to scan and made that parse typed).
- Deadline: the coordinator deadline (already bounded by `sys/gc`
  `max_query_duration`, which keeps every worker inside the GC protection
  horizon) cancels the fan-out; stream teardown reaches workers and the
  existing drop-based cancellation frees GETs and permits.
- Protocol version mismatch (rolling deploy): silent fallback to fully local
  execution, never an error. A worker that answers `Unsupported` for a
  signal it does not serve falls back the same way, which is the skew
  mechanism the log and span fan-out amendment below relies on.
- Fragment admission runs under a separate internal workload class with its
  own cap, so a coordinator holding a client-query permit can never deadlock
  waiting on fragments that need the same permit pool.
- Remote cluster down or slow: fail by default; with `skip_unavailable`,
  continue and mark, never silently.
- Bad pinned record (the pinned-record amendment below): a pinned segment's
  own record is missing, unreadable, fails verification, or disagrees with
  the identity the coordinator shipped. The worker fails the slice
  `Unsupported` and the coordinator runs the whole query locally. A retryable
  store error on that record's GET is `Unavailable` instead, and takes the
  worker-unreachable path above for that one slice.

## Security

```mermaid
flowchart LR
    subgraph clientzone [Client trust domain]
        CL[Client credential]
    end
    subgraph clusterA [Cluster A trust domain]
        CO[Coordinator]
        WK[Workers]
        SA[(S3 A)]
    end
    subgraph clusterB [Cluster B trust domain]
        RB[Remote API]
        SB[(S3 B)]
    end
    CL -->|tenant auth, full resolver chain| CO
    CO -->|internal fragment credential\nadds no privilege over S3 creds| WK
    WK --> SA
    CO -->|per-remote configured credential\nclient credential NEVER forwarded| RB
    RB --> SB
```

The fragment surface accepts only a cluster-internal credential
(operator-provisioned, distributed like S3 credentials) and refuses external
identities; it conveys no privilege a process holding the bucket's S3
credentials lacks.

> **Superseded in part** for `Pinned` fetches by the amendment below
> ("Dedicated fragment listener and per-tenant fragment capabilities"):
> the shared-listener, shared-token design this section describes is the
> defect finding F-1 identified. `Resolve` (federation)
> authorization is unchanged. Remote endpoints come only from operator config, never
from query text. Remote responses are size- and shape-validated data; a
remote cannot escalate through the coordinator.

**Implementation note: the two credential models are one wire
type with two trust boundaries.** The `FetchRequest` carries a `Scope`. A
`Pinned` fetch is an intra-cluster slice: the worker trusts the coordinator
and uses the already-resolved `tenant_hash` on the wire directly. A
`Resolve` fetch is cross-cluster federation: the remote treats the presented
credential as an ordinary tenant credential, resolves the tenant from its
own `TenantResolver`, and overwrites (never reads) the wire `tenant_hash`,
so a federated request reaches exactly the tenants that credential
authorizes there. A remote rejects the intra-cluster fragment token
outright — it is a slice credential, never a federation credential. This
distinction is a security invariant: collapsing the two would let a
coordinator name any tenant on a remote it holds one credential for.

Partial coverage (a soft-timed-out or skipped remote, or a remote that
answers `Unsupported` for the whole request, such as one on an older
`PROTOCOL_VERSION`) is never silent. The query stats carry
`partial: true` (consent-gated by the amendment below) and one warning per
degraded remote, merged into the Prometheus JSON envelope. Warnings name only
the operator-facing cluster name; remote IP:port and errno are redacted, and
`RemoteClusterConfig`'s `Debug` redacts the configured credential.

## Performance

Fetch and decode scale near-linearly in workers until coordinator-side
evaluation or final aggregation dominates; that ceiling is explicit and is
what a future aggregation-pushdown ADR would move. Network bytes to the
coordinator are matcher-pruned, window-clipped decoded samples, bounded by
the existing per-selector budgets; total S3 request count is identical to
local execution (as of ADR-0096 a native-histogram or run-merged scalar query
is served over the wire rather than falling back, so it no longer double-fetches;
a version-skew fallback still pays both, with both folded into its reported
cost), and instantaneous rate is capped by
`max_parallel_slices` times the per-worker GET semaphore. (A metrics SQL
slice's bytes are neither matcher-pruned nor window-clipped; see the SQL slice
amendment below.) Initial gate
thresholds (distribute above 256 MiB estimated store bytes or 64 segments)
are set from the crossover benchmark before defaults freeze, and every later
optimization (straggler hedging, slice rebalancing, limit hints) requires a
benchmark demonstrating its value.

The request-count sentence above predates the workers' own record reads: the
pinned-record amendment below states what those add, which GET semaphore they
run under, and how they are charged.

## Operational model

Off by default. Enabled per query node with `--distributed-query` plus a
fragment credential file; remotes with repeatable `--remote-cluster`
config. Workers self-register by heartbeat and drain by staleness. New
`ravel_distrib_*` metrics (slices dispatched, re-dispatched, failed,
fragment admissions, bytes streamed) and a `stats.fragments[]` block in the
query stats JSON, with per-slice tracing spans nested under the existing
phase spans. (Those nested spans do not exist on either lane; see the SQL
slice amendment below.)

## Rejected alternatives

1. Workers resolve their own snapshots intra-cluster. N catalog resolves per
   query and N potentially different pinned snapshots; breaks
   single-snapshot isolation and multiplies LIST/HEAD cost. The coordinator
   resolves once and ships explicit segment lists, which immutability keeps
   valid for the whole horizon-protected lifetime.
2. Shipping raw page bytes to the coordinator. Moves more bytes than local
   execution fetches, and adds a hop; the entire benefit of fan-out is that
   pruning and decoding happen next to the extra NICs.
3. Aggregation pushdown in v1. The SQL engine deliberately forces
   single-partition aggregation because parallel float accumulation is not
   bit-stable, and that ban's reasoning applies unchanged to distributed
   partials. Order-insensitive operators (count, min, max, group) are a
   future, separately-decided step; sum/avg/stddev need a float-tolerance
   ADR first.
4. Coordinator reads a remote cluster's S3 directly. Requires
   cross-trust-domain S3 credentials and bypasses the remote's admission,
   tenancy hashing, and erasure filtering. The remote's API is the boundary.
5. A consensus service, shard manager, or metadata database. Nothing here
   needs agreement: slices are derived deterministically from one snapshot,
   membership is heartbeat-plus-rendezvous (a pattern already live in
   maintain), and S3 CAS covers the rest.
6. A replica concept at the query layer. S3 is the replica; any worker can
   serve any slice, so failover is re-dispatch, not replica selection.
7. Probabilistic sketches for distributed aggregation. Exactness is standing
   policy (ADR-0020, ADR-0049, ADR-0051 all reject sketches); nothing in
   this design depends on them.
8. A per-query dedicated coordinator service or scheduler tier. Any query
   node coordinates the queries it receives; a tier would add a hop and a
   failure domain without removing any work.

## Consequences

- A new internal RPC surface exists and must be operated (credential
  rotation, version-skew awareness during deploys); version fallback keeps
  skew safe.
- The coordinator remains the ceiling for high-cardinality final
  aggregation until a future pushdown ADR.
- One new crate (`ravel-fleet`) holds the heartbeat live-set and rendezvous
  logic extracted from `ravel-maintain`, which loses its private copy.
- The differential invariant (distributed equals local, bit for bit)
  becomes part of the test surface and gates every future optimization.
- No storage format, catalog format, key layout, ingest path, or GC rule
  changes. Frozen contracts are untouched; the new proto file is a
  versioned transient wire contract.

## Future extensions

Order-insensitive aggregation pushdown; a float-tolerance ADR unlocking
sum/avg pushdown; straggler hedging; segment-granular rebalancing of
oversized shards; SQL-lane federation; snapshot-handle pagination (ticket
TTL is already bounded by `protection_horizon - grace`, so the mechanism
exists).

## Amendment: dedicated fragment listener and per-tenant fragment capabilities

<!-- amendment-applies: sections="Security" pointer="Dedicated fragment listener and per-tenant fragment capabilities" -->

Finding F-1 (risk R7, P2). The Security section above made two
claims that the adversarial review showed compose into a fleet-wide
cross-tenant read credential. This ADR said:

> The fragment surface accepts only a cluster-internal credential
> (operator-provisioned, distributed like S3 credentials) and refuses
> external identities; it conveys no privilege a process holding the
> bucket's S3 credentials lacks.

and, in the implementation note:

> A `Pinned` fetch is an intra-cluster slice: the worker trusts the
> coordinator and uses the already-resolved `tenant_hash` on the wire
> directly.

As shipped, the `SeriesFetch` service registers on the same gRPC listener
as the public OTLP and Flight SQL surfaces
(`services/ravel-server/src/lib.rs`, gRPC server assembly), so the fragment
surface is reachable on the public gRPC port. Its credential is one shared
bearer token (`services/ravel-server/src/distrib.rs`). Any holder of that
token who can reach that port can set any `tenant_hash` in a `Pinned`
`FetchRequest` and a worker will execute it: one leaked token grants read
access to every tenant.

The "no privilege beyond S3 credentials" claim is true of a compromised
*process* but was silently extended to the *token*, and the token's exposure
surface is much wider: it travels on every fragment request, in cleartext
gRPC metadata, on a public port, and sits in operator config on every query
node. The review's exit criterion, verbatim: "Fragment surface moved to a
genuinely separate listener with TLS and per-tenant (not master) fragment
authorization." This amendment decides how.

### 1. A dedicated fragment listener, terminating TLS in-process

`Pinned` fragment fetches move to a dedicated listener
(`--fragment-listener <addr>`, a fourth listener alongside HTTP, public
gRPC, and the mTLS client listener). The public gRPC listener no longer
registers any `Pinned`-serving fragment surface; the dedicated listener
serves `Pinned` only and rejects `Resolve` outright. Startup refuses a
`--fragment-listener` address equal to any other listener's, the same
misconfiguration refusal ADR-0050 section 1 applies to the mTLS listener:
"genuinely separate" must hold by construction, not by operator care. Federation is
unchanged: `Resolve` requests keep arriving on the public surface with
ordinary tenant credentials of the serving cluster, exactly as the
implementation note above already requires.

The dedicated listener terminates TLS in-process. This is Ravel's first
in-process TLS termination, and that is a deliberate departure worth
stating plainly: ADR-0050 established that Ravel terminates no TLS and
delegates client mTLS to an external proxy. That decision stands, because
it governs something else. ADR-0050's rejected alternative 2 declined to
parse *client certificate identity* in-process ("a second, weaker parser
of certificate identity"); here no identity is ever parsed from a
certificate. TLS on the fragment listener provides channel
confidentiality and integrity (capabilities travel on it) and server
authenticity (a coordinator knows it dialed a real cluster worker, not an
interceptor that could harvest capabilities); authorization is carried by
the capability, never the certificate. And the proxy delegation has no
analog on a worker-to-worker hop: requiring a TLS side-car in front of
every worker would hand the isolation invariant back to deployment
hygiene, which is exactly what ADR-0050 section 1 exists to avoid
("by construction, not by proxy hygiene").

Mechanism: tonic 0.14's rustls-based TLS support (the `tls-aws-lc`
feature), i.e. rustls 0.23 on the aws-lc-rs backend. Both are already in
the workspace dependency graph (rustls via `reqwest`/`hyper-rustls` under
`ravel-object-store`, and via kube's `rustls-tls`; aws-lc-rs under
`jsonwebtoken`). No new TLS stack enters the tree; this turns on a feature
of a dependency we already ship.

Certificate provisioning: operator-provided PEM files
(`--fragment-tls-cert`, `--fragment-tls-key`, and `--fragment-tls-ca` for
the coordinator's client side), minted outside Ravel. Ravel never
generates certificates or keys, matching the ADR-0055/0072 stance that
Ravel expresses externally minted credentials and mints nothing. On
Kubernetes the operator wires a Secret (cert-manager-issued or
hand-provisioned) into these paths; elsewhere the operator runs a
cluster-internal CA by hand. Coordinators verify workers against the
pinned CA with one fixed expected server name (`ravel-fragment`,
carried as a dNSName SAN in every worker certificate): the CA is
dedicated to this surface, so any certificate it signed means "a fragment
worker of this cluster", and per-process certificate identity is
deliberately not required (the capability, not the certificate, is the
authorization). Certificates are read at startup; rotation is a rolling
restart, which cluster-internal CA lifetimes make an operator-scheduled
event. Live reload is a future deliverable if operational need shows.

### 2. Per-tenant, per-query fragment capabilities replace the shared token

The bearer token on `Pinned` fetches is replaced by a fragment capability:
a MAC-authenticated claim set naming exactly what it authorizes.

- Claims (fixed-width canonical encoding, transient, never stored):
  capability version, `tenant_hash` (16 bytes), signal, `query_id`
  (16 bytes), and `expires_unix_ns`.
- MAC: keyed BLAKE3 over the claims (BLAKE3 is already the workspace's
  content-hash primitive; its keyed mode is a MAC). The key is a 32-byte
  cluster fragment key from an operator-provisioned file
  (`--fragment-key-file`), replacing the shared-token file in the same
  distribution slot. The file holds a short list of keys: the first
  mints, all verify, so key rotation needs no flag day.
- Mint: the coordinator mints one capability per query (a query has
  exactly one tenant), sets `expires_unix_ns` to the query's absolute
  deadline, and attaches it to every slice of that query, including
  re-dispatches. Coordinator-local fallback needs no capability.
- Verify, worker side, stateless: recompute the MAC (compared with the
  existing `constant_time_eq`), check expiry against the injected clock,
  and require the request's `tenant_hash`, signal, and `query_id` to
  equal the claims. No store read, no cache, no coordination, no new
  durable state: object storage remains the only durable backend and is
  untouched. Expiry reuses the deadline the protocol already enforces
  cluster-wide, so no new clock-synchronization assumption is introduced.
- Expiry bounds the read, not only the admission (issue #2385). The
  worker checks expiry again once the request is admitted, since a
  capability can expire while it queues, and refuses it `expired` before
  any store request. An admitted slice then runs only until the expiry on
  the same clock: reaching it drops the run, so the slice issues no store
  request once the timer fires (which, like the engine's own deadline, can
  be up to the timer's resolution late). An expired capability, on arrival
  or after admission, and a slice stopped at the expiry both end in-band
  with the fetch status `TIMEOUT`, not a gRPC error; a stopped slice's
  summary carries the accounting it spent before the stop, and a refusal
  carries zero. Only the coordinator's own deadline, on its monotonic
  clock, decides that a query is over. A `TIMEOUT` that arrives after it
  is terminal for the query: the coordinator does not quarantine the
  worker, re-dispatch the slice, or run it locally, since every other
  attempt would run past the same deadline. It folds the attempt's spend
  into the query's accounting and fails the query with `DeadlineExceeded`,
  the error the engine's own timer raises. A `TIMEOUT` that arrives before
  it means the worker compared the deadline on a wall clock running ahead
  of the coordinator's: the worker is alive and is not quarantined, its
  spend is carried, and the slice goes to the next rendezvous worker and
  then to a local read, as for an `Unavailable` answer, bounded by the
  coordinator's own deadline.
- Mixed versions. A worker that predates the in-band `TIMEOUT` refuses an
  expired capability with `Unauthenticated`. When the slice's deadline
  has passed on the coordinator's wall clock, the coordinator reads that
  refusal as an expired capability, not a dead worker, and does not
  quarantine the worker: during a rolling upgrade an older worker is no
  longer quarantined until its next restart for answering a query that
  ran out of time. The slice ends `TIMEOUT` if the coordinator's
  monotonic deadline has passed, and otherwise goes to the next worker and
  then to a local read. Any other transport failure still quarantines the
  worker. One window is left: an older worker enforces the expiry on its
  own clock, so if that clock runs ahead of the coordinator's by s, it
  refuses `Unauthenticated` up to s before the deadline passes on the
  coordinator's clock, and in that window the coordinator cannot tell the
  refusal from a bad key or tenant mismatch and quarantines the worker
  until its restart. Upgrading workers before coordinators closes it, since
  an upgraded worker answers expiry in-band with `TIMEOUT`.
- A federated Resolve request carries no capability, so it carries the
  query's deadline in `deadline_unix_ns` (issue #2385), and the peer
  cluster applies the same three bounds: a request past the deadline is
  refused on arrival and again after admission, and an admitted run stops
  at it, each ending in-band with `TIMEOUT`. The requesting coordinator
  fails the query with `DeadlineExceeded` on a `TIMEOUT` that arrives
  after its own monotonic deadline, whatever the remote's
  `skip_unavailable` says. A `TIMEOUT` before that deadline is the peer's
  clock running ahead, and the remote is treated as unavailable: skipped
  with a partial-coverage warning under `skip_unavailable`, a failure
  naming the cluster otherwise. The peer compares the coordinator's
  deadline against its own wall clock: the same skew shape a Flight SQL
  slice ticket's `deadline_ns` has when a worker redeems it (ADR-1689),
  here across a cluster boundary. A request with no deadline (`0`, from a
  coordinator that predates this) runs unbounded on the peer, as before.
- Rejects are typed and counted (`ravel_distrib_*` gains a
  capability-reject counter with a closed reason label: missing, bad MAC,
  expired, tenant mismatch, query mismatch).

What this buys, stated honestly. The credential that travels on the wire,
appears in captures, and can leak from a single request now names one
tenant and one query and dies at the deadline; the long-lived secret (the
mint key) never transits the network at all. The mint key itself remains
cluster-internal: any process holding it can mint capabilities for any
tenant. That is not a weakness this surface can remove, and this amendment
does not claim to remove it: a process positioned to hold the mint key
also holds the Query-role S3 credential and can read every tenant's
segments directly, so process compromise was and remains outside the
fragment surface's threat scope. It is governed by ADR-0072's key-custody
posture (KMS grants), not by fragment authorization. The exit criterion is
met at the layer it names: what a fragment server *accepts* is per-tenant,
never master.

### Why this is not the per-tenant credential ADR-0072 rejected

ADR-0072 rejected per-tenant *data-plane storage credentials*
(STS-per-tenant) on three findings, none of which hold here:

1. *"Every process still needs a tenant-agnostic credential"* for tenant
   discovery, `sys/*`, and fleet admission, so per-tenant storage
   credentials would be additive plumbing that removes no grant. The
   fragment surface is the opposite case: there is no tenant-agnostic
   fragment operation. Every `Pinned` fetch names exactly one
   `tenant_hash`, so a per-tenant capability *replaces* the master
   credential outright; no shared read credential survives on this
   surface.
2. *A mint/refresh lifecycle Ravel has no machinery for.* The capability
   lifecycle is degenerate: minted per query from a key the coordinator
   already holds, sent once, expired at the query deadline, never stored,
   never refreshed, never individually revoked (revocation is key
   rotation, the same operational motion the shared token already
   required).
3. *KMS key custody achieves the isolation with existing machinery.*
   There is no KMS analog for an RPC surface; the cheap alternative that
   won in ADR-0072 does not exist here.

ADR-0072's rejection stands, unmodified, for storage credentials. This
amendment scopes an RPC-layer authorization credential, one layer above
storage IAM, in the one place where per-tenant scoping subtracts a master
credential instead of adding plumbing beside one.

### 3. Protocol version 2 and the mixed-version fleet

`queryfrag` `PROTOCOL_VERSION` moves 1 -> 2
(`crates/ravel-query/src/distrib/codec.rs`). `FetchRequest` gains
`bytes fragment_capability = 14`: an additive field number on a transient
wire contract, exactly the evolution the proto file's own header
sanctions. **No frozen persistent format changes.** The RSEG layout,
commit tokens, key layout, and every stored byte are untouched;
`queryfrag.proto` is the versioned transient contract this ADR already
declared it to be, and this is an additive field plus a version-number
bump, not a proto rewrite.

`QueryWorkerRecord` keeps its schema: `protocol_version` now reads 2 and
`fragment_endpoint` now names the dedicated TLS listener address. The
record is transient heartbeat state with a version field designed for
exactly this.

Rolling deploy behavior, both directions, using the version-skew rule this
ADR already shipped (a skewed worker is dropped at routing time, costing
zero round trips, falling back to coordinator-local execution):

- A v2 coordinator drops v1 worker records; those slices run locally.
- A v1 coordinator drops v2 worker records; those slices run locally.
- Results stay byte-identical in every mix (the differential invariant is
  indifferent to where slices run). The degradation during rollout is
  parallelism, never correctness and never availability.

The security window, plainly: a node running the old binary keeps serving
the shared-token fragment surface on its public gRPC port until that node
is replaced. The v2 binary does not register the old surface and does not
accept the old token anywhere, so there is no dual-stack period and no
second flag-flip: the vulnerable surface disappears node by node and is
gone when the rollout completes. The window is therefore exactly one
rolling deploy. Two mitigations shrink it further, and both are ordered
into the rollout:

1. Rotate the shared token immediately before starting the rollout. Any
   token leaked before that moment is then already dead; exploiting the
   window requires a token leaked *during* the rollout itself. (Token
   rotation is itself a rolling restart of the v1 fleet; the sequence is
   two rolls, not one, and both are bounded.)
2. Land the H-1 NetworkPolicy (restricting fragment-port reachability to
   cluster peers) before the rollout, so network reach,
   the second precondition of R7, is already withdrawn from
   outside-cluster holders.

Residual risk during the window is R7 with a fresh token and restricted
reach, for the duration of one deploy: accepted.

```mermaid
flowchart TB
    subgraph v2c ["v2 coordinator"]
        MINT["mints capability per query:\nkeyed-BLAKE3(fragment key) over\ntenant_hash, signal, query_id, expiry"]
    end
    subgraph v2w ["v2 worker"]
        DL["dedicated fragment listener\nTLS in-process (rustls, CA-pinned)\nPinned only, capability required"]
        PUB2["public gRPC listener\nno Pinned fragment surface\nResolve (federation) via tenant creds"]
    end
    subgraph v1w ["v1 worker (exists only during the rollout)"]
        PUB1["public gRPC listener\nshared-token Pinned surface\n= the F-1 defect, until replaced"]
    end
    V1C["v1 coordinator"]
    MINT -->|"TLS channel; capability names\nONE tenant, expires at deadline"| DL
    v2c -.->|"v1 record dropped at routing:\nslice runs coordinator-local"| PUB1
    V1C -.->|"v2 record dropped at routing:\nslice runs coordinator-local"| DL
```

### Verification

The review's experiment becomes a permanent test, not a one-time probe:

- Cross-tenant rejection: a capability minted for tenant A presented on a
  `Pinned` fetch naming tenant B is rejected before any snapshot resolve
  (asserted via store-operation counters, per the FaultStore/counter
  discipline).
- Expiry: a capability past `expires_unix_ns` is rejected.
- Tampering: any flipped byte in claims or MAC is rejected.
- Surface split: the public listener rejects `Pinned` scope outright,
  valid capability or not; the dedicated listener rejects `Resolve`. The
  existing federation-rejects-the-fragment-token invariant test evolves
  into federation-rejects-a-fragment-capability.
- End to end: `distributed_query_e2e` runs over the real TLS listener
  with a test CA, and the distributed-equals-local byte-identity
  invariant is unchanged.
- Skew: the routing-time drop is asserted for a v1 record under a v2
  coordinator (extending the existing version-skew test).

### Configuration surface (named here, dispatched later)

`--fragment-listener`, `--fragment-tls-cert`, `--fragment-tls-key`,
`--fragment-tls-ca`, `--fragment-key-file`; the v1 shared-token flag is
removed with the v2 surface. These touch `services/ravel-server/src/config.rs`,
which has concurrent in-flight work as of this amendment; implementation
of this section sequences after that work lands and is not part of any
task dispatched alongside this amendment's approval. The same
implementation commit updates `docs/guides/operations.md` with the
fragment CA and key-file provisioning story, next to the existing IAM and
KMS templates, per the doc-currency rule.

### Amendment-adjacent fixes that need no ADR

Two related review items are deliberately *not* gated on this amendment,
because they decide nothing architectural; they are recorded here only so
that work reads in one place:

- `crates/ravel-query/src/http/tenant.rs` line 51:
  `StaticBearerTokenResolver` resolves by `HashMap` lookup keyed on the
  raw token, whose string equality short-circuits on the first differing
  byte. It becomes a constant-time lookup (digest-keyed or
  constant-time-scan; implementer's choice). The fragment token's own
  check is already constant-time.
- R10, the tenant-triggerable OTAP arrow-decode panic: mitigation is a
  `catch_unwind` boundary inside `crates/ravel-otap` mapping any decode
  panic to the crate's typed error, keeping `services/ravel-server`
  unedited. Independent of F-1 entirely.

### Rejected alternatives (amendment)

1. **Per-worker mTLS client certificates as the authorization.**
   Certificates identify processes, not tenants; a tenant-scoping
   mechanism would still be needed on top, and parsing authorization out
   of certificate identity is what ADR-0050 declined. Client
   certificates remain available as future defense-in-depth *under*
   capabilities, not instead of them.
2. **Asymmetric capability signatures (Ed25519).** Any query node can
   coordinate, so every node would hold the private key; against the
   in-scope threat (wire, log, and config leakage, not process
   compromise) asymmetry buys nothing over a keyed MAC, and it adds a
   signing dependency and key-format surface. Revisit only if a
   dedicated-coordinator tier (rejected alternative 8 above) ever
   changes who mints.
3. **Long-lived per-tenant fragment tokens** (in `sys/auth` or a new
   object). Durable per-tenant credential state plus a mint/refresh
   lifecycle: the exact machinery ADR-0072 declined to build, and it
   would put a control-plane read on the fragment hot path.
4. **A TLS side-car or proxy per worker instead of in-process TLS.**
   Externalizes the isolation invariant to deployment hygiene;
   contradicts both the exit criterion ("genuinely separate listener
   with TLS") and ADR-0050's by-construction principle.
5. **Binding the capability to the slice's exact segment set.** Adds a
   canonical segment-list encoding and breaks capability reuse across
   re-dispatch, to constrain reads *within* one tenant's own data. The
   isolation boundary is the tenant; no cross-tenant exposure is
   removed, so the complexity buys nothing this finding needs.
6. **Keeping the shared listener and only scoping the token.** Fails the
   exit criterion, and keeps the internal surface's exposure and
   availability coupled to the public port (a public-surface incident
   reaches intra-cluster reads, and the fragment port cannot get a
   NetworkPolicy stricter than the public one).

### Consequences (amendment)

- Ravel terminates TLS in-process for the first time, on one
  cluster-internal listener, with rustls already in the tree; ADR-0050's
  external-proxy posture for client mTLS is unchanged.
- The fragment wire credential is per-tenant and expiring; the master
  credential class on this surface no longer exists. The mint key is the
  surface's trust root and its custody sits with the same operator
  posture as S3 credentials (ADR-0072).
- One rolling deploy of exposure window, mitigated by pre-rollout token
  rotation and the H-1 NetworkPolicy, then the old surface is gone.
- Operators gain a certificate lifecycle (CA, worker certs, rolling
  restart on rotation) for one internal listener.
- No frozen persistent format changes; `queryfrag` evolves additively
  under its version field, as designed.

## Amendment: partial results are consent-gated and envelope-visible

<!-- amendment-applies: sections="Decision|Security" pointer="consent-gated by the amendment below" -->

Status: Accepted. Amends the response-contract halves of two
sentences above: the Decision's "a per-remote `skip_unavailable` opt-in
returns partial results marked in the response `warnings` plus a `partial`
stats block", and the Security section's "The query stats carry
`partial: true` and one warning per degraded remote." Which remotes MAY be
skipped, and the redaction rules for what a warning may name, are unchanged;
what a skipped remote does to the response is re-decided here.

### Context

Adversarial review of the shipped fan-out found that a partial federated
result is an HTTP 200 whose only incompleteness signals are prose strings in
`warnings` and a `partial: true` flag nested inside `data.stats`. A client
that reads `status` and `data` and nothing else - which is every naive
programmatic consumer - takes an incomplete answer as complete, with no
visible sign it is wrong. `skip_unavailable` exists precisely so operators
can opt into partial answers, which makes the honest signal matter more,
not less.

The defect is not hypothetical; this repository contains it. The alert
evaluator (`services/ravel-server/src/alerting.rs`, `run_query`) evaluates
PromQL rules through `QueryEngine::instant`, whose signature is
`Result<Value, QueryError>`: the stats and annotations that carry the
partial flag are discarded inside the engine's own convenience wrapper
(`crates/ravel-query/src/engine.rs`). An alert rule can fire, or worse
resolve, on a partial federated answer, and no signal that the coverage was
incomplete is even reachable from the alerting code. Warnings in the
response body cannot help a caller that never sees a response body.

The same review scope found the marker is not even uniform on the HTTP
surface: `/api/v1/labels`, `/api/v1/label/{name}/values`, and
`/api/v1/series` resolve series through the same federation fan-out and
forward its
warnings, but carry no partial marker at all - their envelopes have no
stats block to bury one in (`crates/ravel-query/src/http/handlers.rs`).

### Decision

1. **Partial coverage is a query error unless the client opted in.** A
   request that would produce partial coverage (any case the Security
   section enumerates: skipped remote, soft-timed-out remote, undecodable
   remote data kind) fails with the existing typed `unavailable` error -
   HTTP 503, `errorType: "unavailable"`, the mapping already in
   `crates/ravel-query/src/http/error.rs` - unless the request carries
   `allow_partial=true`. The error message names the degraded clusters
   (operator-facing names only, same redaction as warnings) and names the
   `allow_partial` parameter so the remedy is in the failure itself.
2. **An opted-in partial response is HTTP 200 with a required top-level
   `partial` field.** The field is a sibling of `status`/`data`/`warnings`,
   present on every response of the endpoints below - `false` on complete
   coverage, `true` on partial - so generated clients and strict
   deserializers cannot model the envelope without it. The `data.stats`
   copy and the merged `warnings` stay as they are.
3. **The contract is uniform across the read surface.** `/api/v1/query`,
   `/api/v1/query_range`, `/api/v1/labels`,
   `/api/v1/label/{name}/values`, and `/api/v1/series` all gate on
   `allow_partial` and all carry the top-level `partial` field.
   Intra-cluster execution still never returns
   partial results, and the SQL lane has no federation, so nothing changes
   there.
4. **The engine API cannot hand a caller a value without its coverage.**
   `ravel-query` gains a `#[must_use]` `Coverage` type
   (`Complete | Partial { skipped }`), and the bare convenience wrappers
   (`instant`, `range`, `resolve_series`) change signature to return
   their result paired with its `Coverage`. No public entry point returns a
   result that compiles away its coverage; a caller that wants to ignore
   it must write that decision down where review can see it. The
   stats-carrying variants are unchanged and remain the source for the
   wire rendering.
5. **The alert evaluator treats partial coverage as a failed evaluation.**
   Wiring the new signature into `alerting.rs` is in this amendment's
   implementation scope: `Coverage::Partial` takes the existing per-rule
   failure path (log, count `rules_failed`, keep prior state, retry next
   tick), so no transition record is ever written from partial data. Any
   richer policy - a per-rule opt-in to evaluate on partial coverage -
   belongs with the alerting work that owns that surface; this amendment
   only guarantees the safe default and makes the signal reachable.

### Grafana compatibility

ADR-0039's constraint is the deciding factor and was checked, not assumed.
206 Partial Content is rejected: RFC 9110 defines it as the response to a
Range request and requires `Content-Range`, no Prometheus-flavor server
returns it so client handling is untested across the ecosystem, and it
fails both audiences at once - a client that hard-fails on non-200 loses
graceful degradation, while a client that never checks the status is still
fooled by the body. Mutating the envelope's `status` value (a `"partial"`
status) is rejected for breaking every client that checks
`status == "success"`, Grafana included. An unconditional 200 with only a
more prominent field is rejected because it fails this epic's acceptance
test: a client ignoring warnings and ignoring the new field still mistakes
partial for complete.

Consent-gating keeps the Grafana path whole. Grafana's Prometheus
datasource supports per-datasource custom query parameters; an operator
who wants dashboards to degrade gracefully sets `allow_partial=true` there
once, and Grafana gets exactly today's behavior: 200, rendered data, the
warning banner from `warnings`. Every consumer that never asked - alert
jobs, billing scripts, generated SDKs - fails safe with a typed 503. This
is the repository invariant applied to the wire: exact semantics by
default, approximation opt-in and visible.

This is a behavior change for deployments already using `skip_unavailable`
without the parameter. Accepted deliberately: distributed reads are off by
default, `skip_unavailable` is a per-remote opt-in on a surface that just
shipped, and the cost of changing this contract only grows.

### Out of scope

- The fragment surface's listener, transport encryption, and credential
  model: the "Dedicated fragment listener and per-tenant fragment
  capabilities" amendment above owns those; this amendment neither
  depends on nor constrains it.
- The `--remote-cluster` federation TLS default (currently off). Flipping
  it is federation transport hardening, not response honesty; it was
  bundled into this amendment's scope but belongs with the
  fragment-listener amendment's transport work above, and this amendment
  recommends re-homing it there rather than deciding it here. That
  recommendation is superseded: the federation TLS and quarantine
  amendment below decides the default instead.
- The dead-endpoint ranking window after mass worker death (a P3 item): a
  recovery-latency tuning, no response-contract impact, stays a separate
  task. The federation TLS and quarantine amendment below is that task.
- Per-rule partial-coverage policy in alerting: belongs with the alerting
  work that owns that surface, as decided above.

### Consequences

- A naive client can no longer receive an incomplete answer shaped as a
  complete one; the acceptance test asserts it verbatim: a client which
  ignores warnings cannot mistake partial for complete.
- The metadata endpoints gain the marker they were missing, so the
  contract has no second-class endpoints.
- The engine's bare wrappers change signature; every in-repo caller is
  found by the compiler, which is the point.
- Complete-coverage responses gain one additive top-level field
  (`partial: false`), which unknown-field-tolerant Prometheus clients
  ignore; no other wire shape changes, and no persistent format is
  touched.

## Amendment: federation TLS by default, engine-direct caller honesty, and dead-endpoint quarantine

<!-- amendment-applies: sections="Amendment: partial results are consent-gated and envelope-visible" pointer="federation TLS and quarantine amendment" -->

Status: Accepted. This amendment decides the three remaining items:
(1) the `--remote-cluster` federation transport default flips
from plaintext to TLS, with plaintext demoted to an explicit, loudly
logged choice; (2) the two production callers that reach the query engine
directly, bypassing the HTTP-boundary consent gate the previous amendment
decided (the alert evaluator and the analytics endpoint), each get an
explicit partial-coverage policy instead of inheriting silence; (3) the
coordinator stops re-paying connect timeouts to a dead worker endpoint
for the up-to-four-heartbeat-interval window it currently stays ranked
after death, via a passive endpoint quarantine readmitted by the
worker's own next heartbeat.

One prior thread is resolved here rather than left dangling: the previous
amendment's Out-of-scope section recommended re-homing the federation TLS
default under the fragment-listener amendment's transport work. That
re-homing was not taken up there, and this amendment decides the default
here instead; the recommendation is superseded, not silently dropped.

### 1. Federation TLS on by default; plaintext is an explicit, logged choice

Today `parse_remote_clusters` (`services/ravel-server/src/config.rs`)
defaults `tls = false` when a `--remote-cluster` spec carries no `tls=`
key, and `FederationSliceFetcher::connect`
(`services/ravel-server/src/distrib.rs`) then dials plain `http://`. No
warning exists near either path. The operator bearer credential for the
remote (the only principal the remote ever sees for federated fetches),
the query matchers and window, and every returned series frame all cross
a trust-domain boundary in cleartext, silently, as the out-of-the-box
behavior. Federation is precisely the hop in this design that leaves the
cluster's own network and its operator's control: the public listeners
delegate TLS to a fronting proxy the same operator runs (ADR-0050), and
the fragment surface now terminates TLS in-process (first amendment),
but the federation dial crosses infrastructure neither cluster's
operator fully owns, with no proxy of ours in front of it.

**Decision.**

- The default flips: a `--remote-cluster` spec with no `tls=` key now
  means `tls=on`. The parse-time default in `parse_remote_clusters`
  changes from `false` to `true`; `FederationSliceFetcher::connect` is
  untouched (it already branches correctly on `config.tls`).
- The escape hatch is the existing `tls=off` key, alone. No companion
  flag is added. Writing `tls=off` in the spec *is* the explicit choice
  the epic requires; a second flag would only repeat consent already
  given, per remote, in the spec itself.
- Choosing plaintext is loudly logged at startup, once per plaintext
  remote, by a new `warn_plaintext_federation` in
  `services/ravel-server/src/lib.rs`, beside the two precedents it
  mirrors (`warn_dev_insecure_tenant_header`, `warn_mtls_trusted_header`),
  called from `main.rs` where `parse_remote_clusters` resolves. The
  message, in the precedents' shape:

  > SECURITY: --remote-cluster '{name}' is configured with tls=off. The
  > operator bearer credential presented to this remote, every federated
  > query, and every returned result stream travel in cleartext to
  > '{endpoint}'. Anyone on that network path can read and replay the
  > credential. Use this only on a path that is already encrypted and
  > access-controlled at a lower layer; the default (tls=on) verifies the
  > remote against the system trust roots, plus tls-ca-file when set.

- `tls=on` without a `tls-ca-file` verifies against the system/native
  trust roots, which is what `connect` already does
  (`ClientTlsConfig::new().with_native_roots()`). The flipped default
  therefore does not refuse to start without a CA path: native-root
  verification is real verification (webpki against the platform store),
  not a downgrade, and it is the norm for a hop that crosses trust
  domains where a public or organization-wide CA is typical. Pinning via
  `tls-ca-file` remains the stricter option. This is a deliberate
  contrast with the fragment listener (first amendment), which pins a
  dedicated operator CA: that surface is cluster-internal with an
  operator-run CA by construction; federation is not. One precision on
  what `tls-ca-file` means, because this amendment's warning text states
  it: `connect` builds native roots first and then *adds* the file's CA
  (`with_native_roots()` then `.ca_certificate(...)`), so `tls-ca-file`
  extends the trust set for a private-CA remote; it is not exclusive
  pinning. That shipped semantic is kept as-is here; making it exclusive
  would be a separate, breaking decision this amendment does not need.
- The existing startup rejection of `tls-ca-file` alongside `tls=off`
  (`config.rs`, "the CA bundle would be inert") stays. With the new
  default it fires only for the contradictory spelling
  `tls=off,tls-ca-file=...`. A side effect worth naming: a spec carrying
  `tls-ca-file` with no `tls=` key, which today fails startup, now works
  and means "TLS on, with this CA trusted", which is what its author
  plainly meant.

**Compatibility, stated plainly.** Every existing `--remote-cluster` spec
with no `tls=` key changes behavior on upgrade, for every current
deployment: the coordinator dials `https://` where it dialed `http://`.
Startup still succeeds either way (the channel is deliberately lazy so a
down remote never blocks process start), so a remote that actually serves
plaintext surfaces at query time as an unavailable remote: a typed query
failure by default, or partial coverage under that remote's
`skip_unavailable` with the consent gate of the previous amendment. The
remedy is one of two explicit acts: enable TLS on the remote's public
gRPC surface (preferred), or write `tls=off` and own the logged warning.
The implementation commit updates `docs/guides/operations.md` and the
`--remote-cluster` help text in the same change, per the doc-currency
rule.

**Rejected alternatives.**

1. *A companion flag (`--allow-plaintext-federation`) required alongside
   `tls=off`.* Double opt-in with no added information: the operator
   already wrote `tls=off` per remote, and a process-global flag is
   coarser than the per-remote decision it would gate — one legacy
   plaintext remote would force a flag that reads as blessing plaintext
   for all remotes. The repo's precedent for a legitimate-but-risky
   choice is a single explicit setting plus a loud startup warning
   (`warn_mtls_trusted_header`), not stacked consent.
2. *Making the `tls=` key required, no default.* Maximally explicit and
   fails at startup rather than query time, but it converts every spec
   that omits the key into a hard startup failure and permanently taxes
   the safe configuration with ceremony to make the unsafe one explicit.
   The epic's direction is safe-by-default, not mandatory ceremony.
3. *Refusing to start under `tls=on` with no `tls-ca-file`.* Would turn
   the default flip into a mandatory-config break for every spec that
   names neither key, and would claim native-root verification is not
   verification. It is; the stricter private-CA mode remains one key
   away.

### 2. Partial-coverage policy for the callers that bypass the HTTP gate

The previous amendment decided the consent gate for the HTTP read
surface (its implementation lands with that amendment's scope, in flight
as of this writing). Two production callers reach the engine directly
and will never pass that boundary regardless:

- The alert evaluator: `run_query`
  (`services/ravel-server/src/alerting.rs`) calls the bare
  `QueryEngine::instant`, whose signature discards `QueryStats` entirely,
  so a firing rule cannot even observe that it evaluated over partial
  coverage.
- The analytics endpoint: `run`
  (`services/ravel-server/src/analytics.rs`) calls `range_with_stats`,
  has `stats` in hand, and never reads `stats.partial` or
  `stats.warnings`; it returns 200 with a stats block built from
  accounting alone, dropping both signals. A partial federated answer is
  indistinguishable from a complete one on this endpoint today.

**Decision (alerting): a rule refuses to evaluate on partial coverage.**
Partial coverage takes the existing per-rule failure path
(`alerting.rs`: log, count `rules_failed`, keep prior state, retry next
tick). This affirms the previous amendment's decision 5 and supplies the
reasoning the epic asked for, having weighed the alternative honestly:

- The failure mode of evaluate-anyway is worse than the failure mode of
  refusing. Evaluating over partial coverage can produce a false
  *resolve* — the firing series lived on the remote that just went
  unreachable, the rule sees no data, the alert clears — which is
  confident silence during an outage, the exact opposite of what alerting
  exists for. Refusing keeps the prior state frozen: an alert that was
  firing stays firing (ADR-0043 repeat notifications keep paging), an
  alert that was resolved stays resolved, and no durable transition
  record is ever written from an incomplete view.
- Refusing is transient and self-healing where marking is durable and
  sticky. Rules retry every tick; coverage returning heals the freeze
  with no reconciliation. Evaluate-and-mark writes transition records and
  notifications derived from partial data, and a marker on a page that
  already fired (or a resolve that already silenced) helps no one — the
  paging system acted before anyone read the marker.
- The blast radius of refusing is narrow and operator-chosen.
  Intra-cluster execution never returns partial results (unchanged
  invariant above), so only rules whose queries federate across a
  `skip_unavailable` remote can hit this path at all. For a query an
  operator marked skippable, the safe alerting reading of "skippable" is
  "retry next tick", not "pretend complete".
- The refusal is itself observable, which answers the
  blind-when-it-matters objection: `rules_failed` increments and the
  per-rule warning logs each tick, so "alerting cannot currently evaluate
  rule X over full coverage" is a signal an operator can (and should)
  meta-alert on, instead of a silent gap.

Any richer policy — a per-rule opt-in to evaluate on partial coverage,
with a marked notification — remains assigned to the alerting work that
owns that surface, exactly as the previous amendment already recorded.

**Decision (analytics): a request-body opt-in, mirroring the HTTP gate.**
`AnalyticsBody` (`analytics.rs`) gains `allow_partial: bool`
(`serde(default)`, so absent means `false`). After evaluation — coverage
is only knowable then — the handler gates: `stats.partial` with no opt-in
fails with the same typed shape the HTTP endpoints use,
`ApiError::Unavailable` (HTTP 503, `errorType: "unavailable"`,
`crates/ravel-query/src/http/error.rs`), naming the degraded clusters
(operator-facing names only, the standing redaction rule) and naming the
`allow_partial` body field so the remedy is in the failure itself. An
opted-in partial response is 200 and the envelope gains the same
top-level `partial` field the previous amendment gave the query
endpoints (required, `false` on complete coverage) plus a top-level
`warnings` array carrying `stats.warnings`, both of which this endpoint
currently drops. A body field rather than a query-string parameter
because this endpoint's request contract is the JSON body; splitting
consent into the query string would put one field of the contract in a
different channel than all the others.

**Rejected alternatives.**

1. *Evaluate alert rules anyway and mark the notification/record as
   partial-coverage-derived.* Rejected for the reasons argued above:
   false resolves are confident silence, durable records written from
   partial data need later reconciliation, and a marker cannot un-page or
   un-silence. Revisit per-rule under that alerting work if a concrete
   rule class needs it.
2. *Skip the analytics gate and rely on the stats block.* That is the
   exact defect class the previous amendment removed from the query
   endpoints: an incompleteness signal buried where naive consumers never
   look. The contract must be uniform or it has second-class endpoints.
3. *A query-string `allow_partial` on the analytics endpoint.* Contract
   splitting, as above.

### 3. Dead-endpoint quarantine after worker death

The liveness window (`crates/ravel-fleet/src/worker_set.rs`:
`DEFAULT_HEARTBEAT_INTERVAL` H = 60s, `DEFAULT_LIVENESS_FACTOR` 3, reused
by `QueryWorkers::with_defaults` in `query_workers.rs`) keeps a dead
worker's record in the live set until its last heartbeat stamp ages past
3H, and the coordinator's view (`RoutingSliceFetcher::live_workers`,
`services/ravel-server/src/distrib.rs`) refreshes only once per H in
`spawn_heartbeat`. A worker that dies right after heartbeating is
therefore still ranked by `ranked_owners` for up to 3H plus one refresh
cycle — about four minutes at defaults. During that window every slice
rendezvous-mapped to it pays `REMOTE_CONNECT_TIMEOUT` (3s, `distrib.rs`)
on the primary dispatch, possibly again on a dead second owner, before
the local fallback. After a mass death (an AZ loss, a node-pool
scale-down) that is 3-6 seconds added to nearly every distributed query
for minutes, cluster-wide. Correctness is never at stake — the fallback
chain ends coordinator-local — this is purely the bounded-added-latency
item (P3).

**Decision: passive endpoint quarantine, readmitted by the worker's own
next heartbeat.** Coordinator-local soft state in `RoutingSliceFetcher`:
a map from fragment endpoint to the worker's heartbeat stamp
(`QueryWorkerRecord::started_unix_ns`) as seen in the live view at the
moment the endpoint failed.

- **Mark.** `dispatch` already classifies transport loss and an
  `Unavailable` summary as `Attempt::Retry` before re-dispatching; that
  classification point additionally records the endpoint and its
  current live-view stamp into the quarantine map. No new failure
  detection is invented; the signal is the dispatch that already failed.
- **Skip.** `ranked_owners` drops a candidate whose endpoint is
  quarantined *and* whose live-view record still carries a stamp no newer
  than the one recorded at mark time. The slice routes to the next
  rendezvous owner or `SelfLocal` with zero added latency.
- **Readmit.** A strictly newer heartbeat stamp readmits the endpoint
  (and clears its entry). The worker's own heartbeat is the half-open
  probe: only the worker writes its record (single-writer key,
  `query_workers.rs`), so a newer stamp is first-hand evidence of life,
  not an inference. Because mark-stamp and readmit-stamp are both the
  worker's own clock, the comparison crosses no clock domain and adds no
  skew assumption beyond what the 3H liveness window already makes.
  Worst-case readmission lag for a recovered (or merely briefly
  overloaded) worker is one heartbeat interval plus one refresh cycle,
  about 2H.
- **Prune.** Entries whose endpoint is absent from the current live view
  are dropped opportunistically (such endpoints are never ranked anyway),
  bounding the map by the historical worker-set size.

Cost profile after a mass death: each coordinator pays the connect
timeout once per dead endpoint (the marking dispatch), and every
subsequent query routes past the corpse instantly instead of re-paying it
for up to four minutes. No baseline, no threshold, no tunable, no new
task, no cross-process coordination, no durable state: object storage
remains the only durable backend, untouched. A drained worker (the
designed drain path is heartbeat staleness) stops heartbeating, so it
never readmits and ages out of the live set as today. The `Unavailable`
summary case (a worker that is alive but refusing) self-clears within
about one interval, since its heartbeats continue. Observability:
`ravel_distrib_*` gains quarantine mark/readmit counters and a
currently-quarantined gauge; tests fault-inject a transport failure and
assert the second query routes local with no dial, then assert a fresh
stamp readmits.

**Rejected alternatives.**

1. *A rolling live-count baseline that shrinks the liveness window (or
   bypasses ranking) when the observed live fraction drops in one refresh
   cycle.* Two tunables (fraction, baseline horizon) with no principled
   values, reaction latency of a refresh cycle (up to 60s, versus 3s for
   the first failed dial), a group-level trigger for what is observable
   per endpoint, and a false-trip mode: mass death correlates with
   store-side incidents, exactly when a LIST hiccup could distort the
   baseline. The per-endpoint signal is strictly earlier and strictly
   simpler.
2. *A full circuit breaker with half-open probing.* The half-open probe
   already exists and is better than anything a coordinator could send:
   the worker-authored heartbeat, written on its own key, read on the
   refresh cycle the coordinator already runs. A prober adds a state
   machine and background dials to reproduce evidence the membership
   system already delivers.
3. *Shrinking `DEFAULT_LIVENESS_FACTOR` or the heartbeat interval.*
   Shared constants with the maintain plane (`worker_set.rs`), and a
   tighter window makes legitimately slow workers flap during exactly the
   correlated-latency incidents that accompany mass death. The window is
   doing its job (absorbing skew and jitter); the defect is paying
   connect timeouts repeatedly inside it.

### Implementation scope and sequencing

All three decisions are code changes inside `services/ravel-server`
(decision 2 also touches nothing outside it: the engine-side `Coverage`
plumbing was decided and scoped by the previous amendment). Per decision,
the files:

1. **TLS default flip:** `services/ravel-server/src/config.rs`
   (`parse_remote_clusters` default, key docs, parse tests),
   `services/ravel-server/src/lib.rs` (`warn_plaintext_federation`),
   `services/ravel-server/src/main.rs` (the call, beside the existing
   warn calls), `docs/guides/operations.md`. `distrib.rs` is not edited.
2. **Engine-direct caller honesty:** `services/ravel-server/src/analytics.rs`
   (`AnalyticsBody.allow_partial`, the gate, the two new envelope
   fields, tests). The alerting half is *not* re-dispatched: wiring
   `Coverage::Partial` into `alerting.rs` was already placed in the
   previous amendment's implementation scope and stays there; this
   amendment only supplied its rationale. If that work has not landed
   when this dispatches, the analytics task must not touch `alerting.rs`
   anyway.
3. **Dead-endpoint quarantine:** `services/ravel-server/src/distrib.rs`
   only (`RoutingSliceFetcher` state, `ranked_owners` skip,
   `dispatch`/`try_remote` mark, metrics, tests). `crates/ravel-fleet`
   is unchanged.

Decisions 1 and 2 both touch `services/ravel-server` but on disjoint
files (`config.rs`/`lib.rs`/`main.rs` versus `analytics.rs`), and neither
adds a dependency or touches the crate's `Cargo.toml`. They do not need
to be one combined task: dispatch them as separate tasks and merge them
sequentially (same crate, so sequential merges keep each PR's gates
honest against the other's landed state). Decision 3's file (`distrib.rs`)
is disjoint from both. All three can be in flight concurrently in
dedicated clones; only the merges serialize.

### Consequences (amendment)

- Upgrade behavior change, deliberate and stated: a `--remote-cluster`
  spec with no `tls=` key dials TLS after upgrade, and a remote still
  serving plaintext becomes unavailable at query time until the operator
  enables TLS there or writes `tls=off`. Plaintext federation now
  announces itself in the startup log, every start.
- During a partial-coverage window, federated alert rules freeze at prior
  state rather than transitioning on incomplete data; the freeze is
  visible in `rules_failed` and per-rule logs, and operators should
  meta-alert on it.
- The analytics endpoint joins the uniform partial-results contract: a
  naive caller gets a typed 503 instead of a silently incomplete 200, and
  an opted-in caller gets the same top-level `partial` and `warnings`
  fields as the query endpoints. Additive envelope change only.
- Coordinators carry transient per-endpoint quarantine state. Added
  latency after mass worker death drops from 3-6s on nearly every
  distributed query for up to ~4 minutes to one 3s connect timeout per
  dead endpoint per coordinator; readmission of a recovered worker takes
  at most about two heartbeat intervals.
- No persistent format, protocol version, proto schema, or durable state
  changes anywhere in this amendment. `queryfrag` is untouched; all new
  state is config-time or in-memory.

## Amendment: log and span distributed fan-out

<!-- amendment-applies: sections="Decision|Architecture|Failure semantics" pointer="log and span fan-out amendment" -->

Status: Accepted; the queryfrag (engine-level) lane is shipped. Amends the
Decision, Architecture, and Failure semantics sections above to extend fan-out
from Metrics to Logs and Spans. Tracked by #63. The design below shipped as
proposed for the queryfrag lane (tasks T1-T5); the SQL lane (task T6) has not
landed. See "Shipped status" at the end of this amendment for where the
as-built code differs from the proposal below (in short: it does not, except
that the RLOG/span total orders T2 was to pin down are now concretely stated,
and T6 remains outstanding).

### Context

Fan-out today resolves and distributes metrics only. The fragment
service's `run_slice_inner` (`crates/ravel-query/src/distrib/service.rs:145-152`)
inspects the request's `signal` field and, for any known non-Metrics
value, returns `Unsupported` so the coordinator falls back to local
execution. Half the telemetry surface (logs, spans, and the alerts/audit
signals layered over RLOG) therefore never leaves single-process query
execution, no matter how large the tenant.

Re-reading the surface this amendment touches, more of it already
generalizes than the epic's original risk estimate assumed:

- `Signal` (`crates/ravel-types/src/lib.rs:21-28`) already has `Logs` and
  `Spans` variants. Nothing new to add there.
- `queryfrag.proto`'s `FetchRequest` (`proto/ravel/queryfrag.proto:24-54`)
  already carries `signal` as a plain discriminant alongside a
  signal-agnostic shape: matchers, an event-time window, budgets, a
  deadline, and `repeated ErasurePredicate erasure`. None of that needed
  a metrics-specific field to begin with.
- `partition_snapshot` (`crates/ravel-query/src/distrib/partition.rs:102-140`)
  already guarantees a shard is never split across slices
  (`a_shard_is_never_split_across_slices`, partition.rs:225-251). This is a
  load-balance and determinism rule, NOT a stream/trace-atomicity proof: it
  groups by the bare shard index (partition.rs:112-114), and under ADR-0052
  online resharding the same `stream_id`/`trace_id` routes to different
  shard indices in different generations (`shard_for_log` /
  `shard_for_span` take a generation-versioned `shard_count`; existing data
  is never moved, docs/adrs/0052-online-resharding.md). A query window
  spanning a reshard activation can see one stream's or one trace's
  segments under two shard indices, landed in two different slices. The
  merge and erasure decisions below are therefore designed to be correct
  without any stream-to-slice or trace-to-slice atomicity, which is exactly
  how the metrics lane already works: `merge_soa_runs` is an
  order-independent k-way merge with a provenance tie-break
  (`dedup_tiebreak_chain_survives_the_wire`, distrib/tests.rs:546-600),
  and the SQL lane's distributed plan is
  `RsegDedupExec -> SortPreservingMergeExec -> DistributedScanExec`, tested
  against a `(series_id, ts)` deliberately shared by two shards' slices
  (`crates/ravel-sql/tests/flight_distributed.rs` module doc).
- Every RLOG segment is self-contained for the attribute view: the
  stream's `stream_attrs` blob is embedded in every segment that carries
  that stream's records, so `RlogReader`'s resource/scope-vs-record merged
  view is derivable from one segment alone; RSPAN likewise rebuilds a
  span's merged `attrs` per segment. This self-containment, not shard
  atomicity, is what makes worker-local decode and worker-local erasure
  correct.
- ADR-0071's fan-out has two lanes: the queryfrag fragment service
  (`ravel-query/src/distrib`) and the SQL lane's slice tickets redeemed
  through Flight `do_get` (`plan_distributed_slices` /
  `DistributedScanExec`, proven in
  `crates/ravel-sql/tests/flight_distributed.rs`). Log and trace *search*
  is served by the SQL surface (the `logs`/`alerts`/`audit`/`spans`
  tables); extending only queryfrag would leave #63's headline use case
  single-process.
- `Federation` (`crates/ravel-query/src/distrib/federation.rs`) operates
  over the abstract `SliceFetcher` trait and the `skip_unavailable`/
  `partial` contract at the transport layer; it carries no metrics-typed
  state itself.
- `snapshot_pending_erasure_predicates` (`crates/ravel-query/src/erasure.rs:335-348`)
  builds `ErasurePredicate`s from `Snapshot.pending_erasure`, which is
  already signal-agnostic.
- ADR-0071's own Consequences section already states the queryfrag proto
  is "a versioned transient wire contract," not a frozen persistent
  format. Extending it is not a format-change-procedure event.

What is genuinely metrics-shaped and needs new code:

1. `run_slice_inner`'s signal check itself — today a blanket rejection,
   needs to become a per-signal dispatch.
2. `FetchResponse`'s frame oneof (`proto/ravel/queryfrag.proto:133-139`:
   `SeriesFrame` / `HistogramFrame` / `Summary`) — additive new variants
   for a log-record frame and a span frame.
3. `SeriesFetchService` and its `SegmentResolver`/`SegmentFetcher` pair
   (`crates/ravel-query/src/distrib/service.rs:87-126`) are typed around
   metrics segment fetch. Logs and spans need their own fetch path
   reusing the same fragment listener and per-tenant capability
   machinery (the prior amendment above), not a new listener. Logs reuse
   `LogSegmentFetcher` (already in ravel-query). Spans have NO fetch
   surface in ravel-query at all today: `SpanSegmentFetcher` lives in
   `crates/ravel-sql/src/spans_fetcher.rs`, deliberately (its module doc:
   "until a broader span query path earns a home in ravel-query"), and
   ravel-sql depends on ravel-query, so the span worker path includes
   promoting that fetcher (or an equivalent) into ravel-query. This is
   real scope inside T3, not a footnote.
4. The coordinator-side merge. `FetchedTriple`
   (`crates/ravel-query/src/distrib/mod.rs:58-62`) and `merge_soa_runs`
   are SoA/metrics-shaped. RLOG already has the real per-signal record
   semantics this must match: the resource-vs-per-record attribute
   merged view proven in `crates/ravel-logseg/src/reader.rs` (e.g.
   `merged_view_prune_returns_every_match_and_skips_nonmatching_blocks`,
   reader.rs:1722-1766). Workers ship that merged view (it is
   per-segment derivable); the coordinator's job is ordering and dedup
   only, never attribute merging, and never a reimplementation that
   happens to look similar.

### Decision

1. Extend `run_slice_inner` to dispatch the RLOG family (Logs, Alerts,
   Audit) and Spans to their own fetch-and-encode paths instead of the
   blanket `Unsupported`. #63's scope is the log-family AND spans;
   Alerts and Audit ride the identical `LogSegmentFetcher` funnel the
   `logs` path uses (`alerts_scan.rs`/`audit_scan.rs` already prove
   this), so excluding them would be a scope cut against the epic for
   near-zero savings. Profiles stay rejected as today.
2. Add `LogRecordFrame` and `SpanFrame` to `FetchResponse`'s oneof.
   Additive, no `protocol_version` bump. Skew is governed by the signal
   gate, not the version field: an old worker already decodes
   `signal=Logs`/`Spans` (`signal_from_u32`, distrib/codec.rs:223-233)
   and returns `Unsupported` (service.rs:143-148), which the coordinator
   maps to whole-query silent local fallback (`Ok(None)`,
   distrib/mod.rs:118-121). The new frame variants can never reach an
   old coordinator, because an old coordinator never dispatches these
   signals. That fallback direction has never been exercised over the
   wire (today's coordinator refuses non-Metrics before dispatch), so
   T4 includes an explicit skew test: new coordinator against a worker
   pinned to old behavior asserts silent whole-query local fallback and
   a correct result, plus the federation analog under
   `skip_unavailable`/partial marking.
3. Reuse the fragment listener and per-tenant/per-query capability
   token as-is (both are already signal-parameterized: the capability
   claim set embeds `signal`, per `queryfrag.proto:49-54`). No new
   listener, no new credential shape.
4. The coordinator merge for each signal must reproduce the
   corresponding single-process reader's output bit for bit, and must be
   correct WITHOUT assuming a stream or trace maps to one slice
   (ADR-0052 resharding breaks that across generations; see Context).
   Two facts carry the proof instead:
   - Segments are self-contained: a worker emits the exact per-record
     merged attribute view `RlogReader` produces locally, because the
     `stream_attrs` blob lives in every segment that carries the
     stream. The coordinator never re-derives attribute merging.
   - The merge is defined on record identity and the local path's total
     order, never on slice or shard arrival order: the coordinator
     k-way merges worker streams under the same sort key and the same
     dedup/tie-break rule the local multi-segment path uses, exactly as
     the metrics lane already does (`merge_soa_runs` keyed on
     `(series_id, ts)` with the provenance tie-break; SQL lane's
     `RsegDedupExec -> SortPreservingMergeExec`). Shard-major slicing
     remains a balance/determinism device only. T2 must first pin down
     the local total order and cross-segment dedup rule for RLOG
     records (the sort key and tie-break for records with equal `ts`)
     as a stated invariant, because "bit for bit identical" is only
     testable against a defined order.
   For spans the same shape holds: within one shard generation a
   trace's spans land on one shard (`shard_for_span`,
   `one_trace_lands_in_exactly_one_shard`,
   crates/ravel-ingest/src/span_router.rs:464-507), but
   `SpanIngestRouter` embeds the same `GenerationSwitch` (span_router.rs:91),
   so a trace whose spans are written on both sides of a reshard
   activation straddles shards. Span merge is likewise keyed on
   `(trace_id, span_id, ...)`, never on slice order.
5. Erasure exclusion at the correct attribute view: correct because
   each segment is self-contained, not because of slice atomicity. The
   worker applies the shipped predicates per segment through the same
   funnel the local path uses (`LogSegmentFetcher::fetch`'s retain
   step; resource-attribute-row exclusion already proven at
   crates/ravel-sql/src/logs_provider.rs:1034-1080 and
   crates/ravel-query/tests/log_fetcher.rs:802-887), so a
   resource-attribute-only exclusion evaluates identically wherever the
   segment is read, including when one stream's segments straddle two
   slices. The acceptance test is a property test that erases by a
   resource-only key against a distributed slice set and a local read
   of the same segments and diffs the two, with at least one generated
   case placing one stream's segments in two slices (simulating a
   reshard-straddling window).
6. Federation composes once the per-signal `SliceFetcher` exists; no new
   code expected at the `Federation`/`RemoteCluster` layer itself. Task
   list still includes an explicit federation test per signal, because
   "should compose" is not "proven to compose" (see #82's evidence-
   integrity rule).
7. Both fan-out lanes are in scope. queryfrag carries the engine-level
   fetch; the SQL lane's slice tickets / `DistributedScanExec` carry
   the `logs`/`alerts`/`audit`/`spans` tables where log and trace
   search actually runs. The rules above (order-independent merge on
   record identity, per-segment worker-side erasure, skew via
   `Unsupported` fallback) bind both lanes; the SQL lane gets its own
   per-signal scan/merge/dedup tasks (T6). Distributing only queryfrag
   would leave #63's headline use case single-process.
8. T6 depends on ADR-0087 (streaming, column-projecting logs SQL scan;
   Proposed as of this writing, landed alongside this amendment's
   research). ADR-0087 drops `logs_scan.rs`'s leaf-level global `ts`
   ordering guarantee in favor of `RlogReader`'s native per-block
   `(stream_ref, ts)` order, with `ORDER BY ts` satisfied by an explicit
   sort operator above the scan rather than a leaf-level promise. That
   is the same shape T6's distributed scan needs (no global leaf order
   to reproduce across slices, only the sort-preserving-merge pattern
   the metrics lane already proves). Sequence T6 after ADR-0087 lands:
   building it against today's collect-and-globally-sort contract would
   be discarded work the moment ADR-0087 merges, and building it
   correctly requires ADR-0087's decision already in place.

### Architecture

```mermaid
flowchart TB
    subgraph Coordinator
        Q[Query: Logs or Spans signal] --> P[partition_snapshot\nshard-major, never splits a shard]
        P --> S1[Slice 1: shard 0,2]
        P --> S2[Slice 2: shard 1,3]
        S1 --> F1[FetchRequest\nsignal=Logs, erasure, budgets]
        S2 --> F2[FetchRequest\nsignal=Logs, erasure, budgets]
        M[Coordinator merge:\nk-way merge on record identity, NO dedup for logs/spans\nsame total order as the local read] 
    end
    subgraph Worker1[Worker A]
        F1 --> W1[run_slice_inner\ndispatch on signal]
        W1 --> RL1[RlogReader over pinned segments]
        RL1 --> LF1[LogRecordFrame stream]
    end
    subgraph Worker2[Worker B]
        F2 --> W2[run_slice_inner\ndispatch on signal]
        W2 --> RL2[RlogReader over pinned segments]
        RL2 --> LF2[LogRecordFrame stream]
    end
    LF1 --> M
    LF2 --> M
    M --> R[Result: bit-identical to\nsingle-process RlogReader\nover the same segments]
```

### Failure semantics

Unchanged from the base ADR: an unknown discriminant is `BadData`,
version skew triggers the coordinator's silent local fallback, and a
worker declining a signal it does not yet implement (Profiles, or any
of these signals on a not-yet-upgraded worker) returns `Unsupported`
exactly as all non-Metrics signals do today. The load-bearing skew
direction is a NEW coordinator against an OLD worker: it degrades to
whole-query local execution via `Unsupported`, never a wrong or partial
result. An old coordinator never emits the new signals, so the new
frame variants are never on the wire toward one.

### Rejected alternatives

- **A type-erased `FetchResponse` payload (opaque bytes keyed by
  signal)** instead of new oneof frame variants. Rejected: this throws
  away the wire-level type safety and the `protocol_version` skew
  contract already gives every existing frame; a worker or coordinator
  on mismatched versions would need to speculatively decode instead of
  cleanly falling back.
- **A dedicated fragment service per signal** instead of extending
  `queryfrag`. Rejected: doubles the operational surface (credential
  rotation, version-skew awareness, the fragment listener itself) the
  base ADR already built and the per-tenant capability amendment
  already hardened, for signals that share every concern except the
  payload shape.
- **Re-deriving log/span merge semantics at the coordinator** instead of
  shipping the per-segment merged view from workers (segments are
  self-contained; the coordinator only orders and dedups). Rejected:
  RLOG's resource-vs-per-record attribute merge is subtle enough that
  it already needed five targeted tests to get right once
  (`reader.rs`); a second, coordinator-side reimplementation is exactly
  the kind of "looks right, silently diverges" risk the
  differential-test culture in this repo exists to catch (see #82).
- **Making the stream/trace-to-slice atomicity invariant actually true**
  (partition by `(generation, shard)` and merge a stream's groups
  across generations into one slice) so the coordinator could
  concatenate in slice order without a dedup/ordering rule. Rejected:
  `SegmentRef` carries no generation field, the catalog would need
  per-stream segment metadata it does not have, and the invariant would
  still be load-bearing for correctness in a way no other lane needs —
  the metrics lane already proves the order-independent dedup-merge
  works and stays correct under ADR-0052 without any partitioning
  precondition. Balance stays shard-major; correctness must not depend
  on it.

### Consequences

- No storage format, catalog format, key layout, or GC rule changes.
  `queryfrag.proto` gains additive oneof members; existing frames are
  untouched.
- The differential invariant (distributed equals local, bit for bit)
  extends to the RLOG family and Spans, with its own acceptance test per
  signal per the ADR's existing pattern
  (`assert_distributed_matches_local`, `distrib/tests.rs:273-330`), and
  it must hold with no stream/trace-to-slice atomicity assumption
  (ADR-0052).
- Profiles remain single-process only until a future amendment; nothing
  in this change forecloses extending them the same way.

### Task table (feeds Stage 2 decomposition)

| ID | crates | predicted files | deps | risk |
|---|---|---|---|---|
| T1 | ravel-query | distrib/service.rs, distrib/mod.rs, proto/ravel/queryfrag.proto | - | medium |
| T2 | ravel-query, ravel-logseg | distrib/service.rs (RLOG-family fetch path over LogSegmentFetcher), distrib/mod.rs (log merge: stated total order, NO dedup -- docs/consistency-model.md forbids query-time dedup for logs/alerts/audit) | T1 | high (merge correctness) |
| T3 | ravel-query, ravel-rspan, ravel-sql | promote a span fetch surface from ravel-sql/src/spans_fetcher.rs into ravel-query, distrib/service.rs (span fetch path), span merge | T1 | high (merge correctness + fetcher promotion) |
| T4 | ravel-query | distrib/tests.rs (differential tests per signal incl. a reshard-straddled stream/trace split across slices; erasure property test; old-worker/new-coordinator skew test) | T2, T3 | medium |
| T5 | ravel-query | federation.rs (per-signal federation test, incl. old-remote Unsupported under skip_unavailable) | T2, T3 | low |
| T6 | ravel-sql | SQL-lane per-signal distributed scan: slice tickets + DistributedScanExec for logs/alerts/audit/spans, per-signal merge execs (dedup for metrics only -- NOT for logs/alerts/audit/spans, see T2/T3), flight_distributed.rs coverage | T1, ADR-0087 landed | high (same merge-correctness class as T2/T3) |
| T7 | docs | docs/query-engine.md, docs/adrs/0071-distributed-read-fanout.md currency | T4, T5, T6 | low |

### Shipped status

The queryfrag lane shipped as proposed above. The as-built code matches the
Decision points with no design divergence; the differences from the proposal
are that forward-looking work is now landed, not that any decision changed:

- **Per-signal dispatch (T1, T2, T3).** `run_slice_inner`
  (`crates/ravel-query/src/distrib/service.rs`) decodes the signal and
  dispatches: Metrics keeps its exact prior path; Logs, Alerts, and Audit share
  one `LogSegmentFetcher` path (`run_slice_logs`); Spans fetch through
  `SpanSegmentFetcher`, promoted into ravel-query as planned (`run_slice_spans`);
  Profiles stays `Unsupported`. The log and span fetchers are opt-in builder
  extras (`with_log_fetcher`/`with_span_fetcher`); an unwired fetcher, and a
  log/span slice carrying matchers (no pushdown mapping in this lane yet), both
  answer `Unsupported` and fall back to local — a fail-closed choice inside the
  proposal's "correct without atomicity" envelope.
- **Frames (T1).** `FetchResponse` gained `LogRecordFrame` and `SpanFrame`
  additively, no `protocol_version` bump, exactly as decided; skew is governed
  by the signal gate.
- **The total orders T2 was to "pin down" are now stated** and load-bearing, in
  the doc comments and code of `merge_log_records` and `merge_spans`
  (`crates/ravel-query/src/distrib/mod.rs`). RLOG records sort under
  `(ts_ns, stream_id, stream_attrs, observed_ts_ns, severity_num,
  severity_text, body, trace_id, span_id, flags, attrs)` (attrs by frozen
  `canonical_attr_bytes`, so f64 compares by bit pattern); spans under
  `(trace_id, span_id, start_ts_ns, end_ts_ns, parent_span_id, name,
  status_code, status_message, service_name, attrs)`. Both are stable sorts of
  the flattened multiset with **no dedup** (docs/consistency-model.md "logs and
  spans", ADR-0051 section 5), so the shard-major slice grouping — and a
  reshard-straddling stream or trace — never changes the result. The
  coordinator only orders; workers ship the per-segment merged view (segment
  self-containment), never a coordinator-side attribute re-merge.
- **Erasure (T2, T3).** Applied worker-side per segment through the same funnel
  the local path uses, never re-applied at the coordinator.
- **Skew and federation (T4, T5).** The new-coordinator/old-worker direction
  degrades to whole-query silent local fallback via `Unsupported`; under
  federation, an old remote's `Unsupported` for a new fan-out signal is a
  skippable coverage gap (`crates/ravel-query/src/distrib/federation.rs`),
  redacted-partial under `skip_unavailable` and typed otherwise. Per-signal
  differential, erasure-property, skew, and federation tests are in place.
  The coordinator no longer decodes a remote log or span slice in production,
  and the log and span differentials run over a test-only decoder (see the log
  and span coverage amendment below).

**The SQL lane (T6) has landed, but is not yet wired into a running server.**
Decision 7 puts both fan-out lanes in scope. T6 shipped in two halves — T6a
(#326, the RLOG family: `logs`/`alerts`/`audit`) and T6b (#327, the `spans`
table) — and both are built. The SQL-lane distributed scan reuses the same
total-order/no-dedup merge rule as the queryfrag lane, reproduced at the SQL
layer as a `SortPreservingMergeExec` under each table's total-order key with no
dedup node above it (`crates/ravel-sql/src/distributed_rlog.rs`). The slice-
ticket plumbing (`WorkerSlice`, `WorkerSliceClient`, `plan_distributed_slices`)
is shared with the metrics SQL lane, not reimplemented.

The scan is installed on a table provider via each provider's
`with_distributed_scan` (`LogsTableProvider` and the alerts/audit/spans
siblings) and is exercised end to end by the acceptance tests
(`crates/ravel-sql/tests/flight_distributed.rs`) driving `provider.scan(..)`.
It is **not yet wired into a running server's real query path**: the server-side
coordinator that installs the distributed context from
`get_flight_info_statement`, and the worker `do_get` slice-fragment branch that
runs each provider's `worker_fragment`, are still later wiring. Consequently the
engine's own query flow still dispatches `Signal::Metrics` only today
(`fetch_samples_and_histograms_maybe_distributed` / `federate_scalar` in
`crates/ravel-query/src/engine.rs`): the per-signal queryfrag fetch, merge, and
federation machinery for Logs/Alerts/Audit/Spans is present and tested, and the
SQL lane that drives log and trace *search* over the wire now exists and is
tested, but neither is reached from a live server binary yet.

## Amendment: the whole budget goes to every slice, and workers clamp to their own

<!-- amendment-applies: sections="Architecture|Failure semantics" pointer="budget amendment" -->

### Context

The first implementation split the query's `max_bytes_scanned` into per-slice
shares: each slice was dispatched with `budget / slice_count`. Segment bytes
are not distributed evenly across ingest shards, so a skewed snapshot puts one
slice over its 1/N share while the query as a whole is far under its total. The
worker refused, and the coordinator mapped that refusal to `QueryError::Distrib`
because the per-slice message did not match a typed budget error it recognised.
A query that never exceeded its own budget therefore failed as a 503, which
reads to a client as a retryable transport fault, and retrying reproduced it.

The share split also encoded the wrong trust model in the other direction. A
worker took the wire budget as its limit, so a caller could ask a worker to
scan more than that worker's own `EngineConfig` allows, which matters most on
the federation path where the caller is another cluster.

### Decision

1. **Every slice carries the query's whole budget, verbatim.** There is no
   per-slice share. A slice's own limit exists only to stop one runaway
   worker, not to apportion the query.

2. **The coordinator enforces the query budget over the fold.** It already
   folds each slice's accounting snapshot as it arrives and re-checks the
   caps incrementally, and that check, over the total, is what enforces the
   query's budget. The worst-case over-scan before the fold trips is bounded
   by `slice_count * budget` in wire terms, and each worker independently
   stops at its own limit (below), so the bound is a ceiling on in-flight
   work, not on what a query is allowed to spend.

3. **A worker clamps every wire budget to its own `EngineConfig`.** The
   effective byte limit for a slice is `min(wire, own max_bytes_scanned)`. The
   wire value `0`, and an absent `Budgets` message, mean "the caller names no
   cap"; both resolve to the worker's own limit, never to unlimited.

   The clamp is per SLICE, not per worker. Rendezvous routing is per
   `(tenant_hash, signal, shard)` unit, so a fan-out wider than the worker set
   places several of one query's slices on the same worker, each clamped
   independently to the full `min(wire, own)` and each running under its own
   accounting handle. One worker can therefore scan up to
   slices-per-worker times its configured `max_bytes_scanned` for a single
   query. Size a worker from that product, not from the configured value:
   the per-query total is bounded by the coordinator on the folded figures,
   and the per-worker bound is the clamp times the slices it was given.

4. **On the resolve scope a worker also enforces its own `max_series` and
   `max_samples`** over the result the slice is about to return. A resolve-scope
   request is a whole query from the remote's point of view: it resolves its own
   snapshot and nothing downstream of it will re-check those counts on its
   behalf. Intra-cluster pinned slices are deliberately excluded, because a
   pinned slice is one shard-major piece of a query whose counts the coordinator
   folds and re-checks; enforcing them per slice would reintroduce exactly the
   failure this amendment removes. (Narrowed for a slice that answers an
   aggregation pushdown by the pushed-slice caps amendment below.)

5. **A worker's CAP refusal is never a transport error.** (Its fetch-memory
   refusal is: that is backpressure, not a verdict on the query, and it stays a
   retryable 503 for the same reason a full queue does.) The coordinator
   parses the worker's typed message back into `TooManyBytesScanned`,
   `TooManySeries`, `TooManySamples`, or `TooManySegments`, and only an
   unrecognised refusal falls through to `Distrib`. Budget trips render as the
   422 `execution` error a local query produces; 503 stays reserved for the
   cases where the fan-out itself failed.

   This applies to a remote cluster's refusal exactly as it does to a
   worker's. A remote answering `BudgetExceeded` refused the query under its
   own caps (decisions 3 and 4), so the coordinator renders it as the same
   typed 422 rather than as the `Federation` error it redacts to 503; only an
   unrecognised refusal message falls through to `Federation`. Refusal and
   fan-out failure are separated by the wire status code, not by the message:
   a remote that was unreachable or timed out produces no status at all and
   keeps the retryable 503, so a remote cannot move itself between the two
   classes by choosing its error text. The one thing its text decides is which
   cap is named. A remote out of FETCH MEMORY is the exception in the same way
   a local worker is: it answers `BudgetExceeded` too, and it keeps the
   retryable 503, because backpressure is not a verdict on the query.

### Consequences

- A skewed shard distribution no longer fails a query that is under its budget,
  and a budget failure no longer looks retryable.
- A federated request's cost ceiling rests on the remote's own configuration
  rather than on trusting the budget the caller sent.
- The per-segment budget check inside a slice is unchanged (ADR-0061
  decision 1): only the limit it compares against moved.

## Amendment (2026-09-26): a worker resolves each pinned segment from its own record

<!-- amendment-applies: sections="Architecture|Failure semantics|Performance" pointer="pinned-record amendment" -->

Status: Accepted. Issue #1721.

### Context

A worker used to turn the coordinator's pinned identities back into segment
refs by resolving its own catalog snapshot over the slice's event-time window
and matching each identity by content hash. That re-resolve listed commit and
compaction prefixes on every fragment request, and a compaction committed
between the coordinator's resolve and the worker's fetch could drop a pinned
L0 segment from the worker's snapshot, fail the slice `SnapshotInvalidated`,
and cost a full coordinator re-resolve and re-dispatch, although the pinned
objects were all still readable.

### Decision

1. **A pinned slice reads each segment's own record, never the catalog.**
   For every shipped identity the worker rebuilds, with the ADR-0010 key
   builders in `ravel_commit::keys`, the key of that segment's own durable
   record: the commit record for an L0 segment, and for an L1 part the
   compaction record, or the erasure rewrite record when no compaction record
   exists at that key. It GETs that one record. It lists nothing and reads no
   snapshot or manifest. The tenant and signal come from the request the
   capability already authorized, never from the identity.

2. **The record is verified before anything is built from it.** The record
   must decode and pass its own validation; its own fields must reconstruct
   the key it was read from; the data-object key is taken from
   `verify_object_key` for an L0 record and rebuilt from the verified record
   for an L1 part; and the full 32-byte content hash and the object size, plus
   for L1 the full input-set hash and the part index, must equal the
   identity's. The segment ref is then built from the verified record alone,
   exactly as the catalog builds one. Records and the objects they name are
   immutable, so what a pinned slice reads no longer depends on what the
   catalog says when the fragment arrives.

3. **A bad pinned record runs the query locally.** A record that is missing,
   unreadable, fails verification, or disagrees with the identity fails the
   slice `Unsupported`, and the coordinator runs the whole query locally
   through its own catalog resolve. A record GET that fails with a retryable
   store error (throttled, timed out, or transient) fails the slice
   `Unavailable` instead, so only that slice is re-dispatched, as for a lost
   worker. (True of an INBOUND slice; a slice the coordinator runs itself has
   no worker left to re-dispatch to, and the local-attempt amendment below
   decides what it does instead.) A structurally malformed identity is
   `BadData`. None of these reads another object in place of the one pinned.

4. **Request count.** A worker issues one record GET per pinned L0 segment,
   one per pinned L1 part, and two for an L1 part only a rewrite record
   describes (the compaction key misses first), on top of the data-object
   reads local execution also issues. Every record GET holds a permit of the
   worker's process-wide GET limiter (ADR-1195), the one its data-object GETs
   draw from, so instantaneous rate stays capped by `max_parallel_slices`
   times the per-worker GET semaphore.

5. **Record GETs are not charged to the query.** Local execution never issues
   them, so charging them to `max_bytes_scanned` or `max_s3_requests` would
   fail a query distributed that succeeds locally, against this ADR's
   invariant. A worker charges them to a handle apart from the slice's
   accounting, and neither its own per-segment budget check nor the
   coordinator's fold over the slice summaries sees them. The summary carries
   one pooled accounting snapshot with no phase split, so they are also absent
   from the slice's reported cost, as the catalog re-resolve they replace was:
   total S3 request count as reported is identical to local execution, and
   the store serves the record GETs of item 4 on top of it. Reporting them as
   a separate resolve-phase figure needs a `queryfrag` field, which is a
   separate decision. (Still true of the PER-QUERY report; the worker now
   exports the process-wide totals without one. See the record-GET counter
   amendment below.)

6. **Unchanged.** The `queryfrag` wire and `PROTOCOL_VERSION` are unchanged.
   Cross-cluster federation is unchanged: a resolve-scope request still
   resolves the remote cluster's own snapshot, and its identities are matched
   against that snapshot.

### Consequences

- A compaction committed mid-query no longer fails an intra-cluster slice:
  the pinned records and objects stay readable for the query's duration under
  the `sys/gc` protection horizon the failure semantics above already rely on.
- A worker's per-slice metadata cost is proportional to its pinned segment
  count, not to the listing of the whole window.

## Amendment (2026-09-27): the worker exports its record-GET totals

<!-- amendment-applies: sections="Amendment (2026-09-26): a worker resolves each pinned segment from its own record" pointer="record-GET counter amendment" -->

Status: Accepted. Issue #1721.

### Context

Decision 5 above keeps record GETs off the query's accounting, for a reason
that stands: local execution never issues them, so charging them would fail a
query distributed that succeeds locally. It then observed that reporting them
as a resolve-phase figure needs a `queryfrag` field, and left them unreported
entirely. That is one step too far. Every object-store read this system makes
is reported under the phase that issued it, and a read charged to a handle
that is then dropped is a read nobody can see: a worker paying two record
GETs per pinned L1 part, or falling back to rewrite records across a whole
tenant, looks identical at the `/metrics` surface to one paying none.

### Decision

1. **A worker exports its record-GET totals as process-wide counters.**
   `ravel_distrib_fragment_record_get_requests_total` and
   `ravel_distrib_fragment_record_get_bytes_total` render beside the other
   `ravel_distrib_fragment_*` series, under the same closed `{mode}` label and
   with no tenant, shard, or worker label (ADR-0044 section 4). The bytes are
   wire bytes as the store served them, so a GET that missed contributes a
   request and no bytes.

2. **What decision 5 above still decides, unchanged.** Record GETs remain
   outside the slice's accounting, outside `max_bytes_scanned` and
   `max_s3_requests` on both the worker and the coordinator, and absent from
   the slice summary. A PER-QUERY resolve-phase figure still needs a
   `queryfrag` field and is still a separate decision; these counters are per
   process, not per query, and answer a different question.

3. **Every resolve reports, including one that refuses.** The totals are read
   after the resolve finishes, whether it resolved every identity or stopped
   at the first refusal, so a slice that failed `Unsupported` on a bad record
   still reports the GETs the store served for it.

### Consequences

- The resolve phase's request and byte cost is attributable from a scrape,
  with no wire change and no `PROTOCOL_VERSION` bump.
- Dividing the two counters gives the mean record size; dividing the request
  counter by `ravel_distrib_fragment_requests_total` gives the mean pinned
  segments per slice, against which a rewrite-record fallback shows up as a
  rise.

## Amendment (2026-09-27): a retryable record GET on the coordinator's own attempt

<!-- amendment-applies: sections="Amendment (2026-09-26): a worker resolves each pinned segment from its own record" pointer="local-attempt amendment" -->

Status: Accepted. Issue #1721.

### Context

Decision 3 above reads "fails the slice `Unavailable` instead, so only that
slice is re-dispatched, as for a lost worker." That holds for a slice a
coordinator dispatched to a worker. It does not hold for a slice the
coordinator runs itself, and two of the three paths through
`RoutingSliceFetcher::dispatch` are exactly that:

- A self-mapped or unroutable slice is handed straight to local execution,
  with no remote attempt before it and no fallback after it.
- The final fallback, after a remote worker and its one re-dispatch have both
  failed, is also local execution.

The coordinator treats an `Unavailable` summary as terminal, because on the
remote path it means every attempt including the local one was already spent.
So on the self-mapped path a single throttled record GET failed the whole
query with no retry at all, where the catalog re-resolve this design replaced
answered the same blip with one re-resolve and retry. That is a regression
this ADR's own invariant forbids: a query that succeeds locally must not fail
because it was distributed.

### Decision

1. **A retryable record GET on a LOCAL attempt fails the slice
   `SnapshotInvalidated`, not `Unavailable`.** The coordinator answers that
   status with one re-resolve and one retry, which is the recovery the catalog
   re-resolve had. Both local arms take it: the self-mapped or unroutable
   slice, and the fallback after the remote ladder is exhausted. An inbound
   fragment served for another coordinator is unchanged and still fails
   `Unavailable`, because that coordinator really can re-dispatch it.

2. **Only the resolve phase moves.** A fetch-phase `Unavailable`, which says
   the segment reads themselves are failing, stays terminal on every path. A
   record that is missing, unreadable, fails verification, or disagrees with
   the identity stays `Unsupported` on every path, and a malformed identity
   stays `BadData`: neither is retryable at any worker, so re-resolving a
   snapshot that was never the problem would only spend a round.

3. **Which caller this is, is known where the decision is made.** The worker
   service is told it is executing a local attempt, rather than the
   coordinator inferring the phase from a status message it cannot parse
   reliably. Nothing on the wire changes, and `PROTOCOL_VERSION` is unchanged.

### Consequences

- A store blip on one record costs a re-resolve and retry on a single-process
  or self-mapped deployment, instead of failing the query.
- The remote failure ladder is unchanged end to end: primary, exactly one
  re-dispatch, local, and a typed failure only if local fails too.

## Amendment (2026-10-04): log and span coverage without a production decoder

<!-- amendment-applies: sections="Amendment: log and span distributed fan-out" pointer="log and span coverage amendment" -->

Status: Accepted. Issue #1946, epic #1678.

### Context

"Shipped status" in the log and span fan-out amendment above records the
per-signal fetch, merge and federation machinery as present and tested. Issue
#1912 then removed the coordinator's only decoders for `LogRecordFrame` and
`SpanFrame` (`decode_log_slice_frames`, `decode_span_slice_frames`), which held
a whole slice in memory, and the differential suites that drove them over the
loopback worker went with them. `RemoteSliceFetcher` no longer overrides
`fetch_logs` or `fetch_spans`. The worker's log and span slice serving
(`run_slice_logs`, `run_slice_spans`) and the coordinator's fan-out
(`Distributed::fetch_logs`, `fetch_spans`, their fold, merge and status
precedence) stayed in the tree with nothing exercising them end to end.

### Decision

1. **The end-to-end coverage comes back now.** The worker's log and span slice
   serving and the coordinator's log and span fan-out are driven over the
   in-process loopback worker by tests in
   `crates/ravel-query/src/distrib/tests.rs`: property-based differentials
   against the local read under the stated total orders, run on every signal
   the worker serves through `run_slice_logs` (Logs, Alerts, Audit) and on
   Spans; a byte-identical record and a byte-identical span in two segments on
   two shards, both copies kept by the merge as `docs/consistency-model.md`
   requires; plus the status precedence, worker-side erasure, both decode caps
   and a slice stopped at its deadline.
2. **The decoders those tests use are test support.**
   `LogSliceStreamDecoder` and `SpanSliceStreamDecoder` mirror
   `SliceStreamDecoder`: the same per-slice frame and wire-byte caps, the same
   typed refusals, a typed refusal for a frame of another signal, and a
   terminal summary that ends the slice. They are compiled only under
   `cfg(test)`; the crate gains no public decoder for log or span frames.
3. **Production stays unwired.** No production caller dispatches
   `Distributed::fetch_logs` or `fetch_spans`: a log or span query runs
   locally and never becomes a slice. The `SliceFetcher` defaults for
   `fetch_logs` and `fetch_spans` keep answering `Unsupported`. Wiring a
   production caller needs a production bounded decoder and is its own
   decision.

### Consequences

- A regression in the worker's log or span serving, or in the coordinator's
  log or span fan-out, fails a test again, although no production path
  dispatches either signal.
- The test decoders are not a contract. A production decoder is written and
  reviewed against `SliceStreamDecoder`'s caps on its own terms; it does not
  inherit these by being promoted out of `cfg(test)`.

## Amendment (2026-12-02, #4804): a pushed slice enforces the series and sample caps on the worker too

<!-- amendment-applies: sections="Amendment: the whole budget goes to every slice, and workers clamp to their own" pointer="pushed-slice caps amendment" -->

Decision 4 of the budget amendment leaves a pinned slice's series and sample
counts to the coordinator, which folds and re-checks them as slices land. That
holds for a slice that returns raw runs. A slice that answers an aggregation
pushdown request (ADR-0103) returns one count per series and no samples, so
until this amendment no process counted that matcher set's series or samples
against the query's caps (#4804).

A pinned slice that carries a partial-aggregate request now enforces
`max_series` and `max_samples` at `min(wire, own)`, as decision 3 does for
bytes, and refuses with `BudgetExceeded` and its spend, which the coordinator
renders as decision 5's typed refusal. The coordinator also counts the pushed
partials against `max_series` and their summed `samples_returned` against
`max_samples` as slices land, and adds both to the query's own fold totals.
The pushdown is taken only when every other selector of the query names a
different metric by an equality `__name__` matcher, so no other selector reads
a series of the pushed matcher set, and a query then refuses at the same
thresholds on the pushed and the local route unless a worker's own cap is
below the query's.
`samples_returned` is the number of deduplicated samples the worker merged for
the matcher set, staleness markers and samples outside the reduction window
included: what the local fold charges for the same matcher set. A worker built
before this amendment reports only the in-window samples it counted and does
not refuse, and the protocol version does not tell the two apart, so while
such a worker serves a pushed slice during a rolling upgrade the sample
threshold on the pushed route can sit above the local one; the series
threshold does not move, since the coordinator counts the partials themselves.
A worker whose own cap is below the query's refuses first, naming its own cap,
as decision 3's clamp does for bytes.

Every slice still carries the whole budget, so a slice that alone exceeds a
cap means the query does, and no per-slice share returns. A raw pinned slice
is unchanged.

Refs: #4804, #4802

## Amendment (2026-12-04, #4805): what a SQL slice prunes, its budgets and its spans

<!-- amendment-applies: sections="Decision|Performance|Operational model" pointer="SQL slice amendment" -->

Three statements in the sections named above describe the PromQL lane, or
neither lane, and not the Flight SQL lane as built. This amendment records
what the SQL lane does and decides how its slices are budgeted.

### 1. A metrics SQL slice applies no matcher and no time bound

A worker serving a Flight SQL slice scans every series of its pinned segments.
`RavelTableProvider::worker_fragment` (`crates/ravel-sql/src/provider.rs`)
hands `build_merge` an empty matcher list and no series set, and the
`RsegScanExec` that `build_merge` builds takes no time bound. The coordinator
applies every filter above its own plan: the provider reports every filter
`Inexact` (`supports_filters_pushdown`), and the distributed branch of its
`scan` pushes no filter to the workers. The bytes a SQL slice streams to the
coordinator are therefore neither matcher-pruned nor window-clipped, unlike
the Decision's and the Performance section's description of a worker's
fetch. Worker-side matchers and pruning for SQL slices are separate work
(ADR-4802, track T7).

### 2. SQL slices follow the budget amendment's decisions 1, 3 and 5

- Decision 1: every slice ticket carries the coordinator's effective byte,
  request and segment limits, whole, with no per-slice share
  (`SqlExecutor::plan_distributed_slices_for`). They are the request's budgets
  clamped against the coordinator's ceilings; Flight carries no request
  budget, so for a Flight SQL statement they are the coordinator's configured
  ceilings. The ticket's budgets block has existed since ticket version 8, so
  filling it changes no version.
- Decision 3: the worker runs the slice under `min(ticket, own)` for bytes and
  requests (`SqlExecutor::worker_fragment_stream`), checked once per completed
  fetch against that slice's own store bytes and requests. Unlike the wire
  value 0 of decision 3, a bounded 0 on the ticket is a real limit of zero:
  the ticket spells "no limit" as unlimited. The segment limit
  is carried and clamped, and only the coordinator's resolve checks it: a
  slice holds a subset of the already-admitted snapshot and its ticket does
  not say which of its segments are sealed. The worker's own per-partition
  `max_series` applies and counts every series of a segment, since the slice
  has no matchers (section 1).
- Decision 5: a worker's refusal under the byte, request, segment or series
  cap arrives as `FAILED_PRECONDITION` with the refusal's own text, and the
  coordinator parses it back into the typed error. That refusal ends the
  slice: no re-dispatch to another worker and no coordinator-local read, and
  the client receives the worker's status and message. It ends the slice
  even when another location's own limits would serve it. A worker's memory
  refusal is parsed back too but is not final: it keeps the re-dispatch and
  local-read steps, as decision 5 keeps a fetch-memory refusal retryable. Any
  other status stays an untyped failed attempt. When every step fails and the
  last cause is of the budget class, such as the coordinator's own local read
  refusing under the byte limit, that cause reaches the client instead of the
  generic execution failure.

The SQL lane differs from decision 2 in two ways. The coordinator folds each
worker batch's decoded in-memory size (`RecordBatch::get_array_memory_size`)
against the byte limit, summed over all slices, not the store bytes the
workers fetched. And nothing sums store requests across slices, so the
request limit binds each slice alone.

### 3. Per-slice spans nested under the phase spans do not exist

The Operational model's per-slice tracing spans nested under the existing
phase spans were never built on either lane. On the PromQL lane the queryfrag
request's `trace_context` is sent empty at all four production sites
(`crates/ravel-query/src/distrib/mod.rs`, three sites, and
`crates/ravel-query/src/distrib/federation.rs`) and nothing reads it. On the
SQL lane the worker's span, `flight_sql_slice_fragment`
(`crates/ravel-sql/src/flight/service.rs`, `slice_do_get`), is opened in the
worker's process with no propagated parent: a slice `DoGet` carries no
metadata. Per-slice figures come instead, on the PromQL lane, from the
worker's slice report in the fragment summary, rendered per slice under
`timings.fanout` (docs/query-engine.md, "The worker's slice report
(ADR-4802)"), and on the SQL lane from the Flight SQL statement figures log
line (docs/guides/observability.md, "Flight SQL statement figures").

Refs: #4805, #4802
