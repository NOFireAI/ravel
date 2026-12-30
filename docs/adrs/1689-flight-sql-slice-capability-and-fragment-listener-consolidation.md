# ADR-1689: Flight SQL slice capability and fragment listener consolidation

Status: Accepted (2026-09-16). Amends ADR-0071 (the "dedicated fragment
listener and per-tenant fragment capabilities" amendment, decisions 1 to 3).
Issues #1689 and #1690.

Amends: ADR-0071 (the dedicated fragment listener amendment, decisions 1 to 3)

## Context

ADR-0071 has two distributed lanes. The PromQL lane dials a worker's
`SeriesFetch` surface; the SQL lane dials a worker's Flight `DoGet`. The
amendment moved the PromQL lane onto a dedicated TLS listener with a
per-tenant, per-query, expiring capability. The SQL lane did not move, and
it still authenticates each slice with the client's own credential.

What the code does today:

- The coordinator's `FlightWorkerSliceClient` holds the inbound request's
  gRPC metadata, which carries the tenant bearer token
  (`crates/ravel-sql/src/distributed.rs:458-464`), and installs it verbatim
  on every worker `DoGet` (`crates/ravel-sql/src/distributed.rs:529`). The
  service constructs the client with `request.metadata().clone()`
  (`crates/ravel-sql/src/flight/service.rs:563`).
- The worker resolves the tenant from that metadata through `FlightAuth`
  and only then compares it with the ticket's tenant
  (`crates/ravel-sql/src/flight/service.rs:436-452`). A slice ticket is
  recognized by `slice_count > 1`
  (`crates/ravel-sql/src/flight/service.rs:487`).
- The SQL lane dials `http://{flight_sql_endpoint}`, the public gRPC
  listener, in plaintext (`services/ravel-server/src/sql_distrib.rs:85-90`).
  The fix for #1296 chose that route because the dedicated fragment
  listener serves no Flight service, so dialing it failed on scheme and on
  service. `QueryWorkerRecord` gained `flight_sql_endpoint` for this
  (`crates/ravel-fleet/src/query_workers.rs:138-143`).
- The SQL ticket key is derived from the first fragment key
  (`services/ravel-server/src/config.rs:3137-3142`,
  `services/ravel-server/src/sql_distrib.rs:150-155`). One key file covers
  both lanes.
- Without `--fragment-listener`, the public gRPC listener mounts the
  fragment service in the `Combined` role
  (`services/ravel-server/src/lib.rs:3030-3038`,
  `services/ravel-server/src/distrib.rs:445-460`). In that layout the
  coordinator dials plaintext (`services/ravel-server/src/distrib.rs:1101`),
  so the fragment capability travels in the clear.
- The dedicated listener presents a server identity and asks for no client
  certificate (`services/ravel-server/src/lib.rs:3088`). The coordinator
  pins the CA and the fixed server name `ravel-fragment`
  (`services/ravel-server/src/distrib.rs:438`, `:1114-1121`).

The slice ticket already has most of a capability's shape. It is a
keyed-BLAKE3 MAC over a fixed layout that carries the tenant, an absolute
`deadline_ns`, the slice index and count, and the exact segment set
(`crates/ravel-sql/src/flight_ticket.rs:63-100`). The worker refuses an
expired ticket (`crates/ravel-sql/src/flight_ticket.rs:674-676`). What it
lacks is a key of its own, a listener of its own, and a worker that trusts
the ticket's tenant instead of a forwarded credential.

Two pieces of #1690 are already dispatched and are not decided again here.
Task T8a requires client certificates on the dedicated listener and makes
the coordinator present its own identity.
Task T10c renders the NetworkPolicy that restricts the fragment port to
cluster pods (see the operator-rendering amendment below: follow-up task 3
renders it instead). This ADR builds on both.

## Decision

1. **SQL slice `DoGet` moves to the dedicated fragment listener.** The
   dedicated listener mounts the Flight service beside `SeriesFetch`, in a
   `SliceOnly` role: it accepts `DoGet` carrying a slice ticket
   (`slice_count > 1`) and answers every other Flight and Flight SQL method
   with `permission_denied` (see the refusal-codes amendment below for the
   codes each method actually returns). The public gRPC listener keeps the
   client Flight SQL surface and, once a dedicated listener is configured,
   rejects a slice ticket outright (a ticket it recognises as one; see the
   same amendment), the mirror of `PublicFederation`
   rejecting `Pinned` (`services/ravel-server/src/distrib.rs:878-896`).
   The SQL lane dials `fragment_endpoint` over the same pinned-CA TLS
   channel configuration the PromQL lane builds. `FlightWorkerSliceClient`
   takes an optional `tonic::transport::ClientTlsConfig` built by the
   server, so ravel-sql states what it needs and the server supplies it,
   the same seam `WorkerEndpoints` already uses. `flight_sql_endpoint`
   leaves `QueryWorkerRecord`; the field existed only because the dedicated
   listener served no Flight service. It leaves in release B, with the
   plaintext path, not in release A (see the operator-rendering amendment
   below).

2. **The slice ticket is the capability, under its own key.** No client
   credential is forwarded. The claims are the ticket's existing fields:
   tenant, `deadline_ns` as the expiry, slice index and count, and the
   segment set. The key comes from a new `--sql-ticket-key-file`, with the
   same file shape and rotation rule as `--fragment-key-file`: the first
   key mints, all keys verify (`parse_fragment_keys`,
   `services/ravel-server/src/config.rs:5137`, is reused). Two MAC keys are
   derived from each file key with distinct `blake3::derive_key` contexts,
   the pattern `derive_ticket_key` already uses
   (`crates/ravel-sql/src/flight_ticket.rs:284-300`): one for client
   whole-set tickets, one for slice capabilities. A ticket minted for one
   surface fails the MAC on the other by construction. The derivation of
   the SQL secret from the first fragment key is deleted. The ticket layout
   is unchanged, so `RFT1` keeps its version.

   Worker-side verification is stateless: MAC under any configured SQL key,
   `is_expired` against the injected clock, `slice_count > 1`, and the
   listener role. The tenant the slice executes under is the ticket's
   tenant. `FlightAuth::tenant` is not called on this path; there is no
   metadata to resolve. Rejects are typed and counted with a closed reason
   label (missing, bad MAC, expired, wrong surface), matching the fragment
   capability counter.

3. **`PROTOCOL_VERSION` moves 4 to 5**
   (`crates/ravel-query/src/distrib/codec.rs:67`). A v5 worker's public
   listener rejects slice tickets and its record carries no
   `flight_sql_endpoint` (from release B; see the operator-rendering
   amendment below); a v4 coordinator must never dial it. The routing
   rule from the ADR-0071 amendment handles both directions at zero round
   trips: a version-skewed worker is dropped at routing time and its slices
   run coordinator-local. No frozen persistent format changes. The ticket
   is an ephemeral MAC'd blob (`crates/ravel-sql/src/flight_ticket.rs:45`),
   `QueryWorkerRecord` is transient heartbeat state, and no proto under
   `proto/` changes. The format-change procedure does not apply and no
   migration class is assigned.

4. **`FragmentListenerRole::Combined` is removed one release after the
   operator renders the dedicated listener.** Release A ships this ADR's
   implementation: a process on `--distributed-query` without
   `--fragment-listener` still selects `Combined`, and startup logs one
   warning naming release B and the flags it will require. In the same
   release the operator renders, for every `RavelCluster` with distributed
   query on, the dedicated listener, the certificate Secret mounts, the SQL
   ticket key mount, and the T10c NetworkPolicy
   (see the operator-rendering amendment below: follow-up task 3 renders
   that policy itself rather than T10c, from the CRD block that turns this
   on). Release B, the
   next release after that operator rendering ships, deletes `Combined`:
   `Cli::validate` refuses `--distributed-query` without `--fragment-listener` and
   `--sql-ticket-key-file`, beside the existing pairing checks
   (`services/ravel-server/src/config.rs:4556-4570`); the public gRPC
   listener's fragment role is always `PublicFederation`; and the plaintext
   dial (`client_tls: None`) is deleted, so every intra-cluster fragment and
   slice dial is TLS with a client certificate; `--remote-cluster` federation
   keeps its own per-remote TLS setting (shipped; see the release B amendment
   below).

```mermaid
flowchart LR
    subgraph client [Client trust domain]
        CL[Client with tenant credential]
    end
    subgraph cluster [Cluster trust domain]
        subgraph coord [Coordinator]
            FI[GetFlightInfo: whole-set ticket, client-ticket key]
            MINT[mints slice tickets: slice key, tenant, deadline, segments]
        end
        subgraph worker [Worker]
            PUB[public gRPC listener: Flight SQL for clients, rejects slice tickets]
            DED[dedicated TLS listener, client cert required: SeriesFetch Pinned and Flight SliceOnly]
        end
        S3[(object store)]
    end
    CL -->|tenant credential, resolver chain| FI
    FI --> MINT
    MINT -->|TLS, no authorization metadata, slice ticket only| DED
    CL -.->|slice ticket presented here is refused| PUB
    DED -->|tenant from the ticket| S3
```

## Rejected alternatives

- **Keep slice `DoGet` on the public listener and only replace the
  credential.** This is where the #1296 fix left the lane. The capability
  would still travel in plaintext, a public-surface incident would still
  reach intra-cluster reads, and the port could not get a NetworkPolicy
  stricter than the public one. ADR-0071 amendment rejected alternative 6
  lost on the same grounds.
- **Reuse the fragment key and `FragmentClaims` as the SQL capability, sent
  as metadata beside the ticket.** The fragment claims bind `query_id` and
  `signal`; the slice ticket already binds tenant, expiry, and the exact
  segment set under a MAC. Two credentials on one request doubles the
  verification surface, and #1690 asks that one key file stop covering
  both lanes.
- **A fifth listener for SQL slices.** Another port, certificate, and
  policy for the same trust boundary. Both lanes carry a cluster-internal,
  per-tenant, expiring capability from a coordinator to a worker under one
  CA; one listener is the boundary.
- **Forward the client credential, but over TLS.** The long-lived token
  would still land on every worker that serves a slice, and a worker would
  hold a credential far wider than the one slice it serves. The #1689
  effect stands with the wire encrypted.
- **Keep `Combined` for zero-configuration deployments.** It is the
  plaintext path #1690 describes, and a default that silently downgrades
  the posture contradicts ADR-0050's by-construction stance. One warning
  release and then a startup refusal is the bounded cost.
- **Add `sql_slice_endpoint` to the record without a version bump.** A v4
  coordinator would dial the field it knows on a v5 worker whose public
  listener now refuses slice tickets. The query would still fall back
  locally, but only after one failed round trip per slice. The version
  filter costs zero round trips.

## Consequences

- The credential on a slice `DoGet` names one tenant, one segment set, and
  one deadline, and the long-lived client token never leaves the
  coordinator. The mint key for slices is the SQL ticket key, held under
  the same custody posture as the fragment key (ADR-0072).
- For an operator: `--sql-ticket-key-file` is a new flag, required with
  `--distributed-query` from release B, optional before it. It also enables
  cross-node redemption of client whole-set tickets behind a balancer,
  which the per-process random key never allowed. From release B,
  `--distributed-query` requires the dedicated listener and its
  certificates. The flags reference, the distributed-query guide, and the
  operations guide change in the same commit as each release's code.
- The client-visible Flight SQL surface is unchanged: one endpoint, one
  whole-set ticket, redeemed with the client's credential on the public
  listener.
- A mixed v4/v5 fleet loses parallelism for one rolling deploy, never
  correctness or availability, exactly as the ADR-0071 amendment's skew
  rule already provides.
- ADR-0071's statement that the dedicated listener "serves `Pinned` only"
  now reads "serves `Pinned` fragment fetches and SQL slice `DoGet` only".
  The amendment's decisions on TLS, CA pinning, capability shape for the
  PromQL lane, and the skew rule are unchanged.
- Follow-up work, as tasks:
  1. ravel-sql: drop `credentials` from `FlightWorkerSliceClient`, accept a
     client TLS configuration, derive the two keys per file key, gate the
     worker path on listener role and `slice_count`, and add the
     acceptance test
     `flight_distributed::worker_do_get_carries_no_authorization_and_resolves_ticket_tenant`
     plus a sibling that refuses a bad or expired slice ticket.
  2. ravel-server: mount the Flight service on the dedicated listener in
     the `SliceOnly` role, dial `fragment_endpoint` over TLS from the SQL
     lane, remove `flight_sql_endpoint`, bump `PROTOCOL_VERSION`, add
     `--sql-ticket-key-file`, log the release A warning, and update the
     docs named above. Removing `flight_sql_endpoint` moved to task 4 (see
     the operator-rendering amendment below).
  3. ravel-operator: render the dedicated listener, its Secret mounts, and
     the SQL ticket key for every distributed-query `RavelCluster`, after
     T10c lands (it no longer waits on T10c; see the operator-rendering
     amendment below). The task renders the NetworkPolicy itself, from the CRD
     block in the operator-rendering amendment below.
  4. Release B: delete `Combined`, add the `Cli::validate` refusals, and
     delete the plaintext dial path, with the guide's "without the flag"
     paragraph removed in the same commit. Done; see the release B amendment
     below.

## Amendment (2026-09-28): the refusal codes on each listener

<!-- amendment-applies: sections="Decision" pointer="refusal-codes amendment" -->

Decision 1 said the `SliceOnly` listener answers every method other than a
slice `DoGet` with `permission_denied`. As implemented in follow-up task 2 it
refuses every such method, and no method other than a slice `DoGet` returns
data, but not all with that code. The client Flight SQL methods the service
implements answer `permission_denied`. The methods it does not implement
(prepared statements, `Handshake`, `ListFlights`, `PollFlightInfo`,
`GetSchema`, `DoPut`, `DoExchange`) answer `unimplemented`, as they do on
the public listener. `ListActions` returns its static action list. A `DoGet`
that is not a valid slice capability answers `unauthenticated` (`missing`,
`bad_mac`, `expired`), or `permission_denied` (`wrong_surface`) for a client
whole-set ticket. The security property the decision rests on, that the
dedicated listener serves no client data, holds under every one of these.

Decision 1 also said the public listener rejects a slice ticket outright. It
recognises a slice ticket only when the ticket's MAC verifies under this
node's slice keys; that ticket is refused as `wrong_surface` and counted. A
forged ticket, or one minted under a key this node does not hold, is not
recognised as a slice ticket: it takes the client path and is refused there
(`unauthenticated` without a client credential, `invalid_argument` with
one), uncounted. It reads nothing either way.

## Amendment (2026-10-03): the operator-rendering amendment

<!-- amendment-applies: sections="Context|Decision|Consequences" pointer="operator-rendering amendment" -->
<!-- amendment-supersedes: phrase="T10c renders the" pointer="operator-rendering amendment" -->
<!-- amendment-supersedes: phrase="the T10c NetworkPolicy" pointer="operator-rendering amendment" -->
<!-- amendment-supersedes: phrase="T10c lands" pointer="operator-rendering amendment" -->

Two owner decisions recorded on #1690 change this ADR.

First, `flight_sql_endpoint` leaves `QueryWorkerRecord` in release B, with
the plaintext path, not in release A as decision 1 said. Release A's
plaintext path, a coordinator without `--fragment-listener`, still dials
that field for SQL slices, so removing it in release A would break the
layout release A still supports. Decision 3's version bump stands: the v5
record keeps the field until release B, and a version-skewed worker is
still dropped at routing time. The removal moves from follow-up
task 2 to task 4.

Second, follow-up task 3 renders distributed query from an explicit block
on the `RavelCluster` query spec, and renders the fragment NetworkPolicy
itself rather than waiting on a separate T10c change:

```yaml
spec:
  query:
    distributedQuery:
      enabled: false              # default; an explicit opt-in
      fragmentTlsSecretRef:       # keys tls.crt, tls.key
        name: <secret>
      fragmentCaSecretRef:        # key ca.crt
        name: <secret>
      fragmentKeySecretRef:       # key keys
        name: <secret>
      sqlTicketKeySecretRef:      # key keys
        name: <secret>
```

Every field is optional in the schema. With `enabled: true` and all four
references set, the operator renders on the query Deployment
`--distributed-query`, `--fragment-key-file`, `--sql-ticket-key-file`,
`--fragment-listener 0.0.0.0:4319`, the three `--fragment-tls-*` flags, and
`--advertise-fragment-endpoint` set to the pod IP from the downward API,
with each file flag pointing into a read-only mount of its Secret and the
fragment port declared on the container. It also applies a NetworkPolicy
owned by the `RavelCluster` that admits port 4319 on the query pods only
from the query pods of the same cluster, and admits every other port the
query container declares from any source, so client and probe traffic is
unchanged. With `enabled: true` and any reference unset, the reconcile
renders none of it and records `Degraded` with reason
`DistributedQuerySecretRefMissing`, naming each unset field. With the block
absent or disabled, none of it renders and the NetworkPolicy is deleted.
The operator's ClusterRole gains `create`, `patch`, and `delete` on
`networkpolicies`.

## Amendment (2026-10-09): the release B amendment

<!-- amendment-applies: sections="Decision|Consequences" pointer="release B amendment" -->

Follow-up task 4 shipped (issue #2664). Its gate held: the operator rendering
of follow-up task 3 shipped in v0.21.0, and v0.22.0 and v0.23.0 were cut
after it. What shipped:

- `FragmentListenerRole::Combined` is deleted, with the release A startup
  warning and every branch that served the `Combined` layout. The public gRPC
  listener mounts the fragment service as `PublicFederation` and the Flight
  service as `ClientOnly`; the dedicated listener mounts them as
  `DedicatedFragment` and `SliceOnly`.
- `Cli::validate` refuses `--distributed-query` without `--fragment-listener`,
  and without `--sql-ticket-key-file` in a build that serves Flight SQL, each
  error naming the missing flag and this ADR. Decision 4 names both flags
  without that qualifier. A build without Flight SQL has no SQL lane and no
  SQL ticket to key, so it is refused only for the missing
  `--fragment-listener`. The published image serves Flight SQL.
- The plaintext dial is deleted. `RoutingSliceFetcher` takes its client TLS
  configuration as a required argument and dials `https` only, and the SQL
  roster names `https://{fragment_endpoint}` only. The server supplies the
  pinned-CA configuration with this process's client certificate to both.
  ravel-sql keeps decision 1's optional `ClientTlsConfig` seam and its own
  `FlightListenerRole::Combined` default for an embedding with one listener;
  the server mounts neither the plaintext dial nor `Combined`.
- `flight_sql_endpoint` left `QueryWorkerRecord`, its constructors and the
  heartbeat encoding. A heartbeat object written before release B that still
  carries the field decodes, and the field is ignored. The record is transient
  heartbeat state, so this needed no version bump. A release B coordinator
  dials a previous-release worker that ran without `--fragment-listener` over
  TLS at the public gRPC address that worker advertised; the handshake fails
  and the slice is re-dispatched or runs coordinator-local.
- No SQL ticket key is derived from the first fragment key on any server path,
  as decision 2 required: settings without `--sql-ticket-key-file` fail the SQL
  lane's setup.
- The heartbeat publishes one endpoint, so `--advertise-fragment-endpoint`
  applies to the fragment listener alone. A wildcard `--listen-grpc` is no
  longer a published listener, and the issue #1724 refusal of an advertised
  port without `--fragment-listener` is gone with the layout it guarded.
- A new coordinator-side counter, `ravel_sql_slice_tls_dials_total{mode}`,
  counts SQL slice fetches dialed over TLS. No metric or label was removed.
