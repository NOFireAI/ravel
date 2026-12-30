# ADR-0034: Kubernetes operator, kind development environment, and k8s CI lane

Status: Accepted

Amends: ADR-1696 (the kind environment's upload integrity setting), ADR-1727 (the launchers that create a bucket), ADR-4158 (D8, the contract job's backends)
Amended-by: ADR-0050, ADR-0106, ADR-1731
Superseded-by: ADR-0065 (the single-replica maintain pin and Recreate)

Deployment and operations tooling only: no change to any frozen contract
(RSEG layout, proto schemas, series identity, commit tokens, object key
layout) and no change to ingest or query semantics.

Amended by ADR-1731 (operator listener, probes and supported topology).

## Context

`services/ravel-server` is one binary with `--mode all|gateway|query|
maintain`, configured entirely by CLI flags and env vars: listen
addresses (HTTP 4318, gRPC 4317), `--store memory|s3`, `--shards` (must
match across gateway and query), repeatable `--tenant-token
TOKEN=TENANT`, S3 endpoint/bucket/region/credentials, fold and maintain
intervals, retention defaults and per-tenant overrides. Every mode is
documented as disposable and stateless: object storage is the only
durable state, any process can be killed at any time, there is no leader
election and nothing to back up besides the bucket. SIGTERM is already
handled.

Two gaps matter for Kubernetes. First, no health endpoints exist;
docs/architecture.md claims maintain mode binds HTTP "for liveness only"
but that router is empty, so "liveness" today means a TCP accept.
Second, no deployment tooling of any kind exists: no Dockerfile, no
manifests, no chart. The only precedent is `deploy/docker-compose/
minio.yml` and the CI `object-store-contract` job, which runs MinIO via
`docker run`, waits with a retry loop, and runs the env-gated
`minio_contract` test.

Every mode enforces `Capabilities::mandatory()` at startup
(consistent_read, consistent_list, create_if_absent, cas_version,
suffix_range, upload_checksum, prefix_list); maintain additionally
requires multipart. `ravel-server` hardcodes `force_path_style: true`
and derives `allow_http` from the presence of a custom endpoint.

Floci, the requested fake S3 backend, is a LocalStack-class emulator
shipped as a single native-binary container, S3 on port 4566,
path-style addressing (compatible with the hardcoded path-style),
env-var configured. It has no upstream Helm chart, manifests, or
operator; wiring it into a cluster is this epic's work. Whether floci's
S3 implements Ravel's mandatory capability set (conditional PUT for
create_if_absent, cas_version, suffix range GET, multipart) is
unverified. That is the largest open risk in this design and is handled
explicitly in decision 8. (floci has since been dropped: see the RustFS-only
fake S3 amendment below.)

CI is 7 jobs on `ubuntu-latest`; a `free-disk-space` composite action
exists for disk-hungry jobs.

## Decision

![Ravel Kubernetes operator reconcile loop](../diagrams/k8s-operator-reconcile.svg)

1. **Operator in Rust with kube-rs.** New crate
   `services/ravel-operator` using `kube`, `kube-runtime`,
   `k8s-openapi`, and `schemars` (CRD schema derived from the Rust spec
   structs). The workspace gates apply unchanged: fmt, clippy with `-D
   warnings`, `unsafe` forbidden, no unwrap/expect in production paths,
   nextest. The reconcile loop is small (one CRD, stateless Deployments
   and Services), well within kube-rs's proven range. `kube`,
   `kube-runtime`, `k8s-openapi`, and `schemars` are genuinely new
   external dependencies and are flagged as such.

2. **One namespaced CRD, `RavelCluster`**, group `ravel.nofire.ai`,
   version `v1alpha1`. Spec fields map onto the existing flag surface:
   - `image`, `imagePullPolicy`.
   - `shards`: feeds both gateway and query args, so the must-match
     invariant is unrepresentable to break. Immutable after creation
     via a CEL validation rule; safe resharding is out of scope.
   - `storage.s3`: `bucket`, `region` (default us-east-1), optional
     `endpoint`, `credentialsSecretRef` (keys `accessKeyId`,
     `secretAccessKey`, injected as `RAVEL_S3_ACCESS_KEY` /
     `RAVEL_S3_SECRET_KEY` via `valueFrom`; optional since
     `storage.s3.auth: podIdentity`, see the Pod Identity storage
     credentials amendment below). The memory store is not
     representable in the CRD: a non-durable per-process store is
     incoherent across multiple pods. This is a deliberate mismatch
     with the CLI, stated here rather than papered over.
   - `tenantTokensSecretRef`: a Secret whose keys are tenant names and
     values are tokens. The operator injects each value as an env var
     from a `secretKeyRef` and renders `--tenant-token
     $(RAVEL_TENANT_TOKEN_<i>)=<tenant>` using kubelet `$(VAR)`
     expansion, so token values never appear in the API object. They
     do still appear in process argv on the node; a native env or file
     token source in ravel-server would close that and is a named
     follow-up, not part of this epic. A checksum annotation on the
     pod template rolls pods when the Secret changes.
   - `gateway`: `replicas`, `resources`, `fold` (`disabled`,
     `intervalSecs`).
   - `query`: `replicas`, `resources`.
   - `maintain`: `enabled` (default true), `intervalSecs`,
     `resources`. No replica field (see decision 3).
   - `retention`: `default` plus a per-tenant map.
   - `status`: `observedGeneration`, per-mode ready replicas,
     conditions `Available`, `Progressing`, `Degraded`.
   The operator never sets `--dev-insecure-tenant-header` under any
   configuration; there is no CRD field that can produce it.

3. **Managed objects.** Deployments, never StatefulSets: gateway and
   query as RollingUpdate Deployments with a Service each (gateway
   exposes 4318 and 4317; query exposes 4318), listening on 0.0.0.0.
   Maintain runs as a single-replica Deployment with the `Recreate`
   strategy. Reasoning on maintain concurrency rather than assertion:
   the CAS commit protocol means a second concurrent maintainer cannot
   corrupt committed state (the CAS loser fails and retries; orphaned
   uploads are collected later), so brief overlap during a node failure
   degrades to wasted work, inside the crash-restart envelope the store
   already tolerates. But sustained N>1 multiplies object-store traffic
   for zero throughput, and GC's age-window has been validated against
   crash-restart, not against a long-lived concurrent peer. So the
   operator pins maintain to one replica, uses Recreate to avoid
   rolling-update overlap, and claims no at-most-one guarantee
   (Kubernetes cannot give one without leases; correctness does not
   require one). One-shot `ravel-cli maintain` subcommands stay outside
   the operator's scope.

   **Superseded note (ADR-0065).** The "sustained N>1
   multiplies object-store traffic for zero throughput" reasoning above
   no longer holds. ADR-0065 decisions 1 and 2 give every maintain
   process a self-owned heartbeat identity and partition
   `(tenant, signal, shard)` units across the live set by rendezvous
   hash, so a live N>1 divides the unit set instead of every replica
   re-walking all of it, with automatic takeover of a dead peer's units
   within `3 * heartbeat_interval`. The single-replica pin and Recreate
   strategy here were this decision's consequence, not an independent
   requirement, and are stale for that reason. The CRD's `maintain`
   block still has no `replicas` field (decision 3 above) and the
   Deployment strategy in this ADR is unchanged: widening the schema and
   switching the strategy is a follow-up for whoever next touches the
   operator, not done here.

4. **Health endpoints are in scope**, as the epic's prerequisite server
   task. `/healthz` returns 200 whenever the HTTP listener is serving
   (liveness: the event loop is alive). `/readyz` returns 200 once
   startup has completed: config parsed, the store capability gate
   passed, listeners bound; 503 before that. `/readyz` performs no
   object-store call per probe: a store operation on every kubelet
   probe of every pod adds real S3 cost, and a transient S3 blip would
   eject every pod from its Service simultaneously, an availability
   policy that deserves its own decision. Continuous store health
   probing is a named follow-up, not silently dropped. Maintain mode
   serves both routes on `--listen-http`, which makes
   docs/architecture.md's liveness claim true; that doc is corrected in
   the same commit. All modes get HTTP liveness and readiness probes on
   the HTTP port (the gRPC port has no health service and gets none).

5. **Container images.** One multi-mode server image (`--mode` rendered
   from the CRD) and one operator image, from a single multi-stage
   Dockerfile with two final stages. Builder: pinned
   `rust:<version>-bookworm`; server built `--release --features sql`
   (`flight-sql` stays off while unimplemented); `ravel-cli` is
   included in the server image for one-shot maintain and inspection.
   Runtime base: `gcr.io/distroless/cc-debian12:nonroot` for both.
   Reasons: glibc, so no untested musl allocator behavior; the
   distroless images ship `ca-certificates`, so `object_store`'s TLS
   path works against real AWS S3 while plain-HTTP floci/MinIO
   endpoints need nothing; no shell or package manager in the runtime
   layer. Same image serves production S3 and the fake-S3 dev path.

6. **kind development environment.** Manifests under `deploy/k8s/`:
   `floci.yaml` (Deployment plus Service on 4566, plus a bucket-create
   Job mirroring the minio.yml sidecar), `operator/` (CRD, RBAC,
   operator Deployment), `examples/ravelcluster-dev.yaml`. Scripts
   following the existing conventions (`set -euo pipefail`, trap
   cleanup, `wait_for` retry loops, `ROOT_DIR`):
   - `scripts/kind-up.sh`: create a kind cluster from a pinned node
     image, build both images (env overrides accept prebuilt tags and
     skip the build), `kind load docker-image`, deploy floci and wait,
     run the bucket Job, install the operator, apply the sample
     `RavelCluster`, `kubectl wait` for the `Available` condition.
   - `scripts/kind-demo.sh`: port-forward gateway and query, run an
     OTLP ingest plus query round-trip and assert the value, the same
     shape as `scripts/demo.sh`.
   - `scripts/kind-down.sh`: delete the cluster.
   CI runs these same scripts, so the local and CI paths cannot drift.

7. **CI lane.** One new job, `k8s-integration`, in
   `.github/workflows/ci.yml` on `ubuntu-latest`. Steps: the existing
   `free-disk-space` action first (kind node image, two Ravel images,
   and floci together consume several GB), the shared Rust cache, host
   `cargo build --release` of the two binaries (so the cache applies),
   image assembly from a runtime-only Dockerfile target that copies the
   prebuilt binaries, cluster provisioning with `helm/kind-action@v1`
   (pinned by SHA like the other actions), then `scripts/kind-up.sh`
   with the prebuilt image tags and `scripts/kind-demo.sh`. The demo
   script exits nonzero unless the round-trip asserted, so no grep
   proof-of-run is needed. Budget expectation: this becomes the 8th and
   slowest job, dominated by the release build; roughly 15 to 25
   minutes warm-cache. Acceptable for one job; if it grows past that,
   splitting the binary build into a shared artifact job is the named
   remedy.

8. **Floci capability gate, first task of the epic.** Add an env-gated
   `floci_contract` test beside `minio_contract` in
   `crates/ravel-object-store/tests/contract.rs` (gated on
   `RAVEL_FLOCI_URL` etc., default-skip, identical shape), and a CI
   step in the existing `object-store-contract` job that launches floci
   via `docker run` with the same wait-loop pattern as MinIO. The test
   runs the full contract suite plus the `Capabilities::mandatory()`
   and multipart probes. Everything downstream treats the backend as
   endpoint-plus-credentials, so the fake backend is a one-manifest
   choice. Fallback, decided now rather than discovered later: if floci
   fails any mandatory capability or multipart, the kind environment
   and CI lane ship with MinIO (already proven in this repo's CI),
   `deploy/k8s/floci.yaml` becomes `minio.yaml`, the failing
   capabilities are reported upstream, and floci adoption becomes a
   follow-up gated on the same contract test going green. The epic does
   not block on floci.
   (Decisions 5 to 8 no longer name the fake S3 backend that ships: see
   the RustFS-only fake S3 amendment below.)

9. **Documentation**, in the same commits as the behavior: a new
   `docs/guides/kubernetes.md` (operator install, CRD field reference,
   kind quickstart, probe semantics), a deployment section and the
   liveness correction in `docs/architecture.md` (which already governs
   `services/*` in the doc map), an index entry in `docs/README.md`,
   and a README.md pointer.

**Amendment (2026-09-07): pod and RBAC hardening are the operator's
responsibility (issue #126).** The rendered objects this ADR describes
shipped with no workload hardening, and the operator's ServiceAccount
held a cluster-wide `secrets` read. Both are now the operator's job, in
the same pure render path as everything else in decision 3:

- Every rendered container carries a SecurityContext: `runAsNonRoot`,
  `allowPrivilegeEscalation: false`, all Linux capabilities dropped, and
  a read-only root filesystem. The read-only root is correct because
  object storage is the only durable backend (no process writes local
  disk on any path the operator renders): the sole opt-in local write is
  the ADR-0046 disk cache, which the operator renders no `--cache-dir`
  flag for, so every rendered container runs RAM-only. A future CRD field
  that wires `--cache-dir` must add its own writable volume mount.
- Every rendered PodSpec carries a pod SecurityContext (`runAsNonRoot`
  and the `RuntimeDefault` seccomp profile) and preferred (soft), never
  required, pod anti-affinity spreading a tier's replicas across nodes.
  Preferred because a required rule would leave a single-node `kind`
  cluster (the reference environment, decision 6) unable to schedule a
  second replica.
- The operator renders one PodDisruptionBudget per tier
  (`maxUnavailable: 1`), applied and swept exactly like the Deployments,
  so a manual patch does not survive a reconcile. The budget protects a
  multi-replica tier during a voluntary disruption (a node drain): the
  eviction of a second pod is blocked once it would breach
  `maxUnavailable: 1`, so at least one replica keeps serving. A
  single-replica tier (the maintain default) is not protected and can
  still be drained to zero, which is intentional: `maxUnavailable: 1`
  permits evicting the one pod, and the operator does not force two
  replicas (the same reason the anti-affinity above is preferred, not
  required).
- The cluster-wide `secrets` grant is removed. The operator keeps its
  cluster-wide `RavelCluster` watch (decision 3) and reads each object's
  referenced Secrets in that object's own namespace, so `secrets get` is
  granted per namespace, never cluster-wide. The rule lives in a
  `ravel-operator-secrets` ClusterRole (a reusable definition that grants
  nothing on its own) bound by a namespaced RoleBinding in each served
  namespace; `ravel-system` ships bound, and
  `deploy/k8s/operator/secrets-rolebinding.yaml` is the template for every
  other namespace. A RoleBinding to a ClusterRole grants the rule only
  within that RoleBinding's namespace, so this confers no cluster-wide
  reach; a ClusterRoleBinding to it would, and the rbac lint asserts none
  exists. The Secret names are user-chosen CRD fields, not a fixed set, so
  `resourceNames` cannot enumerate them; a bare `secrets get` bound per
  namespace is the tightest grant that still works.

  Shipping the narrowing without the per-namespace binding was a
  regression, not a follow-up (issue #126): before this change the operator
  read Secrets for a RavelCluster in any namespace, and narrowing to a
  Role in `ravel-system` alone silently 403'd every RavelCluster elsewhere.
  Of the two remedies the finding offered, option (b) is taken here: keep
  the cluster-wide watch and bind per namespace, rather than option (a),
  restricting the watch to `ravel-system`. Option (b) preserves the
  multi-namespace reconcile the controller already implements (`Api::all`
  plus namespaced reads per object) and keeps the operator install guide's
  "watches RavelCluster cluster-wide and manages Deployments and Services in
  whatever namespace each RavelCluster lives in" true. Its cost is that a
  served namespace now carries an out-of-band precondition (the
  RoleBinding); so it does not fail silently, the reconciler maps a 403 on
  Secret resolution to a `Degraded` condition with reason `SecretsUnreadable`
  naming the namespace and Secret (`crate::controller::secret_error`),
  rather than a bare reconcile failure.

The container/pod SecurityContext, the PDB count, and the anti-affinity
shape are asserted at render level in `reconcile.rs` tests; a manifest
lint there (a text scan of `deploy/k8s/operator/rbac.yaml`, run by
`cargo test -p ravel-operator`) asserts the cluster-wide ClusterRole
grants no `secrets` and that the secrets read is bound only per namespace,
and a `controller.rs` test asserts the 403-to-`SecretsUnreadable` mapping.
The runtime behavior is left to the k8s CI lane (decision 8), and it is a
runtime behavior, not an admission one: Kubernetes admits a hardened pod,
and an operation that needs a dropped capability fails when it is attempted
at runtime, exactly as a write under `readOnlyRootFilesystem` fails at
runtime; nothing rejects the pod for the dropped capability. What the kind
lane actually proves is that the hardened pods reach readiness and complete
an OTLP round trip, not that a missing capability is rejected.

**Amendment (2026-09-07): the operator qualifies the object store before it
serves (issue #36).** Every `ravel-server` mode refuses to start on a
non-Memory store whose `sys/qualification` marker is absent (ADR-0050
section 6, EC7), and that marker is only ever written by an explicit
`ravel-cli store qualify` run. The operator described in decision 3 never made
that run, so a RavelCluster pointed at a backend that fails the object-store
contract (docs/object-store-contract.md) came up as three tiers of pods all
crash-looping on the same startup refusal, with the reason buried in pod
logs rather than on `.status`. The kind lane papered over this with a
hand-run qualification Job (scripts/kind-up.sh) that a real install had no
equivalent of. Qualification is now the operator's job, in the same reconcile
loop as everything else:

- Before it creates any serving Deployment, the reconcile loop renders and
  applies a one-shot Job named `<cluster>-qualify` in the cluster's
  namespace, with the server image, credentials Secret, bucket, region, and
  endpoint of the tiers it gates, running `ravel-cli store qualify`. The
  gateway, query, and maintain Deployments are created only once that Job
  reports `Complete`. `restartPolicy: Never`, a small `backoffLimit`, an
  `activeDeadlineSeconds`, and a `ttlSecondsAfterFinished` keep a finished
  Job from accumulating.
- The Job sets `activeDeadlineSeconds` because `backoffLimit` bounds only how
  many *failed* attempts run, not one attempt that never terminates: a
  qualify pod against an S3 endpoint that accepts the connection and then
  never answers would otherwise run indefinitely, leaving `StoreQualified`
  stuck at `Pending` with no Deployment ever created. This deadline is
  JOB-WIDE, not per-attempt: Kubernetes counts it against the Job's total
  active time summed across every retry, and it takes precedence over
  `backoffLimit`. So the two knobs are sized together, or a slow-but-healthy
  first attempt plus a retry would trip `DeadlineExceeded` before the retry
  budget was ever spent (the counts and deadline below are superseded by the
  qualification budget amendment). `ravel-cli store qualify` runs 28 sequential object
  operations (create-if-absent probe 3, CAS-version probe 4, read-after-write
  probe 10 = 5 cycles of put+get, list-after-write probe 10 = 5 cycles of
  put+list, and the final `sys/qualification` write 1; the two informational
  probes issue no request through the object-store contract). Each operation's
  per-request ceiling is the S3 client's 20 s `request_timeout`, so one
  slow-but-healthy attempt whose every operation nears that ceiling without
  retrying is bounded by 28 * 20 s = 560 s; adding ~140 s per attempt for pod
  scheduling and image pull gives a 700 s per-attempt budget. `backoffLimit`
  is 1 (two attempts: the initial run plus one retry), so the Job-wide deadline
  is 2 * 700 s = 1400 s -- a slow-but-healthy initial attempt AND a full retry
  both complete before it fires. A single hung attempt still terminates, at the
  1400 s Job-wide bound rather than running forever (a hung endpoint stalls each
  operation at ~200 s = `retry_timeout` 180 s + `request_timeout` 20 s). Both
  knobs are tuning parameters, deliberately not part of the qualified-input
  hash: changing either must not re-run a qualification that already passed.
- A new `StoreQualified` status condition carries the gate's state with the
  same shape as the other conditions (reasons `Pending` while the Job is
  created or running, `Succeeded` once it completes, `Failed` when it fails,
  the last carrying the Job's terminal reason and message). A Job that fails
  by exhausting its `backoffLimit` and one the Job controller fails for
  exceeding `activeDeadlineSeconds` (reason `DeadlineExceeded`) both read as
  `Failed`, with the reason named in the message so an operator sees why. On
  `Failed` no Deployment is created and the pass requeues on the existing
  failure backoff rather than spinning.
- The inputs qualification proves against (bucket, region, endpoint, image,
  credentials Secret name, and that credentials Secret's `resourceVersion`)
  are hashed into a Job annotation and, on success, into a durable
  `status.storeQualifiedHash`. A later pass whose inputs still hash to the
  recorded value proceeds without re-running qualification even after the
  Job's TTL garbage-collected it. When the inputs change, the operator
  deletes the stale Job with foreground propagation (its pod template is
  immutable, and foreground propagation tears down the old Pod before the Job
  object disappears so the replacement never races a live stale Pod),
  recreates it, and flips `StoreQualified` back to `Pending`; a cluster that
  was already serving keeps its existing Deployments up while the new inputs
  qualify, rather than being torn down for a pending config edit.
  - The credentials `resourceVersion` is what makes a fixed-name credential
    ROTATION re-qualify: rotating the Secret in place keeps its name but bumps
    its `resourceVersion`, so without it a rotation to credentials that no
    longer pass the contract would skip qualification once the prior Job had
    been TTL-collected. Only the `resourceVersion` (opaque API metadata) enters
    the hash, never any Secret data, and it reaches neither the status nor a
    log line. The operator does not watch Secrets (the per-namespace
    `ravel-operator-secrets` RoleBinding grants `get` only, not `watch`), so a
    rotation is noticed on the next periodic requeue (the controller's 300 s
    resync): that pass reads the new `resourceVersion`, the hash changes, and
    the gate recreates the Job. The bound on noticing an in-place rotation is
    therefore one resync interval.
- Non-goal: qualification is not re-run on a schedule. It runs once per
  distinct set of inputs and only re-runs when those inputs change. A
  periodic re-qualification would add object-store traffic and a recurring
  failure mode for no gain, since the contract a backend satisfies does not
  lapse between config edits.

Because the operator now qualifies, the kind lane's hand-run qualification
Job is removed from scripts/kind-up.sh: it deploys through the operator, so
the operator's Job is the single qualification and a second one would only
duplicate it. The RBAC in deploy/k8s/operator/rbac.yaml gains a `batch`
`jobs` rule for the Job the operator now owns, scoped to the verbs the
reconcile loop calls: `create`/`patch` (server-side apply), `get` (observe the
Job's terminal state), and `delete` (foreground recreate on an input change).
It is not watched by an informer, so it takes no `list`/`watch`, and every
write is a PATCH, so it takes no `update`. That same audit -- server-side apply
is a PATCH, not a PUT, and a resource the operator only applies and sweeps is
never read -- removed the unused `update` verb from every rule and the unused
read verbs from the write-only resources. The gate
decision and the Job renderer are pure functions in `reconcile.rs` with
unit tests; the runtime behavior (the Job actually completing and the
Deployments appearing only after) is left to the k8s CI lane (decision 8),
unproven until that lane runs.

**Amendment (2026-09-08): the gate no longer re-triggers itself.** Two
refinements stop the qualification hold from spinning. First, the primary
`RavelCluster` watch drops status-only updates: its trigger stream runs through
a generation predicate (`predicates::generation`), so an event passes only when
`.metadata.generation` changed. Every reconcile rewrites `.status`, and without
the filter each write re-enqueued the object before its requeue delay elapsed,
so a terminally `Failed` qualify Job (which the controller does not watch) was
deleted and recreated in a tight loop. A spec edit bumps the generation and
still reconciles; a deletion arrives as its own watch event, not a status-only
apply. Second, status conditions preserve their `lastTransitionTime` across a
pass that does not change the condition's status value, per the Kubernetes
convention that the field records the last transition, not the last write, so
an unchanged condition no longer reads as a change on every pass. The `Failed`
qualification hold requeues on the failure backoff, not the shorter bootstrap
poll. The kind lane (scripts/kind-up.sh) reuses clusters and re-applies the dev
RavelCluster, so it now waits for `StoreQualified=True` at
`observedGeneration == .metadata.generation` before `Available=True`: a
re-qualification in flight cannot let the wait return on the previous
generation's readiness.

**Amendment (2026-09-08): qualify-Job recreations are bounded, and the Secret
change-detection checksum moved to blake3.** Two follow-ups from review of the
qualification gate.

First, a store that keeps failing qualification no longer recreates its Job
without bound. The prior behavior deleted a `Failed` Job, requeued on the
failure backoff, saw it Absent, and recreated it, forever: the Job's own
`backoffLimit` and `activeDeadlineSeconds` bound attempts within one Job, never
the number of Jobs. The gate now recreates on a capped exponential backoff (base
30 s doubling to a 480 s ceiling over the first five failures) and, after 6
consecutive failures, holds in a one-hour terminal cooldown. The failure count,
the next-retry instant, and the qualified-input hash the failures were recorded
against are persisted in status (`status.qualifyFailureCount`,
`status.qualifyNextRetryTime`, `status.qualifyRetryHash`); all three are
serialized even when absent so a status merge patch clears them, and none enters
the qualified-input hash, so counting failures never re-runs a qualification that
would otherwise pass. The retry state is keyed by that recorded hash: whenever the
desired inputs no longer hash to it the operator drops the count and the
next-retry and qualifies the new inputs at once, whether or not the `Failed` Job
still exists. This is what makes an input change during a long cooldown reset and
recreate at once rather than waiting the cooldown out, even after the `Failed`
Job's TTL garbage-collected it (once the Job is gone, both a changed and an
unchanged pass observe it absent, so only the recorded hash distinguishes them);
the terminal cooldown is kept only while the hashes match. The count resets on a
successful qualification. The
`StoreQualified=False` condition names the consecutive-failure count and the next
retry time. This supersedes the earlier "requeues on the existing failure backoff
rather than spinning" note: the requeue is now the computed backoff, and past the
threshold the gate holds instead of recreating.

Second, the operator's Secret change-detection checksum
(`SECRETS_CHECKSUM_ANNOTATION`, and the qualified-input hash) is now a `blake3`
digest rendered as 64 hex characters, replacing a 16-character standard-hasher
value that was not stable across Rust toolchain versions. An unstable hash could
silently miss a Secret change (or spuriously roll on a toolchain bump). Because
the annotation value itself changes, the first reconcile after upgrading the
operator rolls every rendered gateway, query, and enabled maintain Deployment
once even when the referenced Secrets are unchanged; subsequent reconciles are
stable. Operators should schedule the operator upgrade in a maintenance window
that tolerates one rolling restart of each serving tier.

**Amendment (2026-09-08): the credentials `resourceVersion` slot in the
qualified-input hash distinguishes absent from empty.** The credentials
`resourceVersion` fed the hash through `unwrap_or("")`, collapsing an unresolved
Secret (`None`) and one whose `resourceVersion` resolved to the empty string
(`Some("")`) onto the same `""`, though they are different credential states. It
now carries the same one-byte presence marker the endpoint slot already uses
(`0x01` then the value when present, a lone `0x00` when absent), which the field
separator alone cannot supply. This changes every persisted qualified-input hash
once more, so the first reconcile after upgrading the operator re-runs store
qualification once for every existing cluster on otherwise-unchanged inputs. The
qualify Job is a one-shot that touches no Deployment, so there is no serving
downtime; subsequent reconciles are stable.

## Rejected alternatives

1. **Go operator (kubebuilder/controller-runtime).** The larger example
   ecosystem is real, but it would be the first non-Rust production
   code in the repo: a second toolchain in CI, and none of the
   workspace gates (clippy `-D warnings`, forbidden `unsafe`,
   no-unwrap) would cover it. This reconcile loop is one CRD producing
   stateless Deployments and Services; it does not need
   controller-runtime's breadth, and kube-rs (CNCF-hosted) covers it.

2. **Helm chart or kustomize instead of an operator.** Honestly, a
   chart gets a stateless system most of the way. It loses the parts
   this design leans on: making shards disagreement between gateway and
   query unrepresentable, shards immutability, the structural ban on
   `--dev-insecure-tenant-header`, rolling pods on token Secret change,
   and a status condition CI can `kubectl wait` on. The ask is also
   explicitly an operator.

3. **Per-mode CRDs** (RavelGateway, RavelQuery, RavelMaintain). Makes
   the must-agree fields (shards, storage, tenants) independently
   editable and therefore breakable; the single CRD removes that state
   space. No per-mode RBAC requirement exists to justify the split.

4. **StatefulSets or PVCs.** Every mode is documented disposable with
   object storage as the only durable state. There is no identity or
   volume to keep stable.

5. **Maintain as a CronJob of `ravel-cli` one-shots.** Duplicates the
   scheduler `--mode maintain --maintain-interval-secs` already
   implements in-process, and adds concurrencyPolicy, backoff, and job
   history knobs as new failure modes for no benefit.

6. **Per-mode container images.** Three images differing only in argv:
   triple the build and kind-load cost for zero isolation gain.

7. **scratch or alpine runtime base.** scratch has no CA bundle
   (breaks real AWS S3 TLS) and forces static musl; alpine brings a
   libc this workload has never been tested against. distroless/cc
   keeps glibc and certs without a shell.

8. **TCP-only probes for v1.** Cheapest, but a TCP accept on the empty
   maintain router proves nothing and would perpetuate the
   architecture.md fiction. The two routes in decision 4 are small and
   honest.

9. **LocalStack as the fallback fake S3.** The fallback must be the
   backend already known to pass the contract, which is MinIO in this
   repo's CI, not a second unverified emulator.

## Consequences

- A new crate `services/ravel-operator` exists; `kube`, `kube-runtime`,
  `k8s-openapi`, and `schemars` enter the workspace as new external
  dependencies.
- `ravel-server` gains `/healthz` and `/readyz`; the architecture doc's
  liveness claim becomes true. Deeper store-health probing and a
  non-argv tenant token source are named follow-ups.
- CI gains its slowest job. The free-disk-space action and host-side
  cargo cache bound it; splitting a shared binary-build job is the
  remedy if it degrades.
- The epic's outcome is independent of floci: worst case the
  environment ships on MinIO and floci lands later behind the contract
  test from decision 8, which remains the permanent gate for any
  backend swap. (RustFS is now the only fake S3 backend: see the
  RustFS-only fake S3 amendment below.)
- `v1alpha1` makes no compatibility promise; the CRD schema can change
  without conversion webhooks until it is promoted.
- The operator provisions no buckets outside the dev Job; production
  bucket lifecycle belongs to the platform owner.
- Shard count is immutable in the CRD; a resharding story, if ever
  needed, is a separate ADR.

## Amendment (2026-09-30): the qualification budget

<!-- amendment-supersedes: phrase="runs 28 sequential object" pointer="qualification budget amendment" -->

The Decision's count of 28 sequential operations, and the 700 s and 1400 s
figures derived from it, no longer describe `ravel-cli store qualify`. The
suite now has eight probes, and the two listing probes write 1002 keys each at
the default page size; qualification also reads the bucket's versioning,
lifecycle and Object Lock configuration (three read-only control-plane GETs)
and runs the upload-checksum echo probe (a PUT, a GET and a DELETE). One
healthy attempt is budgeted at 2083 sequential operations (superseded by the
2089-operation budget amendment below; the concurrent create probe's eight
parallel PUTs count as one round trip, so as requests the same budget is
2090): 2074 for the suite, 3 control-plane GETs, 3 for the echo probe and 3
for the `sys/qualification` record. The
suite's figure counts two requests for the listing-order probe's
`list_after` tail from the second key: that tail holds exactly 1000 keys, a
full page carries a continuation token, and following it returns an empty
page. The figure is a budget, not a trace: it counts the concurrent-create
probe's retries and the record's existing-record path, which a fresh bucket
does not take, and it leaves out the HEAD the S3 store sends after each
losing create-if-absent PUT to tell a conflict from a transient failure
(eight HEADs on a fresh bucket, which cost two sequential round trips, and
about 27 sequential round trips at worst, about 13.5 s at the budget's
500 ms), which the ~140 s allowance below absorbs alongside pod scheduling and
image pull.

Budgeting each request at the S3 client's 20 s `request_timeout` would put one
attempt over eleven hours, which bounds nothing, so the budget now assumes
500 ms per request: 2083 x 0.5 s = 1041.5 s, rounded up to 1042 s, plus the
same ~140 s for scheduling and image pull, is 1182 s per attempt.
`backoffLimit` stays 1, so the Job-wide `activeDeadlineSeconds` is
2 x 1182 s = 2364 s (2370 s under the 2089-operation budget amendment
below). The reasoning is
otherwise unchanged: the deadline is Job-wide, sized so a slow but healthy
attempt and one retry both finish before it fires, and it stays out of the
qualified-input hash. The qualified-input hash itself, which already covered
`allowHttp`, now also covers `uploadIntegrity` and `requestStoredChecksum`,
since each changes what the qualification exercises.

## Amendment (2026-10-09): the 2089-operation budget

<!-- amendment-supersedes: phrase="budgeted at 2083 sequential operations" pointer="2089-operation budget amendment" -->
<!-- amendment-supersedes: phrase="2 x 1182 s = 2364 s" pointer="2089-operation budget amendment" -->

Issue #2637 changes two of the qualification budget amendment's counts. S3
listings now send Ravel's own ListObjectsV2 request, which ends a listing on
a response that is not truncated, so the listing-order probe's `list_after`
tail over exactly 1000 keys costs one request, not two. The suite also gains
the `ListedKeysRoundTripPlusAndSpace` probe: 3 PUTs, a LIST and 3 DELETEs.
One healthy attempt is now budgeted at 2089 sequential operations: 2080 for
the suite, 3 control-plane GETs, 3 for the echo probe and 3 for the
`sys/qualification` record. As requests on a fresh bucket that is 17 LIST,
2034 PUT, 10 GET and 6 DELETE, plus the 3 control-plane GETs, 2070 in all;
counting the eight concurrent PUTs as one round trip (less 7) and adding the
24 writer retries and the record's 2 replacement requests gives 2089.

At 500 ms per operation, 2089 x 0.5 s = 1044.5 s, rounded up to 1045 s, plus
the same ~140 s for scheduling and image pull, is 1185 s per attempt.
`backoffLimit` stays 1, so the Job-wide `activeDeadlineSeconds` is
2 x 1185 s = 2370 s. ravel-cli's
`one_attempt_at_the_default_page_size_issues_the_budgeted_requests` pins the
request counts, and ravel-operator's `qualify_job_bounds_a_hung_attempt`
pins the deadline.

## Amendment (2026-10-21): the Pod Identity storage credentials amendment

<!-- amendment-applies: sections="Decision" pointer="Pod Identity storage credentials amendment" -->

Decision 2's `storage.s3` gains `auth: static | podIdentity` (default
`static`). `static` is the decision as written and renders exactly as
before. `podIdentity` runs every pod the operator renders, and the
operator itself, on EKS Pod Identity roles, with no key in any Secret
(ADR-0106, Pod Identity sidecar amendment).

- **The field.** `storage.s3.credentialsSecretRef` becomes optional. A CEL
  rule on `storage.s3` requires it under `static`; a second rule on `spec`
  refuses the per-tier `credentialsSecretRef` overrides (ADR-0055 section
  5) under `podIdentity`, where each tier's role is chosen by its
  ServiceAccount instead. Only EKS Pod Identity is supported; IRSA is not.
- **Owned ServiceAccounts.** Under `podIdentity` the operator creates
  `<name>-gateway`, `<name>-query`, `<name>-maintain` and `<name>-qualify`,
  owned by the `RavelCluster`, and sets `serviceAccountName` on the three
  tier pods and the qualify Job pod. The cluster's Pod Identity
  associations name these four. They are applied before the qualification
  gate, because the gate creates the qualify Job and returns, and a Job pod
  naming a ServiceAccount that does not exist is refused on every creation
  attempt. They are deleted again when the cluster switches back to
  `static`. The operator's RBAC cannot read a ServiceAccount to check its
  owner, so it deletes them by name, and only while
  `status.podIdentityServiceAccounts` records that it applied them: a
  cluster that never ran under `podIdentity` sends no ServiceAccount
  delete.
- **The native sidecar.** Each of those pods gets an initContainer
  `pod-identity-credentials` with `restartPolicy: Always` (a native
  sidecar: on by default since Kubernetes 1.29 and stable in 1.33, so
  inside the 1.30 floor). It runs
  `ravel-operator pod-identity-credentials --output
  /var/run/ravel/aws/credentials.json` on a memory-backed `emptyDir`
  (`sizeLimit: 1Mi`), and a startup probe execs the same binary with
  `--probe`, so the server container starts only once the file exists
  (narrowed by the sidecar probe correction below).
  The server container mounts the volume read-only and gets
  `--s3-credentials-file`; the Job's `ravel-cli` gets
  `RAVEL_S3_CREDENTIALS_FILE`. Both images run as the distroless `nonroot`
  user, so the 0600 file the sidecar writes is readable by the server.
- **The sidecar image.** The operator cannot read its own pod's image (no
  downward API field carries it, and its RBAC has no `pods get`), so it
  takes `--credentials-sidecar-image` (env
  `RAVEL_CREDENTIALS_SIDECAR_IMAGE`), which must name the operator's own
  image. A `podIdentity` cluster reconciled without it is `Degraded` with
  reason `CredentialsSidecarImageUnset`. Because the image is part of every
  tier's pod template, an operator upgrade that changes it rolls every
  tier pod of a `podIdentity` cluster.
- **The operator's own credentials.** For `sys/auth` and the
  `shardOverrides` reshard the operator fetches its own pod's Pod Identity
  credentials in memory, with the sidecar's fetch code, and caches them
  until the same refresh point. Without the two Pod Identity variables in
  its environment the cluster is `Degraded` with reason
  `PodIdentityCredentialsUnavailable`. The `ravel-system/ravel-operator`
  ServiceAccount therefore needs its own association.
- **The placeholder env.** `ravel-server` and `ravel-cli` still require
  `RAVEL_S3_ACCESS_KEY` and `RAVEL_S3_SECRET_KEY` under `--s3-auth static`
  even with a credentials file, which wins over them. Under `podIdentity`
  the operator sets both to the literal `unused-credentials-file-wins`
  until those binaries make them optional.
- **Bootstrap and qualification.** `podIdentity` counts as per-role
  credentials, so the maintain-first `sys/gc` hold applies. The mode
  enters the qualified-input hash only under `podIdentity`, so a `static`
  cluster's hash, and its qualification, do not move on upgrade, while
  switching modes re-runs qualification.

## Correction (2026-10-24): the sidecar probe correction

<!-- amendment-supersedes: phrase="so the server container starts only once the file exists" pointer="sidecar probe correction" -->

The Pod Identity amendment says the sidecar's startup probe means "the
server container starts only once the file exists". The file's existence is
not the rule, because the `emptyDir` outlives a sidecar restart and keeps
the previous process's file. The probe (`ravel-operator
pod-identity-credentials --probe PATH`) passes when the file parses with
both keys non-empty and either of these holds:

- the sidecar process running now has written it: each process removes the
  written marker (`.credentials.json.written`) when it starts and creates it
  after each successful write;
- the file's `expiration`, which the sidecar writes beside the three keys
  as the credential's RFC 3339 `Expiration` and which ravel-server ignores,
  is after the time of the probe.

A file left by an earlier process whose credential has expired, or that
records no expiration, fails until the new process writes. An unexpired one
passes, so a sidecar restarted during a Pod Identity agent outage shorter
than the credential's remaining life keeps passing its probe and retries in
place with its capped backoff, instead of being killed by the probe after
two minutes and restarted with its backoff reset.

## Amendment (2026-12-16, #5287): the RustFS-only fake S3 amendment

<!-- amendment-applies: sections="Context|Decision|Consequences" pointer="RustFS-only fake S3 amendment" -->

RustFS replaced floci as the default and only fake S3 backend of the kind
development environment and the k8s CI lane (issue #5287). Decision 6's
`floci.yaml` and decision 8's floci capability gate are retired:
`deploy/k8s/floci.yaml`, the `floci_contract` test and the floci steps of the
`object-store-contract` CI job are removed. `scripts/kind-up.sh` deploys
`deploy/k8s/rustfs.yaml` and refuses any `RAVEL_FAKE_S3_BACKEND` value other
than `rustfs`. Where decisions 5 and 7 name floci as a plain-HTTP endpoint and
as a consumer of runner disk, RustFS now takes that place.

The reason: `object-store-contract` is a required job, and it started floci
with a `docker run` of a Docker Hub image. On 2026-12-16 that pull failed
repeatedly on runners and blocked every merge. floci existed only as the kind
environment's backend, while RustFS already passed the full contract suite in
the same job, pulled from ghcr.io, and `scripts/kind-up.sh` already supported
it.

Decision 8's rule that the kind backend must pass the contract in that job
stands, now through `rustfs_contract`: the full contract suite and the
multipart proofs. The per-flag `Capabilities::mandatory()` probe that only
`floci_contract` ran is removed with it.
