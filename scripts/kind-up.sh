#!/usr/bin/env bash
# Bring up the kind development environment (ADR-0034 decision 6): a local
# Kubernetes cluster running the Ravel operator, a fake S3 backend, and one
# reconciled RavelCluster.
#
# What it does, in order:
#   1. create a kind cluster from a pinned node image (idempotent: an existing
#      cluster of the same name is reused)
#   2. build the `server` and `operator` targets of the root Dockerfile, unless
#      prebuilt tags are supplied (see RAVEL_SKIP_IMAGE_BUILD below)
#   3. `kind load docker-image` both, so the cluster needs no registry and the
#      operator's IfNotPresent pull policy resolves locally
#   4. deploy the fake S3 backend selected by RAVEL_FAKE_S3_BACKEND and wait
#      for it to serve S3, then create a bucket that passes the operator's
#      bucket-protection startup gate
#   5. install the CRD, RBAC, and operator Deployment from deploy/k8s/operator/
#   6. apply a RavelCluster pointed at that backend and those image tags
#   7. wait for the operator to report `Available`, which by construction means
#      the gateway and query Deployments have ready replicas -- i.e. the images
#      really run and the pods really pass /readyz, not merely that objects
#      were created
#
# Run scripts/kind-demo.sh next for the ingest/query round trip, and
# scripts/kind-down.sh to tear the cluster down.
#
# Environment:
#   RAVEL_KIND_CLUSTER        cluster name (default ravel-dev)
#   RAVEL_KIND_NODE_IMAGE     pinned kind node image (default below)
#   RAVEL_SERVER_IMAGE        server image tag (default ravel-server:kind-dev)
#   RAVEL_OPERATOR_IMAGE      operator image tag (default ravel-operator:kind-dev)
#   RAVEL_SKIP_IMAGE_BUILD    1 to skip `docker build` and use the tags as-is.
#                             For CI (ADR-0034 decision 7), which builds the
#                             binaries with scripts/build-prebuilt-binaries.sh
#                             (the builder image, with the runner's warm cargo
#                             cache mounted) and assembles the images itself.
#   RAVEL_FAKE_S3_BACKEND     floci (default) or rustfs (ADR-0034 decision 8)
#   RAVEL_TENANT_NAME         tenant to provision (default demo-tenant)
#   RAVEL_TENANT_TOKEN        its bearer token (default demo-token)
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

CLUSTER_NAME="${RAVEL_KIND_CLUSTER:-ravel-dev}"
# Pinned by tag and digest. kind node images are tied to a kind release; a
# floating tag would silently change the control-plane version under a
# reproduction. This is the image kind v0.32.0 ships with, and the digest is
# the multi-arch index digest, so it resolves on both amd64 and arm64 hosts.
# v1.32.2 sits above the operator's own minimum Kubernetes floor
# (MIN_KUBERNETES_MINOR_VERSION = 30, issue #1714), not at it: never pin
# this below 1.30, or the apiserver drops the rendered preStop SleepAction
# (the pod runs without it) and the operator raises
# KubernetesVersionUnsupported on the cluster. Pulled through mirror.gcr.io,
# Google's cache of Docker Hub, at the same digest: CI runners share IP
# addresses that Docker Hub throttles and refuses.
NODE_IMAGE="${RAVEL_KIND_NODE_IMAGE:-mirror.gcr.io/kindest/node:v1.32.2@sha256:142f543559cc55d64e1ab9341df08e5ced84bd2e893736da8f51320f26f5950b}"
SERVER_IMAGE="${RAVEL_SERVER_IMAGE:-ravel-server:kind-dev}"
OPERATOR_IMAGE="${RAVEL_OPERATOR_IMAGE:-ravel-operator:kind-dev}"
SKIP_IMAGE_BUILD="${RAVEL_SKIP_IMAGE_BUILD:-0}"
BACKEND="${RAVEL_FAKE_S3_BACKEND:-floci}"

NAMESPACE="ravel-system"
CLUSTER_CR="dev"
# Must match the bucket the backend manifests' create-bucket Jobs make and the
# bucket deploy/k8s/examples/ravelcluster-dev.yaml references.
BUCKET="ravel"
SHARDS="4"
TENANT_NAME="${RAVEL_TENANT_NAME:-demo-tenant}"
TENANT_TOKEN="${RAVEL_TENANT_TOKEN:-demo-token}"
S3_CREDENTIALS_SECRET="ravel-s3-credentials"
TENANT_TOKENS_SECRET="ravel-tenant-tokens"
AUDIT_TOKEN_KEY_SECRET="ravel-audit-token-key"
MAINTAIN_KEY_SECRET="ravel-maintain-keys"

log() {
  echo "[kind-up] $*" >&2
}

die() {
  log "$*"
  exit 1
}

# Wait until a RavelCluster status condition reaches a target status AND its
# observedGeneration has caught up to .metadata.generation, i.e. the condition
# reflects the currently applied spec rather than a prior one. The lane reuses
# clusters and re-applies the dev RavelCluster (step 6), so a re-qualification
# can be in flight while the operator still reports the previous generation's
# Available=True; a bare `kubectl wait --for=condition=Available` would then
# return before the new qualification and Deployment rollout finish. Bounded by
# an explicit timeout so a stuck condition fails with a clear message instead of
# hanging. Args: condition type, target status, timeout seconds, description.
wait_cluster_condition() {
  local ctype="$1" want="$2" timeout="$3" desc="$4"
  local deadline=$(( SECONDS + timeout ))
  local snap rest gen obsgen cstatus
  while (( SECONDS < deadline )); do
    # One GET per iteration: read .metadata.generation, the condition status, and
    # its observedGeneration from a SINGLE object snapshot. Reading them in three
    # separate kubectl calls let a spec change land between reads, matching an old
    # condition against an old generation and returning success early. A single
    # jsonpath template applied to one fetched object is an atomic read of all
    # three, joined by a literal '|' none of the values can contain (an integer,
    # a True/False/Unknown status, an integer).
    snap="$(kubectl get --namespace "$NAMESPACE" "ravelcluster/${CLUSTER_CR}" \
      -o jsonpath="{.metadata.generation}|{.status.conditions[?(@.type==\"${ctype}\")].status}|{.status.conditions[?(@.type==\"${ctype}\")].observedGeneration}" \
      2>/dev/null || true)"
    gen="${snap%%|*}"
    rest="${snap#*|}"
    cstatus="${rest%%|*}"
    obsgen="${rest##*|}"
    if [[ -n "$gen" && "$cstatus" == "$want" && "$obsgen" == "$gen" ]]; then
      return 0
    fi
    sleep 3
  done
  die "timed out after ${timeout}s waiting for ${desc}: ${ctype}=${want} at generation ${gen:-?} (observed ${ctype}=${cstatus:-<none>} at generation ${obsgen:-<none>})"
}

# Available covers only the gateway and query tiers, and the operator withholds
# the maintain Deployment while spec.maintain.keySecretRef is unset or names no
# Secret, so this waits for a ready maintain replica separately. A withholding
# Degraded condition at the current generation fails at once rather than at
# the timeout.
wait_maintain_ready() {
  local timeout="$1"
  local deadline=$(( SECONDS + timeout ))
  local snap rest gen dstatus dreason obsgen dgen dobs want updated total ready
  while (( SECONDS < deadline )); do
    snap="$(kubectl get --namespace "$NAMESPACE" "ravelcluster/${CLUSTER_CR}" \
      -o jsonpath='{.metadata.generation}|{.status.conditions[?(@.type=="Degraded")].status}|{.status.conditions[?(@.type=="Degraded")].reason}|{.status.conditions[?(@.type=="Degraded")].observedGeneration}' \
      2>/dev/null || true)"
    gen="${snap%%|*}"
    rest="${snap#*|}"
    dstatus="${rest%%|*}"
    rest="${rest#*|}"
    dreason="${rest%%|*}"
    obsgen="${rest##*|}"
    if [[ -n "$gen" && "$dstatus" == "True" && "$obsgen" == "$gen" ]]; then
      case "$dreason" in
        MaintainKeySecretRefMissing | SecretNotFound)
          die "maintain tier withheld at generation ${gen}: Degraded reason ${dreason}; check spec.maintain.keySecretRef and Secret ${MAINTAIN_KEY_SECRET}"
          ;;
      esac
    fi
    # A rollout in progress still counts the old ReplicaSet's ready pod, so
    # require the rollout to be complete: the Deployment observed its current
    # generation, every replica runs the current template, and no old replica
    # remains, the same test `kubectl rollout status` applies.
    snap="$(kubectl get --namespace "$NAMESPACE" "deployment/${CLUSTER_CR}-maintain" \
      -o jsonpath='{.metadata.generation}|{.status.observedGeneration}|{.spec.replicas}|{.status.updatedReplicas}|{.status.replicas}|{.status.readyReplicas}' \
      2>/dev/null || true)"
    IFS='|' read -r dgen dobs want updated total ready <<<"$snap"
    if [[ -n "$dgen" && "$dobs" == "$dgen" && "$want" =~ ^[0-9]+$ ]] \
      && (( want >= 1 )) \
      && [[ "${updated:-0}" == "$want" && "${total:-0}" == "$want" && "${ready:-0}" == "$want" ]]; then
      return 0
    fi
    sleep 3
  done
  die "timed out after ${timeout}s waiting for deployment ${CLUSTER_CR}-maintain to finish rolling out (generation ${dgen:-?} observed ${dobs:-?}, replicas ${want:-?}, updated ${updated:-0}, total ${total:-0}, ready ${ready:-0}; Degraded=${dstatus:-<none>} reason ${dreason:-<none>})"
}

# On any failure after the cluster exists, dump what a human would ask for
# first. Without this the script's last line is a bare `kubectl wait` timeout,
# which says nothing about why a pod never went ready.
#
# Installed only once the cluster is up (see step 1), not here: on a pre-flight
# failure such as an unknown RAVEL_FAKE_S3_BACKEND there is no cluster to dump,
# and running these kubectl calls anyway buries the one-line real error under a
# screen of connection-refused noise and a false "cluster left running" claim.
diagnostics() {
  local status=$?
  [[ "$status" -eq 0 ]] && return 0
  log "failed (exit ${status}); dumping cluster state"
  kubectl get -n "$NAMESPACE" all 2>&1 | sed 's/^/[state] /' >&2 || true
  kubectl get -n "$NAMESPACE" ravelcluster "$CLUSTER_CR" -o yaml 2>&1 |
    sed 's/^/[cr] /' >&2 || true
  kubectl describe -n "$NAMESPACE" pods 2>&1 | sed 's/^/[pods] /' >&2 || true
  kubectl logs -n "$NAMESPACE" deploy/ravel-operator --tail=80 2>&1 |
    sed 's/^/[operator] /' >&2 || true
  # A crashlooping server exits before /metrics or a readiness probe says why;
  # its last container's output is the only place the refusal is written.
  local pod
  for pod in $(kubectl get -n "$NAMESPACE" pods -l app.kubernetes.io/managed-by=ravel-operator \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null); do
    kubectl logs -n "$NAMESPACE" "$pod" --tail=60 2>&1 | sed "s/^/[${pod}] /" >&2 || true
    kubectl logs -n "$NAMESPACE" "$pod" --previous --tail=60 2>&1 |
      sed "s/^/[${pod} previous] /" >&2 || true
  done
  log "cluster ${CLUSTER_NAME} left running for inspection; scripts/kind-down.sh removes it"
  return "$status"
}

case "$BACKEND" in
  floci)
    BACKEND_MANIFEST="deploy/k8s/floci.yaml"
    BACKEND_DEPLOYMENT="floci"
    BACKEND_JOB="floci-create-bucket"
    S3_ENDPOINT="http://floci.${NAMESPACE}.svc:4566"
    # floci accepts any credentials and verifies no signatures; these match
    # what the floci_contract test uses.
    S3_ACCESS_KEY="test"
    S3_SECRET_KEY="test"
    # Nothing in this repository has shown floci accepting or storing an
    # upload checksum, so the lane runs without one rather than on an
    # untested default. RustFS below keeps the default: its contract lane
    # proves a CRC64-NVME PUT is stored and verified on read.
    UPLOAD_INTEGRITY="off"
    ;;
  rustfs)
    BACKEND_MANIFEST="deploy/k8s/rustfs.yaml"
    BACKEND_DEPLOYMENT="rustfs"
    BACKEND_JOB="rustfs-create-bucket"
    S3_ENDPOINT="http://rustfs.${NAMESPACE}.svc:9000"
    # Same values as deploy/docker-compose/rustfs.yml and
    # deploy/k8s/rustfs.yaml.
    S3_ACCESS_KEY="ravel"
    S3_SECRET_KEY="ravel-dev-secret"
    UPLOAD_INTEGRITY="crc64nvme"
    ;;
  *)
    die "RAVEL_FAKE_S3_BACKEND must be floci or rustfs, got '${BACKEND}'"
    ;;
esac

for tool in docker kind kubectl openssl; do
  command -v "$tool" >/dev/null 2>&1 || die "${tool} is required but not on PATH"
done

# ---- 1. cluster --------------------------------------------------------------
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
  log "reusing existing kind cluster ${CLUSTER_NAME}"
else
  log "creating kind cluster ${CLUSTER_NAME} from ${NODE_IMAGE}"
  kind create cluster --name "$CLUSTER_NAME" --image "$NODE_IMAGE" --wait 120s
fi
KUBE_CONTEXT="kind-${CLUSTER_NAME}"
kubectl config use-context "$KUBE_CONTEXT" >/dev/null
# From here on there is a cluster worth dumping on failure.
trap diagnostics EXIT

# ---- 2. images ---------------------------------------------------------------
if [[ "$SKIP_IMAGE_BUILD" == "1" ]]; then
  log "RAVEL_SKIP_IMAGE_BUILD=1: using prebuilt ${SERVER_IMAGE} and ${OPERATOR_IMAGE}"
  for image in "$SERVER_IMAGE" "$OPERATOR_IMAGE"; do
    docker image inspect "$image" >/dev/null 2>&1 ||
      die "prebuilt image ${image} not present in the local docker daemon"
  done
else
  # Two `docker build` invocations, not one: they share the builder stage, so
  # the second is a cache hit on everything expensive.
  log "building ${SERVER_IMAGE} (Dockerfile target: server)"
  docker build --target server -t "$SERVER_IMAGE" .
  log "building ${OPERATOR_IMAGE} (Dockerfile target: operator)"
  docker build --target operator -t "$OPERATOR_IMAGE" .
fi

log "loading images into kind cluster ${CLUSTER_NAME}"
kind load docker-image --name "$CLUSTER_NAME" "$SERVER_IMAGE" "$OPERATOR_IMAGE"

# ---- 3. namespace and secrets ------------------------------------------------
# The namespace is created here rather than taken from operator.yaml so that
# the backend manifests (which deliberately do not define it) can be applied
# before the operator, in the order ADR-0034 decision 6 describes.
log "ensuring namespace ${NAMESPACE}"
kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f - >/dev/null

# Secrets are created by the script, not committed as manifests: committing a
# Secret manifest -- even a dev one -- puts credentials in git and invites
# copying into a real cluster.
log "creating Secrets ${S3_CREDENTIALS_SECRET}, ${TENANT_TOKENS_SECRET}, ${AUDIT_TOKEN_KEY_SECRET}, and ${MAINTAIN_KEY_SECRET}"
kubectl create secret generic "$S3_CREDENTIALS_SECRET" \
  --namespace "$NAMESPACE" \
  --from-literal="accessKeyId=${S3_ACCESS_KEY}" \
  --from-literal="secretAccessKey=${S3_SECRET_KEY}" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
# Keys are tenant names, values are that tenant's bearer token (ADR-0034
# decision 2).
kubectl create secret generic "$TENANT_TOKENS_SECRET" \
  --namespace "$NAMESPACE" \
  --from-literal="${TENANT_NAME}=${TENANT_TOKEN}" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
# The operator does not generate this Secret (#1487: its RBAC grants
# `secrets get` only), so the same platform-owner-provisions-it pattern as
# the two Secrets above applies here too. One key, 64 hex characters
# (32 bytes).
kubectl create secret generic "$AUDIT_TOKEN_KEY_SECRET" \
  --namespace "$NAMESPACE" \
  --from-literal="key=$(openssl rand -hex 32)" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
# The development maintain key file: one 64-hex key under `keys`. Created only
# when absent, because a new key on a reused cluster rolls the maintain pods
# and, until the roll finishes, splits them into two live sets.
if ! kubectl get secret --namespace "$NAMESPACE" "$MAINTAIN_KEY_SECRET" >/dev/null 2>&1; then
  kubectl create secret generic "$MAINTAIN_KEY_SECRET" \
    --namespace "$NAMESPACE" \
    --from-literal="keys=$(openssl rand -hex 32)" >/dev/null
fi

# ---- 4. fake S3 backend ------------------------------------------------------
log "deploying fake S3 backend '${BACKEND}' from ${BACKEND_MANIFEST}"
# A Job's pod template is immutable, so on a reused cluster applying a changed
# manifest over the completed Job fails. The Job is idempotent; rerun it.
kubectl delete --namespace "$NAMESPACE" --ignore-not-found --wait=true "job/${BACKEND_JOB}" >/dev/null
kubectl apply -f "$BACKEND_MANIFEST"

log "waiting for ${BACKEND_DEPLOYMENT} to have a ready replica"
kubectl wait --namespace "$NAMESPACE" --for=condition=Available --timeout=300s \
  "deployment/${BACKEND_DEPLOYMENT}"

# The Job is the real proof the backend serves S3: it retries until the S3
# handler answers, creates the bucket with Object Lock, versioning and the
# lifecycle rules the operator's --require-bucket-protection gate checks, then
# reads each back to confirm.
log "waiting for bucket-create job ${BACKEND_JOB}"
if ! kubectl wait --namespace "$NAMESPACE" --for=condition=Complete --timeout=300s \
  "job/${BACKEND_JOB}"; then
  kubectl logs --namespace "$NAMESPACE" "job/${BACKEND_JOB}" 2>&1 |
    sed 's/^/[bucket-job] /' >&2 || true
  die "bucket-create job ${BACKEND_JOB} did not complete"
fi
log "bucket ${BUCKET} ready on ${S3_ENDPOINT}"

# Store qualification is no longer a step here: the operator runs its own
# one-shot `<cluster>-qualify` Job before it creates any serving Deployment and
# gates them on its success (issue #36, ADR-0034), so this script installing the
# operator (step 5) and applying the RavelCluster (step 6) is enough to qualify
# the bucket exactly once. A hand-run Job here would only duplicate it.

# ---- 5. operator -------------------------------------------------------------
# CRD before the operator Deployment: the operator's watch fails until the
# RavelCluster kind is served. RBAC before it too, or its API calls 403.
log "installing CRD, RBAC, and operator Deployment"
kubectl apply -f deploy/k8s/operator/crd.yaml
kubectl apply -f deploy/k8s/operator/rbac.yaml
kubectl apply -f deploy/k8s/operator/operator.yaml
# operator.yaml carries a placeholder image tag (ravel-operator:latest); point
# it at the tag actually loaded into this cluster.
kubectl set image --namespace "$NAMESPACE" deployment/ravel-operator \
  "ravel-operator=${OPERATOR_IMAGE}" >/dev/null

log "waiting for the operator to become available"
kubectl wait --namespace "$NAMESPACE" --for=condition=Available --timeout=300s \
  deployment/ravel-operator

# ---- 6. RavelCluster ---------------------------------------------------------
# Rendered here rather than applying deploy/k8s/examples/ravelcluster-dev.yaml
# directly: that example is the documentation shape (a RustFS endpoint and a
# `ravel-server:latest` image tag), and this needs the endpoint of the backend
# just deployed and the image tag just built. Every other field is kept
# identical to the example on purpose, so the two do not drift in meaning.
log "applying RavelCluster ${CLUSTER_CR} (backend ${BACKEND}, image ${SERVER_IMAGE})"
kubectl apply -f - <<YAML
apiVersion: ravel.nofire.ai/v1alpha1
kind: RavelCluster
metadata:
  name: ${CLUSTER_CR}
  namespace: ${NAMESPACE}
spec:
  image: ${SERVER_IMAGE}
  imagePullPolicy: IfNotPresent
  shards: ${SHARDS}
  storage:
    s3:
      bucket: ${BUCKET}
      region: us-east-1
      endpoint: ${S3_ENDPOINT}
      # Both backends speak plaintext http:// on a Service name, which no pod
      # reaches over loopback; without this the server refuses to start.
      allowHttp: true
      # Quoted: YAML reads a bare off as the boolean false.
      uploadIntegrity: "${UPLOAD_INTEGRITY}"
      credentialsSecretRef:
        name: ${S3_CREDENTIALS_SECRET}
  tenantTokensSecretRef:
    name: ${TENANT_TOKENS_SECRET}
  auditTokenKeySecretRef:
    name: ${AUDIT_TOKEN_KEY_SECRET}
  gateway:
    replicas: 1
    # Kept identical to the example: an explicit block replaces the rendered
    # default request rather than merging with it. No memory limit: the
    # server subtracts a fixed 2 GiB overhead reserve from its cgroup limit
    # to size its memory budget and refuses to start on a 0-byte budget.
    resources:
      requests:
        cpu: 100m
        memory: 256Mi
      limits:
        cpu: 500m
  query:
    replicas: 1
  maintain:
    enabled: true
    intervalSecs: 300
    keySecretRef:
      name: ${MAINTAIN_KEY_SECRET}
  retention:
    default: 30d
YAML

# ---- 7. readiness ------------------------------------------------------------
# Two bounded stages, in order, because the lane reuses clusters and re-applies
# the dev RavelCluster. First StoreQualified=True at the current generation: on
# a reused cluster the operator re-runs qualification for the new inputs while it
# keeps the previous generation's Available=True, so gating on Available alone
# could return before the new qualification (and the Deployment rollout it gates)
# even starts. Then Available=True at the current generation, which the operator
# sets only when both the gateway and query Deployments report ready replicas for
# the applied spec: real pods passing /readyz against the real backend, not
# objects existing.
log "waiting for RavelCluster ${CLUSTER_CR} to report StoreQualified for the applied spec"
wait_cluster_condition StoreQualified True 300 "store qualification to pass"
log "waiting for RavelCluster ${CLUSTER_CR} to report Available for the applied spec"
wait_cluster_condition Available True 300 "the gateway and query tiers to become ready"
log "waiting for the maintain Deployment ${CLUSTER_CR}-maintain to have a ready replica"
wait_maintain_ready 300

log "cluster up. Deployments:"
kubectl get --namespace "$NAMESPACE" deployments
log "RavelCluster status:"
kubectl get --namespace "$NAMESPACE" "ravelcluster/${CLUSTER_CR}" \
  -o jsonpath='{.status}' | sed 's/^/[status] /' >&2
echo >&2
log "ready. Next: RAVEL_KIND_CLUSTER=${CLUSTER_NAME} scripts/kind-demo.sh"
