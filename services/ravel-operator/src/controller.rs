//! The thin I/O layer: watch `RavelCluster`, render the desired objects with
//! the pure functions in [`crate::reconcile`], and apply them.
//!
//! Everything here that talks to the API server is kept as small as possible;
//! all object construction lives in [`crate::reconcile`] so it can be tested
//! without a cluster. This layer resolves the pieces that are not in the CRD
//! spec (the token Secret's tenant-name keys), stamps namespace and owner
//! references onto the rendered objects, and server-side-applies them.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::autoscaling::v2::HorizontalPodAutoscaler;
use k8s_openapi::api::batch::v1::Job;
use k8s_openapi::api::core::v1::{Secret, Service, ServiceAccount};
use k8s_openapi::api::networking::v1::{Ingress, NetworkPolicy};
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use k8s_openapi::api::rbac::v1::{Role, RoleBinding};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference;
use k8s_openapi::apimachinery::pkg::version::Info;
use kube::api::{DeleteParams, ListParams, Patch, PatchParams, Preconditions};
use kube::core::DynamicObject;
use kube::{Api, Client, Resource, ResourceExt};
use kube_runtime::controller::{Action, Controller};
use kube_runtime::{WatchStreamExt, predicates, reflector, watcher};
use ravel_object_store::azure::{AzureConfig, AzureStore};
use ravel_object_store::s3::{S3Config, S3HttpConfig, S3Store};
use ravel_object_store::{ObjectStoreBackend, StoreError};
use ravel_types::{Signal, TenantHash, TenantHashScheme, TenantId};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::net::TcpListener;
use tracing::{info, warn};

use crate::autoscaling::{
    AUTOSCALING_DEGRADED_CONDITION, AutoscalingState, HANDOVER_FIELD_MANAGER, HpaAtName,
    HpaListing, LiveTier, PlanError, Replicas, TIERS, desired_hpa, handover_patch, hpa_name,
    hpa_report_key, needs_live, plan_tier, withheld_message,
};
use crate::health::{self, HealthState};
use crate::metrics::{ReconcileMetrics, ReconcileResult};

use crate::crd::{
    AffinityBackend, Condition, DefaultIngestMode, LocalSecretRef, MIN_RESHARD_LEAD_HOURS,
    RavelCluster, RavelClusterSpec, RavelClusterStatus, RequiredIngestMode, S3Spec,
    ShardOverridesSpec, StorageBackend,
};
use crate::pod_identity::{AgentEndpoint, OperatorCredentialCache};
use crate::reconcile::{
    AUDIT_TOKEN_KEY_MISSING_MESSAGE, AUDIT_TOKEN_KEY_MISSING_REASON, AUDIT_TOKEN_KEY_SECRET_KEY,
    DEPLOYMENT_KEY_SECRET_KEY, DeploymentTier, DesiredObjects, GC_BOOTSTRAP_STALL_AFTER,
    GC_BOOTSTRAP_STALLED_REASON, GC_BOOTSTRAP_UNAVAILABLE_MESSAGE, GC_BOOTSTRAP_UNAVAILABLE_REASON,
    GcBootstrapGate, HEALTH_PORT, HTTP_PORT, MIN_KUBERNETES_MINOR_VERSION, QUALIFY_COMPONENT,
    QUALIFY_SPEC_HASH_ANNOTATION, QualificationDecision, QualifyJobAction, QualifyJobObservation,
    QualifyStoreReason, RenderCtx, RenderError, S3_ACCESS_KEY_ID_KEY, S3_SECRET_ACCESS_KEY_KEY,
    STORE_QUALIFIED_FAILED_REASON, STORE_QUALIFIED_MESSAGE, STORE_QUALIFIED_PENDING_REASON,
    STORE_QUALIFIED_SUCCEEDED_REASON, STORE_QUALIFYING_MESSAGE, WAITING_FOR_GC_BOOTSTRAP_MESSAGE,
    WAITING_FOR_GC_BOOTSTRAP_REASON, audit_token_key_missing, deployment_rollout_complete,
    desired_objects, desired_qualify_job, distributed_query_secret_refs, grpcroute_api_resource,
    httproute_api_resource, plan_qualify_gate, possible_gateway_route_names,
    possible_ingest_ingress_names, possible_network_policy_names,
    possible_pod_disruption_budget_names, possible_router_object_names, qualification_decision,
    qualify_job_input_hash, qualify_job_phase, query_fragment_policy_hold_while_disabling,
    query_network_policy_during_rollout, s3_allow_http,
};
use crate::reconcile::{
    MaintainTier, QUERY_MEMORY_BUDGET_EXCEEDS_LIMIT_REASON, QUERY_MEMORY_HEADROOM_LOW_REASON,
    QUERY_MEMORY_LIMIT_UNPARSEABLE_REASON, QueryMemoryBudgetCheck, desired_tier_service_accounts,
    maintain_key_secret_name, pod_identity, pod_identity_service_accounts_marker,
    tier_service_accounts_to_sweep, validate_admin_listener, validate_storage_auth,
};

/// Server-side-apply field manager name.
const FIELD_MANAGER: &str = "ravel-operator";

/// Requeue interval for a successful reconcile (a periodic resync in addition
/// to event-driven wakeups).
///
/// This is also the worst-case latency for the secrets-checksum pod roll
/// (`reconcile::SECRETS_CHECKSUM_ANNOTATION`): the controller watches
/// `RavelCluster` and its owned Deployments/Services, not Secrets directly, so
/// a Secret content change (a token rotation or revocation) only takes effect
/// on the next reconcile of its `RavelCluster` -- an event-driven one (a spec
/// edit) or, absent that, this periodic resync. A revoked tenant token can
/// therefore keep authenticating for up to `RESYNC` after revocation. Watching
/// Secrets directly to shrink this bound is a named follow-up, not built here.
const RESYNC: Duration = Duration::from_secs(300);

/// Requeue interval after a failed reconcile.
const RETRY: Duration = Duration::from_secs(30);

/// Requeue interval while a pass is waiting on an ordering precondition rather
/// than on anything having failed: today that is the `sys/gc` bootstrap under
/// per-role storage credentials (see
/// [`crate::reconcile::GcBootstrapPlan`]). Much shorter than [`RESYNC`] so a
/// fresh cluster starts serving within seconds of the maintain tier becoming
/// ready, and deliberately not [`RETRY`], which is the failure path.
const BOOTSTRAP_POLL: Duration = Duration::from_secs(10);

/// Bound on the startup `/version` read in [`run`] (issue #1714). kube-client
/// 4.2's `Config` defaults leave `read_timeout` unset, so an apiserver that
/// completes the TCP handshake but never answers would otherwise leave `run`
/// pending forever, with no `RavelCluster` ever reconciled and no liveness
/// probe to restart the pod. An elapsed timeout is treated exactly like a
/// network error: warn once and carry `None` (fail open).
const APISERVER_VERSION_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Reconcile errors.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A `RavelCluster` with no namespace reached the reconciler. Namespaced
    /// objects always have one in practice; this guards the `Option`.
    #[error("RavelCluster has no namespace")]
    MissingNamespace,

    /// A Secret the spec references does not exist in the namespace. Surfaced
    /// as a `Degraded` status condition (with the Secret name) before the error
    /// propagates, so `kubectl wait`/`describe` shows why nothing came up
    /// rather than just timing out.
    #[error("secret {name} not found: {reason}")]
    SecretNotFound {
        /// The missing Secret's name.
        name: String,
        /// Why the operator needed it (which spec field pointed at it).
        reason: String,
    },

    /// The operator is forbidden (HTTP 403) from reading a Secret the spec
    /// references in its namespace. Under the per-namespace secrets grant
    /// (ADR-0034 hardening amendment, issue #126) the operator watches
    /// `RavelCluster` cluster-wide but is granted `secrets get` only in
    /// namespaces where the `ravel-operator-secrets` RoleBinding is applied, so
    /// a RavelCluster in an unbound namespace 403s here. Surfaced as a
    /// `Degraded` status condition with reason `SecretsUnreadable`, naming the
    /// namespace and Secret, so `kubectl describe` shows exactly which
    /// RoleBinding is missing rather than a bare reconcile failure.
    #[error("secret {name} in namespace {namespace} is not readable: {reason}")]
    SecretsUnreadable {
        /// The Secret the operator could not read.
        name: String,
        /// The namespace the read was attempted in (the RavelCluster's own).
        namespace: String,
        /// Why the read was refused, including which RoleBinding to apply.
        reason: String,
    },

    /// A Kubernetes API call failed.
    #[error("kube API error: {0}")]
    Kube(#[from] kube::Error),

    /// Serializing a rendered object for apply failed.
    #[error("serialization error: {0}")]
    Serialize(#[from] serde_json::Error),

    /// A referenced Secret was missing a required key, or the key's value was
    /// not in the expected shape (a malformed deployment key, or non-UTF-8 S3
    /// credentials). Surfaced with the Secret name and field so `kubectl
    /// describe` names exactly what to fix.
    #[error("secret {name} field {field}: {reason}")]
    InvalidSecretValue {
        /// The Secret's name.
        name: String,
        /// The field within the Secret that was missing or malformed.
        field: String,
        /// Why the value was rejected.
        reason: String,
    },

    /// Building the S3 backend for `sys/auth` reconciliation failed.
    #[error("object store error: {0}")]
    Store(#[from] ravel_object_store::StoreError),

    /// Under `storage.s3.auth: podIdentity` the operator could not get its
    /// own Pod Identity credentials for `sys/auth` or the reshard: the
    /// webhook variables are absent from its pod (its ServiceAccount has no
    /// association), or the agent did not answer. Surfaced as `Degraded`
    /// with reason `PodIdentityCredentialsUnavailable`.
    #[error("the operator's own Pod Identity credentials are unavailable: {0}")]
    PodIdentityCredentialsUnavailable(#[from] crate::pod_identity::PodIdentityError),

    /// The spec cannot be rendered into a valid object set (ADR-0080 decision
    /// 3): e.g. `backend: ravelNative` with no `routerImage`. Surfaced as a
    /// `Degraded` status condition before the error propagates, so a
    /// misconfigured CR fails visibly at reconcile time.
    #[error("invalid spec: {0}")]
    Render(#[from] RenderError),

    /// The spawned controller task ended by panicking rather than by its
    /// stream completing (ADR-1731 decision 5 consequence: the task is
    /// spawned, not awaited inline, so the health listener can observe its
    /// termination; `run` still surfaces a panic as a process failure, same
    /// as before the task was spawned).
    #[error("controller task panicked: {0}")]
    ControllerTaskPanicked(#[from] tokio::task::JoinError),

    /// The `/healthz` `/readyz` `/metrics` listener could not bind
    /// `--listen-health` (ADR-1731 decision 2). Returned by [`run`] before
    /// the controller starts.
    #[error(transparent)]
    HealthListenerBind(#[from] health::BindError),

    /// A tier's autoscaling handover found the operator owning `spec.replicas`
    /// on a live Deployment that carries no count, so there is nothing to hand
    /// to the scaler (ADR-4314 decision 2 step 1). The operator always applies
    /// the field, so this is a corrupt live object; the tier fails rather than
    /// hand over an invented count and drop the tier to one replica. Surfaced
    /// as `Degraded` with reason `AutoscalingHandoverReplicasMissing`.
    #[error("tier {tier} live Deployment owns spec.replicas but carries no count to hand over")]
    AutoscalingHandoverReplicasMissing {
        /// The tier whose live Deployment is missing the count.
        tier: &'static str,
    },

    /// The pass could not list the namespace's HorizontalPodAutoscalers, and
    /// the tier's plan renders or deletes its HPA. Without the list the
    /// operator cannot tell its own HPA from a user's at the same name, so
    /// the tier fails before any write for it, keeping its `autoscaledTiers`
    /// entry. Surfaced as `Degraded` with reason `AutoscalingHpaListFailed`.
    #[error(
        "tier {tier} renders or deletes its HorizontalPodAutoscaler, and listing \
         HorizontalPodAutoscalers failed: {message}"
    )]
    AutoscalingHpaListFailed {
        /// The tier that was not applied.
        tier: &'static str,
        /// The list error.
        message: String,
    },

    /// The pass's HPA list showed `name` as the operator's own but carried no
    /// uid, so the delete cannot be conditioned on it and is not sent. The
    /// tier (or the sweep of HPAs the operator no longer renders) fails
    /// instead. Surfaced as `Degraded` with reason `AutoscalingHpaUidMissing`.
    #[error(
        "HorizontalPodAutoscaler {name} was listed without a uid, so it is not deleted: \
         the delete is conditioned on the listed uid"
    )]
    AutoscalingHpaUidMissing {
        /// The HPA that was not deleted.
        name: String,
    },
}

/// Shared reconcile context.
pub struct Context {
    /// Kubernetes API client.
    pub client: Client,
    /// The apiserver's `/version` response, read once at [`run`] startup
    /// (issue #1714). `None` when it could not be read (a 403 from a locked-
    /// down RBAC setup, a network blip): the operator fails open and never
    /// raises `KubernetesVersionUnsupported` for the life of the process in
    /// that case, so a transient `/version` failure cannot flap the condition
    /// across reconciles.
    pub kubernetes_version: Option<Info>,
    /// Reconcile counters `/metrics` renders (ADR-1731 decision 3), shared
    /// with the health listener through the same `Arc`.
    pub metrics: Arc<ReconcileMetrics>,
    /// `--credentials-sidecar-image`: the image of the Pod Identity
    /// credentials sidecar rendered under `storage.s3.auth: podIdentity`.
    pub credentials_sidecar_image: Option<String>,
    /// The operator pod's own Pod Identity credentials, fetched on first use
    /// by a `podIdentity` cluster and cached until their refresh point.
    pub pod_identity_credentials: OperatorCredentialCache,
}

impl Context {
    /// The apiserver version `reconcile` hands to [`pass_conditions`]. It is
    /// the one read `reconcile` makes of [`Self::kubernetes_version`], so a
    /// test can pin the value that reaches the condition builder through the
    /// same path rather than by copying the field access.
    pub(crate) fn kubernetes_version(&self) -> Option<&Info> {
        self.kubernetes_version.as_ref()
    }
}

/// What the controller resolves from the token Secret: the tenant names (its
/// keys), their live token values, and the Secret's `resourceVersion` (fed
/// into the secrets checksum).
struct TokenSecret {
    /// Sorted, deduplicated tenant names (the Secret's keys).
    tenant_names: Vec<String>,
    /// The Secret's `resourceVersion`, or `None` when no token Secret is
    /// configured. Bumps whenever the Secret's content changes, so it is a
    /// cheap change-detection signal for the pod-template checksum.
    resource_version: Option<String>,
    /// Tenant name to raw token bytes, the Secret's live values. Only read
    /// into operator memory for `sys/auth` reconciliation; the
    /// Deployment/Service render path never sees these, it only gets
    /// `tenant_names` (the token values reach pods via `$(VAR)` expansion
    /// from the Secret directly, see `reconcile::tenant_token_env`).
    token_values: BTreeMap<String, Vec<u8>>,
}

/// Read a single key's raw bytes from a Secret. `data` (already
/// base64-decoded by the API server into a [`k8s_openapi::ByteString`]) takes
/// priority; `string_data` is the write-only convenience field some manifests
/// use instead. `None` when the key is present in neither.
fn secret_value(secret: &Secret, key: &str) -> Option<Vec<u8>> {
    if let Some(bytes) = secret.data.as_ref().and_then(|d| d.get(key)) {
        return Some(bytes.0.clone());
    }
    secret
        .string_data
        .as_ref()
        .and_then(|d| d.get(key))
        .map(|s| s.as_bytes().to_vec())
}

/// Read the tenant names (keys), live token values, and `resourceVersion` from
/// the token Secret named by the spec.
///
/// Returns empties when no token Secret is configured. Names are sorted so the
/// rendered args and env are deterministic and do not churn the Pod template on
/// unrelated Secret map reordering. A missing Secret maps to
/// [`Error::SecretNotFound`] so the reconcile can surface a `Degraded` status.
async fn resolve_token_secret(
    client: &Client,
    namespace: &str,
    secret_ref: Option<&LocalSecretRef>,
) -> Result<TokenSecret, Error> {
    let Some(secret_ref) = secret_ref else {
        return Ok(TokenSecret {
            tenant_names: Vec::new(),
            resource_version: None,
            token_values: BTreeMap::new(),
        });
    };
    let api: Api<Secret> = Api::namespaced(client.clone(), namespace);
    let secret = api
        .get(&secret_ref.name)
        .await
        .map_err(|err| secret_error(err, &secret_ref.name, namespace, "tenantTokensSecretRef"))?;
    let resource_version = secret.resource_version();
    let mut token_values: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    if let Some(data) = &secret.data {
        for (name, bytes) in data {
            token_values.insert(name.clone(), bytes.0.clone());
        }
    }
    if let Some(string_data) = &secret.string_data {
        for (name, value) in string_data {
            token_values.insert(name.clone(), value.as_bytes().to_vec());
        }
    }
    let tenant_names: Vec<String> = token_values.keys().cloned().collect();
    Ok(TokenSecret {
        tenant_names,
        resource_version,
        token_values,
    })
}

/// Read a Secret's `resourceVersion` without pulling its values into operator
/// memory. Used for every Secret that only needs change detection: the
/// credential Secrets (fixed `accessKeyId`/`secretAccessKey` keys), the four
/// distributed-query Secrets (the fragment TLS key, the fragment key file, and
/// the SQL ticket key), and the maintain key file, whose values the operator
/// must never load.
///
/// `Api::get_metadata` issues the same `get` verb against the Secret but asks
/// the apiserver for metadata only, so the response carries the
/// `resourceVersion` without `data` or `stringData`.
async fn secret_resource_version(
    client: &Client,
    namespace: &str,
    name: &str,
    field: &str,
) -> Result<Option<String>, Error> {
    let api: Api<Secret> = Api::namespaced(client.clone(), namespace);
    let meta = api
        .get_metadata(name)
        .await
        .map_err(|err| secret_error(err, name, namespace, field))?;
    Ok(meta.resource_version())
}

/// The outcome of resolving the distributed-query Secrets' `resourceVersion`s.
enum DistributedQueryResolution {
    /// Every referenced Secret exists; its `resourceVersion` in
    /// [`distributed_query_secret_refs`] order (empty when distributed query
    /// does not render).
    Resolved(Vec<String>),
    /// A referenced Secret does not exist. Unlike a missing credential, this
    /// soft-degrades: the query tier is held back and a `Degraded` condition
    /// names the Secret, but every other tier still reconciles.
    SecretMissing { name: String, reason: String },
}

impl DistributedQueryResolution {
    /// The `resourceVersion`s to stamp into the query pod template's checksum:
    /// the resolved ones, or empty when a Secret is missing (the query tier is
    /// held back this pass, so the checksum it would carry is never applied).
    fn resource_versions(&self) -> Vec<String> {
        match self {
            Self::Resolved(versions) => versions.clone(),
            Self::SecretMissing { .. } => Vec::new(),
        }
    }

    /// The `Degraded` reason and message when a referenced Secret is missing,
    /// `None` when every Secret resolved.
    fn secret_missing_degrade(&self) -> Option<(String, String)> {
        match self {
            Self::SecretMissing { name, reason } => Some(degraded_reason(&Error::SecretNotFound {
                name: name.clone(),
                reason: reason.clone(),
            })),
            Self::Resolved(_) => None,
        }
    }

    /// Whether the query tier's Deployment apply is withheld this pass.
    fn holds_query_tier(&self) -> bool {
        matches!(self, Self::SecretMissing { .. })
    }
}

/// Read the `resourceVersion` of each distributed-query Secret the query pods
/// mount, in [`distributed_query_secret_refs`] order, for the query tier's
/// pod-template checksum.
///
/// A missing Secret does NOT fail the reconcile (unlike the deployment key):
/// one absent fragment Secret must not stop the gateway and maintain tiers from
/// reconciling. It returns [`DistributedQueryResolution::SecretMissing`] so the
/// caller holds back only the query tier (its running pods keep serving) and
/// records a `Degraded` condition naming the Secret. Any other read error (a
/// 403, a transport failure) still propagates.
async fn resolve_distributed_query_resource_versions(
    client: &Client,
    namespace: &str,
    spec: &RavelClusterSpec,
) -> Result<DistributedQueryResolution, Error> {
    let mut versions = Vec::new();
    for (name, field) in distributed_query_secret_refs(spec) {
        match secret_resource_version(client, namespace, name, field).await {
            Ok(rv) => versions.push(rv.unwrap_or_default()),
            Err(Error::SecretNotFound { name, reason }) => {
                return Ok(DistributedQueryResolution::SecretMissing { name, reason });
            }
            Err(other) => return Err(other),
        }
    }
    Ok(DistributedQueryResolution::Resolved(versions))
}

/// The outcome of resolving the `maintain.keySecretRef` Secret's
/// `resourceVersion` (ADR-3130 decision 5).
enum MaintainKeyResolution {
    /// The referenced Secret exists (`Some` of its `resourceVersion`), or the
    /// maintain tier mounts no key Secret this pass (`None`: maintain disabled,
    /// or the ref unset, which the render withholds on its own).
    Resolved(Option<String>),
    /// The referenced Secret does not exist. The maintain tier is withheld,
    /// like a missing distributed-query Secret holds the query tier: a rolled
    /// maintain pod could not mount it.
    SecretMissing { name: String, reason: String },
}

/// Read the `resourceVersion` of the `maintain.keySecretRef` Secret for the
/// maintain tier's pod-template checksum, so a key rotation rolls the
/// maintain pods. A missing Secret soft-degrades (only the maintain tier is
/// withheld); any other read error propagates.
async fn resolve_maintain_key_resource_version(
    client: &Client,
    namespace: &str,
    spec: &RavelClusterSpec,
) -> Result<MaintainKeyResolution, Error> {
    let Some(name) = maintain_key_secret_name(spec) else {
        return Ok(MaintainKeyResolution::Resolved(None));
    };
    match secret_resource_version(client, namespace, name, "maintain.keySecretRef").await {
        Ok(rv) => Ok(MaintainKeyResolution::Resolved(Some(
            rv.unwrap_or_default(),
        ))),
        Err(Error::SecretNotFound { name, reason }) => {
            Ok(MaintainKeyResolution::SecretMissing { name, reason })
        }
        Err(other) => Err(other),
    }
}

/// Read the `resourceVersion` of every credential Secret the spec references,
/// keyed by Secret name: the shared `storage.s3.credentialsSecretRef` plus each
/// per-tier `credentialsSecretRef` override (ADR-0055 section 5).
///
/// Each distinct Secret is read once (two tiers pointing at the same override,
/// or an override equal to the shared credential, collapse to one `get`). A
/// missing Secret surfaces as [`Error::SecretNotFound`], the same as the shared
/// credential does, so a typo in an override name is reported rather than
/// silently ignored. The resulting map feeds each tier's pod-template checksum
/// in [`crate::reconcile`].
async fn resolve_credential_resource_versions(
    client: &Client,
    namespace: &str,
    spec: &crate::crd::RavelClusterSpec,
) -> Result<std::collections::BTreeMap<String, String>, Error> {
    let mut versions = std::collections::BTreeMap::new();
    // Under podIdentity and on Azure no pod reads a credential Secret, so
    // none is read here either: a leftover `credentialsSecretRef` naming a
    // deleted Secret must not hold the cluster.
    let Some(s3) = spec.storage.s3.as_ref() else {
        return Ok(versions);
    };
    if pod_identity(spec) || spec.storage.azure.is_some() {
        return Ok(versions);
    }
    let refs = [
        (
            s3.credentials_secret_ref
                .as_ref()
                .map(|r| r.name.as_str())
                .unwrap_or(""),
            "storage.s3.credentialsSecretRef",
        ),
        (
            spec.gateway
                .credentials_secret_ref
                .as_ref()
                .map(|r| r.name.as_str())
                .unwrap_or(""),
            "gateway.credentialsSecretRef",
        ),
        (
            spec.query
                .credentials_secret_ref
                .as_ref()
                .map(|r| r.name.as_str())
                .unwrap_or(""),
            "query.credentialsSecretRef",
        ),
        (
            spec.maintain
                .credentials_secret_ref
                .as_ref()
                .map(|r| r.name.as_str())
                .unwrap_or(""),
            "maintain.credentialsSecretRef",
        ),
    ];
    for (name, field) in refs {
        // Empty name means the tier has no override; skip. Already-read names
        // (shared == override, or two identical overrides) are read once.
        if name.is_empty() || versions.contains_key(name) {
            continue;
        }
        if let Some(rv) = secret_resource_version(client, namespace, name, field).await? {
            versions.insert(name.to_string(), rv);
        }
    }
    Ok(versions)
}

/// The shared `storage.s3.credentialsSecretRef` Secret's resolved
/// `resourceVersion` (findings 3 and 6): the credential the qualify Job
/// authenticates with, and the one folded into [`qualify_job_input_hash`].
/// Looked up by the SHARED credential's name so a per-tier override's
/// `resourceVersion` never stands in for it. `None` when that Secret's version
/// could not be resolved (absent from the map).
fn shared_credentials_rv<'a>(
    spec: &RavelClusterSpec,
    versions: &'a std::collections::BTreeMap<String, String>,
) -> Option<&'a str> {
    spec.storage
        .s3
        .as_ref()?
        .credentials_secret_ref
        .as_ref()
        .and_then(|secret| versions.get(&secret.name))
        .map(String::as_str)
}

/// Map a Secret `get` error: a 404 becomes [`Error::SecretNotFound`] naming the
/// Secret and the spec field that referenced it; a 403 becomes
/// [`Error::SecretsUnreadable`] naming the namespace, Secret, and the
/// RoleBinding to apply (the per-namespace secrets grant, issue #126); anything
/// else stays a [`Error::Kube`].
fn secret_error(err: kube::Error, name: &str, namespace: &str, field: &str) -> Error {
    if is_not_found(&err) {
        Error::SecretNotFound {
            name: name.to_string(),
            reason: format!("referenced by spec.{field} but absent from the namespace"),
        }
    } else if is_forbidden(&err) {
        Error::SecretsUnreadable {
            name: name.to_string(),
            namespace: namespace.to_string(),
            reason: format!(
                "the operator's ServiceAccount is forbidden from reading it (referenced by \
                 spec.{field}); bind the ravel-operator-secrets ClusterRole in namespace \
                 {namespace} with a RoleBinding (see \
                 deploy/k8s/operator/secrets-rolebinding.yaml)"
            ),
        }
    } else {
        Error::Kube(err)
    }
}

/// Parse a deployment key from a Secret field: either 64 hex characters or
/// exactly 32 raw bytes. Duplicated from `ravel-cli`'s `tenancy::
/// parse_deployment_key` (that crate is out of this task's scope to edit;
/// `ravel-types` exposes no public parser to share instead) rather than
/// imported, since this task's scope is `ravel-catalog`/`ravel-cli`/
/// `ravel-operator` only.
fn parse_deployment_key(raw: &[u8]) -> Result<[u8; 32], String> {
    if let Ok(text) = std::str::from_utf8(raw) {
        let trimmed = text.trim();
        if trimmed.len() == 64 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
            let bytes = hex::decode(trimmed).map_err(|e| format!("key is not valid hex: {e}"))?;
            let arr: [u8; 32] = bytes
                .try_into()
                .map_err(|_| "hex key did not decode to 32 bytes".to_string())?;
            return Ok(arr);
        }
    }
    if raw.len() == 32 {
        let mut key = [0u8; 32];
        key.copy_from_slice(raw);
        return Ok(key);
    }
    Err(format!(
        "must contain a 32-byte deployment key: either 64 hex characters or exactly 32 raw \
         bytes (got {} bytes)",
        raw.len()
    ))
}

/// Validate an `auditTokenKeySecretRef` Secret's `key` field: exactly 64 hex
/// characters (any case) after trimming, matching exactly what
/// `ravel-server` accepts for `RAVEL_AUDIT_TOKEN_KEY`
/// (`services/ravel-server/src/config.rs`: `resolve_audit_text_policy` trims
/// the raw value with `str::trim` before its own `parse_audit_token_key`
/// checks `raw.len() != 64 || !raw.bytes().all(|b| b.is_ascii_hexdigit())`).
/// Trimming and case-insensitivity mirror [`parse_deployment_key`]'s own
/// `text.trim()` step, so a value the server accepts at startup (trailing
/// whitespace, uppercase hex) is not rejected here only to work when read
/// directly. Unlike [`parse_deployment_key`] there is no raw-32-byte
/// fallback: the audit-token-key field is new with this CRD version, so
/// there is no legacy raw-bytes form to stay compatible with, and no caller
/// needs the decoded bytes back (only the server derives anything from this
/// value; the operator only validates its shape and reads the Secret's
/// `resourceVersion`). Returns the reason a value was rejected, never the
/// value itself, so [`Error::InvalidSecretValue`] can never echo a key
/// fragment into a status condition or a log line.
fn parse_audit_token_key(raw: &[u8]) -> Result<(), String> {
    let text = std::str::from_utf8(raw).map_err(|_| "value is not valid UTF-8".to_string())?;
    let trimmed = text.trim();
    if trimmed.len() == 64 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Ok(());
    }
    Err(format!(
        "must be exactly 64 hex characters (32 bytes); got {} characters",
        trimmed.len()
    ))
}

/// What the controller resolves from the deployment key Secret: the parsed
/// 32-byte key and the Secret's `resourceVersion`. Every tier's pod template
/// mounts this same Secret, so its `resourceVersion` feeds the shared
/// secrets checksum alongside the token and credential Secrets: a key
/// rotation must roll pods the same way a token or credential rotation does.
struct DeploymentKeySecret {
    /// The parsed key, or `None` when no deployment key Secret is configured
    /// -- the CRD's additive-opt-in state (ADR-0072 decision 4): `sys/auth`
    /// reconciliation and the keyed tenant hash both stay off.
    key: Option<[u8; 32]>,
    /// The Secret's `resourceVersion`, or `None` when no deployment key
    /// Secret is configured.
    resource_version: Option<String>,
}

/// Read and parse the deployment key from `secret_ref`'s
/// [`DEPLOYMENT_KEY_SECRET_KEY`] field, along with the Secret's
/// `resourceVersion`.
async fn resolve_deployment_key(
    client: &Client,
    namespace: &str,
    secret_ref: Option<&LocalSecretRef>,
) -> Result<DeploymentKeySecret, Error> {
    let Some(secret_ref) = secret_ref else {
        return Ok(DeploymentKeySecret {
            key: None,
            resource_version: None,
        });
    };
    let api: Api<Secret> = Api::namespaced(client.clone(), namespace);
    let secret = api
        .get(&secret_ref.name)
        .await
        .map_err(|err| secret_error(err, &secret_ref.name, namespace, "deploymentKeySecretRef"))?;
    let resource_version = secret.resource_version();
    let raw = secret_value(&secret, DEPLOYMENT_KEY_SECRET_KEY).ok_or_else(|| {
        Error::InvalidSecretValue {
            name: secret_ref.name.clone(),
            field: DEPLOYMENT_KEY_SECRET_KEY.to_string(),
            reason: "key not present in Secret".to_string(),
        }
    })?;
    let key = parse_deployment_key(&raw).map_err(|reason| Error::InvalidSecretValue {
        name: secret_ref.name.clone(),
        field: DEPLOYMENT_KEY_SECRET_KEY.to_string(),
        reason,
    })?;
    Ok(DeploymentKeySecret {
        key: Some(key),
        resource_version,
    })
}

/// What [`resolve_audit_token_key`] found for a cluster's query-audit token
/// key. The operator never generates a Secret for this (#1487 rework, issue
/// #126): it only reads whatever the spec already points at.
enum AuditTokenKeyResolution {
    /// `spec.audit_token_key_secret_ref` is set and resolved: the Secret's
    /// `resourceVersion`, to fold into the query tier's checksum.
    Explicit(Option<String>),
    /// No `auditTokenKeySecretRef`, but `spec.deployment_key_secret_ref` is
    /// set: the server derives the key from the deployment key, no Secret
    /// read needed here.
    DerivedFromDeploymentKey,
    /// Neither ref is set: there is no key for the query tier to use.
    Missing,
}

/// Resolve the cluster's query-audit token key source (#1487 rework): read
/// and validate an explicit `auditTokenKeySecretRef`, or report which of the
/// other two states applies. Matches
/// [`crate::reconcile::audit_token_key_env`]/[`crate::reconcile::audit_token_key_missing`]'s
/// three-way split so the render decision and this resolution can never
/// disagree about which state a cluster is in.
///
/// An explicit ref is validated the same way [`resolve_deployment_key`]
/// validates its own ref: the `key` field must exist and hold exactly 64
/// hex characters, or the whole reconcile fails with
/// [`Error::InvalidSecretValue`] naming the Secret and field, never the
/// value. The operator does not generate a Secret for the `Missing` case:
/// issue #126's `secrets get`-only RBAC posture grants no `create`/`patch`
/// on Secrets, so [`crate::controller::reconcile_inner`] instead records a
/// `Degraded` condition and withholds the query tier's Deployment apply.
async fn resolve_audit_token_key(
    client: &Client,
    namespace: &str,
    spec: &RavelClusterSpec,
) -> Result<AuditTokenKeyResolution, Error> {
    if let Some(explicit) = spec.audit_token_key_secret_ref.as_ref() {
        let api: Api<Secret> = Api::namespaced(client.clone(), namespace);
        let secret = api.get(&explicit.name).await.map_err(|err| {
            secret_error(err, &explicit.name, namespace, "auditTokenKeySecretRef")
        })?;
        let resource_version = secret.resource_version();
        let raw = secret_value(&secret, AUDIT_TOKEN_KEY_SECRET_KEY).ok_or_else(|| {
            Error::InvalidSecretValue {
                name: explicit.name.clone(),
                field: AUDIT_TOKEN_KEY_SECRET_KEY.to_string(),
                reason: "key not present in Secret".to_string(),
            }
        })?;
        parse_audit_token_key(&raw).map_err(|reason| Error::InvalidSecretValue {
            name: explicit.name.clone(),
            field: AUDIT_TOKEN_KEY_SECRET_KEY.to_string(),
            reason,
        })?;
        return Ok(AuditTokenKeyResolution::Explicit(resource_version));
    }
    if spec.deployment_key_secret_ref.is_some() {
        return Ok(AuditTokenKeyResolution::DerivedFromDeploymentKey);
    }
    Ok(AuditTokenKeyResolution::Missing)
}

/// The query tier's `Deployment` to apply this pass, or `None` when it is held
/// back. Three cases withhold it, and all leave any existing query Deployment
/// exactly as it is rather than rolling it to a spec whose pods cannot serve:
///
/// - [`audit_token_key_missing`] (#1487 rework): a cluster with neither
///   `auditTokenKeySecretRef` nor `deploymentKeySecretRef` cannot render a
///   query Deployment that starts cleanly with audit tokenization enabled.
/// - `distributed_query_secret_missing` (#2403): a referenced distributed-query
///   Secret does not exist, so a rolled pod would fail to mount it.
/// - `memory_budget_refused` (#3200): `spec.query.memoryBudgetBytes` is set
///   and the memory limit is missing, unparseable, or below the budget plus
///   what the server holds outside it
///   ([`crate::reconcile::QueryMemoryBudgetCheck::Refused`]).
fn query_tier_apply_target(
    spec: &RavelClusterSpec,
    distributed_query_secret_missing: bool,
    memory_budget_refused: bool,
    rendered: Deployment,
) -> Option<Deployment> {
    if audit_token_key_missing(spec) || distributed_query_secret_missing || memory_budget_refused {
        None
    } else {
        Some(rendered)
    }
}

/// The query tier's ready-replica count to report on `.status` this pass.
///
/// When [`query_tier_apply_target`] withheld the apply (`query_held`: a missing
/// audit-token key, a missing distributed-query Secret, or a refused memory
/// budget), this pass never
/// touched the query Deployment, so `applied_ready` (which
/// [`TierDeployments::apply_tier`] leaves `None` for a tier it never applied)
/// says nothing about whether the cluster is actually serving; `live_ready`,
/// read straight off the existing Deployment the same way
/// `maintain_ready_before` is (a `get`, `None` when it does not exist yet),
/// is what `Available` must reflect instead, so a cluster whose query pods
/// keep running does not report `Available=False` only because this pass
/// could not roll their spec. Otherwise `applied_ready` is exactly what this
/// pass's own apply observed, as before #1487.
fn effective_query_ready(
    query_held: bool,
    applied_ready: Option<i32>,
    live_ready: Option<i32>,
) -> Option<i32> {
    if query_held {
        live_ready
    } else {
        applied_ready
    }
}

/// Read the shared `storage.s3.credentialsSecretRef` Secret's live
/// `accessKeyId`/`secretAccessKey` values (UTF-8 strings), for building the
/// `sys/auth` reconciliation's own S3 backend. Unlike
/// [`resolve_credential_resource_versions`], which only reads
/// `resourceVersion` for the pod-template checksum, this needs the actual
/// credential values because the operator process itself must authenticate to
/// S3 here, not just detect that the Secret changed.
async fn resolve_s3_credentials(
    client: &Client,
    namespace: &str,
    secret_ref: &LocalSecretRef,
) -> Result<(String, String), Error> {
    let api: Api<Secret> = Api::namespaced(client.clone(), namespace);
    let secret = api.get(&secret_ref.name).await.map_err(|err| {
        secret_error(
            err,
            &secret_ref.name,
            namespace,
            "storage.s3.credentialsSecretRef",
        )
    })?;
    let field = |key: &str| -> Result<String, Error> {
        let raw = secret_value(&secret, key).ok_or_else(|| Error::InvalidSecretValue {
            name: secret_ref.name.clone(),
            field: key.to_string(),
            reason: "key not present in Secret".to_string(),
        })?;
        String::from_utf8(raw).map_err(|_| Error::InvalidSecretValue {
            name: secret_ref.name.clone(),
            field: key.to_string(),
            reason: "value is not valid UTF-8".to_string(),
        })
    };
    Ok((
        field(S3_ACCESS_KEY_ID_KEY)?,
        field(S3_SECRET_ACCESS_KEY_KEY)?,
    ))
}

/// Build the S3 backend a reconcile step needs its own store handle for --
/// `sys/auth` reconciliation and the `shardOverrides` reshard step both use
/// this -- from `spec.storage.s3` plus its credential Secret. Mirrors
/// `ravel-server`'s
/// `build_store` S3 branch: `force_path_style: true` (path-style addressing,
/// what RustFS and most S3-compatible endpoints expect), `allow_http` from
/// [`crate::reconcile::s3_allow_http`], the one rule every binary here applies
/// (issue #1707), and `kms_key_id: None` (no server-side KMS encryption
/// configured here). A plaintext non-loopback endpoint that
/// `spec.storage.s3.allowHttp` does not accept is refused rather than
/// connected to, the same way the rendered server containers refuse it.
///
/// Under `storage.s3.auth: podIdentity` no Secret is read: the operator
/// fetches its own pod's Pod Identity credentials with the sidecar's fetch
/// code, cached in `credentials` until their refresh point, and builds the
/// store from them in memory (`auth: Static` with the session token, no
/// file). Without the webhook variables in the operator's environment this
/// fails with [`Error::PodIdentityCredentialsUnavailable`] naming them.
///
/// Under `storage.azure` it is an [`AzureStore`] authenticated as the
/// operator's own ServiceAccount through AKS workload identity: the webhook
/// injects the `AZURE_*` variables it reads, and no Secret is read.
async fn build_auth_store(
    client: &Client,
    namespace: &str,
    spec: &RavelClusterSpec,
    credentials: &OperatorCredentialCache,
) -> Result<Arc<dyn ObjectStoreBackend>, Error> {
    let s3 = match spec.storage.backend() {
        Some(StorageBackend::S3(s3)) => s3,
        Some(StorageBackend::Azure(azure)) => {
            let config = AzureConfig::new(azure.account.clone(), azure.container.clone());
            let store = bounded_store_construction(AzureStore::new(config)).await?;
            return Ok(Arc::new(store));
        }
        None => return Err(RenderError::StorageBackendNotExactlyOne.into()),
    };
    let config = if pod_identity(spec) {
        let endpoint = AgentEndpoint::from_env()?;
        let role = credentials.get(&endpoint, SystemTime::now()).await?;
        let mut config = auth_store_config(spec, role.access_key_id, role.secret_access_key)?;
        config.session_token = Some(role.session_token);
        config
    } else {
        let secret_ref = s3
            .credentials_secret_ref
            .as_ref()
            .ok_or(RenderError::StaticCredentialsSecretRefMissing)?;
        let (access_key_id, secret_access_key) =
            resolve_s3_credentials(client, namespace, secret_ref).await?;
        auth_store_config(spec, access_key_id, secret_access_key)?
    };
    let store =
        S3Store::with_http_config(config, auth_store_http_config(s3)).map_err(Error::Store)?;
    Ok(Arc::new(store))
}

/// How long [`build_auth_store`] waits for an [`AzureStore`] to finish
/// constructing. Construction makes network requests (the
/// hierarchical-namespace check), and a hung one must not hold the reconcile.
pub(crate) const AZURE_AUTH_STORE_BUILD_TIMEOUT: Duration = Duration::from_secs(30);

/// Await a store construction for at most [`AZURE_AUTH_STORE_BUILD_TIMEOUT`].
/// Running out is [`StoreError::Timeout`] under [`Error::Store`], the error a
/// failed construction returns, so both reach the same `Degraded` condition.
async fn bounded_store_construction<T>(
    construction: impl Future<Output = Result<T, StoreError>>,
) -> Result<T, Error> {
    tokio::time::timeout(AZURE_AUTH_STORE_BUILD_TIMEOUT, construction)
        .await
        .map_err(|_| Error::Store(StoreError::Timeout))?
        .map_err(Error::Store)
}

/// The two steps that open the operator's own store: `sys/auth` convergence
/// when a deployment key is configured, then the `shardOverrides` reshard
/// when the spec names at least one tenant. `build` runs at most once per
/// pass, and not at all when neither step applies, so an Azure store's
/// construction requests are made once.
async fn converge_store_state<F, Fut>(
    spec: &RavelClusterSpec,
    deployment_key: Option<&[u8; 32]>,
    token_values: &BTreeMap<String, Vec<u8>>,
    now_ns: fn() -> i64,
    build: F,
) -> Result<(), Error>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<Arc<dyn ObjectStoreBackend>, Error>>,
{
    let shard_overrides = spec
        .shard_overrides
        .as_ref()
        .filter(|overrides| !overrides.tenants.is_empty());
    if deployment_key.is_none() && shard_overrides.is_none() {
        return Ok(());
    }
    let store = build().await?;
    if let Some(deployment_key) = deployment_key {
        reconcile_sys_auth_best_effort(deployment_key, token_values, store.as_ref(), now_ns())
            .await;
    }
    if let Some(shard_overrides) = shard_overrides {
        reconcile_shard_overrides(
            spec,
            shard_overrides,
            deployment_key,
            store.as_ref(),
            now_ns(),
        )
        .await;
    }
    Ok(())
}

/// The HTTP client config [`build_auth_store`] connects with: the default
/// tuning plus `spec.storage.s3.uploadIntegrity` and `requestStoredChecksum`,
/// so the operator's own writes carry the checksum the server's do.
fn auth_store_http_config(s3: &S3Spec) -> S3HttpConfig {
    S3HttpConfig {
        upload_integrity: s3.upload_integrity.mode(),
        request_stored_checksum: s3.request_stored_checksum,
        ..Default::default()
    }
}

/// The [`S3Config`] [`build_auth_store`] connects with, split out from the
/// Secret read so the plaintext-endpoint decision is testable without a
/// `kube::Client`: the refusal is entirely here and `build_auth_store` is a
/// credential read plus [`S3Store::with_http_config`] around it.
fn auth_store_config(
    spec: &RavelClusterSpec,
    access_key_id: String,
    secret_access_key: String,
) -> Result<S3Config, Error> {
    // The same decision the rendered server containers make, from the same
    // function (issue #1707): endpoint SCHEME, not endpoint presence, and a
    // plaintext non-loopback host refused unless `spec.storage.s3.allowHttp`
    // accepts it. This client holds the cluster's credentials for `sys/auth`
    // and the `shardOverrides` reshard, so deriving it from presence let the
    // operator downgrade connections the pods it renders refuse.
    let allow_http = s3_allow_http(spec)?;
    let s3 = spec
        .storage
        .s3
        .as_ref()
        .ok_or(RenderError::StorageBackendNotExactlyOne)?;
    let endpoint = s3.endpoint.clone();
    Ok(S3Config {
        bucket: s3.bucket.clone(),
        region: s3.region.clone(),
        endpoint,
        access_key_id,
        secret_access_key,
        allow_http,
        force_path_style: true,
        kms_key_id: None,
        session_token: None,
        credentials_file: None,
        auth: Default::default(),
        instance_metadata_endpoint: None,
    })
}

/// Bounded retry budget for a `sys/auth` primitive call that can fail with
/// [`ravel_catalog::AuthTokenMapError::CasConflict`] under a concurrent
/// writer (another operator replica's own reconcile, or a `ravel-cli` call
/// racing it): re-read, re-apply, up to this many attempts, before giving up.
const SYS_AUTH_CAS_ATTEMPTS: u32 = 3;

/// Run a `sys/auth` primitive call up to [`SYS_AUTH_CAS_ATTEMPTS`] times,
/// retrying only on [`ravel_catalog::AuthTokenMapError::CasConflict`]: the
/// primitive itself already re-reads the map on every call, so calling `op`
/// again is a fresh read-modify-write, not a blind replay of a stale one.
/// Any other error, or a conflict on the final attempt, is returned as-is.
async fn retry_cas<F, Fut, T>(mut op: F) -> Result<T, ravel_catalog::AuthTokenMapError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, ravel_catalog::AuthTokenMapError>>,
{
    let mut attempt = 0;
    loop {
        attempt += 1;
        match op().await {
            Err(ravel_catalog::AuthTokenMapError::CasConflict)
                if attempt < SYS_AUTH_CAS_ATTEMPTS =>
            {
                continue;
            }
            other => return other,
        }
    }
}

/// Converge `sys/auth` to the token Secret's current contents (ADR-0072
/// decision 4): upsert every tenant present in the Secret to exactly its
/// current token, then remove every *operator-managed* tenant present in
/// `sys/auth` but absent from the Secret.
///
/// Every write and removal here carries or is filtered by
/// [`ravel_catalog::MANAGED_BY_OPERATOR`] (ADR-0072 decision 4 amendment):
/// a tenant `ravel-cli tenant token upsert` provisioned
/// (or an operator-adjacent tool tagged with its own `--managed-by`), and any
/// pre-amendment entry with no ownership marker at all, is never touched by
/// this pass even when absent from the Secret -- only a tenant this same
/// function previously wrote is ever revoked here.
///
/// A Secret that resolves to zero tenants -- no `tenantTokensSecretRef`
/// configured, or one configured but empty -- skips both the upsert and
/// remove passes entirely and logs one warning. Treating
/// "no tokens observed this cycle" as "revoke every operator-managed tenant"
/// would turn a missing or misconfigured Secret into a mass revocation;
/// `reconcile_inner` still reconciles workloads in this case, only `sys/auth`
/// convergence is skipped.
///
/// The remove pass reads the tenant set to remove from `sys/auth` itself
/// (durable, in object storage), never from anything this process remembered
/// from a previous cycle -- what makes revocation correct after an operator
/// restart with zero in-memory history.
///
/// Each primitive call is wrapped in [`retry_cas`]. A tenant whose resulting
/// entry set is already identical to its stored one resolves to
/// [`ravel_catalog::AuthSetOutcome::Unchanged`] without a write, so a
/// steady-state reconcile of an unchanged Secret issues zero
/// `sys/auth` PUTs.
///
/// A tenant whose token collides with a DIFFERENT tenant's is a per-tenant
/// error, not a whole-pass one (ADR-0072 decision 4, second amendment):
/// [`ravel_catalog::AuthTokenMapError::CrossTenantTokenCollision`]
/// is logged (tenant ids and a token fingerprint, never the token value) and
/// that one tenant is skipped this cycle, while every other tenant's upsert
/// and the remove pass below still run. This is what makes the loop
/// converge: the refused write is never retried into a takeover, so the same
/// input yields the same typed skip -- and zero `sys/auth` PUTs -- every
/// cycle, instead of two tenants trading the hash back and forth forever.
async fn reconcile_sys_auth(
    deployment_key: &[u8; 32],
    token_values: &BTreeMap<String, Vec<u8>>,
    store: &dyn ObjectStoreBackend,
    now_ns: i64,
) -> Result<(), ravel_catalog::AuthTokenMapError> {
    if token_values.is_empty() {
        warn!(
            "sys/auth reconcile skipped: the tenant tokens Secret is absent or resolved to \
             zero tenants this cycle; an empty read is never treated as \"revoke every \
             operator-managed tenant\" (ADR-0072 decision 4 amendment)"
        );
        return Ok(());
    }

    for (tenant_id, token) in token_values {
        let result = retry_cas(|| {
            ravel_catalog::replace_tenant_tokens(
                store,
                deployment_key,
                tenant_id,
                std::slice::from_ref(token),
                Some(ravel_catalog::MANAGED_BY_OPERATOR),
                now_ns,
            )
        })
        .await;
        match result {
            Ok(_) => {}
            Err(ravel_catalog::AuthTokenMapError::CrossTenantTokenCollision {
                token_fingerprint,
                existing_tenant,
                attempted_tenant,
            }) => {
                warn!(
                    %token_fingerprint,
                    %existing_tenant,
                    %attempted_tenant,
                    "sys/auth reconcile: this tenant's token collides with a different \
                     tenant's; skipping it this cycle rather than taking the token over \
                     (ADR-0072 decision 4, second amendment)"
                );
            }
            Err(err) => return Err(err),
        }
    }

    let operator_managed_tenants: BTreeSet<String> =
        match ravel_catalog::read_auth_map(store, deployment_key).await? {
            Some((map, _version)) => map
                .entries
                .into_iter()
                .filter(|e| e.managed_by.as_deref() == Some(ravel_catalog::MANAGED_BY_OPERATOR))
                .map(|e| e.tenant_id)
                .collect(),
            None => BTreeSet::new(),
        };
    for tenant_id in operator_managed_tenants {
        if !token_values.contains_key(&tenant_id) {
            retry_cas(|| {
                ravel_catalog::remove_tokens_by_tenant_owned_by(
                    store,
                    deployment_key,
                    &tenant_id,
                    ravel_catalog::MANAGED_BY_OPERATOR,
                    now_ns,
                )
            })
            .await?;
        }
    }
    Ok(())
}

/// Best-effort wrapper around [`reconcile_sys_auth`]: a `sys/auth` failure
/// that survives [`retry_cas`]'s budget is logged and swallowed here, never
/// propagated. `reconcile_inner` calls this without
/// `?` -- the `()` return type is itself the enforcement that a sys/auth
/// failure cannot abort Deployment/Service reconciliation, not just a
/// convention a future edit could accidentally break.
async fn reconcile_sys_auth_best_effort(
    deployment_key: &[u8; 32],
    token_values: &BTreeMap<String, Vec<u8>>,
    store: &dyn ObjectStoreBackend,
    now_ns: i64,
) {
    if let Err(err) = reconcile_sys_auth(deployment_key, token_values, store, now_ns).await {
        warn!(
            %err,
            "sys/auth reconcile failed after exhausting its retry budget; continuing to \
             Deployment/Service reconciliation without it"
        );
    }
}

/// The signals a `shardOverrides` entry reshards independently (#147,
/// ADR-0076 decision 2): ADR-0052 resharding is per `(tenant, signal)`, each
/// with its own provisioning record and generation history.
const RESHARDED_SIGNALS: [Signal; 3] = [Signal::Metrics, Signal::Logs, Signal::Spans];

/// Nanoseconds per unix hour, the unit `activation_hour` counts in
/// (`services/ravel-cli/src/provision.rs` uses the same constant).
const RESHARD_NS_PER_HOUR: i64 = 3_600_000_000_000;

/// Bounded retry budget for an `append_generation` `ReshardCasConflict`:
/// another writer (another operator replica's own reconcile cycle, or a
/// concurrent `ravel-cli provision reshard`) appended its own generation
/// between this attempt's read and write. `append_generation` re-reads the
/// record fresh on every call, so retrying here is a fresh read-modify-write,
/// not a blind replay of a stale one -- the same shape as [`retry_cas`]
/// above, but a separate constant/loop since it retries a different error
/// type (`ravel_catalog::ProvisioningError`, not `AuthTokenMapError`).
/// `ravel-cli provision reshard` itself has no retry loop (it is a
/// one-shot, human-invoked command); the operator adds one because its
/// reconcile is periodic and unattended, so a transient conflict should
/// self-heal within one cycle rather than wait for the next resync.
const RESHARD_CAS_ATTEMPTS: u32 = 3;

/// Errors from attempting one `(tenant, signal)` reshard via
/// [`reshard_tenant_signal`].
#[derive(Debug, thiserror::Error)]
enum ShardOverrideError {
    /// Mirrors `ravel-cli provision reshard`'s own refusal
    /// (`services/ravel-cli/src/provision.rs`): a lead shorter than
    /// [`MIN_RESHARD_LEAD_HOURS`] could let a live writer route past the
    /// activation on a view it had not yet refreshed. Rejected outright, not
    /// clamped up to the minimum.
    #[error("shardOverrides.leadHours {lead_hours} is below the minimum {MIN_RESHARD_LEAD_HOURS}")]
    LeadHoursTooShort {
        /// The rejected lead-hours value.
        lead_hours: u32,
    },

    /// One of `append_generation`'s own fail-closed preconditions (no
    /// existing record, an out-of-range or no-op target count, an
    /// activation that already landed in the past) or a CAS conflict that
    /// survived [`RESHARD_CAS_ATTEMPTS`].
    #[error("append_generation failed: {0}")]
    Provisioning(#[from] ravel_catalog::ProvisioningError),
}

/// Resolve a `(cluster, tenant)`'s tenant hash directly from the cluster's own
/// deployment key, rather than through `ravel_types`'s global
/// `install_tenant_hash_scheme` singleton: this operator process may
/// reconcile several `RavelCluster`s concurrently, each with its own
/// (possibly absent) deployment key, and the ambient global scheme cannot
/// represent more than one at a time.
fn tenant_hash_for(tenant: &str, deployment_key: Option<&[u8; 32]>) -> TenantHash {
    let id = TenantId::new(tenant);
    match deployment_key {
        Some(key) => TenantHashScheme::v2_from_deployment_key(key).hash(&id),
        None => TenantHashScheme::V1Unkeyed.hash(&id),
    }
}

/// Reshard one `(tenant, signal)` to `target_shard_count`, enforcing exactly
/// the fail-closed preconditions `ravel-cli provision reshard` enforces
/// (`services/ravel-cli/src/provision.rs`): a lead below
/// [`MIN_RESHARD_LEAD_HOURS`] is refused before any store access; existing
/// record, shard-count range, and same-count (no-op) are enforced by
/// [`ravel_catalog::append_generation`] itself, which this calls directly
/// rather than reimplementing. A `ReshardCasConflict` is retried up to
/// [`RESHARD_CAS_ATTEMPTS`] times.
async fn reshard_tenant_signal(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
    signal: Signal,
    target_shard_count: u32,
    lead_hours: u32,
    now_ns: i64,
) -> Result<ravel_catalog::ReshardOutcome, ShardOverrideError> {
    if lead_hours < MIN_RESHARD_LEAD_HOURS {
        return Err(ShardOverrideError::LeadHoursTooShort { lead_hours });
    }
    let now_hour = u32::try_from(now_ns.div_euclid(RESHARD_NS_PER_HOUR).max(0)).unwrap_or(u32::MAX);
    let activation_hour = now_hour.saturating_add(lead_hours);

    let mut attempt = 0;
    loop {
        attempt += 1;
        match ravel_catalog::append_generation(
            store,
            tenant_hash,
            signal,
            target_shard_count,
            activation_hour,
            now_ns,
        )
        .await
        {
            Err(ravel_catalog::ProvisioningError::ReshardCasConflict { .. })
                if attempt < RESHARD_CAS_ATTEMPTS =>
            {
                continue;
            }
            other => return other.map_err(ShardOverrideError::from),
        }
    }
}

/// Converge every tenant named in `overrides` toward its target shard count
/// (#147, ADR-0076 decision 2), one independent `append_generation` attempt
/// per `(tenant, signal)` in [`RESHARDED_SIGNALS`].
///
/// "Current" is read as the LAST recorded generation's shard count, never the
/// instantaneous count active at this hour: a reshard already appended (whose
/// activation is still in the future) already matches the target, and
/// comparing against the instantaneous active count would re-append a new
/// generation every reconcile cycle until the activation hour finally
/// arrived. A signal with no provisioning record yet compares against the
/// cluster's day-one default (`spec.shards`, what every tenant is pinned to
/// before its first write); when the override differs, the attempt is still
/// made and surfaces `append_generation`'s own `NoRecordToReshard` refusal,
/// rather than silently skipping a real difference.
///
/// Every failure (a too-short lead, a not-yet-provisioned tenant, an
/// out-of-range or no-op target, a CAS conflict that survived its retry
/// budget) is logged and skipped, never propagated: a misconfigured override
/// for one tenant or signal must not block Deployment/Service reconciliation
/// for the rest of the cluster, or the same tenant's other signals.
async fn reconcile_shard_overrides(
    spec: &RavelClusterSpec,
    overrides: &ShardOverridesSpec,
    deployment_key: Option<&[u8; 32]>,
    store: &dyn ObjectStoreBackend,
    now_ns: i64,
) {
    for (tenant, &target) in &overrides.tenants {
        let tenant_hash = tenant_hash_for(tenant, deployment_key);
        for signal in RESHARDED_SIGNALS {
            let current =
                match ravel_catalog::read_generations_from_store(store, &tenant_hash, signal).await
                {
                    Ok(Some(generations)) => {
                        generations.last().map_or(spec.shards, |g| g.shard_count)
                    }
                    Ok(None) => spec.shards,
                    Err(err) => {
                        warn!(
                            %tenant,
                            signal = signal.key_prefix(),
                            %err,
                            "shardOverrides reconcile: failed to read the current shard-generation \
                             history; skipping this tenant/signal this cycle"
                        );
                        continue;
                    }
                };
            if current == target {
                continue;
            }
            match reshard_tenant_signal(
                store,
                &tenant_hash,
                signal,
                target,
                overrides.lead_hours,
                now_ns,
            )
            .await
            {
                Ok(outcome) => info!(
                    %tenant,
                    signal = signal.key_prefix(),
                    from = current,
                    to = target,
                    generation = outcome.generation,
                    "shardOverrides reconcile: appended a new shard generation"
                ),
                Err(err) => warn!(
                    %tenant,
                    signal = signal.key_prefix(),
                    from = current,
                    to = target,
                    %err,
                    "shardOverrides reconcile: reshard attempt refused"
                ),
            }
        }
    }
}

/// Current Unix time in nanoseconds, for `sys/auth` and `shardOverrides`
/// CAS-record timestamps. Direct `SystemTime::now()` use is acceptable here:
/// this is the binary/
/// wiring layer (analogous to `ravel-cli`'s own `now_ns()`), not the injected-
/// clock-only "library logic" the testing-patterns rule governs.
fn now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

/// Server-side-apply a typed object. The object's `apiVersion`/`kind` are set
/// explicitly from its [`Resource`] impl as a defensive belt-and-suspenders
/// measure: server-side apply requires both, and `k8s-openapi` types do in fact
/// serialize their `TypeMeta`, so this injection writes identical values and is
/// redundant, not a workaround for a real gap. It is kept so the applied
/// document is self-describing regardless of the source object's `TypeMeta`
/// state.
async fn apply<K>(api: &Api<K>, name: &str, obj: &K) -> Result<K, Error>
where
    K: Resource<DynamicType = ()> + Serialize + DeserializeOwned + Clone + std::fmt::Debug,
{
    let mut value = serde_json::to_value(obj)?;
    if let serde_json::Value::Object(map) = &mut value {
        map.insert(
            "apiVersion".to_string(),
            serde_json::Value::String(K::api_version(&()).into_owned()),
        );
        map.insert(
            "kind".to_string(),
            serde_json::Value::String(K::kind(&()).into_owned()),
        );
    }
    let params = PatchParams::apply(FIELD_MANAGER).force();
    let applied = api.patch(name, &params, &Patch::Apply(value)).await?;
    Ok(applied)
}

/// Server-side-apply a [`DynamicObject`], used for the Gateway API routes
/// (ADR-0080 decision 2) whose CRD the operator does not own and so cannot model
/// as a typed [`Resource<DynamicType = ()>`] the generic [`apply`] requires.
///
/// The object already carries its `apiVersion`/`kind` in `types` (set by
/// `DynamicObject::new` from the [`crate::reconcile::httproute_api_resource`] /
/// [`crate::reconcile::grpcroute_api_resource`] `ApiResource`), so the applied
/// document is self-describing, as server-side apply requires.
async fn apply_dynamic(
    api: &Api<DynamicObject>,
    name: &str,
    obj: &DynamicObject,
) -> Result<(), Error> {
    let params = PatchParams::apply(FIELD_MANAGER).force();
    api.patch(name, &params, &Patch::Apply(obj)).await?;
    Ok(())
}

/// Delete `name` via `api`, treating a 404 as success. Used by the delete-sweeps
/// that converge a resource kind back to "not present" when the spec stops
/// asking for it: the object may never have existed, which is the steady state
/// for a cluster that never enables the feature that renders it.
async fn delete_if_present<K>(api: &Api<K>, name: &str) -> Result<(), Error>
where
    K: Resource<DynamicType = ()> + Clone + DeserializeOwned + std::fmt::Debug,
{
    if let Err(err) = api.delete(name, &DeleteParams::default()).await
        && !is_not_found(&err)
    {
        return Err(err.into());
    }
    Ok(())
}

/// [`DeleteParams`] for an HPA the pass's list showed as the operator's own:
/// preconditioned on the uid that list read, so the apiserver refuses (409)
/// to delete an HPA recreated at the same name since.
fn listed_hpa_delete_params(uid: &str) -> DeleteParams {
    DeleteParams {
        preconditions: Some(Preconditions {
            uid: Some(uid.to_string()),
            ..Preconditions::default()
        }),
        ..DeleteParams::default()
    }
}

/// Delete the listed HPA `name` with [`listed_hpa_delete_params`], treating a
/// 404 as success. A precondition failure is an error like any other. With no
/// listed uid nothing is sent: an unconditioned delete could remove an HPA
/// recreated at the name, so the caller fails instead.
async fn delete_listed_hpa(
    api: &Api<HorizontalPodAutoscaler>,
    name: &str,
    uid: Option<&str>,
) -> Result<(), Error> {
    let Some(uid) = uid else {
        return Err(Error::AutoscalingHpaUidMissing {
            name: name.to_string(),
        });
    };
    if let Err(err) = api.delete(name, &listed_hpa_delete_params(uid)).await
        && !is_not_found(&err)
    {
        return Err(err.into());
    }
    Ok(())
}

/// Converge the fragment-port NetworkPolicy around the Deployment applies.
///
/// `held`, the policy to keep present while the query rollout is in flight, is
/// applied before `apply_deployments` runs, so a query pod never opens the
/// fragment port without a policy covering it and a port a new pod opens is
/// never blocked by a narrower policy. The caller computes `held` from the live
/// query Deployment: the `desired` policy widened to the ports the old pods
/// still listen on ([`query_network_policy_during_rollout`]), or, when `desired`
/// is `None` because distributed query is being turned off, the wider hold that
/// keeps the old pods covered through the disabling rollout
/// ([`query_fragment_policy_hold_while_disabling`]).
///
/// When `held` is `None` and `desired` is `Some`, `desired` itself is applied
/// before `apply_deployments`, so the policy-before-port order does not depend
/// on the caller having derived a hold.
///
/// The exact `desired` policy replaces `held`, and every other name in
/// `possible_names` is deleted, only once `apply_deployments` returns the
/// applied query Deployment with no pods left on an older spec
/// ([`deployment_rollout_complete`]). A pass that holds the query apply back
/// (a missing audit-token key, a missing distributed-query Secret, or the
/// bootstrap order waiting on maintain), or that finds the rollout still in
/// progress, keeps the policy as it is; the owned-Deployment watch re-runs the
/// reconcile as the rollout's status moves. The callbacks are injected so tests
/// can record the order.
async fn converge_query_network_policy<A, AF, D, DF>(
    desired: Option<NetworkPolicy>,
    held: Option<NetworkPolicy>,
    possible_names: Vec<String>,
    mut apply_policy: A,
    mut delete_policy: D,
    apply_deployments: impl Future<Output = Result<Option<Deployment>, Error>>,
) -> Result<(), Error>
where
    A: FnMut(String, NetworkPolicy) -> AF,
    AF: Future<Output = Result<(), Error>>,
    D: FnMut(String) -> DF,
    DF: Future<Output = Result<(), Error>>,
{
    let desired_name = desired.as_ref().map(ResourceExt::name_any);
    // Without a held policy the desired one goes on before the Deployment step,
    // so a pass whose caller could not derive a hold still never opens the
    // fragment port uncovered.
    let held = held.or_else(|| desired.clone());
    if let Some(held) = held.clone() {
        apply_policy(held.name_any(), held).await?;
    }
    let Some(applied_query) = apply_deployments.await? else {
        return Ok(());
    };
    if !deployment_rollout_complete(&applied_query) {
        return Ok(());
    }
    if let (Some(name), Some(desired)) = (desired_name.clone(), desired)
        && held.as_ref() != Some(&desired)
    {
        apply_policy(name, desired).await?;
    }
    for name in possible_names {
        if desired_name.as_deref() == Some(name.as_str()) {
            continue;
        }
        delete_policy(name).await?;
    }
    Ok(())
}

/// [`DeleteParams`] for the stale qualify Job (finding 2): foreground
/// propagation, so Kubernetes keeps the Job object (blocked by the
/// `foregroundDeletion` finalizer) until its owned Pod has been deleted, rather
/// than removing the Job while that Pod still runs. The controller only creates
/// the replacement Job once it observes the old one fully absent
/// ([`QualificationDecision::Qualify`] with `recreate: false`), so foreground
/// propagation is what guarantees the old inputs' Pod is gone before the fresh
/// Job's Pod starts. Factored out so the propagation choice is pinned by a unit
/// test.
fn stale_qualify_job_delete_params() -> DeleteParams {
    DeleteParams::foreground()
}

/// Delete the stale qualify Job with foreground propagation
/// ([`stale_qualify_job_delete_params`]), treating a 404 as success (it may have
/// already been collected). Re-issuing this on a Job already terminating is
/// idempotent: the controller keeps deciding `recreate` (the terminating Job
/// still reports the old input hash) and requeues until the Job is fully absent.
async fn delete_stale_qualify_job(api: &Api<Job>, name: &str) -> Result<(), Error> {
    if let Err(err) = api.delete(name, &stale_qualify_job_delete_params()).await
        && !is_not_found(&err)
    {
        return Err(err.into());
    }
    Ok(())
}

/// Record the gate's `StoreQualified=False` condition, then run the qualify-Job
/// mutation the plan chose.
///
/// The order is the whole point of this function. `job_action` is an apply or a
/// delete against the API server, so it can return `Err`, and that `Err` leaves
/// [`reconcile_inner`] for the degraded status writer, which PATCHes the whole
/// `conditions` array from `store_qualified_condition` plus the base conditions.
/// Recording the condition first means a failed mutation still leaves the
/// degraded object carrying `StoreQualified=False` with the gate's exact
/// Pending/Failed reason; recording it after would leave the channel `None` and
/// drop `StoreQualified` from the degraded object entirely, the same hole
/// [`degraded_extra_conditions`] closes one step later.
async fn hold_for_qualification(
    generation: Option<i64>,
    reason: &str,
    message: &str,
    store_qualified_condition: &mut Option<Condition>,
    extra_conditions: &mut Vec<Condition>,
    job_action: impl Future<Output = Result<(), Error>>,
) -> Result<(), Error> {
    let store_qualified = condition(
        CONDITION_TYPE_STORE_QUALIFIED,
        false,
        generation,
        reason,
        message,
    );
    *store_qualified_condition = Some(store_qualified.clone());
    extra_conditions.push(store_qualified);
    job_action.await
}

/// The `StoreQualified=False` message for a Failed qualification hold (finding
/// 3), naming the consecutive-failure count and, when the plan set one, the next
/// retry instant, plus the Job's own failure message when it carried one. Kept
/// terse so `kubectl describe` shows the attempt count and when the next attempt
/// is due without scrolling.
fn qualify_failed_message(
    count: i32,
    next_retry_unix: Option<i64>,
    job_message: Option<&str>,
) -> String {
    let cause = job_message
        .map(|m| format!(": {m}"))
        .unwrap_or_else(|| ".".to_string());
    match next_retry_unix {
        Some(due) => format!(
            "store qualification failed after {count} consecutive attempt(s){cause} next retry at {}",
            format_rfc3339_utc(due)
        ),
        None => {
            format!(
                "store qualification failed after {count} consecutive attempt(s){cause} retrying now"
            )
        }
    }
}

/// The `store_qualified_hash` to persist on the degraded error path (finding
/// 2). `proceed_hash` is `Some` when the pass reached
/// [`QualificationDecision::Proceed`] (qualification passed before a later step
/// failed); in that case its fresh value wins, so a successful qualification is
/// not discarded and re-run once the Job's TTL collects it. When the pass
/// failed before the gate, `proceed_hash` is `None` and the last-persisted
/// value is carried through unchanged.
fn degraded_store_qualified_hash(
    proceed_hash: Option<String>,
    persisted: Option<String>,
) -> Option<String> {
    proceed_hash.or(persisted)
}

/// The `extra_conditions` to PATCH onto the degraded status (finding 1).
/// [`reconcile_inner`] takes `extra_conditions` by clone and pushes the
/// `StoreQualified` condition it computes onto that local copy, so the mutation
/// never reaches the outer error path here, and [`write_degraded_status`]
/// replaces the whole `conditions` array. The gate carries the exact condition
/// it computed out through `store_qualified`, whichever value the pass reached:
/// `True` when qualification proceeded before a later step failed, or the
/// `False` the not-qualified path built with its own Pending/Failed reason and
/// message. Re-adding it keeps the degraded object carrying that condition for
/// as long as the failing step persists, so a stage-one wait keyed on it fails
/// on the real qualification state rather than burning its full bound because
/// the condition went missing. When the pass failed before the gate built its
/// condition, `store_qualified` is `None` and the base conditions pass through
/// untouched.
fn degraded_extra_conditions(
    mut base: Vec<Condition>,
    store_qualified: Option<Condition>,
) -> Vec<Condition> {
    if let Some(cond) = store_qualified {
        base.push(cond);
    }
    base
}

/// Reconcile one `RavelCluster` to its desired Deployments and Services.
///
/// Times [`reconcile_timed`] and records the outcome into `ctx.metrics`
/// (ADR-1731 decision 3): `ravel_operator_reconciles_total{result}`,
/// `ravel_operator_reconcile_duration_seconds`, and, on success,
/// `ravel_operator_last_successful_reconcile_timestamp_seconds`. This
/// function, not [`reconcile_timed`], is what is passed to
/// [`kube_runtime::controller::Controller::run`], so it is the one point
/// every reconcile attempt (including the early `MissingNamespace` return)
/// passes through.
async fn reconcile(obj: Arc<RavelCluster>, ctx: Arc<Context>) -> Result<Action, Error> {
    let start = Instant::now();
    let outcome = reconcile_timed(obj, Arc::clone(&ctx)).await;
    let result = if outcome.is_ok() {
        ReconcileResult::Ok
    } else {
        ReconcileResult::Error
    };
    let now_unix_seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    ctx.metrics
        .record(result, start.elapsed(), now_unix_seconds);
    outcome
}

/// The reconcile pass proper (ADR-1731 decision 3 wraps this with the
/// `ravel_operator_reconciles_total`/`..._duration_seconds` recording above).
///
/// Wraps [`reconcile_inner`] so that any failure before the success-path status
/// write still leaves a visible `Degraded` condition on `.status` (finding 3):
/// otherwise a missing Secret or an apply error leaves `.status` empty forever
/// and `kubectl wait --for=condition=Available` just times out with no reason.
/// The original error is still returned so [`error_policy`]'s retry/backoff is
/// unchanged.
async fn reconcile_timed(obj: Arc<RavelCluster>, ctx: Arc<Context>) -> Result<Action, Error> {
    let namespace = obj.namespace().ok_or(Error::MissingNamespace)?;
    let instance = obj.name_any();
    let client = &ctx.client;

    // Conditions this pass owns beyond `Available`/`Degraded`, computed once
    // here because either status writer may be the one that runs, and each
    // PATCHes the whole `conditions` array (RFC 7386 merge patch replaces it
    // wholesale). Computing them at one call site only would mean the other
    // writer silently drops them. `KubernetesVersionUnsupported` (issue
    // #1714) rides the same mechanism rather than `Degraded`: a version
    // warning must never displace the pass's single `Degraded` entry (see
    // `reconcile_inner`) for a real bootstrap or qualification degradation.
    let extra_conditions =
        pass_conditions(&obj.spec, obj.metadata.generation, ctx.kubernetes_version());

    // Set by `reconcile_inner` to the fresh qualified-input hash once a pass
    // reaches `QualificationDecision::Proceed`, so the degraded error path below
    // persists it rather than the stale `obj.status` value (finding 2).
    let mut proceed_hash: Option<String> = None;
    // Set by `reconcile_inner` to whichever `StoreQualified` condition the pass
    // computed at the gate (True on Proceed, False on a Pending/Failed hold), so
    // the degraded error path below carries the real qualification state through
    // instead of reconstructing only the True case (finding 1). A pass that fails
    // before the gate builds its condition leaves this None.
    let mut store_qualified_condition: Option<Condition> = None;
    // The autoscaling bookkeeping as far as this pass has taken it, so the
    // degraded path below keeps a handover or an adoption already applied.
    let mut autoscaling = AutoscalingState::from_status(obj.status.as_ref());
    match reconcile_inner(
        &obj,
        &ctx,
        &namespace,
        &instance,
        extra_conditions.clone(),
        &mut proceed_hash,
        &mut store_qualified_condition,
        &mut autoscaling,
    )
    .await
    {
        Ok(action) => Ok(action),
        Err(err) => {
            let (reason, message) = degraded_reason(&err);
            // Best-effort: if even the status write fails, log and still return
            // the original error for retry.
            // The bootstrap hold, if one is active, is owned by the bootstrap
            // gate, not by this error path: carry its timestamp through.
            let waiting_since = obj
                .status
                .as_ref()
                .and_then(|status| status.gc_bootstrap_waiting_since.clone());
            // The qualified-inputs hash to persist on the degraded write
            // (finding 2): the fresh hash if this pass already qualified before
            // the failing step, otherwise the persisted value unchanged. Using
            // the old hash after a successful qualification would discard the
            // pass's proof and re-run qualification once the Job's TTL collected
            // it; using it when the pass never qualified is correct.
            let qualification_passed = proceed_hash.is_some();
            let mut degraded_conditions =
                degraded_extra_conditions(extra_conditions, store_qualified_condition);
            apply_pass_autoscaling_conditions(
                &mut degraded_conditions,
                &obj.spec,
                &autoscaling,
                obj.metadata.generation,
            );
            let store_qualified_hash = degraded_store_qualified_hash(
                proceed_hash,
                obj.status
                    .as_ref()
                    .and_then(|status| status.store_qualified_hash.clone()),
            );
            // Qualify retry state on the degraded write (issue #36, finding 3): if
            // this pass qualified before the later step failed, reset it (the
            // qualification succeeded); otherwise the failure is before the gate,
            // so carry the persisted retry state through unchanged rather than
            // resetting a real backoff on an unrelated error.
            let (qualify_failure_count, qualify_next_retry_time, qualify_retry_hash) =
                if qualification_passed {
                    (None, None, None)
                } else {
                    (
                        obj.status
                            .as_ref()
                            .and_then(|status| status.qualify_failure_count),
                        obj.status
                            .as_ref()
                            .and_then(|status| status.qualify_next_retry_time.clone()),
                        obj.status
                            .as_ref()
                            .and_then(|status| status.qualify_retry_hash.clone()),
                    )
                };
            if let Err(status_err) = write_degraded_status(
                client,
                &namespace,
                &instance,
                obj.metadata.generation,
                &reason,
                &message,
                PersistedStatus {
                    gc_bootstrap_waiting_since: waiting_since,
                    store_qualified_hash,
                    qualify_failure_count,
                    qualify_next_retry_time,
                    qualify_retry_hash,
                    // Carry the persisted marker unchanged. The pass may have
                    // failed before applying any account (an unset sidecar
                    // image is refused first), so setting it here could make
                    // a later static pass delete accounts the operator never
                    // applied; a missed set only orphans them.
                    pod_identity_service_accounts: pod_identity_service_accounts_recorded(&obj)
                        .then_some(true),
                    autoscaling,
                },
                degraded_conditions,
                obj.status
                    .as_ref()
                    .map(|s| s.conditions.as_slice())
                    .unwrap_or_default(),
            )
            .await
            {
                warn!(%status_err, "failed to write Degraded status after reconcile error");
            }
            Err(err)
        }
    }
}

/// The reconcile body proper. Every fallible step here runs before the
/// success-path [`write_status`]; a failure returns `Err` to [`reconcile`],
/// which records a `Degraded` status first.
#[allow(clippy::too_many_arguments)]
async fn reconcile_inner(
    obj: &RavelCluster,
    ctx: &Context,
    namespace: &str,
    instance: &str,
    mut extra_conditions: Vec<Condition>,
    proceed_hash: &mut Option<String>,
    store_qualified_condition: &mut Option<Condition>,
    autoscaling: &mut AutoscalingState,
) -> Result<Action, Error> {
    // Refuse a plaintext non-loopback `spec.storage.s3.endpoint` that
    // `allowHttp` does not accept before this pass creates ANYTHING (issue
    // #1707). `desired_objects` refuses the same spec, but the qualify Job and
    // the operator's own `sys/auth` store come first: a Job whose `ravel-cli`
    // applies this same rule cannot pass, so running it just delays the real
    // cause behind a `StoreQualified=False` with a pod-log message. Failing
    // here puts the field name in the `Degraded` condition on the first pass.
    let client = &ctx.client;
    s3_allow_http(&obj.spec)?;
    // The same for a storage-auth configuration that cannot render, above
    // all `podIdentity` without `--credentials-sidecar-image`: the qualify
    // Job needs the sidecar as much as the tiers do.
    validate_storage_auth(&obj.spec, ctx.credentials_sidecar_image.as_deref())?;
    // An admin listener port no server pod can start with.
    validate_admin_listener(&obj.spec)?;
    // Read the resourceVersion of every credential Secret the spec references
    // BEFORE the qualification gate (finding 3): the shared storage.s3 credential
    // plus any per-tier override (ADR-0055 section 5). Resolving credentials
    // first means a missing or unreadable Secret surfaces as SecretNotFound /
    // SecretsUnreadable straight away, rather than leaving the qualify Job's
    // required secretKeyRef pods Pending until the deadline fires and
    // StoreQualified reporting DeadlineExceeded (and a Failed Job with the current
    // hash sitting Failed until its TTL collects it) instead of the real cause.
    // The resolved versions are reused for the qualified-input hash below and for
    // rendering further down, so this is one read, not an extra one: each
    // Deployment's pod-template checksum is later computed from the one Secret its
    // tier resolves to, so a per-role credential rotation rolls only the
    // Deployment(s) that consume it.
    let credential_resource_versions =
        resolve_credential_resource_versions(client, namespace, &obj.spec).await?;
    // Under podIdentity, apply the operator-owned ServiceAccounts BEFORE the
    // qualification gate: the gate creates the qualify Job and returns, and
    // a Job pod naming a ServiceAccount that does not exist is refused at
    // admission on every creation attempt, so applying them later (with the
    // router's) would deadlock a first deploy behind its own qualification.
    // Empty under static; the sweep after a switch back to static runs with
    // the router's below, past the gate.
    let tier_service_accounts: Api<ServiceAccount> = Api::namespaced(client.clone(), namespace);
    let tier_owner = obj.controller_owner_ref(&()).map(|owner| vec![owner]);
    for mut sa in desired_tier_service_accounts(&obj.spec, instance) {
        let name = sa.name_any();
        sa.metadata.namespace = Some(namespace.to_string());
        sa.metadata.owner_references = tier_owner.clone();
        apply(&tier_service_accounts, &name, &sa).await?;
    }
    // The shared credentials Secret's resourceVersion feeds the qualified-input
    // hash (finding 6): the qualify Job authenticates with this same shared
    // Secret, so a fixed-name rotation of it is a different qualified input and
    // must re-run qualification.
    let shared_rv = shared_credentials_rv(&obj.spec, &credential_resource_versions);

    // Store qualification gate (issue #36). Before anything that would read or
    // write the object store is created -- the sys/auth token map, the ingest
    // router, and above all the serving Deployments -- prove the store passes
    // `ravel-cli store qualify`. A cluster brought up on a backend that fails the
    // object-store contract (docs/object-store-contract.md) would otherwise
    // crash-loop every server pod with an opaque runtime error; here it fails
    // once, visibly, on a one-shot Job, and the `StoreQualified` condition says
    // why. Qualification is proven for the current inputs and never re-run on a
    // schedule: a durable `status.storeQualifiedHash` records the inputs it last
    // passed against, so a finished Job garbage-collected by its TTL does not
    // re-trigger it (ADR-0034).
    let jobs: Api<Job> = Api::namespaced(client.clone(), namespace);
    let qualify_name = child(instance, QUALIFY_COMPONENT);
    let desired_hash = qualify_job_input_hash(&obj.spec, shared_rv);
    let qualified_hash = obj
        .status
        .as_ref()
        .and_then(|status| status.store_qualified_hash.clone());
    let observation = observe_qualify_job(&jobs, &qualify_name).await?;
    let decision = qualification_decision(&desired_hash, qualified_hash.as_deref(), &observation);

    // The hash to persist on THIS pass's status: the current inputs once
    // qualification proceeds, otherwise the last-qualified value unchanged (kept
    // so an in-flight re-qualification does not drop the record and, with it, the
    // gate that keeps existing Deployments up while the new inputs qualify).
    let store_qualified_hash = match &decision {
        QualificationDecision::Proceed => {
            let store_qualified = condition(
                CONDITION_TYPE_STORE_QUALIFIED,
                true,
                obj.metadata.generation,
                STORE_QUALIFIED_SUCCEEDED_REASON,
                STORE_QUALIFIED_MESSAGE,
            );
            // Carry the condition out so the degraded error path keeps it if a
            // later step fails after the gate proceeded (finding 1).
            *store_qualified_condition = Some(store_qualified.clone());
            extra_conditions.push(store_qualified);
            // Qualification passed this pass. Carry the fresh hash into the
            // outer error path (finding 2): a later fallible step
            // (resolve_deployment_key, an apply) can still return Err, and
            // without this the degraded status writer would rebuild the hash
            // from the OLD obj.status and discard a successful qualification,
            // re-running it once the Job's TTL collected the passing Job.
            *proceed_hash = Some(desired_hash.clone());
            Some(desired_hash.clone())
        }
        _ => {
            // Not qualified for the current inputs: create, recreate, delete, or
            // hold the Job per the plan, record a `StoreQualified` condition, and
            // return WITHOUT touching any Deployment. A fresh cluster gets none;
            // a running cluster re-qualifying after a config edit keeps the ones
            // it has (this pass never reaches the Deployment apply/sweep below),
            // so a pending config change does not tear a serving cluster down.
            //
            // The plan bounds cross-Job churn (finding 3): a store that keeps
            // failing qualification is recreated on a capped exponential backoff
            // and, past a threshold, held in a terminal cooldown, with the failure
            // count and next-retry instant persisted in status. The chosen reason
            // and message carry the qualification state onto the `Available=False`
            // condition, so a fresh cluster held for qualification says why --
            // Pending with the qualifying message, or Failed naming the attempt
            // count and the next retry time -- instead of the generic
            // MinimumReplicasUnavailable. `build_status` ignores it when prior ready
            // replicas keep the cluster Available, so a serving cluster under
            // re-qualification stays Available=True.
            let prior = obj.status.as_ref();
            let failure_count = prior.and_then(|s| s.qualify_failure_count).unwrap_or(0);
            let next_retry_unix = prior
                .and_then(|s| s.qualify_next_retry_time.as_deref())
                .and_then(parse_rfc3339_utc);
            let retry_hash = prior.and_then(|s| s.qualify_retry_hash.as_deref());
            let plan = plan_qualify_gate(
                &decision,
                &desired_hash,
                retry_hash,
                failure_count,
                next_retry_unix,
                now_unix_secs(),
                i64::try_from(BOOTSTRAP_POLL.as_secs()).unwrap_or(10),
            );
            let (reason, message) = match plan.reason {
                QualifyStoreReason::Pending => (
                    STORE_QUALIFIED_PENDING_REASON,
                    STORE_QUALIFYING_MESSAGE.to_string(),
                ),
                QualifyStoreReason::Failed => (
                    STORE_QUALIFIED_FAILED_REASON,
                    qualify_failed_message(
                        plan.failure_count.unwrap_or(failure_count),
                        plan.next_retry_unix,
                        plan.job_message.as_deref(),
                    ),
                ),
            };
            // The condition is recorded BEFORE the plan's Job mutation runs: see
            // `hold_for_qualification`. Both mutations are API calls that can
            // return Err, and that Err leaves this function for the degraded
            // status writer, which needs the gate's condition already carried out.
            hold_for_qualification(
                obj.metadata.generation,
                reason,
                &message,
                store_qualified_condition,
                &mut extra_conditions,
                async {
                    match plan.action {
                        QualifyJobAction::Create => {
                            let owner = obj.controller_owner_ref(&()).map(|owner| vec![owner]);
                            let mut job = desired_qualify_job(
                                &obj.spec,
                                instance,
                                shared_rv,
                                ctx.credentials_sidecar_image.as_deref(),
                            );
                            job.metadata.namespace = Some(namespace.to_string());
                            job.metadata.owner_references = owner;
                            apply(&jobs, &qualify_name, &job).await.map(|_| ())
                        }
                        QualifyJobAction::DeleteStale => {
                            // Delete the stale or Failed Job with FOREGROUND
                            // propagation: its owned Pod is torn down before the
                            // Job object disappears, and a later pass observes it
                            // fully absent and creates a fresh one. Without
                            // foreground propagation Kubernetes can remove the Job
                            // while its Pod still runs the old inputs, and the next
                            // reconcile would create the replacement alongside that
                            // live stale Pod.
                            delete_stale_qualify_job(&jobs, &qualify_name).await
                        }
                        QualifyJobAction::None => Ok(()),
                    }
                },
            )
            .await?;

            // No HPA list runs before this gate, so this keeps the stored
            // `AutoscalingDegraded` as the failed-list path does.
            apply_pass_autoscaling_conditions(
                &mut extra_conditions,
                &obj.spec,
                autoscaling,
                obj.metadata.generation,
            );

            // Report the readiness a prior pass recorded, so a cluster already
            // serving through a re-qualification keeps `Available=True` instead of
            // flipping to "waiting for tiers" on every poll while the new inputs
            // qualify. A fresh cluster has none of these and reports Available=False
            // with the qualification reason.
            write_status(
                client,
                namespace,
                instance,
                obj.metadata.generation,
                prior.and_then(|s| s.gateway_ready_replicas),
                prior.and_then(|s| s.query_ready_replicas),
                prior.and_then(|s| s.maintain_ready_replicas),
                Some((reason, message.as_str())),
                PersistedStatus {
                    gc_bootstrap_waiting_since: prior
                        .and_then(|s| s.gc_bootstrap_waiting_since.clone()),
                    store_qualified_hash: qualified_hash,
                    qualify_failure_count: plan.failure_count,
                    qualify_next_retry_time: plan.next_retry_unix.map(format_rfc3339_utc),
                    qualify_retry_hash: plan.retry_hash.clone(),
                    // The sweep after a switch back to static runs past this
                    // gate, so the marker must survive the qualification it
                    // waits on.
                    pod_identity_service_accounts: pod_identity_service_accounts_marker(
                        &obj.spec,
                        pod_identity_service_accounts_recorded(obj),
                        false,
                    ),
                    autoscaling: autoscaling.clone(),
                },
                extra_conditions,
                prior.map(|s| s.conditions.as_slice()).unwrap_or_default(),
            )
            .await?;
            return Ok(Action::requeue(Duration::from_secs(
                u64::try_from(plan.requeue_seconds).unwrap_or(30),
            )));
        }
    };

    let token_secret = resolve_token_secret(
        client,
        namespace,
        obj.spec.tenant_tokens_secret_ref.as_ref(),
    )
    .await?;

    // Converge sys/auth to the token Secret whenever a deployment key is
    // configured (ADR-0072 decision 4): this is the in-process writer of the
    // durable bearer-token map, and it must run every cycle -- not just on a
    // token Secret change -- so an operator-managed tenant removed from the
    // Secret is revoked even after an operator restart wiped any in-memory
    // history of what used to be there.
    // Best-effort: a sys/auth failure that survives its
    // retry budget is logged, never propagated, so it cannot block the
    // Deployment/Service reconciliation below.
    let deployment_key_secret = resolve_deployment_key(
        client,
        namespace,
        obj.spec.deployment_key_secret_ref.as_ref(),
    )
    .await?;
    //
    // Then converge shardOverrides to the ADR-0052 resharding mechanism (#147,
    // ADR-0076 decision 2), whenever the spec names at least one tenant.
    // Best-effort per (tenant, signal): see reconcile_shard_overrides's doc
    // comment for why a misconfigured override cannot block reconciliation.
    converge_store_state(
        &obj.spec,
        deployment_key_secret.key.as_ref(),
        &token_secret.token_values,
        now_ns,
        || build_auth_store(client, namespace, &obj.spec, &ctx.pod_identity_credentials),
    )
    .await?;

    // Reuse the credential resourceVersions resolved before the gate (finding 3):
    // each Deployment's pod-template checksum is computed (in reconcile) from the
    // one Secret its tier resolves to, so a per-role credential rotation rolls
    // only the Deployment(s) that consume it. The shared credential is always
    // referenced (some tier falls back to it unless all three override).
    let owner = obj.controller_owner_ref(&()).map(|owner| vec![owner]);

    let audit_token_key = resolve_audit_token_key(client, namespace, &obj.spec).await?;
    let audit_token_key_resource_version = match &audit_token_key {
        AuditTokenKeyResolution::Explicit(rv) => rv.clone(),
        AuditTokenKeyResolution::DerivedFromDeploymentKey | AuditTokenKeyResolution::Missing => {
            None
        }
    };

    // Resolve the distributed-query Secrets' resourceVersions. A missing one
    // does not abort the reconcile: it holds back only the query tier (see
    // `query_tier_apply_target`) and records a `Degraded` condition, so the
    // gateway and maintain tiers still reconcile and the running query pods
    // keep serving.
    let distributed_query =
        resolve_distributed_query_resource_versions(client, namespace, &obj.spec).await?;

    // The maintain key Secret (ADR-3130 decision 5), resolved the same way: a
    // missing one withholds only the maintain tier.
    let maintain_key = resolve_maintain_key_resource_version(client, namespace, &obj.spec).await?;

    let render_ctx = RenderCtx {
        tenant_names: token_secret.tenant_names,
        token_resource_version: token_secret.resource_version,
        credential_resource_versions,
        deployment_key_resource_version: deployment_key_secret.resource_version,
        audit_token_key_resource_version,
        distributed_query_resource_versions: Vec::new(),
        maintain_key_resource_version: None,
        credentials_sidecar_image: ctx.credentials_sidecar_image.clone(),
    };

    let deployments: Api<Deployment> = Api::namespaced(client.clone(), namespace);
    let services: Api<Service> = Api::namespaced(client.clone(), namespace);
    let ingresses: Api<Ingress> = Api::namespaced(client.clone(), namespace);

    // One render call produces everything this reconcile applies, so a test
    // asserting on `desired_objects` is asserting on what actually ships. A
    // router render error (e.g. backend: ravelNative with no routerImage, or
    // canonicalTenant with no resolver, ADR-0080 decision 3) does NOT abort the
    // reconcile: `desired_objects` captures it in `router_render_error` (all
    // `router_*` fields then `None`) rather than propagating it, so only the
    // router degrades -- the block below records a Degraded condition for it while
    // every other tier's apply and sweep still runs this pass.
    //
    // `plan_render` also decides which Deployments this pass applies and the
    // render's `Degraded` entry, from the distributed-query resolution.
    let PassRender {
        desired,
        mut tiers,
        mut degraded,
    } = plan_render(
        &obj.spec,
        instance,
        namespace,
        render_ctx,
        &distributed_query,
        &maintain_key,
    )?;

    // Services and routing first, then the three Deployments in the order the
    // `sys/gc` bootstrap plan dictates (see the block after the router sweep).
    // A Service selecting pods that do not exist yet is inert, so applying it
    // ahead of its Deployment costs nothing and keeps the ordering decision in
    // one place.
    let mut gateway_svc = desired.gateway_service;
    gateway_svc.metadata.namespace = Some(namespace.to_string());
    gateway_svc.metadata.owner_references = owner.clone();
    apply(&services, &child(instance, "gateway"), &gateway_svc).await?;

    // Ingest affinity (ADR-0076 decision 1): apply the Ingress objects the spec
    // asks for, then delete every ingest Ingress name it does not, so turning
    // affinity off converges back to the affinity-absent state instead of
    // leaving an orphan routing live traffic under withdrawn rules.
    let mut desired_ingress_names: BTreeSet<String> = BTreeSet::new();
    for mut ingress in desired.gateway_ingresses {
        let name = ingress.name_any();
        ingress.metadata.namespace = Some(namespace.to_string());
        ingress.metadata.owner_references = owner.clone();
        apply(&ingresses, &name, &ingress).await?;
        desired_ingress_names.insert(name);
    }
    for name in possible_ingest_ingress_names(instance) {
        if desired_ingress_names.contains(&name) {
            continue;
        }
        // Ignore not-found: the Ingress may never have existed, which is the
        // steady state for every cluster that never enables affinity.
        if let Err(err) = ingresses.delete(&name, &DeleteParams::default()).await
            && !is_not_found(&err)
        {
            return Err(err.into());
        }
    }

    // Gateway API exposure (ADR-0080 decision 2): apply the HTTPRoute/GRPCRoute
    // the spec asks for, then delete every route name it does not, mirroring the
    // Ingress apply-then-sweep above. Separate Api<DynamicObject> clients per
    // kind because HTTPRoute and GRPCRoute are distinct resource kinds whose CRD
    // the operator does not own (rendered as DynamicObjects, k8s-openapi does
    // not vendor the gateway.networking.k8s.io group).
    let httproutes: Api<DynamicObject> =
        Api::namespaced_with(client.clone(), namespace, &httproute_api_resource());
    let grpcroutes: Api<DynamicObject> =
        Api::namespaced_with(client.clone(), namespace, &grpcroute_api_resource());
    let (desired_httproute, desired_grpcroute) = desired.gateway_routes;
    let mut desired_route_names: BTreeSet<String> = BTreeSet::new();
    for (route, api) in [
        (desired_httproute, &httproutes),
        (desired_grpcroute, &grpcroutes),
    ] {
        let Some(mut route) = route else { continue };
        let name = route.name_any();
        route.metadata.namespace = Some(namespace.to_string());
        route.metadata.owner_references = owner.clone();
        apply_dynamic(api, &name, &route).await?;
        desired_route_names.insert(name);
    }
    // possible_gateway_route_names returns [httproute, grpcroute] in a fixed
    // order, so delete index 0 via the HTTPRoute Api and index 1 via the
    // GRPCRoute Api. Ignore not-found: a route may never have existed, which is
    // the steady state for every cluster that never sets exposure.
    for (name, api) in possible_gateway_route_names(instance)
        .into_iter()
        .zip([&httproutes, &grpcroutes])
    {
        if desired_route_names.contains(&name) {
            continue;
        }
        if let Err(err) = api.delete(&name, &DeleteParams::default()).await
            && !is_not_found(&err)
        {
            return Err(err.into());
        }
    }

    // Ravel-native ingest router (ADR-0080 decision 3): apply the router's
    // Deployment/Service/ServiceAccount/Role/RoleBinding when
    // backend: ravelNative, then delete every router-owned name the render did
    // not produce, so switching backend away (or disabling affinity) cleans up
    // every router object instead of orphaning it. The RBAC kinds get their own
    // namespaced Api clients; the Deployment/Service reuse the clients above.
    // All five share one base name (`possible_router_object_names`), so the
    // sweep deletes that name from every kind.
    let service_accounts: Api<ServiceAccount> = Api::namespaced(client.clone(), namespace);
    let roles: Api<Role> = Api::namespaced(client.clone(), namespace);
    let role_bindings: Api<RoleBinding> = Api::namespaced(client.clone(), namespace);
    // A router RENDER error (a missing routerImage, or canonicalTenant with no
    // resolver) degrades ONLY the router: `plan_render` recorded it in
    // `degraded` and the render produced none of its objects, so all `router_*`
    // fields are None and the apply blocks below are no-ops; the sweep then
    // removes any stale router objects. `degraded` is collected rather than
    // pushed straight onto `extra_conditions`: a conditions array is keyed by
    // type, so a pass may record at most one `Degraded` entry, and the `sys/gc`
    // bootstrap check below can also produce one.
    let mut desired_router_names: BTreeSet<String> = BTreeSet::new();
    if let Some(mut sa) = desired.router_service_account {
        let name = sa.name_any();
        sa.metadata.namespace = Some(namespace.to_string());
        sa.metadata.owner_references = owner.clone();
        apply(&service_accounts, &name, &sa).await?;
        desired_router_names.insert(name);
    }
    if let Some(mut role) = desired.router_role {
        let name = role.name_any();
        role.metadata.namespace = Some(namespace.to_string());
        role.metadata.owner_references = owner.clone();
        apply(&roles, &name, &role).await?;
        desired_router_names.insert(name);
    }
    if let Some(mut binding) = desired.router_role_binding {
        let name = binding.name_any();
        binding.metadata.namespace = Some(namespace.to_string());
        binding.metadata.owner_references = owner.clone();
        apply(&role_bindings, &name, &binding).await?;
        desired_router_names.insert(name);
    }
    if let Some(mut router) = desired.router_deployment {
        let name = router.name_any();
        router.metadata.namespace = Some(namespace.to_string());
        router.metadata.owner_references = owner.clone();
        apply(&deployments, &name, &router).await?;
        desired_router_names.insert(name);
    }
    if let Some(mut router_svc) = desired.router_service {
        let name = router_svc.name_any();
        router_svc.metadata.namespace = Some(namespace.to_string());
        router_svc.metadata.owner_references = owner.clone();
        apply(&services, &name, &router_svc).await?;
        desired_router_names.insert(name);
    }
    for name in possible_router_object_names(instance) {
        if desired_router_names.contains(&name) {
            continue;
        }
        // Delete this name from every router-owned kind. Ignore not-found: the
        // object may never have existed (the steady state for a cluster that
        // never selects backend: ravelNative).
        delete_if_present(&deployments, &name).await?;
        delete_if_present(&services, &name).await?;
        delete_if_present(&service_accounts, &name).await?;
        delete_if_present(&roles, &name).await?;
        delete_if_present(&role_bindings, &name).await?;
    }
    // The podIdentity ServiceAccounts were applied before the gate; here,
    // past it, delete the ones the render no longer produces, which after a
    // switch back to static is all four. The vendored RBAC has no `get` on
    // ServiceAccounts, so the sweep deletes by name, and only while
    // `status.podIdentityServiceAccounts` records that this operator applied
    // them: a static cluster that never ran under podIdentity sends no
    // ServiceAccount DELETE at all.
    for name in tier_service_accounts_to_sweep(
        &obj.spec,
        instance,
        pod_identity_service_accounts_recorded(obj),
    ) {
        delete_if_present(&service_accounts, &name).await?;
    }

    let mut query_svc = desired.query_service;
    query_svc.metadata.namespace = Some(namespace.to_string());
    query_svc.metadata.owner_references = owner.clone();
    apply(&services, &child(instance, "query"), &query_svc).await?;

    // Pod disruption budgets (issue #126, deliverable 4): apply one per rendered
    // tier, then delete every possible PDB name the render did not produce, so
    // disabling `maintain` removes its PDB instead of orphaning one that guards a
    // Deployment that no longer exists. Applied and swept here (owned like the
    // Deployments, with the same field manager and owner references) so a manual
    // patch does not survive a reconcile.
    let disruption_budgets: Api<PodDisruptionBudget> = Api::namespaced(client.clone(), namespace);
    let mut desired_pdb_names: BTreeSet<String> = BTreeSet::new();
    for mut pdb in desired.pod_disruption_budgets {
        let name = pdb.name_any();
        pdb.metadata.namespace = Some(namespace.to_string());
        pdb.metadata.owner_references = owner.clone();
        apply(&disruption_budgets, &name, &pdb).await?;
        desired_pdb_names.insert(name);
    }
    for name in possible_pod_disruption_budget_names(instance) {
        if desired_pdb_names.contains(&name) {
            continue;
        }
        delete_if_present(&disruption_budgets, &name).await?;
    }

    // The three Deployments, in exactly the order `gc_bootstrap` names and no
    // other.
    //
    // Every `ravel-server` mode creates-if-absent and then validates `sys/gc`
    // at startup, but under per-role storage credentials only the maintain (and
    // Admin) role holds a write grant on it. So when the spec sets any
    // per-Deployment `credentialsSecretRef` with maintain enabled, maintain is
    // applied first and the request-serving tiers are held until maintain
    // reports a ready replica OR one of them already exists: applying them
    // against a fresh bucket first would fail their create with an access error
    // and crash-loop them until maintain got there, but once either exists a
    // prior pass already got past the gate, so a serving cluster keeps
    // reconciling both through a maintain rollout or outage. A single shared
    // credential keeps the original gateway-query-maintain order and reads
    // nothing extra, because any tier can create the object there.
    let plan = desired.gc_bootstrap;
    let maintain_name = child(instance, "maintain");
    let (maintain_ready_before, maintain_unavailable_before, request_serving_exists) =
        if plan.reads_live_state() {
            let (ready, unavailable) = live_replica_counts(&deployments, &maintain_name).await?;
            let exists = live_deployment_exists(&deployments, &child(instance, "gateway")).await?
                || live_deployment_exists(&deployments, &child(instance, "query")).await?;
            (ready, unavailable, exists)
        } else {
            (None, None, false)
        };

    // Maintain disabled: converge its Deployment away. A withheld maintain
    // tier (no key Secret) is not disabled: its live Deployment is left alone.
    let hpas: Api<HorizontalPodAutoscaler> = Api::namespaced(client.clone(), namespace);
    if tiers.maintain_disabled {
        delete_if_present(&deployments, &maintain_name).await?;
        // A Deployment created again later starts from its declared replicas,
        // so nothing autoscaled carries over. The maintain HPA, if the operator
        // rendered one, is removed by the sweep below with every other HPA the
        // operator owns but no longer renders.
        autoscaling.set(DeploymentTier::Maintain, None, None);
    }

    // Every HPA in the namespace, read once, so each HPA write below acts on
    // ownership (ADR-4314 amendment 2026-11-16) rather than the fixed
    // `<instance>-<tier>` name a user's `kubectl autoscale` also writes.
    //
    // A failed list fails the first tier in the apply sequence whose plan
    // renders or deletes its HPA (`apply_tier`), before any write for it, and
    // that error ends the pass: later tiers and the orphan sweep do not run.
    // Tiers that need no HPA write do not need the list.
    let hpa_listing: Result<HpaListing, String> = match hpas.list(&ListParams::default()).await {
        Ok(list) => Ok(HpaListing::new(
            list.iter(),
            instance,
            obj.metadata.uid.as_deref(),
        )),
        Err(err) => {
            warn!(%err, "failed to list HorizontalPodAutoscalers");
            Err(err.to_string())
        }
    };
    // A `Managed` tier whose HPA name an HPA this RavelCluster does not own
    // holds is withheld (`HpaNameTaken`): rendering its HPA would take that
    // one over.
    autoscaling.set_hpa_name_taken(match &hpa_listing {
        Ok(listing) => TIERS
            .into_iter()
            .filter(|&tier| listing.at(&hpa_name(instance, tier)) == HpaAtName::Foreign)
            .collect(),
        Err(_) => Vec::new(),
    });
    // The HPAs the operator renders this pass (Managed, active tiers),
    // independent of whether a bootstrap hold skips applying a tier: a held
    // Managed tier is still desired and must not be swept. A disabled maintain
    // tier desires none, so its HPA is swept.
    let desired_hpas: BTreeSet<String> = TIERS
        .into_iter()
        .filter(|&tier| desired_hpa(&obj.spec, instance, tier).is_some())
        .map(|tier| hpa_name(instance, tier))
        .collect();
    // ADR-4314 decision 5: what the HPAs the operator owns and renders this
    // pass report. Only the listing's owned entries are read. A failed list
    // leaves the previous report in place.
    if let Ok(listing) = &hpa_listing {
        autoscaling.set_hpa_report(
            listing.report(
                instance,
                TIERS
                    .into_iter()
                    .filter(|&tier| desired_hpa(&obj.spec, instance, tier).is_some()),
            ),
        );
    }
    // The fragment-port NetworkPolicy (ADR-1689 decision 4) converges around
    // the Deployment applies: see `converge_query_network_policy` for the order.
    let network_policies: Api<NetworkPolicy> = Api::namespaced(client.clone(), namespace);
    let query_policy = desired.query_network_policy.map(|mut policy| {
        policy.metadata.namespace = Some(namespace.to_string());
        policy.metadata.owner_references = owner.clone();
        policy
    });
    // The live query Deployment, read before this pass's apply. Needed in both
    // policy cases: to widen the desired policy through a narrowing rollout, and
    // (when distributed query is being turned off) to hold a wider policy until
    // the old pods that still open the fragment port are gone.
    let live_query = live_deployment(&deployments, &child(instance, "query")).await?;
    // The policy to keep present while the query rollout is in flight: the
    // desired policy widened to the ports the old pods still listen on, or (when
    // the desired policy is gone) the wider hold that keeps a newly opened port
    // from being blocked on the new pods through the disabling rollout.
    let held_policy = match &query_policy {
        Some(policy) => Some(query_network_policy_during_rollout(
            policy,
            live_query.as_ref(),
        )),
        None => query_fragment_policy_hold_while_disabling(instance, live_query.as_ref()).map(
            |mut policy| {
                policy.metadata.namespace = Some(namespace.to_string());
                policy.metadata.owner_references = owner.clone();
                policy
            },
        ),
    };
    let network_policies = &network_policies;
    let clusters: Api<RavelCluster> = Api::namespaced(client.clone(), namespace);
    let tier_apply = TierApply {
        spec: &obj.spec,
        deployments: &deployments,
        hpas: &hpas,
        clusters: &clusters,
        namespace,
        instance,
        owner: owner.as_ref(),
        live_query: live_query.as_ref(),
        hpa_listing: &hpa_listing,
    };
    converge_query_network_policy(
        query_policy,
        held_policy,
        possible_network_policy_names(instance),
        |name, policy| async move {
            apply(network_policies, &name, &policy).await?;
            Ok(())
        },
        |name| async move { delete_if_present(network_policies, &name).await },
        async {
            for tier in plan.apply_sequence(maintain_ready_before, request_serving_exists) {
                tiers.apply_tier(&tier_apply, autoscaling, tier).await?;
            }
            Ok(tiers.applied(DeploymentTier::Query).cloned())
        },
    )
    .await?;

    // Sweep the HPAs the operator owns but no longer renders: a tier switched
    // to External or turned off (the per-tier apply already deleted those it
    // reached, before its forced apply), the maintain HPA when maintain is
    // disabled, and the orphan a failed status write leaves behind -- a Managed
    // HPA applied on a pass whose `autoscaledTiers` write failed, so no status
    // entry points the per-tier path at it, then the block is removed. Only an
    // HPA this RavelCluster owns is a candidate, never one picked by name alone.
    // Skipped when the list failed; the next pass whose list succeeds sweeps.
    if let Ok(listing) = &hpa_listing {
        for name in listing.owned() {
            if !desired_hpas.contains(name) && !tiers.deleted_hpas.contains(name) {
                delete_listed_hpa(&hpas, name, listing.owned_uid(name)).await?;
            }
        }
    }

    // Report the readiness the maintain apply just observed, but decide the
    // `Available` condition from the count the ORDERING used: that is the one
    // that describes what this pass actually applied.
    // A withheld maintain tier was never applied, so its readiness comes from
    // the live Deployment, read here unless the bootstrap plan already did.
    let maintain_live_ready = if tiers.maintain_withheld && !plan.reads_live_state() {
        live_replica_counts(&deployments, &maintain_name).await?.0
    } else {
        maintain_ready_before
    };
    let maintain_ready = tiers
        .applied(DeploymentTier::Maintain)
        .and_then(ready_replicas)
        .or(maintain_live_ready);
    let gateway_ready = tiers
        .applied(DeploymentTier::Gateway)
        .and_then(ready_replicas);
    let applied_query_ready = tiers
        .applied(DeploymentTier::Query)
        .and_then(ready_replicas);
    // When the query tier's apply was withheld (a missing audit-token key, a
    // missing distributed-query Secret, or a refused memory budget), this pass
    // never touched the query Deployment, so the live object read before the
    // apply still describes it.
    let query_held = tiers.query_withheld;
    let live_query_ready = live_query.as_ref().and_then(ready_replicas);
    let query_ready = effective_query_ready(query_held, applied_query_ready, live_query_ready);
    let waiting = plan.waiting_for_bootstrap(maintain_ready_before, request_serving_exists);

    // Bootstrap-wait stall tracking (#1097). The operator is disposable, so it
    // cannot keep a live counter of how long the hold has lasted; it persists
    // the first-waiting timestamp in status and derives the stall from it. The
    // clock is read once here (the wiring layer); the stall DECISION is a pure
    // function of that value and the persisted timestamp. When the hold ends,
    // `wait_status` is `None`, which clears both the condition and the field.
    let existing_waiting_since = obj
        .status
        .as_ref()
        .and_then(|status| status.gc_bootstrap_waiting_since.as_deref())
        .and_then(parse_rfc3339_utc);
    let wait_status = waiting.then(|| {
        gc_bootstrap_wait_status(
            &maintain_name,
            existing_waiting_since,
            now_unix_secs(),
            maintain_ready_before,
            maintain_unavailable_before,
            obj.metadata.generation,
        )
    });

    // Maintain is disabled and the per-role credentials give neither
    // request-serving tier a write grant on `sys/gc`, so their pods restart
    // until `sys/gc` is created out of band. Surface that as a misconfiguration,
    // but only while neither is serving: once either reports a ready replica the
    // object exists and the cluster runs, so record no bootstrap condition at
    // all. This outranks a router render error for the pass's single `Degraded`
    // entry: it stops the whole cluster from becoming ready, where a router
    // error stops only ingest routing.
    let unavailable_gate = matches!(plan.gate, GcBootstrapGate::Unavailable)
        && gateway_ready.unwrap_or(0) <= 0
        && query_ready.unwrap_or(0) <= 0;
    if unavailable_gate {
        degraded = Some((
            GC_BOOTSTRAP_UNAVAILABLE_REASON.to_string(),
            GC_BOOTSTRAP_UNAVAILABLE_MESSAGE.to_string(),
        ));
    }
    let available_hold: Option<(&str, String)> = if unavailable_gate {
        Some((
            GC_BOOTSTRAP_UNAVAILABLE_REASON,
            GC_BOOTSTRAP_UNAVAILABLE_MESSAGE.to_string(),
        ))
    } else {
        wait_status
            .as_ref()
            .map(|w| (w.available_reason, w.available_message.clone()))
    };

    // Resolve the pass's single `Degraded` entry (the conditions array is keyed
    // by type). A stalled wait is `Degraded=True` on `GcBootstrapStalled` and
    // outranks a concurrent router render error, since the whole cluster is
    // held, not just ingest routing; the Unavailable gate never coincides with a
    // wait. A withheld maintain tier keeps its own reason even once the wait
    // stalls, since the wait is waiting on that tier. A progressing wait is an explicit `Degraded=False`, so
    // `kubectl wait --for=condition=Degraded=false` succeeds while the bootstrap
    // is still in flight and only `Available` reports the wait.
    let degraded_condition = pass_degraded_condition(
        degraded.as_ref(),
        wait_status.as_ref(),
        tiers.maintain_withheld,
        obj.metadata.generation,
    );
    if let Some(c) = degraded_condition {
        extra_conditions.push(c);
    }

    apply_pass_autoscaling_conditions(
        &mut extra_conditions,
        &obj.spec,
        autoscaling,
        obj.metadata.generation,
    );

    let gc_bootstrap_waiting_since = wait_status.as_ref().map(|w| w.waiting_since.clone());

    write_status(
        client,
        namespace,
        instance,
        obj.metadata.generation,
        gateway_ready,
        query_ready,
        maintain_ready,
        available_hold.as_ref().map(|(r, m)| (*r, m.as_str())),
        PersistedStatus {
            gc_bootstrap_waiting_since,
            store_qualified_hash,
            // Qualification passed for these inputs this pass, so clear the retry
            // budget (issue #36, finding 3): the next failure, if any, starts a
            // fresh backoff from one rather than resuming a stale count. The retry
            // hash is cleared with it; there is no live count for it to key.
            qualify_failure_count: None,
            qualify_next_retry_time: None,
            qualify_retry_hash: None,
            pod_identity_service_accounts: pod_identity_service_accounts_marker(
                &obj.spec,
                pod_identity_service_accounts_recorded(obj),
                true,
            ),
            autoscaling: autoscaling.clone(),
        },
        extra_conditions,
        obj.status
            .as_ref()
            .map(|s| s.conditions.as_slice())
            .unwrap_or_default(),
    )
    .await?;

    if waiting {
        return Ok(Action::requeue(BOOTSTRAP_POLL));
    }
    Ok(Action::requeue(RESYNC))
}

/// What [`plan_render`] decides for one pass, before any API call.
struct PassRender {
    /// Everything the pass renders. Its `gateway_deployment`,
    /// `query_deployment`, `maintain`, `router_render_error` and
    /// `distributed_query_render_error` fields have been moved out (into
    /// `tiers` and `degraded`) and are left at their defaults
    /// (`MaintainTier::Withheld` for `maintain`).
    desired: DesiredObjects,
    /// The Deployments this pass applies.
    tiers: TierDeployments,
    /// The render's `Degraded` reason and message, before the `sys/gc`
    /// bootstrap check can override it.
    degraded: Option<(String, String)>,
}

/// Turn the distributed-query and maintain-key Secret resolutions into what
/// this pass renders and applies: the resolved `resourceVersion`s go into
/// `render_ctx` (so a rotated Secret moves its tier's pod-template checksum), a
/// missing Secret withholds that tier's Deployment apply, and the render's
/// `Degraded` entry names a missing Secret or Secret ref. Pure: no API client,
/// so tests drive it directly.
fn plan_render(
    spec: &RavelClusterSpec,
    instance: &str,
    namespace: &str,
    mut render_ctx: RenderCtx,
    distributed_query: &DistributedQueryResolution,
    maintain_key: &MaintainKeyResolution,
) -> Result<PassRender, Error> {
    render_ctx.distributed_query_resource_versions = distributed_query.resource_versions();
    render_ctx.maintain_key_resource_version = match maintain_key {
        MaintainKeyResolution::Resolved(rv) => rv.clone(),
        MaintainKeyResolution::SecretMissing { .. } => None,
    };
    let mut desired = desired_objects(spec, instance, namespace, &render_ctx)?;
    let mut maintain = std::mem::replace(&mut desired.maintain, MaintainTier::Withheld);
    let maintain_withheld = match (&maintain, maintain_key) {
        (MaintainTier::Withheld, _) => Some(degraded_reason(&Error::Render(
            RenderError::MaintainKeySecretRefMissing,
        ))),
        (MaintainTier::Refused(err), _) => {
            let reason = degraded_reason(&Error::Render(err.clone()));
            maintain = MaintainTier::Withheld;
            Some(reason)
        }
        (MaintainTier::Apply(_), MaintainKeyResolution::SecretMissing { name, reason }) => {
            maintain = MaintainTier::Withheld;
            Some(degraded_reason(&Error::SecretNotFound {
                name: name.clone(),
                reason: reason.clone(),
            }))
        }
        _ => None,
    };
    let query_memory = std::mem::replace(
        &mut desired.query_memory_budget,
        QueryMemoryBudgetCheck::Unset,
    );
    let memory_budget_refused = matches!(query_memory, QueryMemoryBudgetCheck::Refused(_));
    let degraded = render_degraded(
        audit_token_key_missing(spec),
        distributed_query.secret_missing_degrade(),
        query_memory,
        maintain_withheld,
        desired.distributed_query_render_error.take(),
        desired.router_render_error.take(),
    );
    let tiers = TierDeployments::new(
        spec,
        distributed_query.holds_query_tier(),
        memory_budget_refused,
        std::mem::take(&mut desired.gateway_deployment),
        std::mem::take(&mut desired.query_deployment),
        maintain,
    );
    Ok(PassRender {
        desired,
        tiers,
        degraded,
    })
}

/// What [`TierDeployments::apply_tier`] needs from the pass.
struct TierApply<'a> {
    spec: &'a RavelClusterSpec,
    deployments: &'a Api<Deployment>,
    hpas: &'a Api<HorizontalPodAutoscaler>,
    clusters: &'a Api<RavelCluster>,
    namespace: &'a str,
    instance: &'a str,
    owner: Option<&'a Vec<OwnerReference>>,
    /// The live query Deployment, already read this pass (`None` when absent).
    live_query: Option<&'a Deployment>,
    /// The namespace's HPAs as this pass listed them, or the list error.
    hpa_listing: &'a Result<HpaListing, String>,
}

/// The rendered Deployment for each tier and the applied result for each tier
/// that this pass got to, so [`reconcile_inner`] applies them strictly in
/// [`crate::reconcile::GcBootstrapPlan::apply_sequence`]'s order without three
/// hand-written apply sites that could drift back into a fixed one.
struct TierDeployments {
    /// The rendered gateway Deployment, taken when applied.
    gateway: Option<Deployment>,
    /// The rendered query Deployment, taken when applied.
    query: Option<Deployment>,
    /// The rendered maintain Deployment, taken when applied.
    maintain: Option<Deployment>,
    /// The maintain tier is disabled: the controller deletes its Deployment.
    maintain_disabled: bool,
    /// The maintain tier is enabled but withheld ([`MaintainTier::Withheld`]):
    /// its Deployment is neither applied nor deleted.
    maintain_withheld: bool,
    /// The query Deployment is withheld ([`query_tier_apply_target`]), so its
    /// readiness comes from the live object. Kept apart from `query`, which
    /// the apply takes.
    query_withheld: bool,
    /// The live object each applied tier came back as.
    applied: BTreeMap<&'static str, Deployment>,
    /// HPA names the per-tier apply deleted this pass (turn-off and external
    /// switches, before their forced apply). The post-loop sweep skips
    /// these so it does not issue a second delete.
    deleted_hpas: BTreeSet<String>,
}

impl TierDeployments {
    /// The tiers to apply this pass. The query Deployment is withheld
    /// (`None`) when the audit-token-key is missing (#1487 rework), a
    /// referenced distributed-query Secret does not exist (#2403), or the
    /// query memory limit does not fit `spec.query.memoryBudgetBytes` (#3200):
    /// any existing query Deployment is left exactly as it is rather than
    /// rolled to a spec whose pods could not start or could not hold their
    /// budget. No case touches the gateway or maintain Deployment.
    fn new(
        spec: &RavelClusterSpec,
        distributed_query_secret_missing: bool,
        memory_budget_refused: bool,
        gateway: Deployment,
        query: Deployment,
        maintain: MaintainTier,
    ) -> Self {
        let query = query_tier_apply_target(
            spec,
            distributed_query_secret_missing,
            memory_budget_refused,
            query,
        );
        Self {
            gateway: Some(gateway),
            query_withheld: query.is_none(),
            query,
            maintain_disabled: matches!(maintain, MaintainTier::Disabled),
            maintain_withheld: matches!(
                maintain,
                MaintainTier::Withheld | MaintainTier::Refused(_)
            ),
            maintain: maintain.into_deployment(),
            applied: BTreeMap::new(),
            deleted_hpas: BTreeSet::new(),
        }
    }

    /// Apply one tier's Deployment, stamping namespace and owner references,
    /// with the replica handling [`plan_tier`] decides (ADR-4314): the adoption
    /// record first when the tier's autoscaling was just turned off, then the
    /// delete of the operator's own HPA for a turn-off or External switch, then
    /// either the handover patch before a replica-less apply or the forced
    /// count, then the `Managed` HPA. `autoscaling` is updated as each step
    /// lands. A tier whose plan renders or deletes its HPA fails before any
    /// write when the pass's HPA list failed. A tier the render withheld (or
    /// one already applied this pass) is a no-op.
    async fn apply_tier(
        &mut self,
        ctx: &TierApply<'_>,
        autoscaling: &mut AutoscalingState,
        tier: DeploymentTier,
    ) -> Result<(), Error> {
        let rendered = match tier {
            DeploymentTier::Gateway => self.gateway.take(),
            DeploymentTier::Query => self.query.take(),
            DeploymentTier::Maintain => self.maintain.take(),
        };
        let Some(mut deployment) = rendered else {
            return Ok(());
        };
        deployment.metadata.namespace = Some(ctx.namespace.to_string());
        deployment.metadata.owner_references = ctx.owner.cloned();
        let name = child(ctx.instance, tier.component());

        let entry = autoscaling.entry(tier).cloned();
        let adoption = autoscaling.adoption(tier).cloned();
        let live = if !needs_live(ctx.spec, tier, entry.as_ref()) {
            None
        } else if tier == DeploymentTier::Query {
            ctx.live_query.map(LiveTier::of)
        } else {
            live_deployment(ctx.deployments, &name)
                .await?
                .as_ref()
                .map(LiveTier::of)
        };
        let plan = plan_tier(
            ctx.spec,
            tier,
            entry.as_ref(),
            adoption.as_ref(),
            live,
            autoscaling.hpa_name_taken(tier),
        )
        .map_err(|PlanError::HandoverReplicasMissing| {
            Error::AutoscalingHandoverReplicasMissing {
                tier: tier.component(),
            }
        })?;

        // Every HPA write below is decided from the listing. Without it the
        // tier fails here, before its first write, and keeps its
        // `autoscaledTiers` entry so a later pass still turns it off.
        let hpa = hpa_name(ctx.instance, tier);
        let hpa_at_name = if plan.render_hpa || plan.delete_hpa {
            match ctx.hpa_listing {
                Ok(listing) => listing.at(&hpa),
                Err(message) => {
                    return Err(Error::AutoscalingHpaListFailed {
                        tier: tier.component(),
                        message: message.clone(),
                    });
                }
            }
        } else {
            HpaAtName::Absent
        };

        if plan.record_first {
            let mut recorded = autoscaling.clone();
            recorded.set(tier, entry, plan.adoption.clone());
            ctx.clusters
                .patch_status(
                    ctx.instance,
                    &PatchParams::default(),
                    &Patch::Merge(&recorded.adoptions_patch()),
                )
                .await?;
            *autoscaling = recorded;
        }

        // Delete the tier's HPA before the Deployment apply, so a turn-off
        // forces the adopted count without the HPA rescaling between the
        // adoption read and the apply (ADR-4314 decision 2 step 2). Only an HPA
        // this RavelCluster owns is deleted. If the delete fails the tier fails
        // here, before the apply, with its `autoscaledTiers` entry kept, so the
        // next pass takes the turn-off again: it reads the live count anew and
        // records that, which is still the scaler's count because the HPA
        // survived. The delete is conditioned on the uid the listing read, so
        // a same-named HPA created since the list is answered with a 409 and
        // the tier fails here the same way.
        if plan.delete_hpa && hpa_at_name == HpaAtName::Owned {
            let uid = ctx
                .hpa_listing
                .as_ref()
                .ok()
                .and_then(|listing| listing.owned_uid(&hpa));
            delete_listed_hpa(ctx.hpas, &hpa, uid).await?;
            self.deleted_hpas.insert(hpa.clone());
        }

        let spec = deployment.spec.get_or_insert_with(Default::default);
        match plan.replicas {
            Replicas::Fixed(replicas) => spec.replicas = Some(replicas),
            Replicas::Released { handover } => {
                if let Some(replicas) = handover {
                    let patch = handover_patch(&name, ctx.namespace, replicas);
                    ctx.deployments
                        .patch(
                            &name,
                            &PatchParams::apply(HANDOVER_FIELD_MANAGER),
                            &Patch::Apply(&patch),
                        )
                        .await?;
                }
                spec.replicas = None;
            }
        }
        let applied = apply(ctx.deployments, &name, &deployment).await?;
        self.applied.insert(tier.component(), applied);

        // `plan_tier` withholds a tier whose HPA name is `Foreign`, so this
        // applies only over an absent HPA or one this RavelCluster owns.
        if plan.render_hpa
            && hpa_at_name != HpaAtName::Foreign
            && let Some(mut desired) = desired_hpa(ctx.spec, ctx.instance, tier)
        {
            desired.metadata.namespace = Some(ctx.namespace.to_string());
            desired.metadata.owner_references = ctx.owner.cloned();
            apply(ctx.hpas, &hpa, &desired).await?;
        }
        autoscaling.set(tier, plan.autoscaled, plan.adoption);
        Ok(())
    }

    /// The live object a tier was applied as, or `None` when this pass did not
    /// apply it.
    fn applied(&self, tier: DeploymentTier) -> Option<&Deployment> {
        self.applied.get(tier.component())
    }
}

/// The live Deployment `name`'s `(ready, unavailable)` replica counts, or
/// `(None, None)` when it does not exist yet (the fresh-cluster case). Read in
/// one GET so the bootstrap-wait status can name both counts without a second
/// round trip.
async fn live_replica_counts(
    api: &Api<Deployment>,
    name: &str,
) -> Result<(Option<i32>, Option<i32>), Error> {
    match api.get(name).await {
        Ok(deployment) => Ok((
            ready_replicas(&deployment),
            unavailable_replicas(&deployment),
        )),
        Err(err) if is_not_found(&err) => Ok((None, None)),
        Err(err) => Err(err.into()),
    }
}

/// The live Deployment `name`, or `None` when it does not exist.
async fn live_deployment(api: &Api<Deployment>, name: &str) -> Result<Option<Deployment>, Error> {
    match api.get(name).await {
        Ok(deployment) => Ok(Some(deployment)),
        Err(err) if is_not_found(&err) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

/// Whether the live Deployment `name` exists on the cluster. A not-found is
/// `false` (the fresh-cluster case); any other error propagates.
async fn live_deployment_exists(api: &Api<Deployment>, name: &str) -> Result<bool, Error> {
    match api.get(name).await {
        Ok(_) => Ok(true),
        Err(err) if is_not_found(&err) => Ok(false),
        Err(err) => Err(err.into()),
    }
}

/// Observe the live qualify Job for a cluster (issue #36): its recorded input
/// hash (the [`QUALIFY_SPEC_HASH_ANNOTATION`] value, `None` when the annotation
/// is missing) and its terminal phase, or [`QualifyJobObservation::Absent`] when
/// no Job exists (a fresh cluster, or one whose finished Job has been
/// TTL-garbage-collected). A not-found is `Absent`; any other error propagates.
async fn observe_qualify_job(jobs: &Api<Job>, name: &str) -> Result<QualifyJobObservation, Error> {
    match jobs.get(name).await {
        Ok(job) => {
            let spec_hash = job
                .metadata
                .annotations
                .as_ref()
                .and_then(|annotations| annotations.get(QUALIFY_SPEC_HASH_ANNOTATION).cloned());
            Ok(QualifyJobObservation::Present {
                spec_hash,
                phase: qualify_job_phase(&job),
            })
        }
        Err(err) if is_not_found(&err) => Ok(QualifyJobObservation::Absent),
        Err(err) => Err(err.into()),
    }
}

/// Ready-replica count from a Deployment's status, if reported yet.
fn ready_replicas(deployment: &Deployment) -> Option<i32> {
    deployment
        .status
        .as_ref()
        .and_then(|status| status.ready_replicas)
}

/// Unavailable-replica count from a Deployment's status, if reported yet.
fn unavailable_replicas(deployment: &Deployment) -> Option<i32> {
    deployment
        .status
        .as_ref()
        .and_then(|status| status.unavailable_replicas)
}

/// Whether a kube error is a 404 Not Found.
fn is_not_found(err: &kube::Error) -> bool {
    matches!(err, kube::Error::Api(response) if response.code == 404)
}

/// Whether a kube error is a 403 Forbidden. A Secret read that returns this is
/// the missing-per-namespace-RoleBinding case (issue #126): the operator
/// watches `RavelCluster` cluster-wide but holds `secrets get` only where the
/// `ravel-operator-secrets` RoleBinding is applied.
fn is_forbidden(err: &kube::Error) -> bool {
    matches!(err, kube::Error::Api(response) if response.code == 403)
}

/// `<instance>-<component>`, matching [`crate::reconcile`]'s naming.
fn child(instance: &str, component: &str) -> String {
    format!("{instance}-{component}")
}

/// `status.conditions[].type` value for the replica-availability gate: `True`
/// once the gateway and query tiers report ready replicas.
pub(crate) const CONDITION_TYPE_AVAILABLE: &str = "Available";

/// `status.conditions[].type` value for a reconcile-pass failure or an
/// unresolved `sys/gc` bootstrap stall.
pub(crate) const CONDITION_TYPE_DEGRADED: &str = "Degraded";

/// `status.conditions[].type` value for the object-store qualification gate
/// (issue #36).
pub(crate) const CONDITION_TYPE_STORE_QUALIFIED: &str = "StoreQualified";

/// `status.conditions[].type` value for a cluster still using the retired
/// ingress-nginx ingest-affinity backend.
pub(crate) const CONDITION_TYPE_INGEST_AFFINITY_BACKEND_DEPRECATED: &str =
    "IngestAffinityBackendDeprecated";

/// `status.conditions[].type` value for a cluster whose probes resolve to the
/// main HTTP port instead of the dedicated health listener (issue #3112).
pub(crate) const CONDITION_TYPE_HEALTH_PROBE_ON_MAIN_HTTP_PORT: &str = "HealthProbeOnMainHttpPort";

/// `status.conditions[].type` value naming every tier whose `autoscaling`
/// block is withheld, with the reason (ADR-4314 decision 3).
pub(crate) const CONDITION_TYPE_AUTOSCALING_WITHHELD: &str = "AutoscalingWithheld";

/// The `AutoscalingWithheld=True` reason.
pub(crate) const AUTOSCALING_WITHHELD_REASON: &str = "AutoscalingPrerequisiteMissing";

/// `status.conditions[].type` value naming every tier whose HPA, owned and
/// rendered by the operator, reports `ScalingActive=False` or
/// `AbleToScale=False` (ADR-4314 decision 5).
pub(crate) const CONDITION_TYPE_AUTOSCALING_DEGRADED: &str = AUTOSCALING_DEGRADED_CONDITION;

/// The `AutoscalingDegraded=True` reason.
pub(crate) const AUTOSCALING_DEGRADED_REASON: &str = "HorizontalPodAutoscalerNotScaling";

/// `status.conditions[].type` value saying whether the container's
/// protection (blob versioning paired with a lifecycle rule that deletes
/// previous versions; soft delete with a bounded retention; an immutability
/// policy only where it does not refuse the deletes retention and erasure
/// need) was checked. Set only on a `storage.azure` cluster, always False:
/// `--require-bucket-protection` has no Azure probes and is not rendered
/// there (ADR-4158 D11, 2026-11-13 operator correction).
pub(crate) const CONDITION_TYPE_BUCKET_PROTECTION_VERIFIED: &str = "BucketProtectionVerified";

/// The `BucketProtectionVerified=False` reason on an Azure cluster.
pub(crate) const BUCKET_PROTECTION_NOT_IMPLEMENTED_FOR_AZURE_REASON: &str =
    "NotImplementedForAzure";

/// `status.conditions[].type` value for an apiserver below
/// [`MIN_KUBERNETES_MINOR_VERSION`] (issue #1714).
pub(crate) const CONDITION_TYPE_KUBERNETES_VERSION_UNSUPPORTED: &str =
    "KubernetesVersionUnsupported";

/// `status.conditions[].type` value saying whether the spec sets an
/// acknowledgement mode for OTLP and OTAP ingest (ADR-5479 decision 4). Set
/// on every cluster, `True` or `False`.
pub(crate) const CONDITION_TYPE_INGEST_MODE_CHOSEN: &str = "IngestModeChosen";

/// The `IngestModeChosen=False` reason: neither mode field is set.
pub(crate) const INGEST_MODE_BUFFERED_BY_DEFAULT_REASON: &str = "BufferedByDefault";

/// The `IngestModeChosen=True` reason: at least one mode field is set.
pub(crate) const INGEST_MODE_SET_IN_SPEC_REASON: &str = "SetInSpec";

/// Every `status.conditions[].type` value the operator emits, in the order
/// the crd.rs `status.conditions` description names them (issue #3140). It
/// exists only under test: the doc-staleness and reachability tests read it,
/// and `condition()` asserts every type it builds is listed, so a test that
/// drives a builder emitting a new type fails until the type is added here,
/// and the staleness test then demands it of the crd.rs prose.
#[cfg(test)]
pub(crate) const CONDITION_TYPES: &[&str] = &[
    CONDITION_TYPE_AVAILABLE,
    CONDITION_TYPE_DEGRADED,
    CONDITION_TYPE_STORE_QUALIFIED,
    CONDITION_TYPE_KUBERNETES_VERSION_UNSUPPORTED,
    CONDITION_TYPE_INGEST_AFFINITY_BACKEND_DEPRECATED,
    CONDITION_TYPE_HEALTH_PROBE_ON_MAIN_HTTP_PORT,
    CONDITION_TYPE_AUTOSCALING_WITHHELD,
    CONDITION_TYPE_AUTOSCALING_DEGRADED,
    CONDITION_TYPE_BUCKET_PROTECTION_VERIFIED,
    CONDITION_TYPE_INGEST_MODE_CHOSEN,
];

/// Build a status Condition, stamping the current time as its transition time.
///
/// `last_transition_time` is a display-only Kubernetes status field, not
/// durability/correctness time, so using the system clock directly here is
/// idiomatic and correct; the injected-clock discipline (no `SystemTime::now`
/// in library logic) governs storage/query time, not an advisory Condition
/// timestamp.
fn condition(
    r#type: &str,
    status: bool,
    observed_generation: Option<i64>,
    reason: &str,
    message: &str,
) -> Condition {
    // Every test that drives a status builder then fails on a type missing
    // from the list the CRD description test checks against.
    #[cfg(test)]
    assert!(
        CONDITION_TYPES.contains(&r#type),
        "condition type {:?} is not in CONDITION_TYPES",
        r#type
    );
    Condition {
        r#type: r#type.to_string(),
        status: if status { "True" } else { "False" }.to_string(),
        observed_generation,
        last_transition_time: Some(now_rfc3339()),
        reason: reason.to_string(),
        message: message.to_string(),
    }
}

/// Carry each condition's `lastTransitionTime` forward from the previous status
/// whenever its `status` value is unchanged, per the Kubernetes convention that
/// the field records the last time the condition transitioned, not the last
/// time it was written. [`condition`] stamps a fresh timestamp on every pass, so
/// without this an otherwise-unchanged condition would get a new
/// `lastTransitionTime` each reconcile; the primary `RavelCluster` watch would
/// then see every status write as a change and re-enqueue the object before its
/// requeue delay elapsed, which is what let a terminally Failed qualify Job be
/// deleted and recreated in a tight loop. A condition whose type is absent from
/// `previous`, or whose status differs, keeps its freshly stamped time.
fn preserve_transition_times(
    mut conditions: Vec<Condition>,
    previous: &[Condition],
) -> Vec<Condition> {
    for c in &mut conditions {
        if let Some(prev) = previous.iter().find(|p| p.r#type == c.r#type)
            && prev.status == c.status
        {
            c.last_transition_time = prev.last_transition_time.clone();
        }
    }
    conditions
}

/// Conditions derived from the spec alone, independent of whether this pass
/// succeeds or fails (ADR-0080 decision 1).
///
/// `IngestAffinityBackendDeprecated` is set while ingest affinity is enabled
/// on the legacy ingress-nginx backend, whether that backend was chosen
/// explicitly or came from the schema default. Absent, disabled, or
/// `ravelNative` affinity produces no condition at all, so the deprecation
/// notice disappears the moment a cluster migrates.
///
/// `HealthProbeOnMainHttpPort` (issue #3112) is set while the resolved
/// `spec.probes.dedicatedHealthPort` is `false`: a cluster whose stored spec
/// predates the ADR-1702 follow-up task 12 default flip (or that explicitly
/// opted out) still probes the main HTTP port instead of the dedicated
/// health listener. See [`health_probe_on_main_http_port_condition`].
///
/// `AutoscalingWithheld` (ADR-4314 decision 3) is set while any tier's
/// `autoscaling` block is withheld, naming each such tier and its reason.
/// See [`withheld_message`].
///
/// `BucketProtectionVerified=False` with reason `NotImplementedForAzure` is
/// set on every `storage.azure` cluster: the operator renders
/// `--require-bucket-protection` for S3 (ADR-0072) and has no Azure probes,
/// so the missing check is reported rather than silent (ADR-4158 D11).
///
/// `IngestModeChosen` (ADR-5479 decision 4) is set on every cluster: `False`
/// while `spec.gateway.defaultIngestMode` and
/// `spec.gateway.requiredIngestMode` are both unset, `True` once either holds
/// any value. It is advisory and changes neither `Available` nor `Degraded`.
/// See [`ingest_mode_chosen_condition`].
///
/// The reconcile pass hands the result to whichever status writer runs; there
/// is deliberately no read-modify-write against live status, which would race
/// a concurrent writer.
fn spec_conditions(spec: &RavelClusterSpec, observed_generation: Option<i64>) -> Vec<Condition> {
    let mut conditions = Vec::new();

    let legacy_backend = spec
        .gateway
        .ingest_affinity
        .as_ref()
        .is_some_and(|a| a.enabled && matches!(a.backend, AffinityBackend::IngressNginx));
    if legacy_backend {
        conditions.push(condition(
            CONDITION_TYPE_INGEST_AFFINITY_BACKEND_DEPRECATED,
            true,
            observed_generation,
            "IngressNginxRetired",
            "ingestAffinity is using the ingress-nginx backend, which is \
             retired upstream; migrate to backend: ravelNative or an \
             equivalent Gateway API exposure (see docs/guides/ingest-affinity.md)",
        ));
    }

    if let Some(cond) = health_probe_on_main_http_port_condition(spec, observed_generation) {
        conditions.push(cond);
    }

    if let Some(message) = withheld_message(spec, &[]) {
        conditions.push(condition(
            CONDITION_TYPE_AUTOSCALING_WITHHELD,
            true,
            observed_generation,
            AUTOSCALING_WITHHELD_REASON,
            &message,
        ));
    }

    if spec.storage.azure.is_some() {
        conditions.push(condition(
            CONDITION_TYPE_BUCKET_PROTECTION_VERIFIED,
            false,
            observed_generation,
            BUCKET_PROTECTION_NOT_IMPLEMENTED_FOR_AZURE_REASON,
            "no container-protection check runs on Azure Blob Storage, so \
             --require-bucket-protection is not rendered; configure the \
             container by hand: blob versioning paired with a lifecycle \
             rule that deletes previous versions, soft delete with a \
             bounded retention, and an immutability policy only where it \
             does not refuse the deletes retention and erasure need (see \
             docs/guides/kubernetes.md, \"Azure Blob Storage with workload \
             identity\")",
        ));
    }

    conditions.push(ingest_mode_chosen_condition(spec, observed_generation));

    conditions
}

/// The `IngestModeChosen` condition (ADR-5479 decision 4). An explicit
/// `requiredIngestMode: none` counts as chosen, because a person wrote it.
/// It reads the spec only: a pass that failed to apply the gateway sends it
/// too, so no message may claim what the running pods do.
///
/// The `BufferedByDefault` message excludes a request with an idempotency key:
/// `ravel-server` makes a keyed request that names no mode strict, whatever
/// the default is.
fn ingest_mode_chosen_condition(
    spec: &RavelClusterSpec,
    observed_generation: Option<i64>,
) -> Condition {
    let default = spec.gateway.default_ingest_mode;
    let (chosen, reason, message) = match (spec.gateway.required_ingest_mode, default) {
        (Some(RequiredIngestMode::Strict), _) => (
            true,
            INGEST_MODE_SET_IN_SPEC_REASON,
            "spec.gateway.requiredIngestMode chose the mode: strict is \
             required, so a gateway pod that runs with this spec acknowledges \
             every OTLP and OTAP request once it is in object storage, \
             whatever its x-ravel-ingest-mode header or \
             spec.gateway.defaultIngestMode says",
        ),
        (_, Some(DefaultIngestMode::Strict)) => (
            true,
            INGEST_MODE_SET_IN_SPEC_REASON,
            "spec.gateway.defaultIngestMode chose the mode: strict is the \
             default, so a gateway pod that runs with this spec acknowledges \
             an OTLP or OTAP request that names no mode once it is in object \
             storage; strict is not required, so a request can still name \
             buffered",
        ),
        (_, Some(DefaultIngestMode::Buffered)) => (
            true,
            INGEST_MODE_SET_IN_SPEC_REASON,
            "spec.gateway.defaultIngestMode chose the mode: buffered is the \
             default, so an OTLP or OTAP request that names no mode and \
             carries no idempotency key is acknowledged from memory, and a \
             gateway crash can lose it",
        ),
        (Some(RequiredIngestMode::None), None) => (
            true,
            INGEST_MODE_SET_IN_SPEC_REASON,
            "spec.gateway.requiredIngestMode chose the mode: none requires \
             nothing, so ravel-server's own default, buffered, stands: an \
             OTLP or OTAP request that names no mode and carries no \
             idempotency key is acknowledged from memory, and a gateway \
             crash can lose it",
        ),
        (None, None) => (
            false,
            INGEST_MODE_BUFFERED_BY_DEFAULT_REASON,
            "spec.gateway.defaultIngestMode and \
             spec.gateway.requiredIngestMode are both unset, so \
             ravel-server's own default, buffered, applies: an OTLP or OTAP \
             request that names no mode and carries no idempotency key is \
             acknowledged from memory, and a gateway crash can lose it. Set \
             either field to choose the mode (see docs/guides/kubernetes.md)",
        ),
    };
    condition(
        CONDITION_TYPE_INGEST_MODE_CHOSEN,
        chosen,
        observed_generation,
        reason,
        message,
    )
}

/// The `HealthProbeOnMainHttpPort` condition (issue #3112) for a cluster whose
/// resolved `spec.probes.dedicatedHealthPort` is `false`, or `None` when it
/// resolves `true` (explicitly, or because the field is absent and the
/// schema default applies -- `ProbesSpec`'s `#[serde(default)]` fills it in
/// before this function ever sees the spec, so there is no separate "absent"
/// state to branch on here).
///
/// Since v0.19.0 the CRD defaulted the field to `false`, and the API server
/// stores schema defaults on every write, so a cluster written since then
/// holds `false` until it is set to `true` or removed (ADR-1702 follow-up
/// task 12, operator-default-flip amendment); its probes keep hitting the
/// main HTTP port's `/healthz` on
/// [`HTTP_PORT`], which shares its runtime with ingest and query decode
/// (ADR-1702 decision 8), instead of the dedicated listener on
/// [`HEALTH_PORT`].
fn health_probe_on_main_http_port_condition(
    spec: &RavelClusterSpec,
    observed_generation: Option<i64>,
) -> Option<Condition> {
    if spec.probes.dedicated_health_port {
        return None;
    }
    Some(condition(
        CONDITION_TYPE_HEALTH_PROBE_ON_MAIN_HTTP_PORT,
        true,
        observed_generation,
        "DedicatedHealthPortDisabled",
        &format!(
            "probes resolve to the main HTTP port {HTTP_PORT}, which \
             shares its runtime with ingest and query work, instead of the \
             dedicated health listener on {HEALTH_PORT}. Before setting \
             spec.probes.dedicatedHealthPort: true, confirm spec.image is a \
             ravel-server v0.19.0 or newer and that the kubelet can reach \
             port {HEALTH_PORT} (see \"The dedicated health port\" in \
             docs/guides/kubernetes.md)"
        ),
    ))
}

/// Take a string's leading ASCII digits and parse them, or `None` when there
/// are none.
fn leading_digits(s: &str) -> Option<u32> {
    let digits: String = s.chars().take_while(char::is_ascii_digit).collect();
    if digits.is_empty() {
        None
    } else {
        digits.parse().ok()
    }
}

/// Parse the Kubernetes minor version out of an apiserver `/version`
/// response (issue #1714).
///
/// `minor` is nominally a bare integer string, but managed control planes
/// commonly append a suffix (EKS/GKE report forms like `"32+"`); take its
/// leading digits and ignore the rest. Falls back to `git_version` (e.g.
/// `v1.32.2-gke.1234`, or the unprefixed `1.32.2-gke.1234`) when `minor`
/// carries no leading digit at all, so an unusual but still-parseable
/// response is not treated as unsupported. Returns `None` when neither field
/// yields a version, so callers fail open rather than false-flagging a
/// cluster this cannot read.
fn kubernetes_minor_version(info: &Info) -> Option<u32> {
    leading_digits(&info.minor).or_else(|| {
        let rest = info
            .git_version
            .strip_prefix('v')
            .unwrap_or(&info.git_version);
        leading_digits(rest.split('.').nth(1)?)
    })
}

/// The `KubernetesVersionUnsupported` condition for a detected apiserver
/// version (issue #1714), or `None` when the version is at or above
/// [`MIN_KUBERNETES_MINOR_VERSION`] or could not be parsed. An unparsable
/// version fails open: this must never flap the condition on a control
/// plane whose `/version` response this cannot read, only report on a
/// version it can read and confirm is below the floor.
fn kubernetes_version_condition(
    info: &Info,
    observed_generation: Option<i64>,
) -> Option<Condition> {
    let minor = kubernetes_minor_version(info)?;
    if minor >= MIN_KUBERNETES_MINOR_VERSION {
        return None;
    }
    // An empty `git_version` (some managed control planes omit it even when
    // `minor` parses fine) must not render as a doubled space with nothing
    // between "apiserver" and "(minor ...)".
    let git_version = if info.git_version.is_empty() {
        "unknown"
    } else {
        info.git_version.as_str()
    };
    Some(condition(
        CONDITION_TYPE_KUBERNETES_VERSION_UNSUPPORTED,
        true,
        observed_generation,
        "BelowMinimumKubernetesVersion",
        &format!(
            "cluster reports Kubernetes apiserver {git_version} (minor {minor}), below \
             the minimum supported version 1.{MIN_KUBERNETES_MINOR_VERSION}: \
             the PodLifecycleSleepAction gate the operator's preStop \
             SleepAction needs is not on by default below that version, so \
             pods here run without the preStop drain hook and a rolling \
             update can drop in-flight ingest across the endpoint-\
             propagation window"
        ),
    ))
}

/// Rewrites the `AutoscalingWithheld` entry of `conditions` from what the pass
/// found: [`spec_conditions`] sees only the spec, and a Managed tier whose HPA
/// name is taken by an HPA this RavelCluster does not own is withheld too. An
/// existing entry keeps its position. Sets or removes `AutoscalingDegraded`
/// from what the operator's own HPAs report ([`AutoscalingState`]); a pass
/// whose HPA list did not run or did not succeed writes the stored entry back
/// unchanged.
fn apply_pass_autoscaling_conditions(
    conditions: &mut Vec<Condition>,
    spec: &RavelClusterSpec,
    autoscaling: &AutoscalingState,
    observed_generation: Option<i64>,
) {
    let fresh = autoscaling.withheld_message(spec).map(|message| {
        condition(
            CONDITION_TYPE_AUTOSCALING_WITHHELD,
            true,
            observed_generation,
            AUTOSCALING_WITHHELD_REASON,
            &message,
        )
    });
    replace_condition(conditions, CONDITION_TYPE_AUTOSCALING_WITHHELD, fresh);
    let degraded = match autoscaling.kept_degraded_condition() {
        Some(kept) => Some(kept.clone()),
        None => autoscaling.degraded_message().map(|message| {
            condition(
                CONDITION_TYPE_AUTOSCALING_DEGRADED,
                true,
                observed_generation,
                AUTOSCALING_DEGRADED_REASON,
                message,
            )
        }),
    };
    replace_condition(conditions, CONDITION_TYPE_AUTOSCALING_DEGRADED, degraded);
}

/// Set the `condition_type` entry of `conditions` to `fresh`, keeping an
/// existing entry's position, or remove it when `fresh` is `None`.
fn replace_condition(
    conditions: &mut Vec<Condition>,
    condition_type: &str,
    fresh: Option<Condition>,
) {
    let existing = conditions.iter_mut().find(|c| c.r#type == condition_type);
    match (fresh, existing) {
        (Some(fresh), Some(slot)) => *slot = fresh,
        (Some(fresh), None) => conditions.push(fresh),
        (None, Some(_)) => conditions.retain(|c| c.r#type != condition_type),
        (None, None) => {}
    }
}

/// Every condition [`reconcile`] owns beyond `Available`/`Degraded` (issue
/// #1714): the spec-derived conditions plus, when the operator was able to
/// read the cluster's Kubernetes version at startup, the
/// `KubernetesVersionUnsupported` warning for a cluster below
/// [`MIN_KUBERNETES_MINOR_VERSION`]. Pulled out of `reconcile` as a pure
/// function so it can be unit-tested without a `Client`.
fn pass_conditions(
    spec: &RavelClusterSpec,
    generation: Option<i64>,
    kubernetes_version: Option<&Info>,
) -> Vec<Condition> {
    let mut conditions = spec_conditions(spec, generation);
    if let Some(cond) =
        kubernetes_version.and_then(|info| kubernetes_version_condition(info, generation))
    {
        conditions.push(cond);
    }
    conditions
}

/// The two durable status fields that outlive a single reconcile pass and ride
/// through every status writer: the `sys/gc` bootstrap-wait start timestamp and
/// the qualified-inputs hash. Grouped in one named struct (finding 5) so the two
/// adjacent `Option<String>` values cannot be swapped at a call site: a swap
/// would persist the timestamp as the hash (and vice versa), silently
/// re-triggering qualification or breaking stall tracking.
#[derive(Debug, Clone, Default)]
struct PersistedStatus {
    /// `status.gcBootstrapWaitingSince`: the RFC3339 instant the current
    /// bootstrap hold began, or `None` when not holding.
    gc_bootstrap_waiting_since: Option<String>,
    /// `status.storeQualifiedHash`: the inputs the store last qualified
    /// against (issue #36), or `None` before the first qualification.
    store_qualified_hash: Option<String>,
    /// `status.qualifyFailureCount`: consecutive qualify-Job failures for the
    /// current inputs (issue #36, finding 3), or `None` when not in a retry hold.
    qualify_failure_count: Option<i32>,
    /// `status.qualifyNextRetryTime`: the RFC3339 instant before which no new
    /// qualify Job is created after a failure, or `None` when not holding.
    qualify_next_retry_time: Option<String>,
    /// `status.qualifyRetryHash`: the qualified-input hash the persisted retry
    /// count and next-retry time were recorded against (issue #36, finding 3), or
    /// `None` when not in a retry hold.
    qualify_retry_hash: Option<String>,
    /// `status.podIdentityServiceAccounts`: `Some(true)` while the operator
    /// may have podIdentity ServiceAccounts to sweep, `None` otherwise.
    pod_identity_service_accounts: Option<bool>,
    /// `status.autoscaledTiers` and `status.replicaAdoptions` (ADR-4314).
    autoscaling: AutoscalingState,
}

/// Whether `status.podIdentityServiceAccounts` records that the operator
/// applied the podIdentity ServiceAccounts.
fn pod_identity_service_accounts_recorded(obj: &RavelCluster) -> bool {
    obj.status
        .as_ref()
        .and_then(|status| status.pod_identity_service_accounts)
        .unwrap_or(false)
}

/// Build the success-path status: observed generation, per-mode ready replicas,
/// an `Available` condition derived from whether the gateway and query tiers
/// report ready replicas, and whatever spec-derived conditions this pass
/// computed. Pure, so the condition set is testable without a cluster.
///
/// `unavailable_reason` names a specific reason for `Available=False` when this
/// pass knows one better than "not ready yet": today the `sys/gc` bootstrap
/// hold and its unavailable case, and the store-qualification hold (finding 4).
/// It cannot make a ready cluster unavailable, only explain an unready one.
fn build_status(
    observed_generation: Option<i64>,
    gateway_ready: Option<i32>,
    query_ready: Option<i32>,
    maintain_ready: Option<i32>,
    unavailable_reason: Option<(&str, &str)>,
    persisted: PersistedStatus,
    extra_conditions: Vec<Condition>,
) -> RavelClusterStatus {
    let available = gateway_ready.unwrap_or(0) > 0 && query_ready.unwrap_or(0) > 0;
    let available_condition = if available {
        condition(
            CONDITION_TYPE_AVAILABLE,
            true,
            observed_generation,
            "MinimumReplicasAvailable",
            "gateway and query tiers report ready replicas",
        )
    } else if let Some((reason, message)) = unavailable_reason {
        condition(
            CONDITION_TYPE_AVAILABLE,
            false,
            observed_generation,
            reason,
            message,
        )
    } else {
        condition(
            CONDITION_TYPE_AVAILABLE,
            false,
            observed_generation,
            "MinimumReplicasUnavailable",
            "waiting for gateway and query tiers to become ready",
        )
    };
    let mut conditions = vec![available_condition];
    conditions.extend(extra_conditions);
    RavelClusterStatus {
        observed_generation,
        gateway_ready_replicas: gateway_ready,
        query_ready_replicas: query_ready,
        maintain_ready_replicas: maintain_ready,
        gc_bootstrap_waiting_since: persisted.gc_bootstrap_waiting_since,
        store_qualified_hash: persisted.store_qualified_hash,
        qualify_failure_count: persisted.qualify_failure_count,
        qualify_next_retry_time: persisted.qualify_next_retry_time,
        qualify_retry_hash: persisted.qualify_retry_hash,
        pod_identity_service_accounts: persisted.pod_identity_service_accounts,
        autoscaled_tiers: persisted.autoscaling.autoscaled_tiers(),
        replica_adoptions: persisted.autoscaling.replica_adoptions(),
        hpa_replicas: persisted.autoscaling.hpa_replicas(),
        conditions,
    }
}

/// Build the failure-path status. Pure counterpart of [`build_status`]. Clears
/// `gcBootstrapWaitingSince`: a reconcile error is not a bootstrap hold, so it
/// neither starts nor ends one; the persisted timestamp is carried through
/// unchanged. Clearing it here would restart the stall clock on every
/// transient error, and errors recurring inside the stall window would then
/// keep a stuck maintain tier from ever reporting as stalled.
fn build_degraded_status(
    observed_generation: Option<i64>,
    reason: &str,
    message: &str,
    persisted: PersistedStatus,
    extra_conditions: Vec<Condition>,
) -> RavelClusterStatus {
    let mut conditions = vec![
        condition(
            CONDITION_TYPE_DEGRADED,
            true,
            observed_generation,
            reason,
            message,
        ),
        condition(
            CONDITION_TYPE_AVAILABLE,
            false,
            observed_generation,
            reason,
            message,
        ),
    ];
    conditions.extend(extra_conditions);
    RavelClusterStatus {
        observed_generation,
        gateway_ready_replicas: None,
        query_ready_replicas: None,
        maintain_ready_replicas: None,
        gc_bootstrap_waiting_since: persisted.gc_bootstrap_waiting_since,
        store_qualified_hash: persisted.store_qualified_hash,
        qualify_failure_count: persisted.qualify_failure_count,
        qualify_next_retry_time: persisted.qualify_next_retry_time,
        qualify_retry_hash: persisted.qualify_retry_hash,
        pod_identity_service_accounts: persisted.pod_identity_service_accounts,
        autoscaled_tiers: persisted.autoscaling.autoscaled_tiers(),
        replica_adoptions: persisted.autoscaling.replica_adoptions(),
        hpa_replicas: persisted.autoscaling.hpa_replicas(),
        conditions,
    }
}

/// Write the status subresource: observed generation, per-mode ready replicas,
/// and an `Available` condition derived from whether the gateway and query
/// tiers report ready replicas. `extra_conditions` are the spec-derived
/// conditions this reconcile pass computed (see [`spec_conditions`]); they are
/// appended because the PATCH replaces the whole `conditions` array.
#[allow(clippy::too_many_arguments)]
async fn write_status(
    client: &Client,
    namespace: &str,
    instance: &str,
    observed_generation: Option<i64>,
    gateway_ready: Option<i32>,
    query_ready: Option<i32>,
    maintain_ready: Option<i32>,
    unavailable_reason: Option<(&str, &str)>,
    persisted: PersistedStatus,
    extra_conditions: Vec<Condition>,
    previous_conditions: &[Condition],
) -> Result<(), Error> {
    let mut status = build_status(
        observed_generation,
        gateway_ready,
        query_ready,
        maintain_ready,
        unavailable_reason,
        persisted,
        extra_conditions,
    );
    status.conditions = preserve_transition_times(status.conditions, previous_conditions);
    patch_status(client, namespace, instance, &status).await
}

/// Write a `Degraded` status when reconcile failed before the success-path
/// status write (finding 3), so the failure is visible on `.status` rather than
/// only in operator logs. Also flips `Available` to `False` with the same
/// reason so a `kubectl wait --for=condition=Available` fails fast with an
/// explanation instead of silently timing out. `extra_conditions` carries the
/// same spec-derived conditions the success path appends, so a failing
/// reconcile does not drop them.
#[allow(clippy::too_many_arguments)]
async fn write_degraded_status(
    client: &Client,
    namespace: &str,
    instance: &str,
    observed_generation: Option<i64>,
    reason: &str,
    message: &str,
    persisted: PersistedStatus,
    extra_conditions: Vec<Condition>,
    previous_conditions: &[Condition],
) -> Result<(), Error> {
    let mut status = build_degraded_status(
        observed_generation,
        reason,
        message,
        persisted,
        extra_conditions,
    );
    status.conditions = preserve_transition_times(status.conditions, previous_conditions);
    patch_status(client, namespace, instance, &status).await
}

/// Merge-patch the status subresource of `instance`.
async fn patch_status(
    client: &Client,
    namespace: &str,
    instance: &str,
    status: &RavelClusterStatus,
) -> Result<(), Error> {
    let api: Api<RavelCluster> = Api::namespaced(client.clone(), namespace);
    let patch = serde_json::json!({ "status": status });
    api.patch_status(instance, &PatchParams::default(), &Patch::Merge(&patch))
        .await?;
    Ok(())
}

/// Map a reconcile error to a `(reason, message)` for its `Degraded` condition.
/// A missing Secret gets a specific `SecretNotFound` reason naming the Secret;
/// anything else gets a generic `ReconcileError` with the error text.
fn degraded_reason(err: &Error) -> (String, String) {
    match err {
        Error::SecretNotFound { name, reason } => (
            "SecretNotFound".to_string(),
            format!("Secret \"{name}\" not found: {reason}"),
        ),
        Error::InvalidSecretValue {
            name,
            field,
            reason,
        } => (
            "InvalidSecretValue".to_string(),
            format!("Secret \"{name}\" field \"{field}\": {reason}"),
        ),
        Error::SecretsUnreadable {
            name,
            namespace,
            reason,
        } => (
            "SecretsUnreadable".to_string(),
            format!("Secret \"{name}\" in namespace \"{namespace}\" is not readable: {reason}"),
        ),
        Error::Render(RenderError::RouterImageMissing) => {
            ("RouterImageMissing".to_string(), err.to_string())
        }
        Error::Render(RenderError::CanonicalTenantResolverMissing) => (
            "CanonicalTenantResolverMissing".to_string(),
            err.to_string(),
        ),
        // The retired `spec.gateway.fold` block (ADR-1693). Its own reason,
        // because the remedy is an edit to the CR and the message already
        // names the field that replaces it.
        Error::Render(RenderError::GatewayFoldUnsupported) => {
            ("GatewayFoldUnsupported".to_string(), err.to_string())
        }
        // The refusal names `spec.storage.s3.allowHttp` and the remedy in its
        // own Display (issue #1707), so the condition message is the error
        // text: an operator reading `kubectl describe ravelcluster` learns the
        // field to set without opening a pod log.
        Error::Render(RenderError::PlaintextS3Endpoint { .. }) => {
            ("PlaintextS3Endpoint".to_string(), err.to_string())
        }
        // Its own reason, not the plaintext one (issue #1911): an endpoint with
        // no scheme exposes nothing in the clear, and an operator who reads
        // `PlaintextS3Endpoint` on `kubectl describe ravelcluster` would go
        // looking for a security problem that is not there instead of for the
        // missing `https://`.
        Error::Render(RenderError::SchemelessS3Endpoint { .. }) => {
            ("SchemelessS3Endpoint".to_string(), err.to_string())
        }
        Error::Render(RenderError::DistributedQuerySecretRefMissing { .. }) => (
            "DistributedQuerySecretRefMissing".to_string(),
            err.to_string(),
        ),
        Error::Render(RenderError::MaintainKeySecretRefMissing) => {
            ("MaintainKeySecretRefMissing".to_string(), err.to_string())
        }
        Error::Render(RenderError::MaintainScratchExceedsEphemeralLimit { .. }) => (
            "MaintainScratchExceedsEphemeralLimit".to_string(),
            err.to_string(),
        ),
        Error::Render(RenderError::QueryMemoryBudgetExceedsLimit { .. }) => (
            QUERY_MEMORY_BUDGET_EXCEEDS_LIMIT_REASON.to_string(),
            err.to_string(),
        ),
        Error::Render(RenderError::QueryMemoryLimitUnparseable { .. }) => (
            QUERY_MEMORY_LIMIT_UNPARSEABLE_REASON.to_string(),
            err.to_string(),
        ),
        Error::Render(RenderError::QueryMemoryHeadroomLow { .. }) => (
            QUERY_MEMORY_HEADROOM_LOW_REASON.to_string(),
            err.to_string(),
        ),
        // The remedy is an operator flag, not a CR edit: the message names
        // `--credentials-sidecar-image` and its env.
        Error::Render(RenderError::CredentialsSidecarImageUnset) => {
            ("CredentialsSidecarImageUnset".to_string(), err.to_string())
        }
        Error::Render(RenderError::StaticCredentialsSecretRefMissing) => (
            "StaticCredentialsSecretRefMissing".to_string(),
            err.to_string(),
        ),
        Error::Render(RenderError::PodIdentityTierOverride { .. }) => {
            ("PodIdentityTierOverride".to_string(), err.to_string())
        }
        Error::Render(RenderError::StorageBackendNotExactlyOne) => {
            ("StorageBackendNotExactlyOne".to_string(), err.to_string())
        }
        Error::Render(RenderError::AzureTierOverride { .. }) => {
            ("AzureTierOverride".to_string(), err.to_string())
        }
        Error::Render(RenderError::AdminListenerPortInvalid { .. }) => {
            ("AdminListenerPortInvalid".to_string(), err.to_string())
        }
        // The message names the two webhook variables and asks whether the
        // operator's own ServiceAccount carries an association.
        Error::PodIdentityCredentialsUnavailable(_) => (
            "PodIdentityCredentialsUnavailable".to_string(),
            err.to_string(),
        ),
        Error::AutoscalingHandoverReplicasMissing { .. } => (
            "AutoscalingHandoverReplicasMissing".to_string(),
            err.to_string(),
        ),
        Error::AutoscalingHpaListFailed { .. } => {
            ("AutoscalingHpaListFailed".to_string(), err.to_string())
        }
        Error::AutoscalingHpaUidMissing { .. } => {
            ("AutoscalingHpaUidMissing".to_string(), err.to_string())
        }
        other => ("ReconcileError".to_string(), other.to_string()),
    }
}

/// The pass's `Degraded` entry from the render, before the `sys/gc` bootstrap
/// check can override it. A missing audit-token-key (#1487 rework) ranks first:
/// the query tier cannot be rolled at all. A referenced distributed-query
/// Secret that does not exist ranks next: it holds the query tier back the same
/// way, and outranks a router error whose blast radius is only ingest routing.
/// A withheld maintain tier (no `maintain.keySecretRef`, or its Secret missing)
/// ranks next: the maintain Deployment cannot be rolled. An incomplete
/// `spec.query.distributedQuery` ranks next (the query tier runs, but without
/// the distribution its spec asks for); it and the missing-Secret case are
/// mutually exclusive (an incomplete block references no Secret to miss). A
/// router render error ranks next.
///
/// The two `spec.query.memoryBudgetBytes` reasons (#3200) rank apart. A
/// refused limit holds the query Deployment back, so it ranks with the other
/// query holds: below the audit-token key and the distributed-query Secret,
/// whose pods could not start at all, and above a withheld maintain tier,
/// since the query Deployment is the one serving reads. A low headroom ranks
/// last: every reason above it describes something not running as the spec
/// asks, while the query pods here run exactly as asked and the condition
/// only warns.
fn render_degraded(
    audit_key_missing: bool,
    query_secret_missing: Option<(String, String)>,
    query_memory: QueryMemoryBudgetCheck,
    maintain_withheld: Option<(String, String)>,
    distributed_query_error: Option<RenderError>,
    router_error: Option<RenderError>,
) -> Option<(String, String)> {
    if audit_key_missing {
        return Some((
            AUDIT_TOKEN_KEY_MISSING_REASON.to_string(),
            AUDIT_TOKEN_KEY_MISSING_MESSAGE.to_string(),
        ));
    }
    let (memory_refused, headroom_low) = match query_memory {
        QueryMemoryBudgetCheck::Refused(err) => (Some(err), None),
        QueryMemoryBudgetCheck::HeadroomLow(err) => (None, Some(err)),
        QueryMemoryBudgetCheck::Unset | QueryMemoryBudgetCheck::Clear => (None, None),
    };
    if let Some(degrade) = query_secret_missing
        .or_else(|| memory_refused.map(|err| degraded_reason(&Error::Render(err))))
        .or(maintain_withheld)
    {
        return Some(degrade);
    }
    distributed_query_error
        .or(router_error)
        .or(headroom_low)
        .map(|err| degraded_reason(&Error::Render(err)))
}

/// Current Unix time in seconds. The wiring-layer clock read (like [`now_ns`]);
/// the bootstrap-stall DECISION derived from it is a pure function of this value
/// and the persisted timestamp (see [`gc_bootstrap_wait_status`]), never a
/// wall-clock read inside the function under test.
fn now_unix_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Current UTC time as an RFC3339 string for a status Condition's
/// `lastTransitionTime`. Uses the system clock directly (see [`condition`]).
fn now_rfc3339() -> String {
    format_rfc3339_utc(now_unix_secs())
}

/// Format a Unix timestamp (seconds) as an RFC3339 UTC string
/// (`YYYY-MM-DDThh:mm:ssZ`). Kept dependency-free via Howard Hinnant's
/// civil-from-days algorithm so no date/time crate enters the operator for one
/// advisory status field.
fn format_rfc3339_utc(unix_secs: i64) -> String {
    let days = unix_secs.div_euclid(86_400);
    let secs_of_day = unix_secs.rem_euclid(86_400);
    let (hour, minute, second) = (
        secs_of_day / 3_600,
        (secs_of_day % 3_600) / 60,
        secs_of_day % 60,
    );
    // civil_from_days: days since 1970-01-01 -> (year, month, day).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { year + 1 } else { year };
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

/// Parse the fixed `YYYY-MM-DDThh:mm:ssZ` form [`format_rfc3339_utc`] emits back
/// to a Unix timestamp (seconds). Returns `None` for anything not in that exact
/// shape, so a corrupt persisted timestamp restarts the bootstrap clock rather
/// than panicking. The inverse `days_from_civil` (Howard Hinnant) mirrors the
/// formatter so a round trip is the identity across the range it produces.
fn parse_rfc3339_utc(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() != 20
        || b[4] != b'-'
        || b[7] != b'-'
        || b[10] != b'T'
        || b[13] != b':'
        || b[16] != b':'
        || b[19] != b'Z'
    {
        return None;
    }
    let field = |lo: usize, hi: usize| -> Option<i64> {
        let mut value: i64 = 0;
        for &c in &b[lo..hi] {
            if !c.is_ascii_digit() {
                return None;
            }
            value = value * 10 + i64::from(c - b'0');
        }
        Some(value)
    };
    let year = field(0, 4)?;
    let month = field(5, 7)?;
    let day = field(8, 10)?;
    let hour = field(11, 13)?;
    let minute = field(14, 16)?;
    let second = field(17, 19)?;
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }
    // days_from_civil: (year, month, day) -> days since 1970-01-01.
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(days * 86_400 + hour * 3_600 + minute * 60 + second)
}

/// The `Available=False` bootstrap-wait message, extended with the maintain
/// Deployment's observed ready/unavailable replica counts so the wait names the
/// state it is watching. Reused for the `Degraded=False` condition while the
/// wait is still progressing.
fn gc_bootstrap_waiting_message(ready: Option<i32>, unavailable: Option<i32>) -> String {
    format!(
        "{WAITING_FOR_GC_BOOTSTRAP_MESSAGE}; maintain reports {} ready and {} unavailable replicas",
        ready.unwrap_or(0),
        unavailable.unwrap_or(0),
    )
}

/// The `Degraded=True` message once a bootstrap wait is stalled, naming the
/// maintain Deployment and its observed replica counts.
fn gc_bootstrap_stalled_message(
    maintain_deployment: &str,
    ready: Option<i32>,
    unavailable: Option<i32>,
) -> String {
    format!(
        "the maintain Deployment {maintain_deployment} has not reported a ready replica after {} \
         minutes of sys/gc bootstrap wait: {} ready, {} unavailable replicas; the gateway and \
         query Deployments remain held until sys/gc exists. Check maintain.credentialsSecretRef \
         and the maintain pod's image and logs",
        GC_BOOTSTRAP_STALL_AFTER.as_secs() / 60,
        ready.unwrap_or(0),
        unavailable.unwrap_or(0),
    )
}

/// The status contributions of one `sys/gc` bootstrap-waiting pass (#1097).
///
/// Built purely from the persisted first-waiting timestamp and the injected
/// `now`, so the stall decision is testable without a cluster or a wall clock.
struct GcBootstrapWaitStatus {
    /// RFC3339 timestamp to persist in `status.gcBootstrapWaitingSince`: the
    /// existing one when the wait continues, or `now` on the first waiting pass.
    waiting_since: String,
    /// Reason for the `Available=False` hold (`WaitingForGcBootstrap`), kept
    /// even once stalled so recovery is a single condition flip.
    available_reason: &'static str,
    /// Message for the `Available=False` hold, carrying the observed counts.
    available_message: String,
    /// The single `Degraded` condition: `False` while progressing, `True` with
    /// reason `GcBootstrapStalled` once the wait passes the threshold.
    degraded: Condition,
    /// Whether the wait is now reported stalled.
    stalled: bool,
}

/// Decide the bootstrap-wait status for a pass that is holding the
/// request-serving tiers.
///
/// `existing_since_secs` is the persisted `gcBootstrapWaitingSince` (parsed to
/// Unix seconds) or `None` on the first waiting pass; `now_secs` is the injected
/// clock. The timestamp is set on the first pass and carried unchanged
/// thereafter, and the wait is reported stalled once it has continued for at
/// least [`GC_BOOTSTRAP_STALL_AFTER`].
fn gc_bootstrap_wait_status(
    maintain_deployment: &str,
    existing_since_secs: Option<i64>,
    now_secs: i64,
    maintain_ready: Option<i32>,
    maintain_unavailable: Option<i32>,
    observed_generation: Option<i64>,
) -> GcBootstrapWaitStatus {
    let since = existing_since_secs.unwrap_or(now_secs);
    let stalled = now_secs.saturating_sub(since) >= GC_BOOTSTRAP_STALL_AFTER.as_secs() as i64;
    let available_message = gc_bootstrap_waiting_message(maintain_ready, maintain_unavailable);
    let degraded = if stalled {
        condition(
            CONDITION_TYPE_DEGRADED,
            true,
            observed_generation,
            GC_BOOTSTRAP_STALLED_REASON,
            &gc_bootstrap_stalled_message(
                maintain_deployment,
                maintain_ready,
                maintain_unavailable,
            ),
        )
    } else {
        condition(
            CONDITION_TYPE_DEGRADED,
            false,
            observed_generation,
            WAITING_FOR_GC_BOOTSTRAP_REASON,
            &available_message,
        )
    };
    GcBootstrapWaitStatus {
        waiting_since: format_rfc3339_utc(since),
        available_reason: WAITING_FOR_GC_BOOTSTRAP_REASON,
        available_message,
        degraded,
        stalled,
    }
}

/// The pass's single `Degraded` condition, from the render's `Degraded` entry
/// and the `sys/gc` bootstrap wait.
///
/// A stalled wait outranks the render's entry, except while the maintain tier
/// is withheld (no `maintain.keySecretRef`, or its Secret missing): then the
/// wait is the withheld tier's consequence, no maintain pod exists to inspect,
/// and the withheld-tier reason names the fix. A query Deployment withheld for
/// its memory limit does not get that exception: the stalled wait is about
/// maintain, which holds the whole cluster, and the memory refusal shows once
/// maintain is ready.
fn pass_degraded_condition(
    degraded: Option<&(String, String)>,
    wait_status: Option<&GcBootstrapWaitStatus>,
    maintain_withheld: bool,
    observed_generation: Option<i64>,
) -> Option<Condition> {
    let stalled = wait_status.is_some_and(|w| w.stalled);
    match (degraded, wait_status) {
        (Some((reason, message)), _) if !stalled || maintain_withheld => Some(condition(
            CONDITION_TYPE_DEGRADED,
            true,
            observed_generation,
            reason,
            message,
        )),
        (_, Some(w)) => Some(w.degraded.clone()),
        _ => None,
    }
}

/// Requeue with a fixed backoff on reconcile failure.
fn error_policy(_obj: Arc<RavelCluster>, error: &Error, _ctx: Arc<Context>) -> Action {
    warn!(%error, "reconcile failed; requeueing");
    Action::requeue(RETRY)
}

/// Run the controller until the process is signalled. Builds a client from the
/// in-cluster or kubeconfig environment, watches `RavelCluster` cluster-wide,
/// and owns the Deployments and Services it creates.
///
/// `listen_addr` is where [`crate::health::serve`] answers `/healthz`,
/// `/readyz`, and `/metrics` (ADR-1731 decisions 2 and 4). It is bound first,
/// before any API call, so an occupied or unbindable address fails startup
/// with [`Error::HealthListenerBind`] instead of leaving a controller running
/// with no probe surface.
///
/// `credentials_sidecar_image` is `--credentials-sidecar-image`, the image of
/// the Pod Identity sidecar rendered under `storage.s3.auth: podIdentity`.
pub async fn run(
    listen_addr: SocketAddr,
    credentials_sidecar_image: Option<String>,
) -> Result<(), Error> {
    let listener = health::bind(listen_addr).await?;
    let client = Client::try_default().await?;

    // Read the apiserver version once at startup, not per reconcile: a
    // process-lifetime value cannot flap on a later `/version` blip, only on
    // an actually-below-floor cluster (issue #1714). A 403 (RBAC not yet
    // applied), a network error, or a bound timeout (see
    // `APISERVER_VERSION_READ_TIMEOUT`) all fail open the same way: log once
    // and carry `None`, so `kubernetes_version_condition` never runs for this
    // process rather than raising and clearing the condition on every
    // transient failure.
    let kubernetes_version = match tokio::time::timeout(
        APISERVER_VERSION_READ_TIMEOUT,
        client.apiserver_version(),
    )
    .await
    {
        Ok(Ok(info)) => {
            match kubernetes_minor_version(&info) {
                Some(minor) if minor < MIN_KUBERNETES_MINOR_VERSION => {
                    warn!(
                        minor,
                        git_version = %info.git_version,
                        minimum_kubernetes_minor_version = MIN_KUBERNETES_MINOR_VERSION,
                        "Kubernetes apiserver is below the minimum supported version; \
                         every RavelCluster will carry a KubernetesVersionUnsupported condition"
                    );
                }
                Some(_) => {}
                None => {
                    warn!(
                        minor = %info.minor,
                        git_version = %info.git_version,
                        "could not parse Kubernetes apiserver version; skipping the minimum-version check"
                    );
                }
            }
            Some(info)
        }
        Ok(Err(error)) => {
            warn!(
                %error,
                "could not read Kubernetes apiserver version; skipping the minimum-version check"
            );
            None
        }
        Err(_elapsed) => {
            warn!(
                timeout_seconds = APISERVER_VERSION_READ_TIMEOUT.as_secs(),
                "timed out reading Kubernetes apiserver version; skipping the minimum-version check"
            );
            None
        }
    };

    run_on(
        listener,
        client,
        kubernetes_version,
        credentials_sidecar_image,
    )
    .await
}

/// The owned-HPA watch's triggers: it copies a `Managed` HPA's report into
/// `status.hpaReplicas` and `AutoscalingDegraded` without waiting for the
/// resync. The HPA controller rewrites `currentMetrics` on nearly every sync,
/// so an event passes only when [`hpa_report_key`] moves. A deletion carries
/// the HPA's last state and is usually dropped too, passing only when that
/// state moved the key or the HPA's previous event was more than an hour
/// earlier (the predicate's cache TTL); a deleted owned HPA is recreated by
/// the next pass that applies the tiers.
fn owned_hpa_triggers(
    events: impl futures::Stream<Item = Result<watcher::Event<HorizontalPodAutoscaler>, watcher::Error>>
    + Send
    + 'static,
) -> impl futures::Stream<Item = Result<HorizontalPodAutoscaler, watcher::Error>> + Send + 'static {
    events
        .touched_objects()
        .predicate_filter(hpa_report_key, Default::default())
}

/// The part of [`run`] after the listener is bound and the client and
/// apiserver version are resolved: serves `listener`, then runs the
/// controller until its stream ends. Public so an integration test can drive
/// the same wiring against a fake apiserver.
///
/// The controller runs as a spawned task, not inline, so this function's own
/// `.await` below is on that task's `JoinHandle`, letting the health
/// listener's `/healthz` observe the controller's termination as the
/// liveness signal.
pub async fn run_on(
    listener: TcpListener,
    client: Client,
    kubernetes_version: Option<Info>,
    credentials_sidecar_image: Option<String>,
) -> Result<(), Error> {
    let listen_addr = listener.local_addr().ok();
    let clusters: Api<RavelCluster> = Api::all(client.clone());
    let deployments: Api<Deployment> = Api::all(client.clone());
    let services: Api<Service> = Api::all(client.clone());
    let ingresses: Api<Ingress> = Api::all(client.clone());
    let hpas: Api<HorizontalPodAutoscaler> = Api::all(client.clone());
    let metrics = Arc::new(ReconcileMetrics::new());
    let context = Arc::new(Context {
        client,
        kubernetes_version,
        metrics: Arc::clone(&metrics),
        credentials_sidecar_image,
        pod_identity_credentials: OperatorCredentialCache::default(),
    });

    // Scope the owned-object watches to this operator's objects only. Without a
    // label selector, `.owns()` builds a cluster-wide reflector cache of every
    // Deployment and Service in the cluster; the selector keeps only the ones
    // this operator manages.
    let managed = watcher::Config::default().labels("app.kubernetes.io/managed-by=ravel-operator");

    let hpa_events = owned_hpa_triggers(watcher(hpas, managed.clone()));

    // Drop status-only updates on the primary `RavelCluster` watch. Every
    // reconcile pass rewrites `.status`; without this filter each write
    // re-enqueues the object immediately, before the pass's requeue delay, so a
    // terminally Failed qualify Job (which the controller does not watch) would
    // be deleted and recreated in a tight loop. `predicates::generation` passes
    // an event only when `metadata.generation` changed: a spec edit bumps it, a
    // status-only write does not. Deletions arrive as separate watch events, not
    // status-only applies, so they flow through unaffected (as they do with
    // `Controller::new`, which also drives the primary off `applied_objects`).
    // The reflector store feeds the same owner lookups `.owns()` needs.
    let (reader, writer) = reflector::store();
    let health_state = Arc::new(HealthState::new(reader.clone(), metrics));

    // Readiness (decision 4) flips on the reflected stream's first `InitDone`,
    // once the initial list is in the store. Not `Store::wait_until_ready`:
    // its one-shot keeps a single waker, and the controller waits on the same
    // store, so a second waiter is never woken.
    let ready_state = Arc::clone(&health_state);
    let cluster_events = watcher(clusters, watcher::Config::default())
        .default_backoff()
        .reflect(writer)
        .inspect(move |event| {
            if matches!(event, Ok(watcher::Event::InitDone)) {
                ready_state.mark_ready();
            }
        })
        .applied_objects()
        .predicate_filter(predicates::generation, Default::default());

    tokio::spawn(health::serve(listener, Arc::clone(&health_state)));

    info!(
        minimum_kubernetes_minor_version = MIN_KUBERNETES_MINOR_VERSION,
        listen_addr = ?listen_addr,
        "starting ravel-operator controller"
    );

    // Spawned rather than awaited inline (ADR-1731 decision 5 consequence)
    // so `health_state.mark_controller_stopped()` below runs once this task
    // ends, whether by the stream completing or by a panic surfaced through
    // `JoinError`.
    let controller_task = tokio::spawn(async move {
        Controller::for_stream(cluster_events, reader)
            .owns(deployments, managed.clone())
            .owns(services, managed.clone())
            .owns(ingresses, managed)
            .owns_stream(hpa_events)
            .run(reconcile, error_policy, context)
            .for_each(|result| async move {
                match result {
                    Ok((obj, _action)) => info!(object = ?obj, "reconciled"),
                    Err(error) => warn!(%error, "reconcile stream error"),
                }
            })
            .await;
    });

    let join_result = controller_task.await;
    health_state.mark_controller_stopped();
    join_result?;
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::crd::{
        AutoscalingMode, AutoscalingSpec, AzureSpec, DistributedQuerySpec, GatewaySpec,
        IngestAffinitySpec, MaintainSpec, ProbesSpec, QuerySpec, ResourceRequirementsSpec, S3Spec,
        StorageSpec,
    };
    use kube::Config;

    #[test]
    fn rfc3339_formats_known_instants() {
        assert_eq!(format_rfc3339_utc(0), "1970-01-01T00:00:00Z");
        // 2026-07-30T12:34:56Z (Unix 1785414896).
        assert_eq!(format_rfc3339_utc(1_785_414_896), "2026-07-30T12:34:56Z");
    }

    #[test]
    fn degraded_reason_names_the_missing_secret() {
        let err = Error::SecretNotFound {
            name: "ravel-tokens".to_string(),
            reason: "referenced by spec.tenantTokensSecretRef".to_string(),
        };
        let (reason, message) = degraded_reason(&err);
        assert_eq!(reason, "SecretNotFound");
        assert!(message.contains("ravel-tokens"), "message names the Secret");
    }

    #[test]
    fn forbidden_secret_read_surfaces_secrets_unreadable_condition() {
        // A 403 on the namespaced Secret GET is the missing-per-namespace-
        // RoleBinding case (issue #126, ADR-0034 hardening amendment): the
        // operator watches RavelCluster cluster-wide but holds `secrets get`
        // only where the ravel-operator-secrets RoleBinding is applied. It must
        // map to a named SecretsUnreadable condition carrying the exact
        // namespace and Secret, never a bare ReconcileError, so the missing
        // binding is visible on the RavelCluster.
        let err = kube::Error::Api(Box::new(kube::core::Status {
            code: 403,
            reason: "Forbidden".to_string(),
            message: "secrets \"team-a-tokens\" is forbidden".to_string(),
            ..Default::default()
        }));
        let mapped = secret_error(err, "team-a-tokens", "team-a", "tenantTokensSecretRef");
        match &mapped {
            Error::SecretsUnreadable {
                name,
                namespace,
                reason,
            } => {
                assert_eq!(name, "team-a-tokens", "names the exact Secret");
                assert_eq!(namespace, "team-a", "names the exact namespace");
                assert!(
                    reason.contains("secrets-rolebinding.yaml"),
                    "reason points at the RoleBinding template: {reason}"
                );
            }
            other => panic!("403 must map to SecretsUnreadable, got {other:?}"),
        }
        let (reason, message) = degraded_reason(&mapped);
        assert_eq!(
            reason, "SecretsUnreadable",
            "condition reason is the named one"
        );
        assert!(
            message.contains("team-a-tokens"),
            "condition message names the Secret: {message}"
        );
        assert!(
            message.contains("team-a"),
            "condition message names the namespace: {message}"
        );
    }

    #[test]
    fn degraded_reason_maps_router_render_errors() {
        // A router render error degrades only the router (Fix 5), with a reason
        // string naming the exact misconfiguration so `kubectl describe` shows
        // what to fix. Both render-error variants map to their own reason.
        let (reason, message) = degraded_reason(&Error::Render(RenderError::RouterImageMissing));
        assert_eq!(reason, "RouterImageMissing");
        assert!(!message.is_empty(), "message carries the error text");

        let (reason, message) =
            degraded_reason(&Error::Render(RenderError::CanonicalTenantResolverMissing));
        assert_eq!(reason, "CanonicalTenantResolverMissing");
        assert!(!message.is_empty(), "message carries the error text");
    }

    /// An enabled `spec.query.distributedQuery` missing a Secret reference
    /// takes the pass's `Degraded` slot with its own reason and the field in
    /// the message, below a missing audit-token-key and above a router error.
    #[test]
    fn missing_distributed_query_secret_ref_sets_a_degraded_condition_naming_it() {
        let missing = || RenderError::DistributedQuerySecretRefMissing {
            missing: vec!["fragmentCaSecretRef"],
        };
        let unset = || QueryMemoryBudgetCheck::Unset;
        let (reason, message) = render_degraded(
            false,
            None,
            unset(),
            None,
            Some(missing()),
            Some(RenderError::RouterImageMissing),
        )
        .expect("a Degraded entry");
        assert_eq!(reason, "DistributedQuerySecretRefMissing");
        assert!(
            message.contains("spec.query.distributedQuery.fragmentCaSecretRef"),
            "{message}"
        );

        let (reason, _) = render_degraded(true, None, unset(), None, Some(missing()), None)
            .expect("a Degraded entry");
        assert_eq!(reason, AUDIT_TOKEN_KEY_MISSING_REASON);
        let (reason, _) = render_degraded(
            false,
            None,
            unset(),
            None,
            None,
            Some(RenderError::RouterImageMissing),
        )
        .expect("a Degraded entry");
        assert_eq!(reason, "RouterImageMissing");
        assert_eq!(
            render_degraded(false, None, unset(), None, None, None),
            None
        );

        // A missing distributed-query Secret ranks below the audit key and above
        // a router error, and names the Secret. Guarding line: the
        // `if let Some(degrade) = query_secret_missing` return in
        // `render_degraded`. Remove it and the router error wins instead.
        let secret_missing = || {
            Some((
                "SecretNotFound".to_string(),
                "Secret \"frag-ca\" not found".to_string(),
            ))
        };
        let (reason, message) = render_degraded(
            false,
            secret_missing(),
            unset(),
            None,
            None,
            Some(RenderError::RouterImageMissing),
        )
        .expect("a Degraded entry");
        assert_eq!(reason, "SecretNotFound");
        assert!(message.contains("frag-ca"), "{message}");
        // The audit key still outranks it.
        let (reason, _) = render_degraded(true, secret_missing(), unset(), None, None, None)
            .expect("a Degraded entry");
        assert_eq!(reason, AUDIT_TOKEN_KEY_MISSING_REASON);
    }

    /// ADR-1693: a cluster still carrying `spec.gateway.fold` learns that the
    /// field moved from the condition on the RavelCluster, not from the absence
    /// of a flag on a pod that looks healthy.
    #[test]
    fn degraded_reason_names_the_retired_gateway_fold_field() {
        let (reason, message) =
            degraded_reason(&Error::Render(RenderError::GatewayFoldUnsupported));
        assert_eq!(reason, "GatewayFoldUnsupported");
        for needle in ["spec.gateway.fold", "spec.maintain.fold"] {
            assert!(
                message.contains(needle),
                "the condition message must name {needle}, got: {message}"
            );
        }
    }

    /// Issue #1707 finding 2: the plaintext-endpoint refusal reaches the
    /// RavelCluster as a named condition whose message carries the field to
    /// set, not as a bare `ReconcileError` that leaves an operator reading
    /// crashlooping pod logs.
    #[test]
    fn degraded_reason_names_the_plaintext_endpoint_field() {
        let (reason, message) = degraded_reason(&Error::Render(RenderError::PlaintextS3Endpoint {
            endpoint: "http://rustfs:9000".to_string(),
        }));
        assert_eq!(reason, "PlaintextS3Endpoint");
        for needle in [
            "spec.storage.s3.endpoint",
            "spec.storage.s3.allowHttp",
            "http://rustfs:9000",
        ] {
            assert!(
                message.contains(needle),
                "the condition message must name {needle}, got: {message}"
            );
        }
    }

    /// Issue #1911, the observability half: the schemeless-endpoint refusal has
    /// to arrive on the `RavelCluster` as a reason an operator can act on, not
    /// merely as a reconcile error. This runs the real path end to end --
    /// [`s3_allow_http`] on a spec, the `Error::Render` it produces,
    /// [`degraded_reason`], and the status [`build_degraded_status`] writes --
    /// and asserts the condition an operator reads with `kubectl describe`.
    /// Its own reason, distinct from `PlaintextS3Endpoint`, is the point: that
    /// one sends the reader looking for a plaintext exposure that is not there.
    #[test]
    fn a_schemeless_endpoint_degrades_the_cluster_with_its_own_reason() {
        let mut spec = spec_with_affinity(None);
        spec.storage.test_s3_mut().endpoint = Some("rustfs:9000".to_string());
        spec.storage.test_s3_mut().allow_http = false;

        let err = Error::Render(
            s3_allow_http(&spec).expect_err("a schemeless endpoint must refuse the reconcile"),
        );
        let (reason, message) = degraded_reason(&err);
        assert_eq!(reason, "SchemelessS3Endpoint");

        let status = build_degraded_status(
            Some(7),
            &reason,
            &message,
            PersistedStatus::default(),
            Vec::new(),
        );
        let degraded = find(&status.conditions, "Degraded");
        assert_eq!(degraded.status, "True");
        assert_eq!(degraded.reason, "SchemelessS3Endpoint");
        for needle in ["spec.storage.s3.endpoint", "rustfs:9000", "https://"] {
            assert!(
                degraded.message.contains(needle),
                "the Degraded condition must name {needle}, got: {}",
                degraded.message
            );
        }
        // The same reason lands on `Available=False`, which is the condition a
        // rollout gate watches.
        let available = find(&status.conditions, "Available");
        assert_eq!(available.status, "False");
        assert_eq!(available.reason, "SchemelessS3Endpoint");

        // A plaintext non-loopback endpoint keeps its own, different reason, so
        // the two misconfigurations are never reported as one.
        spec.storage.test_s3_mut().endpoint = Some("http://rustfs:9000".to_string());
        let (plaintext_reason, _) = degraded_reason(&Error::Render(
            s3_allow_http(&spec).expect_err("plaintext to a non-loopback host must refuse"),
        ));
        assert_eq!(plaintext_reason, "PlaintextS3Endpoint");
    }

    /// Issue #5810: a refused `spec.adminListener.port` reaches the
    /// RavelCluster as `Degraded=True` and `Available=False` with its own
    /// reason and a message naming the field, the port and what uses it.
    #[test]
    fn a_reserved_admin_listener_port_degrades_the_cluster_with_its_own_reason() {
        let mut spec = spec_with_affinity(None);
        spec.admin_listener = Some(crate::crd::AdminListenerSpec { port: 4319 });
        let err = Error::Render(
            validate_admin_listener(&spec).expect_err("the fragment port must refuse"),
        );
        let (reason, message) = degraded_reason(&err);
        let status = build_degraded_status(
            Some(7),
            &reason,
            &message,
            PersistedStatus::default(),
            Vec::new(),
        );
        for (condition, value) in [("Degraded", "True"), ("Available", "False")] {
            let condition = find(&status.conditions, condition);
            assert_eq!(condition.status, value);
            assert_eq!(condition.reason, "AdminListenerPortInvalid");
        }
        let degraded = find(&status.conditions, "Degraded");
        for needle in ["spec.adminListener.port 4319", "fragment listener"] {
            assert!(
                degraded.message.contains(needle),
                "the condition must name {needle}, got: {}",
                degraded.message
            );
        }
    }

    /// Issue #1707 finding 1: the operator's OWN S3 client -- the one holding
    /// the cluster's credentials for `sys/auth` and the `shardOverrides`
    /// reshard -- decided `allow_http` from endpoint PRESENCE, so a cluster
    /// with an `https://` endpoint still permitted a downgrade and a plaintext
    /// one was accepted silently while the server pods it renders refuse it.
    /// It now shares [`ravel_object_store::s3::resolve_s3_allow_http`] with
    /// those pods and honours `spec.storage.s3.allowHttp`.
    #[test]
    fn build_auth_store_refuses_a_plaintext_endpoint_without_allow_http() {
        let config_for = |endpoint: Option<&str>, allow_http: bool| {
            let mut spec = spec_with_affinity(None);
            spec.storage.test_s3_mut().endpoint = endpoint.map(str::to_string);
            spec.storage.test_s3_mut().allow_http = allow_http;
            auth_store_config(&spec, "key".to_string(), "secret".to_string())
        };

        let err = config_for(Some("http://rustfs:9000"), false)
            .expect_err("the operator's own client must refuse the shape its pods refuse");
        assert!(
            matches!(
                err,
                Error::Render(RenderError::PlaintextS3Endpoint { ref endpoint })
                    if endpoint == "http://rustfs:9000"
            ),
            "expected a typed plaintext-endpoint refusal, got: {err:?}"
        );

        // `https://` never permits the downgrade, whatever the field says: a
        // redirect or a misconfigured proxy would otherwise silently drop to
        // plaintext with the cluster's credentials on the wire.
        for allow_http in [false, true] {
            let config = config_for(Some("https://s3.example.com"), allow_http)
                .expect("an https endpoint is always accepted");
            assert!(
                !config.allow_http,
                "https must never set allow_http (allowHttp: {allow_http})"
            );
        }
        // Real AWS S3 sets no endpoint at all.
        assert!(
            !config_for(None, false)
                .expect("no endpoint is accepted")
                .allow_http
        );
        // The deliberate opt-in, and loopback, are the two plaintext cases.
        assert!(
            config_for(Some("http://rustfs:9000"), true)
                .expect("allowHttp true accepts plaintext")
                .allow_http
        );
        assert!(
            config_for(Some("http://localhost:9000"), false)
                .expect("loopback plaintext is accepted unflagged")
                .allow_http
        );
    }

    /// The operator's own S3 client attaches the checksum the server pods do:
    /// CRC64-NVME and the checksum-mode header by default (the library
    /// default is `Off`, so a build that ignored the spec fails the first
    /// assertion), and each spec field passed through.
    #[test]
    fn auth_store_http_config_follows_the_spec_checksum_fields() {
        use crate::crd::S3UploadIntegrity;
        use ravel_object_store::s3::UploadIntegrity;

        let mut spec = spec_with_affinity(None);
        let http = auth_store_http_config(spec.storage.test_s3());
        assert_eq!(http.upload_integrity, UploadIntegrity::Crc64Nvme);
        assert!(http.request_stored_checksum);

        spec.storage.test_s3_mut().upload_integrity = S3UploadIntegrity::Off;
        spec.storage.test_s3_mut().request_stored_checksum = false;
        let http = auth_store_http_config(spec.storage.test_s3());
        assert_eq!(http.upload_integrity, UploadIntegrity::Off);
        assert!(!http.request_stored_checksum);

        spec.storage.test_s3_mut().upload_integrity = S3UploadIntegrity::Sha256;
        assert_eq!(
            auth_store_http_config(spec.storage.test_s3()).upload_integrity,
            UploadIntegrity::Sha256
        );
    }

    /// A minimal spec whose only interesting field is `gateway.ingestAffinity`.
    fn spec_with_affinity(affinity: Option<IngestAffinitySpec>) -> RavelClusterSpec {
        RavelClusterSpec {
            image: "registry.example/ravel:v1".to_string(),
            image_pull_policy: None,
            shards: 4,
            storage: StorageSpec {
                s3: Some(S3Spec {
                    bucket: "ravel-data".to_string(),
                    region: "eu-west-1".to_string(),
                    endpoint: None,
                    allow_http: false,
                    upload_integrity: Default::default(),
                    request_stored_checksum: true,
                    auth: Default::default(),
                    credentials_secret_ref: Some(LocalSecretRef {
                        name: "ravel-s3".to_string(),
                    }),
                }),
                azure: None,
            },
            tenant_tokens_secret_ref: None,
            deployment_key_secret_ref: None,
            audit_token_key_secret_ref: None,
            gateway: GatewaySpec {
                ingest_affinity: affinity,
                ..GatewaySpec::default()
            },
            query: QuerySpec::default(),
            maintain: MaintainSpec {
                key_secret_ref: Some(LocalSecretRef {
                    name: "maintain-keys".to_string(),
                }),
                ..MaintainSpec::default()
            },
            probes: ProbesSpec::default(),
            gc: None,
            retention: None,
            shard_overrides: None,
            no_declared_stat_aggregates: false,
            admin_listener: None,
        }
    }

    /// `spec_with_affinity(None)` moved onto `storage.azure`.
    fn azure_spec() -> RavelClusterSpec {
        let mut spec = spec_with_affinity(None);
        spec.storage = StorageSpec {
            s3: None,
            azure: Some(AzureSpec {
                account: "ravelacct".to_string(),
                container: "ravel-data".to_string(),
                client_id: "00000000-0000-0000-0000-000000000001".to_string(),
                role_client_ids: None,
            }),
        };
        spec
    }

    /// Condition `type`s in order, which is what the assertions below are
    /// really about: a condition present at all, and no other one dropped.
    fn condition_types(conditions: &[Condition]) -> Vec<&str> {
        conditions.iter().map(|c| c.r#type.as_str()).collect()
    }

    fn find<'a>(conditions: &'a [Condition], condition_type: &str) -> &'a Condition {
        conditions
            .iter()
            .find(|c| c.r#type == condition_type)
            .expect("condition present")
    }

    /// Every backtick-quoted, PascalCase-looking identifier in a crd.rs doc
    /// comment, paired with whether the doc names it as NOT emitted (the
    /// convention `crd.rs`'s `status.conditions` description uses: "the
    /// operator emits no `Progressing` condition", where the token is
    /// immediately preceded by the word "no"). Used to check the description
    /// against [`CONDITION_TYPES`] without grepping crd.rs's source text
    /// directly: this reads the same generated schema `--print-crd` does.
    fn backtick_tokens_with_negation(description: &str) -> Vec<(String, bool)> {
        let mut tokens = Vec::new();
        let mut rest = description;
        while let Some(start) = rest.find('`') {
            let after_start = &rest[start + 1..];
            let Some(end) = after_start.find('`') else {
                break;
            };
            let token = &after_start[..end];
            if token.len() > 1
                && token.starts_with(|c: char| c.is_ascii_uppercase())
                && token.chars().all(|c| c.is_ascii_alphanumeric())
            {
                let negated = rest[..start].split_whitespace().last() == Some("no");
                tokens.push((token.to_string(), negated));
            }
            rest = &after_start[end + 1..];
        }
        tokens
    }

    /// Pins the `status.conditions` description in the generated CRD
    /// (deploy/k8s/operator/crd.yaml) to [`CONDITION_TYPES`] (issue #3140):
    /// the list went stale once already (PR #3136 found it still naming a
    /// `Progressing` condition the operator never sets), and nothing
    /// previously tied the prose to the emitters. Reads the description
    /// through [`crate::crd::ravel_cluster_crd`], the exact function
    /// `main`'s `--print-crd` calls, rather than grepping crd.rs's source,
    /// so this checks what actually ships.
    ///
    /// Fails two ways, matching the two ways the list can go stale again: a
    /// condition type production code emits (added to `CONDITION_TYPES`)
    /// that the doc does not positively name, and a condition type the doc
    /// positively names that is not in `CONDITION_TYPES` (a reintroduced
    /// `Progressing` would be exactly this).
    #[test]
    fn crd_status_conditions_doc_matches_emitted_condition_types() {
        let crd = crate::crd::ravel_cluster_crd();
        let version = &crd.spec.versions[0];
        let root = version
            .schema
            .as_ref()
            .expect("schema")
            .open_api_v3_schema
            .as_ref()
            .expect("root schema");
        let description = root
            .properties
            .as_ref()
            .expect("root props")
            .get("status")
            .expect("status prop")
            .properties
            .as_ref()
            .expect("status props")
            .get("conditions")
            .expect("conditions prop")
            .description
            .as_ref()
            .expect("conditions description");

        let tokens = backtick_tokens_with_negation(description);

        for condition_type in CONDITION_TYPES {
            assert!(
                tokens
                    .iter()
                    .any(|(token, negated)| token == condition_type && !negated),
                "status.conditions description must positively name `{condition_type}`: {description}"
            );
        }

        for (token, negated) in &tokens {
            if *negated {
                continue;
            }
            assert!(
                CONDITION_TYPES.contains(&token.as_str()),
                "status.conditions description names `{token}`, which is not an \
                 operator-emitted condition type (CONDITION_TYPES): {description}"
            );
        }
    }

    /// Every type in [`CONDITION_TYPES`] is actually produced by some
    /// production code path (issue #3140), each through the builder named in
    /// the comment beside it. `reconcile`'s own call sites need a live
    /// apiserver, so each builder is driven directly with the spec or input
    /// that triggers it, the same way the single-condition tests elsewhere
    /// in this module do.
    #[tokio::test]
    async fn every_condition_type_is_reachable_from_some_builder() {
        let mut produced: Vec<&str> = Vec::new();

        // Available: build_status's replica-ready success path.
        let available_status = build_status(
            Some(1),
            Some(2),
            Some(2),
            None,
            None,
            PersistedStatus::default(),
            Vec::new(),
        );
        assert_eq!(
            find(&available_status.conditions, CONDITION_TYPE_AVAILABLE).status,
            "True"
        );
        produced.push(CONDITION_TYPE_AVAILABLE);

        // Degraded: build_degraded_status's failure path.
        let degraded_status = build_degraded_status(
            Some(1),
            "ReconcileError",
            "boom",
            PersistedStatus::default(),
            Vec::new(),
        );
        assert_eq!(
            find(&degraded_status.conditions, CONDITION_TYPE_DEGRADED).status,
            "True"
        );
        produced.push(CONDITION_TYPE_DEGRADED);

        // StoreQualified: hold_for_qualification, the gate recorder
        // `reconcile_inner` calls before the qualify-Job mutation.
        let mut carried: Option<Condition> = None;
        let mut extra = Vec::new();
        hold_for_qualification(
            Some(1),
            STORE_QUALIFIED_PENDING_REASON,
            STORE_QUALIFYING_MESSAGE,
            &mut carried,
            &mut extra,
            async { Ok(()) },
        )
        .await
        .expect("the no-op job action succeeds");
        assert_eq!(
            carried.as_ref().expect("recorded").r#type,
            CONDITION_TYPE_STORE_QUALIFIED
        );
        produced.push(CONDITION_TYPE_STORE_QUALIFIED);

        // IngestAffinityBackendDeprecated: spec_conditions on a spec still
        // using the retired ingress-nginx backend.
        let legacy_spec = spec_with_affinity(Some(IngestAffinitySpec::default()));
        let legacy_extra = spec_conditions(&legacy_spec, Some(1));
        assert_eq!(
            condition_types(&legacy_extra),
            vec![
                CONDITION_TYPE_INGEST_AFFINITY_BACKEND_DEPRECATED,
                CONDITION_TYPE_INGEST_MODE_CHOSEN
            ]
        );
        produced.push(CONDITION_TYPE_INGEST_AFFINITY_BACKEND_DEPRECATED);

        // HealthProbeOnMainHttpPort: spec_conditions on a spec with the
        // dedicated health port turned off.
        let mut no_dedicated_port_spec = spec_with_affinity(None);
        no_dedicated_port_spec.probes.dedicated_health_port = false;
        let probe_extra = spec_conditions(&no_dedicated_port_spec, Some(1));
        assert_eq!(
            condition_types(&probe_extra),
            vec![
                CONDITION_TYPE_HEALTH_PROBE_ON_MAIN_HTTP_PORT,
                CONDITION_TYPE_INGEST_MODE_CHOSEN
            ]
        );
        produced.push(CONDITION_TYPE_HEALTH_PROBE_ON_MAIN_HTTP_PORT);

        // KubernetesVersionUnsupported: kubernetes_version_condition on an
        // apiserver below MIN_KUBERNETES_MINOR_VERSION.
        let below_floor = version_info("29", "v1.29.5");
        let version_cond = kubernetes_version_condition(&below_floor, Some(1))
            .expect("a below-floor apiserver version produces the condition");
        assert_eq!(
            version_cond.r#type,
            CONDITION_TYPE_KUBERNETES_VERSION_UNSUPPORTED
        );
        produced.push(CONDITION_TYPE_KUBERNETES_VERSION_UNSUPPORTED);

        // BucketProtectionVerified: spec_conditions on a storage.azure spec.
        let azure_extra = spec_conditions(&azure_spec(), Some(1));
        assert_eq!(
            condition_types(&azure_extra),
            vec![
                CONDITION_TYPE_BUCKET_PROTECTION_VERIFIED,
                CONDITION_TYPE_INGEST_MODE_CHOSEN
            ]
        );
        produced.push(CONDITION_TYPE_BUCKET_PROTECTION_VERIFIED);

        // IngestModeChosen: spec_conditions on a spec that triggers no other
        // spec-derived condition.
        let plain_extra = spec_conditions(&spec_with_affinity(None), Some(1));
        assert_eq!(
            condition_types(&plain_extra),
            vec![CONDITION_TYPE_INGEST_MODE_CHOSEN]
        );
        produced.push(CONDITION_TYPE_INGEST_MODE_CHOSEN);

        // AutoscalingWithheld: spec_conditions on a Managed gateway whose
        // pods carry no CPU request.
        let mut withheld_spec = spec_with_affinity(None);
        withheld_spec.gateway.resources = Some(ResourceRequirementsSpec::default());
        withheld_spec.gateway.autoscaling = Some(AutoscalingSpec {
            mode: AutoscalingMode::Managed,
            min_replicas: 2,
            max_replicas: 4,
            target_cpu_utilization_percentage: Some(70),
            scale_down_stabilization_seconds: None,
        });
        let withheld_extra = spec_conditions(&withheld_spec, Some(1));
        assert_eq!(
            condition_types(&withheld_extra),
            vec![
                CONDITION_TYPE_AUTOSCALING_WITHHELD,
                CONDITION_TYPE_INGEST_MODE_CHOSEN
            ]
        );
        produced.push(CONDITION_TYPE_AUTOSCALING_WITHHELD);

        // AutoscalingDegraded: apply_pass_autoscaling_conditions with an
        // owned HPA reporting it cannot scale.
        let mut degraded_state = AutoscalingState::default();
        degraded_state.set_hpa_report(crate::autoscaling::HpaReport {
            replicas: Vec::new(),
            degraded: Some("gateway: ScalingActive=False".to_string()),
        });
        let mut autoscaling_conditions = Vec::new();
        apply_pass_autoscaling_conditions(
            &mut autoscaling_conditions,
            &spec_with_affinity(None),
            &degraded_state,
            Some(1),
        );
        assert_eq!(
            condition_types(&autoscaling_conditions),
            vec![CONDITION_TYPE_AUTOSCALING_DEGRADED]
        );
        produced.push(CONDITION_TYPE_AUTOSCALING_DEGRADED);

        let mut produced_sorted = produced.clone();
        produced_sorted.sort_unstable();
        let mut expected_sorted = CONDITION_TYPES.to_vec();
        expected_sorted.sort_unstable();
        assert_eq!(
            produced_sorted, expected_sorted,
            "every entry in CONDITION_TYPES must be demonstrated reachable here: got {produced:?}"
        );
    }

    /// An Azure cluster reports BucketProtectionVerified=False with reason
    /// NotImplementedForAzure on both status writers; an S3 cluster reports
    /// no such condition at all.
    #[test]
    fn bucket_protection_verified_is_false_on_azure_and_absent_on_s3() {
        let azure = spec_conditions(&azure_spec(), Some(3));
        let cond = find(&azure, CONDITION_TYPE_BUCKET_PROTECTION_VERIFIED);
        assert_eq!(cond.status, "False");
        assert_eq!(cond.reason, "NotImplementedForAzure");
        assert_eq!(cond.observed_generation, Some(3));
        assert!(cond.message.contains("lifecycle rule"), "{}", cond.message);
        assert!(
            cond.message.contains("bounded retention"),
            "{}",
            cond.message
        );
        assert!(
            !cond
                .message
                .contains("soft delete and an immutability policy"),
            "{}",
            cond.message
        );
        assert!(
            cond.message.contains("only where it does not refuse"),
            "{}",
            cond.message
        );

        let success = build_status(
            Some(3),
            Some(1),
            Some(1),
            None,
            None,
            PersistedStatus::default(),
            azure.clone(),
        );
        assert_eq!(
            find(
                &success.conditions,
                CONDITION_TYPE_BUCKET_PROTECTION_VERIFIED
            )
            .status,
            "False"
        );
        let degraded = build_degraded_status(
            Some(3),
            "ReconcileError",
            "boom",
            PersistedStatus::default(),
            azure,
        );
        assert_eq!(
            find(
                &degraded.conditions,
                CONDITION_TYPE_BUCKET_PROTECTION_VERIFIED
            )
            .status,
            "False"
        );

        let s3 = spec_conditions(&spec_with_affinity(None), Some(3));
        assert!(
            !condition_types(&s3).contains(&CONDITION_TYPE_BUCKET_PROTECTION_VERIFIED),
            "an S3 cluster carries no BucketProtectionVerified condition: {s3:?}"
        );
    }

    /// The legacy-backend deprecation condition rides alongside `Available` on
    /// the success path and alongside both `Degraded` and `Available` on the
    /// failure path. Both status writers PATCH the whole `conditions` array, so
    /// the failure-path assertion is the one that catches a regression where
    /// only the success path learned about the new condition.
    #[test]
    fn legacy_backend_condition_appears_without_dropping_available_or_degraded() {
        let spec = spec_with_affinity(Some(IngestAffinitySpec::default()));
        let extra = spec_conditions(&spec, Some(7));
        assert_eq!(
            condition_types(&extra),
            vec!["IngestAffinityBackendDeprecated", "IngestModeChosen"]
        );

        let ok = build_status(
            Some(7),
            Some(3),
            Some(2),
            Some(1),
            None,
            PersistedStatus::default(),
            extra.clone(),
        );
        assert_eq!(
            condition_types(&ok.conditions),
            vec![
                "Available",
                "IngestAffinityBackendDeprecated",
                "IngestModeChosen"
            ]
        );
        assert_eq!(find(&ok.conditions, "Available").status, "True");

        let deprecated = find(&ok.conditions, "IngestAffinityBackendDeprecated");
        assert_eq!(deprecated.status, "True");
        assert_eq!(deprecated.reason, "IngressNginxRetired");
        assert_eq!(deprecated.observed_generation, Some(7));
        assert!(
            deprecated.message.contains("backend: ravelNative"),
            "message names the migration target: {}",
            deprecated.message
        );

        let degraded = build_degraded_status(
            Some(7),
            "SecretNotFound",
            "no such Secret",
            PersistedStatus::default(),
            extra,
        );
        assert_eq!(
            condition_types(&degraded.conditions),
            vec![
                "Degraded",
                "Available",
                "IngestAffinityBackendDeprecated",
                "IngestModeChosen"
            ]
        );
        assert_eq!(find(&degraded.conditions, "Degraded").status, "True");
        assert_eq!(find(&degraded.conditions, "Available").status, "False");
    }

    /// An existing CR, whose serialized spec predates the `backend` field
    /// entirely, still gets the deprecation condition: the field defaults to
    /// `ingressNginx`, which is exactly the backend that CR is running.
    #[test]
    fn legacy_backend_condition_appears_for_a_cr_that_never_set_backend() {
        let affinity: IngestAffinitySpec = serde_json::from_value(serde_json::json!({
            "ingressClassName": "nginx",
            "hosts": ["ingest.example.com"],
        }))
        .expect("legacy ingestAffinity JSON deserializes");
        assert_eq!(affinity.backend, AffinityBackend::IngressNginx);

        let spec = spec_with_affinity(Some(affinity));
        assert_eq!(
            condition_types(&spec_conditions(&spec, Some(1))),
            vec!["IngestAffinityBackendDeprecated", "IngestModeChosen"]
        );
    }

    /// No deprecation condition when there is no legacy backend in play, and
    /// the rest of the status is unchanged in each case: `Available` on
    /// success, `Degraded` + `Available` on failure, each with the
    /// `IngestModeChosen` every cluster carries.
    #[test]
    fn no_legacy_backend_condition_when_affinity_is_native_disabled_or_absent() {
        let native = spec_with_affinity(Some(IngestAffinitySpec {
            backend: AffinityBackend::RavelNative,
            ..IngestAffinitySpec::default()
        }));
        let disabled = spec_with_affinity(Some(IngestAffinitySpec {
            enabled: false,
            ..IngestAffinitySpec::default()
        }));
        let disabled_native = spec_with_affinity(Some(IngestAffinitySpec {
            enabled: false,
            backend: AffinityBackend::RavelNative,
            ..IngestAffinitySpec::default()
        }));
        let absent = spec_with_affinity(None);

        for spec in [&native, &disabled, &disabled_native, &absent] {
            let extra = spec_conditions(spec, Some(2));
            assert_eq!(condition_types(&extra), vec!["IngestModeChosen"]);
            let ok = build_status(
                Some(2),
                Some(1),
                Some(1),
                None,
                None,
                PersistedStatus::default(),
                extra.clone(),
            );
            assert_eq!(
                condition_types(&ok.conditions),
                vec!["Available", "IngestModeChosen"]
            );
            let degraded = build_degraded_status(
                Some(2),
                "ReconcileError",
                "boom",
                PersistedStatus::default(),
                extra,
            );
            assert_eq!(
                condition_types(&degraded.conditions),
                vec!["Degraded", "Available", "IngestModeChosen"]
            );
        }
    }

    /// A `k8s_openapi` version `Info` value with only the fields
    /// [`kubernetes_minor_version`]/[`kubernetes_version_condition`] read.
    fn version_info(minor: &str, git_version: &str) -> Info {
        Info {
            major: "1".to_string(),
            minor: minor.to_string(),
            git_version: git_version.to_string(),
            ..Default::default()
        }
    }

    /// Table-driven over apiserver `Info` shapes (issue #1714). The third
    /// column is the value [`kubernetes_minor_version`] itself must parse out
    /// of the row, asserted independently of whether a condition follows;
    /// whether the condition fires is then derived from that parsed value
    /// against [`MIN_KUBERNETES_MINOR_VERSION`], so the two checks cannot
    /// silently agree on the wrong thing. This catches a mutant a
    /// condition-only table missed: replacing
    /// [`kubernetes_minor_version`]'s body with a bare
    /// `info.minor.parse::<u32>().ok()` (dropping the `git_version`
    /// fallback) still produces no condition for `"30+"` -- `"30+".parse()`
    /// fails on the trailing `+`, so the mutant fails open exactly where the
    /// real parser reports `Some(30)` -- but the parsed-value assertion below
    /// catches the mismatch directly. The `("", "v1.28.9")` row exercises the
    /// `v`-prefixed fallback path: `minor` alone is unparsable, only
    /// `git_version` recovers `28`, and that recovered value is still below
    /// the floor. The `("", "1.31.6")` row exercises the same fallback
    /// without the `v` prefix that managed control planes sometimes omit.
    #[test]
    fn apiserver_below_the_kubernetes_floor_sets_the_unsupported_condition() {
        // The floor is pinned as a literal here so the table's derived
        // expectations cannot drift with the constant: raising it would
        // otherwise turn the at-floor row into an expected condition and
        // pass.
        assert_eq!(MIN_KUBERNETES_MINOR_VERSION, 30);
        let cases: &[(&str, &str, Option<u32>)] = &[
            ("29", "v1.29.5", Some(29)),
            ("30", "v1.30.0", Some(30)),
            // No usable git_version: only the leading-digits parse of "30+"
            // can produce 30, so a bare integer parse fails this row.
            ("30+", "unknown", Some(30)),
            ("33", "v1.33.1", Some(33)),
            ("unknown", "unknown", None),
            ("", "v1.28.9", Some(28)),
            ("", "1.31.6", Some(31)),
            // Empty `git_version`: `minor` alone is enough to parse and to
            // detect below-floor, but the condition message must fall back
            // to a placeholder rather than rendering a doubled space where
            // `git_version` would have gone.
            ("29", "", Some(29)),
        ];

        for (minor, git_version, expect_detected_minor) in cases {
            let info = version_info(minor, git_version);
            assert_eq!(
                kubernetes_minor_version(&info),
                *expect_detected_minor,
                "minor {minor:?} ({git_version}) should parse to {expect_detected_minor:?}"
            );

            let result = kubernetes_version_condition(&info, Some(3));
            let expect_condition =
                matches!(expect_detected_minor, Some(m) if *m < MIN_KUBERNETES_MINOR_VERSION);
            if expect_condition {
                let detected = expect_detected_minor.expect("condition implies a parsed minor");
                let cond = result.unwrap_or_else(|| {
                    panic!("minor {minor:?} ({git_version}) should be below the floor")
                });
                assert_eq!(cond.r#type, "KubernetesVersionUnsupported");
                assert_eq!(cond.status, "True");
                assert_eq!(cond.observed_generation, Some(3));
                assert!(
                    cond.message
                        .contains(&format!("1.{MIN_KUBERNETES_MINOR_VERSION}")),
                    "message names the floor: {}",
                    cond.message
                );
                assert!(
                    cond.message.contains(&format!("(minor {detected})")),
                    "message names the parsed minor, not just a substring \
                     `git_version` also happens to contain: {}",
                    cond.message
                );
                assert!(
                    !cond.message.contains("  "),
                    "message must never render a doubled space for an \
                     empty git_version: {}",
                    cond.message
                );
            } else {
                assert!(
                    result.is_none(),
                    "minor {minor:?} ({git_version}) should not set a condition, got {result:?}"
                );
            }
        }
    }

    /// The version condition rides `extra_conditions` beside a `Degraded`
    /// entry from the same pass (not instead of it): a version warning must
    /// never displace a real bootstrap or qualification degradation the way
    /// reusing the `Degraded` type would.
    #[test]
    fn kubernetes_version_condition_survives_alongside_degraded() {
        let info = version_info("29", "v1.29.5");
        let mut extra = spec_conditions(&spec_with_affinity(None), Some(5));
        extra.extend(kubernetes_version_condition(&info, Some(5)));

        let degraded = build_degraded_status(
            Some(5),
            "SecretNotFound",
            "no such Secret",
            PersistedStatus::default(),
            extra,
        );
        assert_eq!(
            condition_types(&degraded.conditions),
            vec![
                "Degraded",
                "Available",
                "IngestModeChosen",
                "KubernetesVersionUnsupported"
            ]
        );
        assert_eq!(find(&degraded.conditions, "Degraded").status, "True");
        assert_eq!(
            find(&degraded.conditions, "KubernetesVersionUnsupported").status,
            "True"
        );
    }

    /// The only call site wiring `ctx.kubernetes_version` into a
    /// `RavelCluster`'s conditions (issue #1714) is `pass_conditions`'s push
    /// of `kubernetes_version_condition` onto `spec_conditions`'s result: a
    /// below-floor `Info` must add `KubernetesVersionUnsupported`, and an
    /// at-floor `Info` must not. Demonstrated failing (no condition added
    /// either way) against a `pass_conditions` body with that push replaced
    /// by `let _ = cond;`.
    #[test]
    fn pass_conditions_adds_the_kubernetes_version_condition_only_below_the_floor() {
        let spec = spec_with_affinity(None);

        let below_floor = version_info("29", "v1.29.5");
        let below = pass_conditions(&spec, Some(5), Some(&below_floor));
        assert_eq!(
            condition_types(&below),
            vec!["IngestModeChosen", "KubernetesVersionUnsupported"]
        );
        assert_eq!(find(&below, "KubernetesVersionUnsupported").status, "True");

        let at_floor = version_info("30", "v1.30.0");
        let at = pass_conditions(&spec, Some(5), Some(&at_floor));
        assert_eq!(condition_types(&at), vec!["IngestModeChosen"]);
    }

    /// `reconcile`'s call site (issue #1714) reads `ctx.kubernetes_version()`
    /// off a real `Context`, not a bare `Option<&Info>` built by hand.
    /// `reconcile` itself cannot run under test (it needs a live apiserver),
    /// so the accessor is the pin: `reconcile` reads the field only through
    /// it, this test asserts the accessor yields the below-floor `Info` and
    /// that the same call feeds `pass_conditions` into the condition, and a
    /// regression that swapped the call site for `None` is then a visible
    /// edit of that one line rather than a silent argument swap. This builds
    /// an actual `Context` (with a real `Client`, pointed at a loopback port
    /// nothing serves; building it makes no network call and the test never
    /// awaits an RPC on it) holding a below-floor `Info`. Demonstrated failing
    /// with the accessor body replaced by `None`.
    #[tokio::test]
    async fn context_kubernetes_version_reaches_pass_conditions_below_the_floor() {
        // Building a rustls-tls `Client` needs a process-level crypto
        // provider installed; `main` does this (see main.rs), but nothing
        // does it for `cargo test`. Harmless to call more than once: a
        // provider already installed by an earlier test in this binary makes
        // `install_default` return `Err`, which is exactly why it is
        // ignored rather than unwrapped. `Client::try_from` also builds a
        // tower `Buffer` service that needs a live Tokio reactor, hence
        // `#[tokio::test]` rather than a plain `#[test]`.
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = Client::try_from(Config::new(
            "http://127.0.0.1:1".parse().expect("valid loopback URI"),
        ))
        .expect("Client builds from a bare Config without contacting anything");
        let ctx = Context {
            client,
            kubernetes_version: Some(version_info("29", "v1.29.5")),
            metrics: Arc::new(ReconcileMetrics::new()),
            credentials_sidecar_image: None,
            pod_identity_credentials: OperatorCredentialCache::default(),
        };
        let spec = spec_with_affinity(None);

        let seen = ctx
            .kubernetes_version()
            .expect("the accessor yields the version the context holds");
        assert_eq!(seen.minor, "29");
        assert_eq!(kubernetes_minor_version(seen), Some(29));

        let extra = pass_conditions(&spec, Some(5), ctx.kubernetes_version());

        assert_eq!(
            condition_types(&extra),
            vec!["IngestModeChosen", "KubernetesVersionUnsupported"]
        );
        assert_eq!(find(&extra, "KubernetesVersionUnsupported").status, "True");
    }

    /// `dedicatedHealthPort: false` (explicit) sets `HealthProbeOnMainHttpPort`
    /// with the reason, and a message naming both ports from
    /// [`HTTP_PORT`]/[`HEALTH_PORT`] rather than literals typed twice, plus
    /// the two preconditions for flipping the field (a v0.19.0+ server image,
    /// a kubelet that can reach the health port).
    #[test]
    fn dedicated_health_port_false_sets_health_probe_on_main_http_port() {
        let mut spec = spec_with_affinity(None);
        spec.probes.dedicated_health_port = false;

        let extra = spec_conditions(&spec, Some(7));

        assert_eq!(
            condition_types(&extra),
            vec!["HealthProbeOnMainHttpPort", "IngestModeChosen"]
        );
        let cond = find(&extra, "HealthProbeOnMainHttpPort");
        assert_eq!(cond.status, "True");
        assert_eq!(cond.reason, "DedicatedHealthPortDisabled");
        assert_eq!(cond.observed_generation, Some(7));
        assert!(
            cond.message.contains(&HTTP_PORT.to_string())
                && cond.message.contains(&HEALTH_PORT.to_string()),
            "message names both ports: {}",
            cond.message
        );
        assert!(
            cond.message.contains("v0.19.0"),
            "message names the minimum server version precondition: {}",
            cond.message
        );
        assert!(
            cond.message.contains("kubelet can reach"),
            "message names the kubelet reachability precondition: {}",
            cond.message
        );
    }

    /// A cluster whose probes resolve to the dedicated port carries no
    /// `HealthProbeOnMainHttpPort` condition at all (absent, not status
    /// `False`), matching how `KubernetesVersionUnsupported` behaves. Two
    /// cases: `dedicatedHealthPort: true` set explicitly, and the whole
    /// `probes` block left out of the stored object entirely.
    ///
    /// The absent case is built by deserializing a minimal JSON spec with no
    /// `probes` key at all, not by constructing a `RavelClusterSpec` literal
    /// with `probes: ProbesSpec::default()` by hand: `RavelClusterSpec`'s
    /// `probes` field has no `Option` of its own
    /// (`#[serde(default)] pub probes: ProbesSpec`), so the only place an
    /// "absent" state exists is on the wire, before `serde` resolves it to a
    /// concrete `bool` via `default_dedicated_health_port`, so the test
    /// asserts that resolution first and then the condition. The
    /// explicit-`true` case fails against an implementation that emits the
    /// condition with status `"False"` instead of omitting it.
    #[test]
    fn dedicated_health_port_true_or_absent_sets_no_condition() {
        let mut explicit_true = spec_with_affinity(None);
        explicit_true.probes.dedicated_health_port = true;
        assert_eq!(
            condition_types(&spec_conditions(&explicit_true, Some(7))),
            vec!["IngestModeChosen"]
        );

        let absent_json = serde_json::json!({
            "image": "registry.example/ravel:v1",
            "shards": 4,
            "storage": {
                "s3": {
                    "bucket": "ravel-data",
                    "credentialsSecretRef": {"name": "ravel-s3"},
                },
            },
        });
        let absent: RavelClusterSpec =
            serde_json::from_value(absent_json).expect("minimal spec deserializes");
        assert!(
            absent.probes.dedicated_health_port,
            "ProbesSpec's #[serde(default)] must resolve an absent block to true"
        );
        assert_eq!(
            condition_types(&spec_conditions(&absent, Some(7))),
            vec!["IngestModeChosen"]
        );
    }

    /// The condition reaches the status the cluster actually gets on both
    /// status writers (issue #3112): `pass_conditions`'s output flows into
    /// `build_status` on the success path and into `degraded_extra_conditions`
    /// -> `build_degraded_status` on the degraded path, exactly like
    /// `KubernetesVersionUnsupported` does above.
    #[test]
    fn health_probe_on_main_http_port_reaches_both_status_writers() {
        let mut spec = spec_with_affinity(None);
        spec.probes.dedicated_health_port = false;
        let extra = pass_conditions(&spec, Some(7), None);
        assert_eq!(
            condition_types(&extra),
            vec!["HealthProbeOnMainHttpPort", "IngestModeChosen"]
        );

        let ok = build_status(
            Some(7),
            Some(1),
            Some(1),
            Some(1),
            None,
            PersistedStatus::default(),
            extra.clone(),
        );
        assert_eq!(
            find(&ok.conditions, "HealthProbeOnMainHttpPort").status,
            "True"
        );

        let degraded_extra = degraded_extra_conditions(extra, None);
        let degraded = build_degraded_status(
            Some(7),
            "SecretNotFound",
            "no such Secret",
            PersistedStatus::default(),
            degraded_extra,
        );
        assert_eq!(
            find(&degraded.conditions, "HealthProbeOnMainHttpPort").status,
            "True"
        );
    }

    /// ADR-5479 decision 4: `IngestModeChosen` over every combination of the
    /// two mode fields. It is present in all nine, `False` only when both are
    /// unset, and its message names the field that chose the mode and the
    /// mode.
    ///
    /// FLIP: reading `defaultIngestMode` alone, or treating
    /// `requiredIngestMode: none` as unset, fails the rows where the default
    /// is unset.
    #[test]
    fn ingest_mode_chosen_covers_every_combination_of_the_two_fields() {
        use DefaultIngestMode as D;
        use RequiredIngestMode as R;
        /// The default mode, the required mode, whether the condition is
        /// `True`, and what its message must say.
        type Row<'a> = (Option<D>, Option<R>, bool, &'a [&'a str]);
        const DEFAULT_FIELD: &str = "spec.gateway.defaultIngestMode chose the mode";
        const REQUIRED_FIELD: &str = "spec.gateway.requiredIngestMode chose the mode";
        const STRICT_REQUIRED: [&str; 2] = [REQUIRED_FIELD, "strict is required"];
        let unset: &[&str] = &[
            "spec.gateway.defaultIngestMode",
            "spec.gateway.requiredIngestMode",
            "both unset",
            "buffered",
            "names no mode",
            "acknowledged from memory",
            "crash can lose it",
        ];
        let rows: [Row<'_>; 9] = [
            (None, None, false, unset),
            (
                None,
                Some(R::None),
                true,
                &[REQUIRED_FIELD, "none requires nothing", "buffered"],
            ),
            (None, Some(R::Strict), true, &STRICT_REQUIRED),
            (
                Some(D::Buffered),
                None,
                true,
                &[DEFAULT_FIELD, "buffered is the default"],
            ),
            (
                Some(D::Buffered),
                Some(R::None),
                true,
                &[DEFAULT_FIELD, "buffered is the default"],
            ),
            (Some(D::Buffered), Some(R::Strict), true, &STRICT_REQUIRED),
            (
                Some(D::Strict),
                None,
                true,
                &[DEFAULT_FIELD, "strict is the default"],
            ),
            (
                Some(D::Strict),
                Some(R::None),
                true,
                &[DEFAULT_FIELD, "strict is the default"],
            ),
            (Some(D::Strict), Some(R::Strict), true, &STRICT_REQUIRED),
        ];
        for (default, required, chosen, needles) in rows {
            let mut spec = spec_with_affinity(None);
            spec.gateway.default_ingest_mode = default;
            spec.gateway.required_ingest_mode = required;
            let conditions = spec_conditions(&spec, Some(7));
            let row = format!("default {default:?}, required {required:?}");
            assert_eq!(
                condition_types(&conditions),
                vec!["IngestModeChosen"],
                "{row}"
            );
            let cond = &conditions[0];
            assert_eq!(cond.status, if chosen { "True" } else { "False" }, "{row}");
            assert_eq!(
                cond.reason,
                if chosen {
                    "SetInSpec"
                } else {
                    "BufferedByDefault"
                },
                "{row}"
            );
            assert_eq!(cond.observed_generation, Some(7), "{row}");
            for needle in needles {
                assert!(
                    cond.message.contains(needle),
                    "{row}: the message must say {needle:?}: {}",
                    cond.message
                );
            }
        }
    }

    /// A reconcile error during a bootstrap hold must not restart the stall
    /// clock: the persisted timestamp survives the Degraded write unchanged.
    ///
    /// Also the finding-5 guard: the timestamp and the qualified-inputs hash are
    /// carried in one named [`PersistedStatus`], so a value handed in as the
    /// timestamp lands in `gcBootstrapWaitingSince` and one handed in as the hash
    /// lands in `storeQualifiedHash`. The two are deliberately distinct, non-swap
    /// values here: if the struct fields were transposed this assertion would
    /// catch it (a positional pair would not).
    #[test]
    fn degraded_status_carries_the_bootstrap_wait_timestamp() {
        let since = "2026-09-02T18:00:00Z".to_string();
        let degraded = build_degraded_status(
            Some(3),
            "SecretNotFound",
            "no such Secret",
            PersistedStatus {
                gc_bootstrap_waiting_since: Some(since.clone()),
                store_qualified_hash: Some("qhash-9".to_string()),
                ..PersistedStatus::default()
            },
            Vec::new(),
        );
        assert_eq!(
            degraded.gc_bootstrap_waiting_since.as_deref(),
            Some(since.as_str()),
            "a transient error must leave the stall clock where it was"
        );
        assert_eq!(
            degraded.store_qualified_hash.as_deref(),
            Some("qhash-9"),
            "the qualified-inputs hash lands in its own field, never swapped with the timestamp"
        );
        let cleared = build_degraded_status(
            Some(3),
            "ReconcileError",
            "boom",
            PersistedStatus::default(),
            Vec::new(),
        );
        assert_eq!(cleared.gc_bootstrap_waiting_since, None);
    }

    /// The two `sys/gc` bootstrap states the ordering produces, at the status
    /// layer: a wait that must NOT read as a failure, and a misconfiguration
    /// that must. Pure, so no cluster is needed (see the module doc).
    #[test]
    fn gc_bootstrap_hold_names_the_wait_on_available_without_degrading() {
        // Held: the request-serving tiers were not applied this pass, so they
        // report no ready replicas, and `Available=False` names the wait
        // instead of the generic not-ready-yet reason. `Degraded` is False,
        // not True: the cluster is progressing, not broken.
        let waiting = build_status(
            Some(4),
            None,
            None,
            Some(0),
            Some((
                WAITING_FOR_GC_BOOTSTRAP_REASON,
                WAITING_FOR_GC_BOOTSTRAP_MESSAGE,
            )),
            PersistedStatus::default(),
            vec![condition(
                "Degraded",
                false,
                Some(4),
                WAITING_FOR_GC_BOOTSTRAP_REASON,
                WAITING_FOR_GC_BOOTSTRAP_MESSAGE,
            )],
        );
        assert_eq!(
            condition_types(&waiting.conditions),
            vec!["Available", "Degraded"]
        );
        let available = find(&waiting.conditions, "Available");
        assert_eq!(available.status, "False");
        assert_eq!(available.reason, "WaitingForGcBootstrap");
        assert!(
            available.message.contains("sys/gc"),
            "the message names what is being waited on: {}",
            available.message
        );
        assert_eq!(find(&waiting.conditions, "Degraded").status, "False");

        // Unavailable: nothing can create the object, so this one degrades.
        let unavailable = build_status(
            Some(4),
            None,
            None,
            None,
            Some((
                GC_BOOTSTRAP_UNAVAILABLE_REASON,
                GC_BOOTSTRAP_UNAVAILABLE_MESSAGE,
            )),
            PersistedStatus::default(),
            vec![condition(
                "Degraded",
                true,
                Some(4),
                GC_BOOTSTRAP_UNAVAILABLE_REASON,
                GC_BOOTSTRAP_UNAVAILABLE_MESSAGE,
            )],
        );
        assert_eq!(
            find(&unavailable.conditions, "Available").reason,
            "GcBootstrapUnavailable"
        );
        assert_eq!(find(&unavailable.conditions, "Degraded").status, "True");

        // A named reason can only explain an unready cluster, never make a
        // ready one unavailable.
        let ready = build_status(
            Some(4),
            Some(1),
            Some(1),
            Some(1),
            Some((
                WAITING_FOR_GC_BOOTSTRAP_REASON,
                WAITING_FOR_GC_BOOTSTRAP_MESSAGE,
            )),
            PersistedStatus::default(),
            Vec::new(),
        );
        let available = find(&ready.conditions, "Available");
        assert_eq!(available.status, "True");
        assert_eq!(available.reason, "MinimumReplicasAvailable");
    }

    /// Under the Unavailable gate the operator still applies the gateway and
    /// query Deployments, so once `sys/gc` is created out of band and either
    /// tier reports a ready replica the pass records NO bootstrap condition at
    /// all: no `unavailable_reason` and no `Degraded` entry reach the status,
    /// and the cluster is simply Available. This is the state the reworked
    /// controller produces once its remedy (create `sys/gc` by hand) takes
    /// effect, where the old plan withheld the tiers and nothing ever unblocked.
    #[test]
    fn gc_bootstrap_unavailable_clears_once_the_request_serving_tiers_report_ready() {
        let running = build_status(
            Some(9),
            Some(1),
            Some(1),
            None,
            None,
            PersistedStatus::default(),
            Vec::new(),
        );
        assert_eq!(condition_types(&running.conditions), vec!["Available"]);
        let available = find(&running.conditions, "Available");
        assert_eq!(available.status, "True");
        assert_eq!(available.reason, "MinimumReplicasAvailable");
    }

    /// The durable qualified-inputs hash (issue #36) is written into the status
    /// by both builders, so the qualification gate survives the Job's TTL-GC and
    /// an operator restart. A dropped field here would silently re-run
    /// qualification on the next pass.
    #[test]
    fn status_builders_carry_the_store_qualified_hash() {
        let ok = build_status(
            Some(1),
            Some(1),
            Some(1),
            None,
            None,
            PersistedStatus {
                store_qualified_hash: Some("qhash".to_string()),
                ..PersistedStatus::default()
            },
            Vec::new(),
        );
        assert_eq!(ok.store_qualified_hash.as_deref(), Some("qhash"));

        let degraded = build_degraded_status(
            Some(1),
            "ReconcileError",
            "boom",
            PersistedStatus {
                store_qualified_hash: Some("qhash".to_string()),
                ..PersistedStatus::default()
            },
            Vec::new(),
        );
        assert_eq!(degraded.store_qualified_hash.as_deref(), Some("qhash"));
    }

    /// The stale qualify Job is deleted with FOREGROUND propagation (finding 2),
    /// so Kubernetes keeps the Job object until its owned Pod is gone rather than
    /// removing the Job while the Pod still runs the old inputs. The controller
    /// only creates the replacement once it observes the Job fully absent, so
    /// foreground propagation is what prevents a fresh Job's Pod starting
    /// alongside a live stale one.
    #[test]
    fn stale_qualify_job_deletes_with_foreground_propagation() {
        use kube::api::PropagationPolicy;
        assert_eq!(
            stale_qualify_job_delete_params().propagation_policy,
            Some(PropagationPolicy::Foreground),
            "the stale qualify Job must be deleted with foreground propagation"
        );
    }

    /// During the qualification hold on a FRESH cluster (no prior ready
    /// replicas), `Available=False` carries the qualification reason and message
    /// (finding 4), not the generic MinimumReplicasUnavailable: `Pending` with
    /// the qualifying message while the Job is created or running.
    #[test]
    fn qualification_hold_names_pending_on_available_for_a_fresh_cluster() {
        let held = build_status(
            Some(1),
            None,
            None,
            None,
            Some((STORE_QUALIFIED_PENDING_REASON, STORE_QUALIFYING_MESSAGE)),
            PersistedStatus::default(),
            vec![condition(
                "StoreQualified",
                false,
                Some(1),
                STORE_QUALIFIED_PENDING_REASON,
                STORE_QUALIFYING_MESSAGE,
            )],
        );
        let available = find(&held.conditions, "Available");
        assert_eq!(available.status, "False");
        assert_eq!(
            available.reason, STORE_QUALIFIED_PENDING_REASON,
            "Available names the qualification reason, not MinimumReplicasUnavailable"
        );
        assert_ne!(available.reason, "MinimumReplicasUnavailable");
        assert!(
            available.message.contains("ravel-cli store qualify"),
            "Available carries the qualifying message: {}",
            available.message
        );
    }

    /// A qualify Job that Failed (its `backoffLimit` exhausted, or the Job
    /// controller's `DeadlineExceeded`) surfaces its own terminal message on
    /// `Available=False` with reason `Failed` (finding 4), so an operator sees
    /// why qualification did not finish, verbatim.
    #[test]
    fn qualification_failed_names_the_job_message_on_available() {
        let message = "DeadlineExceeded: Job was active longer than specified deadline";
        let held = build_status(
            Some(2),
            None,
            None,
            None,
            Some((STORE_QUALIFIED_FAILED_REASON, message)),
            PersistedStatus::default(),
            Vec::new(),
        );
        let available = find(&held.conditions, "Available");
        assert_eq!(available.status, "False");
        assert_eq!(available.reason, STORE_QUALIFIED_FAILED_REASON);
        assert_eq!(
            available.message, message,
            "the Job's failure message reaches Available verbatim"
        );
    }

    /// A serving cluster under re-qualification stays `Available=True` (finding
    /// 4): prior ready gateway and query replicas keep it available even though
    /// the qualification hold passes an unavailable reason. A named reason can
    /// only explain an unready cluster, never make a ready one unavailable.
    #[test]
    fn serving_cluster_stays_available_during_requalification() {
        let serving = build_status(
            Some(3),
            Some(2),
            Some(2),
            Some(1),
            Some((STORE_QUALIFIED_PENDING_REASON, STORE_QUALIFYING_MESSAGE)),
            PersistedStatus::default(),
            Vec::new(),
        );
        let available = find(&serving.conditions, "Available");
        assert_eq!(available.status, "True");
        assert_eq!(available.reason, "MinimumReplicasAvailable");
    }

    /// The Failed hold message names the consecutive-failure count and the next
    /// retry instant, and carries the Job's own failure message when it had one.
    #[test]
    fn qualify_failed_message_names_count_and_next_retry() {
        let with_retry =
            qualify_failed_message(3, Some(1_700_000_000), Some("backend rejected CAS"));
        assert_eq!(
            with_retry,
            "store qualification failed after 3 consecutive attempt(s): backend rejected CAS next retry at 2023-11-14T22:13:20Z"
        );
        let no_cause = qualify_failed_message(1, Some(1_700_000_000), None);
        assert_eq!(
            no_cause,
            "store qualification failed after 1 consecutive attempt(s). next retry at 2023-11-14T22:13:20Z"
        );
        let retrying_now = qualify_failed_message(2, None, Some("still failing"));
        assert_eq!(
            retrying_now,
            "store qualification failed after 2 consecutive attempt(s): still failing retrying now"
        );
    }

    /// The degraded error path persists the FRESH qualified-input hash when the
    /// pass reached Proceed before a later step failed (finding 2), exact value,
    /// so a successful qualification is not discarded and re-run once the Job's
    /// TTL collects it. When the pass failed before the gate (`proceed_hash`
    /// None), the last-persisted value is carried through unchanged.
    #[test]
    fn degraded_status_keeps_the_fresh_hash_after_a_post_proceed_failure() {
        // Reached Proceed, then a later apply failed: the fresh hash wins.
        assert_eq!(
            degraded_store_qualified_hash(Some("fresh".to_string()), Some("old".to_string())),
            Some("fresh".to_string())
        );
        // Failed before the gate: the old persisted hash is kept unchanged.
        assert_eq!(
            degraded_store_qualified_hash(None, Some("old".to_string())),
            Some("old".to_string())
        );
        // Never qualified and nothing persisted: None.
        assert_eq!(degraded_store_qualified_hash(None, None), None);
    }

    /// The degraded error path carries whichever StoreQualified condition the
    /// gate computed (finding 1), exact condition. reconcile_inner pushes it onto
    /// its cloned copy, which never reaches this writer, and the writer PATCHes
    /// the whole conditions array; so without carrying it out the degraded object
    /// drops StoreQualified entirely and a stage-one wait keyed on it burns its
    /// full bound. When the pass failed before the gate built its condition
    /// (`store_qualified` None), the base conditions pass through untouched.
    #[test]
    fn degraded_status_keeps_store_qualified_after_a_post_proceed_failure() {
        let base = vec![condition(
            "IngestAffinityBackendDeprecated",
            true,
            Some(7),
            "Accepted",
            "spec accepted",
        )];

        // Reached Proceed, then a later apply failed: StoreQualified=True is
        // carried with the exact success reason and message, generation carried.
        let carried_true = condition(
            "StoreQualified",
            true,
            Some(7),
            STORE_QUALIFIED_SUCCEEDED_REASON,
            STORE_QUALIFIED_MESSAGE,
        );
        let after = degraded_extra_conditions(base.clone(), Some(carried_true));
        let store_qualified = after
            .iter()
            .find(|c| c.r#type == "StoreQualified")
            .expect("StoreQualified carried onto the degraded write after Proceed");
        assert_eq!(store_qualified.status, "True");
        assert_eq!(store_qualified.reason, STORE_QUALIFIED_SUCCEEDED_REASON);
        assert_eq!(store_qualified.message, STORE_QUALIFIED_MESSAGE);
        assert_eq!(store_qualified.observed_generation, Some(7));
        // The base conditions are preserved, not replaced.
        assert!(
            after
                .iter()
                .any(|c| c.r#type == "IngestAffinityBackendDeprecated")
        );

        // Failed before the gate built its condition: base passes through,
        // StoreQualified absent.
        let untouched = degraded_extra_conditions(base.clone(), None);
        assert!(!untouched.iter().any(|c| c.r#type == "StoreQualified"));
        assert_eq!(untouched.len(), base.len());
    }

    /// A pass that computes StoreQualified=False at the gate (a Pending/Failed
    /// hold) and then fails its status write lands that exact False condition on
    /// the degraded status, not a reconstructed True and not a missing condition
    /// (finding 1). The gate carries the condition it built, reason and message
    /// included, out to the degraded writer; dropping the carried condition (the
    /// flip: pass None) leaves StoreQualified absent and a Failed hold reads as an
    /// unexplained Degraded instead.
    #[test]
    fn degraded_status_keeps_a_false_store_qualified_from_the_gate() {
        let base = vec![condition(
            "IngestAffinityBackendDeprecated",
            true,
            Some(7),
            "Accepted",
            "spec accepted",
        )];

        // The exact Failed-hold condition reconcile_inner's not-qualified arm
        // builds: StoreQualified=False with the Failed reason and the retry
        // message qualify_failed_message renders.
        let message = qualify_failed_message(3, None, Some("backend rejected CAS"));
        let carried_false = condition(
            "StoreQualified",
            false,
            Some(7),
            STORE_QUALIFIED_FAILED_REASON,
            &message,
        );

        let after = degraded_extra_conditions(base.clone(), Some(carried_false));
        let store_qualified = after
            .iter()
            .find(|c| c.r#type == "StoreQualified")
            .expect("the gate's StoreQualified=False is carried onto the degraded write");
        assert_eq!(store_qualified.status, "False");
        assert_eq!(store_qualified.reason, STORE_QUALIFIED_FAILED_REASON);
        assert_eq!(store_qualified.message, message);
        assert_eq!(store_qualified.observed_generation, Some(7));
        assert!(
            after
                .iter()
                .any(|c| c.r#type == "IngestAffinityBackendDeprecated")
        );

        // Flip: dropping the carried condition leaves StoreQualified absent.
        let dropped = degraded_extra_conditions(base.clone(), None);
        assert!(!dropped.iter().any(|c| c.r#type == "StoreQualified"));
    }

    /// The not-qualified path records the gate's condition BEFORE it mutates the
    /// qualify Job, so a failed apply or foreground delete still reaches the
    /// degraded writer with StoreQualified=False and the gate's exact reason
    /// rather than a None channel. `hold_for_qualification` is the function
    /// `reconcile_inner` calls with the real `apply` / `delete_stale_qualify_job`
    /// future; this passes one that fails the way those calls fail, since the
    /// crate mocks no `kube::Client`. Move the recording after `job_action.await`
    /// and the carried condition is None and the assertions below fail.
    #[tokio::test]
    async fn a_failed_qualify_job_mutation_still_carries_the_gate_condition() {
        let mut carried: Option<Condition> = None;
        let mut extra = vec![condition(
            "IngestAffinityBackendDeprecated",
            true,
            Some(11),
            "Accepted",
            "spec accepted",
        )];
        // A Failed hold's exact reason and message: two consecutive failures with
        // a next-retry instant, the state the gate holds when it deletes a Failed
        // Job to recreate it.
        let message = qualify_failed_message(2, Some(1_700_000_000), Some("probe failed"));

        let err = hold_for_qualification(
            Some(11),
            STORE_QUALIFIED_FAILED_REASON,
            &message,
            &mut carried,
            &mut extra,
            async {
                Err(Error::SecretNotFound {
                    name: "ravel-s3".to_string(),
                    reason: "the qualify Job mutation failed".to_string(),
                })
            },
        )
        .await
        .expect_err("the injected Job-mutation failure propagates to the caller");
        assert!(matches!(err, Error::SecretNotFound { .. }));

        let store_qualified = carried
            .as_ref()
            .expect("the gate's condition is recorded before the fallible Job mutation");
        assert_eq!(store_qualified.r#type, "StoreQualified");
        assert_eq!(store_qualified.status, "False");
        assert_eq!(store_qualified.reason, STORE_QUALIFIED_FAILED_REASON);
        assert_eq!(store_qualified.message, message);
        assert_eq!(store_qualified.observed_generation, Some(11));

        // The local vector the success-path status writer would use got exactly
        // one StoreQualified, alongside the one base condition: 2 conditions.
        assert_eq!(extra.len(), 2);
        assert_eq!(
            extra
                .iter()
                .filter(|c| c.r#type == "StoreQualified")
                .count(),
            1
        );

        // End to end: that channel is what the degraded writer PATCHes.
        let degraded = degraded_extra_conditions(Vec::new(), carried);
        assert_eq!(degraded.len(), 1);
        assert_eq!(degraded[0].status, "False");
        assert_eq!(degraded[0].reason, STORE_QUALIFIED_FAILED_REASON);
        assert_eq!(degraded[0].message, message);
    }

    fn fragment_policy(name: &str) -> NetworkPolicy {
        NetworkPolicy {
            metadata: kube::api::ObjectMeta {
                name: Some(name.to_string()),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// A query Deployment at `generation` whose status reports
    /// `observed_generation`, `updated` of `replicas` updated and `unavailable`
    /// unavailable, declaring `ports` on its container.
    fn query_rollout(
        generation: i64,
        observed_generation: Option<i64>,
        replicas: i32,
        updated: i32,
        unavailable: Option<i32>,
        ports: &[i32],
    ) -> Deployment {
        use k8s_openapi::api::apps::v1::{DeploymentSpec, DeploymentStatus};
        use k8s_openapi::api::core::v1::{Container, ContainerPort, PodSpec, PodTemplateSpec};
        Deployment {
            metadata: kube::api::ObjectMeta {
                name: Some("rc-query".to_string()),
                generation: Some(generation),
                ..Default::default()
            },
            spec: Some(DeploymentSpec {
                template: PodTemplateSpec {
                    spec: Some(PodSpec {
                        containers: vec![Container {
                            name: "ravel".to_string(),
                            ports: Some(
                                ports
                                    .iter()
                                    .map(|port| ContainerPort {
                                        container_port: *port,
                                        ..Default::default()
                                    })
                                    .collect(),
                            ),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                ..Default::default()
            }),
            status: Some(DeploymentStatus {
                observed_generation,
                replicas: Some(replicas),
                updated_replicas: Some(updated),
                unavailable_replicas: unavailable,
                ..Default::default()
            }),
        }
    }

    /// A query Deployment whose rollout is complete.
    fn rolled_out() -> Deployment {
        use crate::reconcile::{FRAGMENT_PORT, HTTP_PORT};
        query_rollout(2, Some(2), 3, 3, None, &[HTTP_PORT, FRAGMENT_PORT])
    }

    /// Run `converge_query_network_policy` with recording callbacks and return
    /// the calls in the order they ran. `applied_query` is what the Deployment
    /// step returns: the query Deployment it applied this pass, if any.
    async fn converge_events(
        policy: Option<NetworkPolicy>,
        applied_query: Option<Deployment>,
    ) -> Vec<String> {
        converge_with_live(policy, None, applied_query)
            .await
            .into_iter()
            .map(|(event, _)| event)
            .collect()
    }

    /// [`converge_events`] with the pre-apply live query Deployment, also
    /// returning the policy each apply wrote. The held policy is derived the
    /// same way the controller derives it when a desired policy is present: the
    /// desired policy widened to the live pods' ports.
    async fn converge_with_live(
        policy: Option<NetworkPolicy>,
        live_query: Option<Deployment>,
        applied_query: Option<Deployment>,
    ) -> Vec<(String, Option<NetworkPolicy>)> {
        let held = policy
            .as_ref()
            .map(|p| query_network_policy_during_rollout(p, live_query.as_ref()));
        converge_raw(policy, held, applied_query).await
    }

    /// Drive `converge_query_network_policy` with recording callbacks against an
    /// explicit `desired`/`held` pair, returning the (event, written policy)
    /// trace. Used directly for the disable-hold, whose held policy is not the
    /// desired one widened (there is no desired policy).
    async fn converge_raw(
        desired: Option<NetworkPolicy>,
        held: Option<NetworkPolicy>,
        applied_query: Option<Deployment>,
    ) -> Vec<(String, Option<NetworkPolicy>)> {
        let events = std::cell::RefCell::new(Vec::new());
        let log = &events;
        converge_query_network_policy(
            desired,
            held,
            vec!["rc-query-fragment".to_string()],
            |name, policy| async move {
                log.borrow_mut()
                    .push((format!("apply {name}"), Some(policy)));
                Ok(())
            },
            |name| async move {
                log.borrow_mut().push((format!("delete {name}"), None));
                Ok(())
            },
            async move {
                log.borrow_mut().push(("deployments".to_string(), None));
                Ok(applied_query)
            },
        )
        .await
        .expect("recording callbacks never fail");
        events.into_inner()
    }

    /// Enabling: the policy is applied, before the Deployment that opens the
    /// fragment port, and never deleted.
    #[tokio::test]
    async fn fragment_policy_is_applied_before_the_query_deployment() {
        assert_eq!(
            converge_events(
                Some(fragment_policy("rc-query-fragment")),
                Some(rolled_out())
            )
            .await,
            vec!["apply rc-query-fragment", "deployments"]
        );
    }

    /// Disabling: the policy is deleted, and only after the Deployment step
    /// applied the query Deployment that no longer opens the port.
    #[tokio::test]
    async fn fragment_policy_is_deleted_after_the_query_deployment_is_applied() {
        assert_eq!(
            converge_events(None, Some(rolled_out())).await,
            vec!["deployments", "delete rc-query-fragment"]
        );
    }

    /// Disabling while the query apply is held back: the live pods may still
    /// open the fragment port, so the policy stays.
    #[tokio::test]
    async fn fragment_policy_is_kept_while_the_query_apply_is_held_back() {
        assert_eq!(converge_events(None, None).await, vec!["deployments"]);
    }

    /// Disabling while the applied query Deployment still runs pods on the old
    /// spec: the policy stays, under each of the three status conditions that
    /// mark the rollout incomplete.
    #[tokio::test]
    async fn fragment_policy_is_kept_until_the_query_rollout_completes() {
        use crate::reconcile::{FRAGMENT_PORT, HTTP_PORT};
        let ports = [HTTP_PORT, FRAGMENT_PORT];
        let incomplete = [
            (
                "controller has not observed the new generation",
                query_rollout(3, Some(2), 3, 3, None, &ports),
            ),
            (
                "status not reported yet",
                Deployment {
                    status: None,
                    ..query_rollout(3, None, 0, 0, None, &ports)
                },
            ),
            (
                "an old-spec replica is still running",
                query_rollout(3, Some(3), 4, 3, None, &ports),
            ),
            (
                "a replica is unavailable",
                query_rollout(3, Some(3), 3, 3, Some(1), &ports),
            ),
        ];
        for (why, applied) in incomplete {
            assert_eq!(
                converge_events(None, Some(applied)).await,
                vec!["deployments"],
                "{why}: the policy must outlive the old pods"
            );
        }
        // Unavailable reported as zero, rather than absent, is complete.
        assert_eq!(
            converge_events(None, Some(query_rollout(3, Some(3), 3, 3, Some(0), &ports))).await,
            vec!["deployments", "delete rc-query-fragment"]
        );
    }

    /// A policy with the fragment rule and an open rule admitting `open`.
    fn policy_open_on(open: &[i32]) -> NetworkPolicy {
        use crate::reconcile::FRAGMENT_PORT;
        use k8s_openapi::api::networking::v1::{
            NetworkPolicyIngressRule, NetworkPolicyPeer, NetworkPolicyPort, NetworkPolicySpec,
        };
        use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
        let tcp = |port: i32| NetworkPolicyPort {
            port: Some(IntOrString::Int(port)),
            protocol: Some("TCP".to_string()),
            end_port: None,
        };
        NetworkPolicy {
            spec: Some(NetworkPolicySpec {
                ingress: Some(vec![
                    NetworkPolicyIngressRule {
                        from: Some(vec![NetworkPolicyPeer::default()]),
                        ports: Some(vec![tcp(FRAGMENT_PORT)]),
                    },
                    NetworkPolicyIngressRule {
                        from: None,
                        ports: Some(open.iter().copied().map(tcp).collect()),
                    },
                ]),
                ..Default::default()
            }),
            ..fragment_policy("rc-query-fragment")
        }
    }

    /// The ports a policy's open rule admits, sorted.
    fn open_ports(policy: &NetworkPolicy) -> Vec<i32> {
        use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
        let mut ports: Vec<i32> = policy
            .spec
            .iter()
            .flat_map(|spec| spec.ingress.iter().flatten())
            .filter(|rule| rule.from.is_none())
            .flat_map(|rule| rule.ports.iter().flatten())
            .filter_map(|port| match port.port {
                Some(IntOrString::Int(port)) => Some(port),
                _ => None,
            })
            .collect();
        ports.sort_unstable();
        ports
    }

    /// The (event, open ports) trace of a converge pass.
    async fn narrowing_trace(
        live_query: Option<Deployment>,
        applied_query: Option<Deployment>,
    ) -> Vec<(String, Option<Vec<i32>>)> {
        use crate::reconcile::HTTP_PORT;
        converge_with_live(
            Some(policy_open_on(&[HTTP_PORT])),
            live_query,
            applied_query,
        )
        .await
        .into_iter()
        .map(|(event, policy)| (event, policy.as_ref().map(open_ports)))
        .collect()
    }

    /// Narrowing while distributed query stays on (the dedicated health port
    /// turned off): the wider policy is held until the rollout of the query
    /// Deployment completes, then the exact one replaces it.
    #[tokio::test]
    async fn wider_fragment_policy_is_held_through_a_narrowing_rollout() {
        use crate::reconcile::{FRAGMENT_PORT, HEALTH_PORT, HTTP_PORT};
        let old_spec = [HTTP_PORT, HEALTH_PORT, FRAGMENT_PORT];
        let new_spec = [HTTP_PORT, FRAGMENT_PORT];
        let mut wide = vec![HTTP_PORT, HEALTH_PORT];
        wide.sort_unstable();
        let held = |event: &str| (event.to_string(), Some(wide.clone()));
        let exact = |event: &str| (event.to_string(), Some(vec![HTTP_PORT]));
        let deployments = ("deployments".to_string(), None);

        // The pass that starts the rollout: the live Deployment is the old,
        // fully rolled-out spec, and the apply bumps its generation.
        assert_eq!(
            narrowing_trace(
                Some(query_rollout(2, Some(2), 3, 3, None, &old_spec)),
                Some(query_rollout(3, Some(2), 3, 3, None, &new_spec)),
            )
            .await,
            vec![held("apply rc-query-fragment"), deployments.clone()],
        );
        // A later pass mid-rollout: the live template is already the new
        // spec, but old pods remain, so the policy stays wide.
        let mid = query_rollout(3, Some(3), 4, 2, Some(1), &new_spec);
        assert_eq!(
            narrowing_trace(Some(mid.clone()), Some(mid)).await,
            vec![held("apply rc-query-fragment"), deployments.clone()],
        );
        // The rollout completed between the read and the apply: narrow once
        // the applied object says so.
        assert_eq!(
            narrowing_trace(
                Some(query_rollout(3, Some(3), 3, 2, None, &new_spec)),
                Some(query_rollout(3, Some(3), 3, 3, None, &new_spec)),
            )
            .await,
            vec![
                held("apply rc-query-fragment"),
                deployments.clone(),
                exact("apply rc-query-fragment"),
            ],
        );
        // Steady state after the rollout: one apply, already exact.
        let done = query_rollout(3, Some(3), 3, 3, None, &new_spec);
        assert_eq!(
            narrowing_trace(Some(done.clone()), Some(done)).await,
            vec![exact("apply rc-query-fragment"), deployments],
        );
    }

    /// Item 4: disabling distributed query while the query rollout is still in
    /// flight holds the wider policy (applied before the deployment step) and
    /// keeps it until the rollout completes, then deletes it. The test builds the
    /// hold with `query_fragment_policy_hold_while_disabling` from a live query
    /// Deployment that still opens the fragment port, then drives
    /// `converge_query_network_policy` with it and no desired policy. Guarding
    /// line: the `if let Some(held)` apply in `converge_query_network_policy`;
    /// without it the "apply" vanishes and the stale, narrower policy blocks a
    /// port the new pods open through the rollout.
    #[tokio::test]
    async fn disabling_distributed_query_holds_the_wider_policy_through_the_rollout() {
        use crate::reconcile::{FRAGMENT_PORT, HTTP_PORT};
        // The live (pre-apply) query Deployment still opens the fragment port,
        // so the disabling pass synthesizes a wider hold.
        let live = query_rollout(2, Some(2), 3, 3, None, &[HTTP_PORT, FRAGMENT_PORT]);
        let held = query_fragment_policy_hold_while_disabling("rc", Some(&live));
        assert!(
            held.is_some(),
            "the hold is synthesized while the old pods still open the fragment port"
        );

        // Rollout incomplete: the held policy is applied before the deployments
        // and is NOT deleted.
        let incomplete = query_rollout(3, Some(2), 3, 3, None, &[HTTP_PORT]);
        let events: Vec<String> = converge_raw(None, held.clone(), Some(incomplete))
            .await
            .into_iter()
            .map(|(event, _)| event)
            .collect();
        assert_eq!(events, vec!["apply rc-query-fragment", "deployments"]);

        // Rollout complete: the held policy is applied, then deleted.
        let complete = query_rollout(3, Some(3), 3, 3, Some(0), &[HTTP_PORT]);
        let events: Vec<String> = converge_raw(None, held, Some(complete))
            .await
            .into_iter()
            .map(|(event, _)| event)
            .collect();
        assert_eq!(
            events,
            vec![
                "apply rc-query-fragment",
                "deployments",
                "delete rc-query-fragment",
            ]
        );
    }

    /// With a desired policy and no held one, an incomplete rollout still gets
    /// the desired policy, and it goes on before the Deployment step. Guarding
    /// line: `let held = held.or_else(|| desired.clone());` in
    /// `converge_query_network_policy`; without the fallback the pass applies no
    /// policy at all and the fragment port opens uncovered until the rollout
    /// completes.
    #[tokio::test]
    async fn desired_policy_is_applied_before_the_deployments_when_nothing_is_held() {
        use crate::reconcile::{FRAGMENT_PORT, HTTP_PORT};
        let desired = fragment_policy("rc-query-fragment");
        let incomplete = query_rollout(3, Some(2), 3, 3, None, &[HTTP_PORT, FRAGMENT_PORT]);
        assert!(!deployment_rollout_complete(&incomplete));
        let trace = converge_raw(Some(desired.clone()), None, Some(incomplete)).await;
        assert_eq!(
            trace,
            vec![
                ("apply rc-query-fragment".to_string(), Some(desired)),
                ("deployments".to_string(), None),
            ]
        );
    }

    /// The accessors on `DistributedQueryResolution`: a resolved one yields its
    /// resourceVersions, holds nothing and degrades nothing; a missing Secret
    /// yields no versions, holds the query Deployment and a `SecretNotFound`
    /// degrade naming the Secret. Also checks `query_tier_apply_target` on the
    /// flag alone. Guarding line: the `|| distributed_query_secret_missing`
    /// disjunct in `query_tier_apply_target`. That these values reach the
    /// checksum, the apply targets and the condition is pinned by the
    /// `plan_render_*` tests below.
    #[test]
    fn distributed_query_resolution_wires_versions_and_holds_only_query() {
        let resolved = DistributedQueryResolution::Resolved(vec![
            "v1".to_string(),
            "v2".to_string(),
            "v3".to_string(),
            "v4".to_string(),
        ]);
        assert_eq!(resolved.resource_versions(), vec!["v1", "v2", "v3", "v4"]);
        assert!(!resolved.holds_query_tier());
        assert_eq!(resolved.secret_missing_degrade(), None);

        let missing = DistributedQueryResolution::SecretMissing {
            name: "frag-ca".to_string(),
            reason: "referenced by spec.query.distributedQuery.fragmentCaSecretRef".to_string(),
        };
        assert!(
            missing.resource_versions().is_empty(),
            "a held query tier applies no checksum, so its versions are empty"
        );
        assert!(missing.holds_query_tier());
        let (reason, message) = missing
            .secret_missing_degrade()
            .expect("a missing Secret degrades");
        assert_eq!(reason, "SecretNotFound");
        assert!(message.contains("frag-ca"), "{message}");

        // Only the query tier is governed by this flag. With a deployment key
        // set (audit key present) the flag alone holds the query tier back,
        // while the gateway and maintain targets, built directly from the render,
        // are untouched by it.
        let mut keyed = spec_with_affinity(None);
        keyed.deployment_key_secret_ref = Some(LocalSecretRef {
            name: "dk".to_string(),
        });
        assert!(!audit_token_key_missing(&keyed));
        assert!(
            query_tier_apply_target(&keyed, true, false, Deployment::default()).is_none(),
            "a missing distributed-query Secret holds the query tier back"
        );
        assert!(
            query_tier_apply_target(&keyed, false, false, Deployment::default()).is_some(),
            "with the Secret present the query tier applies normally"
        );
    }

    /// A missing distributed-query Secret holds back the query Deployment only:
    /// the gateway and maintain Deployments are still applied this pass.
    /// Guarding lines: `gateway: Some(gateway)` and `maintain` in
    /// `TierDeployments::new`; gate either on `distributed_query_secret_missing`
    /// and the matching assertion fails.
    #[test]
    fn missing_distributed_query_secret_still_applies_gateway_and_maintain() {
        let mut keyed = spec_with_affinity(None);
        keyed.deployment_key_secret_ref = Some(LocalSecretRef {
            name: "dk".to_string(),
        });
        let named = |name: &str| Deployment {
            metadata: kube::api::ObjectMeta {
                name: Some(name.to_string()),
                ..Default::default()
            },
            ..Default::default()
        };
        let tiers = TierDeployments::new(
            &keyed,
            true,
            false,
            named("rc-gateway"),
            named("rc-query"),
            MaintainTier::Apply(Box::new(named("rc-maintain"))),
        );
        assert!(tiers.query.is_none(), "the query Deployment is held back");
        assert_eq!(
            tiers
                .gateway
                .as_ref()
                .and_then(|d| d.metadata.name.as_deref()),
            Some("rc-gateway"),
            "the gateway Deployment still applies"
        );
        assert_eq!(
            tiers
                .maintain
                .as_ref()
                .and_then(|d| d.metadata.name.as_deref()),
            Some("rc-maintain"),
            "the maintain Deployment still applies"
        );
    }

    /// A spec with distributed query on and a deployment key set (so the audit
    /// token key is present and only the distributed-query flag can hold the
    /// query Deployment).
    fn distributed_query_keyed_spec() -> RavelClusterSpec {
        let secret = |name: &str| {
            Some(LocalSecretRef {
                name: name.to_string(),
            })
        };
        let mut spec = spec_with_affinity(None);
        spec.deployment_key_secret_ref = secret("dk");
        spec.query.distributed_query = Some(DistributedQuerySpec {
            enabled: true,
            fragment_tls_secret_ref: secret("frag-tls"),
            fragment_ca_secret_ref: secret("frag-ca"),
            fragment_key_secret_ref: secret("frag-keys"),
            sql_ticket_key_secret_ref: secret("sql-keys"),
        });
        spec
    }

    /// The pod-template secrets-checksum annotation on a Deployment.
    fn pod_template_checksum(deployment: Option<&Deployment>) -> String {
        deployment
            .and_then(|d| d.spec.as_ref())
            .and_then(|spec| spec.template.metadata.as_ref())
            .and_then(|meta| meta.annotations.as_ref())
            .and_then(|annotations| annotations.get(crate::reconcile::SECRETS_CHECKSUM_ANNOTATION))
            .cloned()
            .expect("the Deployment carries a secrets checksum")
    }

    /// The resolved distributed-query resourceVersions reach the query
    /// Deployment's pod-template checksum, so a rotated Secret rolls the query
    /// pods, and they move neither the gateway nor the maintain checksum.
    /// Guarding line: `render_ctx.distributed_query_resource_versions =
    /// distributed_query.resource_versions();` in `plan_render`; set it to an
    /// empty Vec and the query checksum no longer moves on a rotation.
    #[test]
    fn plan_render_puts_resolved_versions_into_the_query_checksum_only() {
        let spec = distributed_query_keyed_spec();
        let plan = |rvs: [&str; 4]| {
            plan_render(
                &spec,
                "rc",
                "ns",
                RenderCtx::default(),
                &DistributedQueryResolution::Resolved(rvs.map(String::from).to_vec()),
                &MaintainKeyResolution::Resolved(Some("mk-1".to_string())),
            )
            .expect("spec renders")
        };
        let before = plan(["1", "2", "3", "4"]);
        let rotated = plan(["1", "2", "3", "5"]);
        assert_eq!(before.degraded, None);
        assert_ne!(
            pod_template_checksum(before.tiers.query.as_ref()),
            pod_template_checksum(rotated.tiers.query.as_ref()),
            "a rotated distributed-query Secret moves the query checksum"
        );
        assert_eq!(
            pod_template_checksum(before.tiers.gateway.as_ref()),
            pod_template_checksum(rotated.tiers.gateway.as_ref()),
            "the gateway does not mount the distributed-query Secrets"
        );
        assert_eq!(
            pod_template_checksum(before.tiers.maintain.as_ref()),
            pod_template_checksum(rotated.tiers.maintain.as_ref()),
            "maintain does not mount the distributed-query Secrets"
        );
    }

    /// A missing distributed-query Secret holds back the query Deployment only,
    /// with a `SecretNotFound` degrade naming the Secret, while the gateway and
    /// maintain Deployments are still apply targets. Guarding lines in
    /// `plan_render`: `distributed_query.secret_missing_degrade()` (pass `None`
    /// and the degrade disappears) and `distributed_query.holds_query_tier()`
    /// (pass `false` and the query Deployment rolls onto pods that cannot mount
    /// the Secret).
    #[test]
    fn plan_render_holds_only_the_query_deployment_on_a_missing_secret() {
        let spec = distributed_query_keyed_spec();
        let missing = DistributedQueryResolution::SecretMissing {
            name: "frag-ca".to_string(),
            reason: "referenced by spec.query.distributedQuery.fragmentCaSecretRef".to_string(),
        };
        let plan = plan_render(
            &spec,
            "rc",
            "ns",
            RenderCtx::default(),
            &missing,
            &MaintainKeyResolution::Resolved(Some("mk-1".to_string())),
        )
        .expect("spec renders");
        assert!(
            plan.tiers.query.is_none(),
            "the query Deployment is held back"
        );
        assert!(plan.tiers.gateway.is_some(), "the gateway still applies");
        assert!(plan.tiers.maintain.is_some(), "maintain still applies");
        let (reason, message) = plan.degraded.expect("a missing Secret degrades");
        assert_eq!(reason, "SecretNotFound");
        assert!(message.contains("frag-ca"), "{message}");
    }

    /// ADR-3130 decision 5: the maintain key Secret's resolved resourceVersion
    /// reaches the maintain pod-template checksum only, so a key rotation rolls
    /// the maintain pods and nothing else. Guarding line:
    /// `render_ctx.maintain_key_resource_version = ...` in `plan_render`.
    #[test]
    fn plan_render_puts_the_maintain_key_version_into_the_maintain_checksum_only() {
        let spec = distributed_query_keyed_spec();
        let plan = |rv: &str| {
            plan_render(
                &spec,
                "rc",
                "ns",
                RenderCtx::default(),
                &DistributedQueryResolution::Resolved(vec!["1".into(); 4]),
                &MaintainKeyResolution::Resolved(Some(rv.to_string())),
            )
            .expect("spec renders")
        };
        let before = plan("mk-1");
        let rotated = plan("mk-2");
        assert_eq!(before.degraded, None);
        assert!(!before.tiers.maintain_disabled && !before.tiers.maintain_withheld);
        assert_ne!(
            pod_template_checksum(before.tiers.maintain.as_ref()),
            pod_template_checksum(rotated.tiers.maintain.as_ref()),
            "a rotated maintain key Secret moves the maintain checksum"
        );
        assert_eq!(
            pod_template_checksum(before.tiers.gateway.as_ref()),
            pod_template_checksum(rotated.tiers.gateway.as_ref()),
        );
        assert_eq!(
            pod_template_checksum(before.tiers.query.as_ref()),
            pod_template_checksum(rotated.tiers.query.as_ref()),
        );
    }

    /// Maintain enabled without `maintain.keySecretRef`: the maintain tier is
    /// withheld (neither applied nor deleted), the gateway and query
    /// Deployments are still apply targets, and the pass's `Degraded` entry
    /// names the field.
    #[test]
    fn plan_render_withholds_maintain_without_the_key_ref_and_names_it() {
        let mut spec = distributed_query_keyed_spec();
        spec.maintain.key_secret_ref = None;
        let plan = plan_render(
            &spec,
            "rc",
            "ns",
            RenderCtx::default(),
            &DistributedQueryResolution::Resolved(vec!["1".into(); 4]),
            &MaintainKeyResolution::Resolved(None),
        )
        .expect("a missing maintain key ref does not fail the pass");
        assert!(plan.tiers.maintain.is_none(), "no maintain apply target");
        assert!(
            !plan.tiers.maintain_disabled,
            "a withheld maintain tier is not deleted"
        );
        assert!(plan.tiers.maintain_withheld);
        assert!(plan.tiers.gateway.is_some(), "the gateway still applies");
        assert!(plan.tiers.query.is_some(), "the query tier still applies");
        let (reason, message) = plan.degraded.expect("a Degraded entry");
        assert_eq!(reason, "MaintainKeySecretRefMissing");
        assert!(message.contains("spec.maintain.keySecretRef"), "{message}");
    }

    /// A `maintain.keySecretRef` naming a Secret that does not exist withholds
    /// the maintain tier the same way (a rolled pod could not mount it), with a
    /// `SecretNotFound` degrade naming the Secret.
    #[test]
    fn plan_render_withholds_maintain_when_the_key_secret_is_missing() {
        let spec = distributed_query_keyed_spec();
        let plan = plan_render(
            &spec,
            "rc",
            "ns",
            RenderCtx::default(),
            &DistributedQueryResolution::Resolved(vec!["1".into(); 4]),
            &MaintainKeyResolution::SecretMissing {
                name: "maintain-keys".to_string(),
                reason: "referenced by maintain.keySecretRef".to_string(),
            },
        )
        .expect("a missing maintain key Secret does not fail the pass");
        assert!(plan.tiers.maintain.is_none());
        assert!(!plan.tiers.maintain_disabled);
        assert!(plan.tiers.maintain_withheld);
        assert!(plan.tiers.gateway.is_some() && plan.tiers.query.is_some());
        let (reason, message) = plan.degraded.expect("a Degraded entry");
        assert_eq!(reason, "SecretNotFound");
        assert!(message.contains("maintain-keys"), "{message}");
    }

    /// Maintain disabled: the delete path is unchanged whether or not
    /// `maintain.keySecretRef` is set, and nothing degrades.
    #[test]
    fn plan_render_disabled_maintain_deletes_with_and_without_the_key_ref() {
        for key_ref in [
            None,
            Some(LocalSecretRef {
                name: "maintain-keys".to_string(),
            }),
        ] {
            let mut spec = distributed_query_keyed_spec();
            spec.maintain.enabled = false;
            spec.maintain.key_secret_ref = key_ref.clone();
            let plan = plan_render(
                &spec,
                "rc",
                "ns",
                RenderCtx::default(),
                &DistributedQueryResolution::Resolved(vec!["1".into(); 4]),
                &MaintainKeyResolution::Resolved(None),
            )
            .expect("spec renders");
            assert!(plan.tiers.maintain_disabled, "{key_ref:?}");
            assert!(!plan.tiers.maintain_withheld, "{key_ref:?}");
            assert!(plan.tiers.maintain.is_none(), "{key_ref:?}");
            assert_eq!(plan.degraded, None, "{key_ref:?}");
        }
    }

    /// A withheld maintain tier ranks below a missing query Secret and above a
    /// router render error for the pass's single `Degraded` entry.
    #[test]
    fn maintain_withheld_degrade_ranks_between_query_holds_and_render_errors() {
        let maintain = || {
            Some(degraded_reason(&Error::Render(
                RenderError::MaintainKeySecretRefMissing,
            )))
        };
        let (reason, _) = render_degraded(
            false,
            None,
            QueryMemoryBudgetCheck::Unset,
            maintain(),
            None,
            Some(RenderError::RouterImageMissing),
        )
        .expect("a Degraded entry");
        assert_eq!(reason, "MaintainKeySecretRefMissing");
        let query = Some(("SecretNotFound".to_string(), "frag-ca".to_string()));
        let (reason, _) = render_degraded(
            false,
            query,
            QueryMemoryBudgetCheck::Unset,
            maintain(),
            None,
            None,
        )
        .expect("a Degraded entry");
        assert_eq!(reason, "SecretNotFound");
    }

    /// A keyed spec (so the audit key is present) with a pinned 1.5 GiB query
    /// budget and the given query memory limit.
    fn memory_budget_spec(limit: Option<&str>, headroom: Option<u64>) -> RavelClusterSpec {
        let mut spec = spec_with_affinity(None);
        spec.deployment_key_secret_ref = Some(LocalSecretRef {
            name: "dk".to_string(),
        });
        spec.query.resources = Some(crate::crd::ResourceRequirementsSpec {
            requests: None,
            limits: limit.map(|l| BTreeMap::from([("memory".to_string(), l.to_string())])),
        });
        spec.query.memory_budget_bytes = Some(1_610_612_736);
        spec.query.memory_headroom_bytes = headroom;
        spec
    }

    fn plan_memory_budget(spec: &RavelClusterSpec) -> PassRender {
        plan_render(
            spec,
            "rc",
            "ns",
            RenderCtx::default(),
            &DistributedQueryResolution::Resolved(Vec::new()),
            &MaintainKeyResolution::Resolved(Some("mk-1".to_string())),
        )
        .expect("spec renders")
    }

    /// Issue #3200: a query memory limit below the pinned budget plus the
    /// 256 MiB held outside it, or no limit, withholds the query Deployment
    /// only, records it as withheld so `Available` reads the live object, and
    /// degrades with `QueryMemoryBudgetExceedsLimit` naming the field, the
    /// limit, the budget and held. Guarding lines: the `memory_budget_refused`
    /// disjunct in `query_tier_apply_target` and the `memory_refused` arm in
    /// `render_degraded`.
    #[test]
    fn plan_render_withholds_only_the_query_deployment_on_a_refused_memory_budget() {
        for (limit, names) in [(Some("1Gi"), "1073741824 bytes"), (None, "no memory limit")] {
            let plan = plan_memory_budget(&memory_budget_spec(limit, None));
            assert!(
                plan.tiers.query.is_none(),
                "{limit:?}: the query Deployment is withheld"
            );
            assert!(plan.tiers.query_withheld, "{limit:?}");
            assert!(
                plan.tiers.gateway.is_some(),
                "{limit:?}: the gateway still applies"
            );
            assert!(
                plan.tiers.maintain.is_some(),
                "{limit:?}: maintain still applies"
            );
            let (reason, message) = plan.degraded.expect("a refused budget degrades");
            assert_eq!(reason, "QueryMemoryBudgetExceedsLimit");
            for needle in [
                "spec.query.memoryBudgetBytes",
                "1610612736",
                "268435456",
                "1879048192",
                names,
            ] {
                assert!(message.contains(needle), "{limit:?} {needle}: {message}");
            }
        }

        let plan = plan_memory_budget(&memory_budget_spec(Some("3.5 Gi"), None));
        assert!(
            plan.tiers.query.is_none(),
            "an unparseable limit is withheld too"
        );
        let (reason, message) = plan.degraded.expect("an unparseable limit degrades");
        assert_eq!(reason, "QueryMemoryLimitUnparseable");
        assert!(message.contains("\"3.5 Gi\""), "{message}");
    }

    /// Issue #3200: a limit above the floor but below the default headroom
    /// still applies the query Deployment, with the flag, and degrades with
    /// `QueryMemoryHeadroomLow` giving the limit, the budget plus held memory,
    /// and the headroom. An explicit `memoryHeadroomBytes` that fits clears
    /// it. Guarding lines: the `headroom_low` fallback in `render_degraded`,
    /// and `memory_headroom_bytes` in `query_memory_budget_check`.
    #[test]
    fn plan_render_applies_the_query_deployment_and_reports_low_headroom() {
        let plan = plan_memory_budget(&memory_budget_spec(Some("3.5Gi"), None));
        assert!(!plan.tiers.query_withheld);
        let args = plan
            .tiers
            .query
            .as_ref()
            .and_then(|d| d.spec.as_ref())
            .and_then(|s| s.template.spec.as_ref())
            .and_then(|p| p.containers[0].args.clone())
            .expect("the query Deployment applies");
        let at = args
            .iter()
            .position(|a| a == "--memory-budget-bytes")
            .expect("the flag renders");
        assert_eq!(args[at + 1], "1610612736");
        let (reason, message) = plan.degraded.expect("low headroom degrades");
        assert_eq!(reason, "QueryMemoryHeadroomLow");
        for needle in [
            "3758096384",
            "1879048192",
            "2182380259",
            "spec.query.memoryHeadroomBytes",
        ] {
            assert!(message.contains(needle), "{needle}: {message}");
        }

        let plan = plan_memory_budget(&memory_budget_spec(Some("3.5Gi"), Some(1 << 30)));
        assert!(plan.tiers.query.is_some());
        assert_eq!(plan.degraded, None, "a 1 GiB headroom fits in 3.5Gi");
    }

    /// Where the two #3200 reasons rank in the pass's single `Degraded`
    /// entry: the refusal below a missing query Secret and above a withheld
    /// maintain tier, the headroom report below a router render error.
    #[test]
    fn query_memory_reasons_rank_between_the_query_holds_and_last() {
        let refused = || {
            QueryMemoryBudgetCheck::Refused(RenderError::QueryMemoryBudgetExceedsLimit {
                budget: 1,
                held: 2,
                limit: None,
            })
        };
        let low = || {
            QueryMemoryBudgetCheck::HeadroomLow(RenderError::QueryMemoryHeadroomLow {
                limit: 3,
                budget_plus_held: 3,
                headroom: 1,
                explicit: false,
            })
        };
        let maintain = || {
            Some(degraded_reason(&Error::Render(
                RenderError::MaintainKeySecretRefMissing,
            )))
        };
        let query_secret = || Some(("SecretNotFound".to_string(), "frag-ca".to_string()));
        let reason = |entry: Option<(String, String)>| entry.expect("a Degraded entry").0;

        assert_eq!(
            reason(render_degraded(
                false,
                None,
                refused(),
                maintain(),
                None,
                None
            )),
            "QueryMemoryBudgetExceedsLimit"
        );
        assert_eq!(
            reason(render_degraded(
                false,
                query_secret(),
                refused(),
                None,
                None,
                None
            )),
            "SecretNotFound"
        );
        assert_eq!(
            reason(render_degraded(true, None, refused(), None, None, None)),
            AUDIT_TOKEN_KEY_MISSING_REASON
        );
        assert_eq!(
            reason(render_degraded(
                false,
                None,
                low(),
                None,
                None,
                Some(RenderError::RouterImageMissing),
            )),
            "RouterImageMissing"
        );
        assert_eq!(
            reason(render_degraded(false, None, low(), None, None, None)),
            "QueryMemoryHeadroomLow"
        );
        assert_eq!(
            render_degraded(false, None, QueryMemoryBudgetCheck::Clear, None, None, None),
            None
        );
    }

    /// The `Degraded` condition a fresh per-role cluster records once its
    /// `sys/gc` bootstrap wait is 6 minutes old, for one maintain key
    /// resolution.
    fn per_role_stalled_degraded(
        key_ref: Option<&str>,
        maintain_key: &MaintainKeyResolution,
    ) -> Condition {
        let mut spec = distributed_query_keyed_spec();
        spec.maintain.credentials_secret_ref = Some(LocalSecretRef {
            name: "maintain-s3".to_string(),
        });
        spec.maintain.key_secret_ref = key_ref.map(|name| LocalSecretRef {
            name: name.to_string(),
        });
        assert!(crate::reconcile::per_role_credentials(&spec));
        let plan = plan_render(
            &spec,
            "rc",
            "ns",
            RenderCtx::default(),
            &DistributedQueryResolution::Resolved(vec!["1".into(); 4]),
            maintain_key,
        )
        .expect("spec renders");
        // A fresh cluster: no maintain Deployment, neither request-serving
        // Deployment yet.
        assert!(plan.desired.gc_bootstrap.waiting_for_bootstrap(None, false));
        let now = 2_000_000;
        let wait =
            gc_bootstrap_wait_status("rc-maintain", Some(now - 6 * 60), now, None, None, Some(1));
        assert!(wait.stalled, "a 6-minute wait is past the stall threshold");
        pass_degraded_condition(
            plan.degraded.as_ref(),
            Some(&wait),
            plan.tiers.maintain_withheld,
            Some(1),
        )
        .expect("a Degraded condition")
    }

    /// Finding 5: on a fresh per-role cluster the bootstrap gate holds gateway
    /// and query until maintain is ready, so a withheld maintain tier stalls
    /// the wait. The stalled wait must not replace the withheld-tier reason
    /// with `GcBootstrapStalled`, whose message points at a maintain pod that
    /// was never created. Guarding clause: `|| maintain_withheld` in
    /// `pass_degraded_condition`.
    #[test]
    fn withheld_maintain_reason_outlives_a_stalled_bootstrap_wait() {
        let missing_ref = per_role_stalled_degraded(None, &MaintainKeyResolution::Resolved(None));
        assert_eq!(missing_ref.status, "True");
        assert_eq!(missing_ref.reason, "MaintainKeySecretRefMissing");
        assert!(
            missing_ref.message.contains("spec.maintain.keySecretRef"),
            "{}",
            missing_ref.message
        );

        let missing_secret = per_role_stalled_degraded(
            Some("maintain-keys"),
            &MaintainKeyResolution::SecretMissing {
                name: "maintain-keys".to_string(),
                reason: "referenced by maintain.keySecretRef".to_string(),
            },
        );
        assert_eq!(missing_secret.status, "True");
        assert_eq!(missing_secret.reason, "SecretNotFound");
        assert!(
            missing_secret.message.contains("maintain-keys"),
            "{}",
            missing_secret.message
        );

        // Control: with the key resolved the maintain tier applies, and a
        // stalled wait still reports `GcBootstrapStalled`.
        let keyed = per_role_stalled_degraded(
            Some("maintain-keys"),
            &MaintainKeyResolution::Resolved(Some("mk-1".to_string())),
        );
        assert_eq!(keyed.reason, GC_BOOTSTRAP_STALLED_REASON);
    }

    /// A stalled bootstrap wait outranks a concurrent render error unless the
    /// maintain tier is withheld: only the withheld tier explains the wait.
    #[test]
    fn stalled_wait_outranks_a_render_error_unless_maintain_is_withheld() {
        let start = 1_000_000;
        let wait = gc_bootstrap_wait_status(
            "dev-maintain",
            Some(start),
            start + stall_after_secs() + 1,
            Some(0),
            Some(1),
            Some(1),
        );
        assert!(wait.stalled, "past the threshold the wait is stalled");
        let render = ("RouterRenderError".to_string(), "router: bad".to_string());

        let not_withheld = pass_degraded_condition(Some(&render), Some(&wait), false, Some(1))
            .expect("a degraded condition");
        assert_eq!(not_withheld.reason, GC_BOOTSTRAP_STALLED_REASON);

        let withheld = pass_degraded_condition(Some(&render), Some(&wait), true, Some(1))
            .expect("a degraded condition");
        assert_eq!(withheld.reason, "RouterRenderError");
    }

    /// Finding 3: credential resourceVersions are resolved before the gate and
    /// reused for the qualified-input hash. The value selected is the SHARED
    /// storage.s3 credential's (the one the qualify Job authenticates with),
    /// looked up by that Secret's name, never a per-tier override's. Absent from
    /// the resolved map (unresolved) is None, not some other Secret's version.
    #[test]
    fn shared_credentials_rv_selects_the_shared_secret_not_a_tier_override() {
        let spec = spec_with_affinity(None); // shared credential name is "ravel-s3"
        let mut versions = BTreeMap::new();
        versions.insert("ravel-s3".to_string(), "rv-shared".to_string());
        versions.insert("query-creds".to_string(), "rv-override".to_string());
        assert_eq!(
            shared_credentials_rv(&spec, &versions),
            Some("rv-shared"),
            "the shared storage.s3 credential's resourceVersion is selected"
        );
        assert_eq!(
            shared_credentials_rv(&spec, &BTreeMap::new()),
            None,
            "an unresolved shared credential is None, never a stand-in version"
        );
    }

    /// The stall threshold as a signed second count, the unit
    /// [`gc_bootstrap_wait_status`] compares against.
    fn stall_after_secs() -> i64 {
        GC_BOOTSTRAP_STALL_AFTER.as_secs() as i64
    }

    /// Below the threshold a continuous wait is progressing, not stalled:
    /// `Degraded=False` with the waiting reason and a message carrying the
    /// observed maintain replica counts (#1097 deliverable 3).
    #[test]
    fn gc_bootstrap_wait_below_threshold_is_progressing_with_counts() {
        let start = 1_000_000;
        let w = gc_bootstrap_wait_status(
            "dev-maintain",
            Some(start),
            start + stall_after_secs() - 1,
            Some(0),
            Some(1),
            Some(3),
        );
        assert!(!w.stalled, "threshold minus one second is not stalled");
        assert_eq!(w.degraded.status, "False");
        assert_eq!(w.degraded.reason, WAITING_FOR_GC_BOOTSTRAP_REASON);
        assert_eq!(w.available_reason, WAITING_FOR_GC_BOOTSTRAP_REASON);
        assert!(
            w.available_message.contains("0 ready and 1 unavailable"),
            "waiting message carries the observed counts: {}",
            w.available_message
        );
        assert!(
            w.degraded.message.contains("0 ready and 1 unavailable"),
            "progressing Degraded=False carries the counts too: {}",
            w.degraded.message
        );
        assert_eq!(
            w.waiting_since,
            format_rfc3339_utc(start),
            "the persisted timestamp is carried unchanged"
        );
    }

    /// At or past the threshold the wait is stalled: `Degraded=True` with reason
    /// `GcBootstrapStalled`, a message naming the maintain Deployment and its
    /// counts, while `Available=False` still holds `WaitingForGcBootstrap`
    /// (#1097 deliverable 3).
    #[test]
    fn gc_bootstrap_wait_at_threshold_is_stalled_with_counts() {
        let start = 1_000_000;
        let w = gc_bootstrap_wait_status(
            "dev-maintain",
            Some(start),
            start + stall_after_secs(),
            Some(0),
            Some(2),
            Some(4),
        );
        assert!(w.stalled, "the threshold reached is stalled");
        assert_eq!(w.degraded.status, "True");
        assert_eq!(w.degraded.reason, GC_BOOTSTRAP_STALLED_REASON);
        assert!(
            w.degraded.message.contains("dev-maintain"),
            "the stall message names the maintain Deployment: {}",
            w.degraded.message
        );
        assert!(
            w.degraded.message.contains("0 ready, 2 unavailable"),
            "the stall message carries the observed counts: {}",
            w.degraded.message
        );
        assert_eq!(
            w.available_reason, WAITING_FOR_GC_BOOTSTRAP_REASON,
            "Available keeps the waiting reason so recovery is one condition flip"
        );
    }

    /// The stall boundary is exact: threshold minus one second is not stalled,
    /// the threshold is (#1097 deliverable 3).
    #[test]
    fn gc_bootstrap_wait_stall_boundary_is_exact() {
        let start = 42;
        let just_under = gc_bootstrap_wait_status(
            "m",
            Some(start),
            start + stall_after_secs() - 1,
            None,
            None,
            None,
        );
        let at = gc_bootstrap_wait_status(
            "m",
            Some(start),
            start + stall_after_secs(),
            None,
            None,
            None,
        );
        assert!(
            !just_under.stalled,
            "threshold minus one second is not stalled"
        );
        assert!(at.stalled, "the threshold itself is stalled");
    }

    /// The timestamp is set to `now` on the first waiting pass and carried
    /// unchanged across consecutive passes at later clocks (#1097 deliverable 3).
    #[test]
    fn gc_bootstrap_wait_since_is_set_once_and_carried_unchanged() {
        let start = 500_000;
        let first = gc_bootstrap_wait_status("m", None, start, Some(0), Some(0), Some(1));
        assert_eq!(
            first.waiting_since,
            format_rfc3339_utc(start),
            "the first waiting pass stamps `now`"
        );
        let persisted = parse_rfc3339_utc(&first.waiting_since).expect("timestamp round trips");
        assert_eq!(persisted, start);
        for later in [start + 1, start + 60, start + (stall_after_secs() - 1)] {
            let next =
                gc_bootstrap_wait_status("m", Some(persisted), later, Some(0), Some(0), Some(1));
            assert_eq!(
                next.waiting_since, first.waiting_since,
                "the timestamp survives unchanged while waiting continues"
            );
            assert!(!next.stalled, "still below the threshold at {later}");
        }
    }

    /// Once maintain reports a ready replica the plan stops waiting, so the
    /// reconcile produces no wait status: the persisted status clears the
    /// timestamp and writes no `GcBootstrapStalled` condition (#1097
    /// deliverables 2 and 3).
    #[test]
    fn gc_bootstrap_wait_clears_when_maintain_reports_ready() {
        let plan = crate::reconcile::GcBootstrapPlan {
            gate: GcBootstrapGate::MaintainFirst,
            maintain_enabled: true,
        };
        assert!(
            !plan.waiting_for_bootstrap(Some(1), false),
            "a ready maintain replica stops the wait"
        );
        // reconcile therefore builds the status with no wait timestamp and no
        // stall condition.
        let status = build_status(
            Some(2),
            Some(1),
            Some(1),
            Some(1),
            None,
            PersistedStatus::default(),
            Vec::new(),
        );
        assert_eq!(
            status.gc_bootstrap_waiting_since, None,
            "the timestamp is cleared once not waiting"
        );
        assert!(
            !status
                .conditions
                .iter()
                .any(|c| c.reason == GC_BOOTSTRAP_STALLED_REASON),
            "no GcBootstrapStalled condition once maintain is ready"
        );
    }

    /// The RFC3339 formatter and parser round trip, so a persisted timestamp is
    /// carried back to the exact second it was stamped at.
    #[test]
    fn rfc3339_round_trips_through_parse() {
        for secs in [
            0_i64,
            1_785_414_896,
            500_000,
            1_000_000 + stall_after_secs(),
        ] {
            assert_eq!(
                parse_rfc3339_utc(&format_rfc3339_utc(secs)),
                Some(secs),
                "round trip for {secs}"
            );
        }
        assert_eq!(parse_rfc3339_utc("not-a-timestamp"), None);
        assert_eq!(parse_rfc3339_utc("2026-13-01T00:00:00Z"), None);
    }

    #[test]
    fn parse_deployment_key_accepts_hex_and_raw_bytes() {
        let hex_key = "ab".repeat(32);
        assert_eq!(
            parse_deployment_key(hex_key.as_bytes()).expect("hex key parses"),
            [0xab; 32]
        );
        assert_eq!(
            parse_deployment_key(&[7u8; 32]).expect("raw key parses"),
            [7u8; 32]
        );
        assert!(parse_deployment_key(b"too short").is_err());
    }

    /// #1487: an `auditTokenKeySecretRef` Secret's `key` field must accept
    /// exactly what `ravel-server` accepts for `RAVEL_AUDIT_TOKEN_KEY`: 64
    /// hex characters, either case, after trimming. A plain 64-lowercase-hex
    /// value, an uppercase 64-hex value, and one with a trailing newline are
    /// all ACCEPTED; 63 chars, 65 chars, and a non-hex character are all
    /// REJECTED, and the rejected value never appears in the error text
    /// (only its length). A missing `key` field is a different error this
    /// test does not exercise through [`parse_audit_token_key`] at all: the
    /// controller hand-builds it directly in [`resolve_audit_token_key`]
    /// (that function is async and needs a live `Api<Secret>`, so this test
    /// cannot call it), so this test constructs the same
    /// [`Error::InvalidSecretValue`] variant by hand and pins its exact
    /// rendered message instead. Flip [`parse_audit_token_key`]'s
    /// `is_ascii_hexdigit()` back to
    /// `is_ascii_digit() || (b'a'..=b'f').contains(&b)` and the uppercase
    /// acceptance fails; drop its `.trim()` call and the trailing-newline
    /// acceptance fails.
    #[test]
    fn audit_key_secret_with_wrong_length_or_missing_key_is_invalid_secret_value() {
        let plain = "a".repeat(64);
        let uppercase = "A".repeat(64);
        let trailing_newline = format!("{}\n", "a".repeat(64));
        for (raw, label) in [
            (plain.as_str(), "plain lowercase hex"),
            (uppercase.as_str(), "uppercase hex"),
            (trailing_newline.as_str(), "trailing newline"),
        ] {
            parse_audit_token_key(raw.as_bytes())
                .unwrap_or_else(|err| panic!("{label} must be accepted, got: {err}"));
        }

        let too_short = "a".repeat(63);
        let too_long = "a".repeat(65);
        let non_hex = "g".repeat(64);
        for (raw, label) in [
            (too_short.as_str(), "63 chars"),
            (too_long.as_str(), "65 chars"),
            (non_hex.as_str(), "non-hex character"),
        ] {
            let err =
                parse_audit_token_key(raw.as_bytes()).expect_err(&format!("{label} is rejected"));
            assert!(
                !err.contains(raw),
                "{label}: the error text must never contain the rejected value"
            );
        }

        let missing_key = Error::InvalidSecretValue {
            name: "audit-key".to_string(),
            field: AUDIT_TOKEN_KEY_SECRET_KEY.to_string(),
            reason: "key not present in Secret".to_string(),
        };
        assert_eq!(
            missing_key.to_string(),
            "secret audit-key field key: key not present in Secret"
        );
    }

    /// #1487 rework: a cluster with neither `auditTokenKeySecretRef` nor
    /// `deploymentKeySecretRef` reports `AuditTokenKeyMissing` (naming the
    /// field and the 64-hex requirement) and has its query tier's Deployment
    /// withheld from apply this pass -- gateway, maintain, and every other
    /// child still reconcile (unaffected by [`query_tier_apply_target`],
    /// which only ever governs the query tier). Any of the other three
    /// shapes (explicit ref only, deployment key only, or both) applies the
    /// query tier normally. Flip [`query_tier_apply_target`]'s
    /// `if audit_token_key_missing(spec)` to `if !audit_token_key_missing(spec)`
    /// and every assertion below inverts.
    #[test]
    fn unkeyed_cluster_without_audit_key_ref_reports_missing_and_skips_the_query_tier() {
        let missing = spec_with_affinity(None); // neither ref set
        assert!(
            audit_token_key_missing(&missing),
            "a cluster with neither ref set must be reported missing"
        );
        assert_eq!(AUDIT_TOKEN_KEY_MISSING_REASON, "AuditTokenKeyMissing");
        assert!(
            AUDIT_TOKEN_KEY_MISSING_MESSAGE.contains("spec.auditTokenKeySecretRef")
                && AUDIT_TOKEN_KEY_MISSING_MESSAGE.contains("64"),
            "the Degraded message must name the field and the 64-hex requirement"
        );
        assert!(
            query_tier_apply_target(&missing, false, false, Deployment::default()).is_none(),
            "the query tier's Deployment must be withheld from apply when the audit key is missing"
        );

        let mut explicit_only = spec_with_affinity(None);
        explicit_only.audit_token_key_secret_ref = Some(LocalSecretRef {
            name: "audit-key".to_string(),
        });
        assert!(
            query_tier_apply_target(&explicit_only, false, false, Deployment::default()).is_some(),
            "an explicit ref must let the query tier apply normally"
        );

        let mut keyed_only = spec_with_affinity(None);
        keyed_only.deployment_key_secret_ref = Some(LocalSecretRef {
            name: "dk".to_string(),
        });
        assert!(
            query_tier_apply_target(&keyed_only, false, false, Deployment::default()).is_some(),
            "a deploymentKeySecretRef must let the query tier apply normally"
        );

        let mut both = keyed_only;
        both.audit_token_key_secret_ref = Some(LocalSecretRef {
            name: "audit-key".to_string(),
        });
        assert!(
            query_tier_apply_target(&both, false, false, Deployment::default()).is_some(),
            "both refs set must let the query tier apply normally"
        );
    }

    /// A cluster whose query tier apply was withheld this pass
    /// (`audit_key_missing`) must report `Available` from the live query
    /// Deployment's ready count, not from this pass's own apply (which never
    /// touched it and so has nothing to report): `Available=True` when the
    /// existing Deployment already reports 1 ready replica, `Available=False`
    /// when no such Deployment exists at all. Flip [`effective_query_ready`]'s
    /// `if audit_key_missing { live_ready }` branch to return `applied_ready`
    /// instead and the first assertion fails: with no apply this pass,
    /// `applied_ready` is `None`, so `Available` reports `False` even though
    /// the cluster has a ready query pod.
    #[test]
    fn withheld_query_tier_keeps_available_from_the_live_deployment() {
        let query_ready = effective_query_ready(true, None, Some(1));
        assert_eq!(query_ready, Some(1));
        let status = build_status(
            Some(1),
            Some(1),
            query_ready,
            None,
            None,
            PersistedStatus::default(),
            Vec::new(),
        );
        assert_eq!(
            find(&status.conditions, "Available").status,
            "True",
            "a live query Deployment reporting 1 ready must keep Available=True"
        );

        let query_ready_missing = effective_query_ready(true, None, None);
        assert_eq!(query_ready_missing, None);
        let status_missing = build_status(
            Some(1),
            Some(1),
            query_ready_missing,
            None,
            None,
            PersistedStatus::default(),
            Vec::new(),
        );
        assert_eq!(
            find(&status_missing.conditions, "Available").status,
            "False",
            "no live query Deployment at all must report Available=False"
        );
    }

    fn memory_store() -> ravel_object_store::memory::MemoryStore {
        ravel_object_store::memory::MemoryStore::new()
    }

    #[tokio::test]
    async fn reconcile_sys_auth_upserts_every_tenant_in_the_secret() {
        let store = memory_store();
        let deployment_key = [1u8; 32];
        let mut token_values = BTreeMap::new();
        token_values.insert("tenant-a".to_string(), b"token-a".to_vec());
        token_values.insert("tenant-b".to_string(), b"token-b".to_vec());

        reconcile_sys_auth(&deployment_key, &token_values, &store, 1_000)
            .await
            .expect("reconcile succeeds");

        let (map, _version) = ravel_catalog::read_auth_map(&store, &deployment_key)
            .await
            .expect("read succeeds")
            .expect("map exists");
        let mut tenants: Vec<&str> = map.entries.iter().map(|e| e.tenant_id.as_str()).collect();
        tenants.sort();
        assert_eq!(tenants, vec!["tenant-a", "tenant-b"]);
    }

    /// A tenant present in `sys/auth` (written here to
    /// simulate a token the operator itself upserted in a *previous* reconcile
    /// cycle, by a process that has since restarted) but absent from the
    /// current token Secret must be revoked. This runs against a freshly
    /// constructed `MemoryStore` with no reconcile history in this test's own
    /// process state -- `reconcile_sys_auth` learns "tenant-gone used to have
    /// a token" only by reading `sys/auth` itself, never from anything an
    /// earlier call left in memory, which is what makes this correct after an
    /// operator restart. Seeded with `MANAGED_BY_OPERATOR`: only an entry the
    /// operator itself owns is ever revoked by this pass.
    #[tokio::test]
    async fn reconcile_sys_auth_revokes_a_tenant_missing_from_a_fresh_secret_read() {
        let store = memory_store();
        let deployment_key = [2u8; 32];

        // Simulate a previous cycle's write: tenant-gone had a token, before
        // this (fresh) process ever ran.
        ravel_catalog::upsert_token_owned(
            &store,
            &deployment_key,
            b"stale-token",
            "tenant-gone",
            Some(ravel_catalog::MANAGED_BY_OPERATOR),
            500,
        )
        .await
        .expect("seed write succeeds");

        // The current token Secret no longer mentions tenant-gone.
        let mut token_values = BTreeMap::new();
        token_values.insert("tenant-still-here".to_string(), b"token-x".to_vec());

        reconcile_sys_auth(&deployment_key, &token_values, &store, 1_000)
            .await
            .expect("reconcile succeeds");

        let (map, _version) = ravel_catalog::read_auth_map(&store, &deployment_key)
            .await
            .expect("read succeeds")
            .expect("map exists");
        assert!(
            map.entries.iter().all(|e| e.tenant_id != "tenant-gone"),
            "tenant-gone must be revoked even though this process never saw its token \
             upserted"
        );
        assert!(
            map.entries
                .iter()
                .any(|e| e.tenant_id == "tenant-still-here"),
            "tenant-still-here must remain"
        );
    }

    #[tokio::test]
    async fn reconcile_sys_auth_rotates_a_tenants_token() {
        let store = memory_store();
        let deployment_key = [3u8; 32];

        let mut first = BTreeMap::new();
        first.insert("tenant-a".to_string(), b"old-token".to_vec());
        reconcile_sys_auth(&deployment_key, &first, &store, 1_000)
            .await
            .expect("first reconcile succeeds");

        let mut rotated = BTreeMap::new();
        rotated.insert("tenant-a".to_string(), b"new-token".to_vec());
        reconcile_sys_auth(&deployment_key, &rotated, &store, 2_000)
            .await
            .expect("second reconcile succeeds");

        let (map, _version) = ravel_catalog::read_auth_map(&store, &deployment_key)
            .await
            .expect("read succeeds")
            .expect("map exists");
        assert_eq!(
            map.entries.len(),
            1,
            "old token must be gone, not just supplemented"
        );
        let old_hash = ravel_catalog::token_hash(&deployment_key, b"old-token");
        let new_hash = ravel_catalog::token_hash(&deployment_key, b"new-token");
        assert!(map.entries.iter().all(|e| e.token_hash != old_hash));
        assert!(map.entries.iter().any(|e| e.token_hash == new_hash));
    }

    /// The remove pass must touch only entries the operator itself manages.
    /// A CLI-provisioned tenant and a pre-amendment
    /// unmanaged entry both survive a reconcile whose Secret does not name
    /// them; an operator-managed tenant absent from the Secret is still
    /// revoked.
    #[tokio::test]
    async fn reconcile_sys_auth_only_removes_operator_managed_tenants() {
        let store = memory_store();
        let deployment_key = [9u8; 32];

        // The operator's own first reconcile: creates tenant-op tagged
        // MANAGED_BY_OPERATOR.
        let mut first = BTreeMap::new();
        first.insert("tenant-op".to_string(), b"op-token".to_vec());
        reconcile_sys_auth(&deployment_key, &first, &store, 1_000)
            .await
            .expect("first reconcile succeeds");

        // A CLI-provisioned tenant the operator never managed.
        ravel_catalog::upsert_token_owned(
            &store,
            &deployment_key,
            b"cli-token",
            "tenant-cli",
            Some(ravel_catalog::MANAGED_BY_CLI),
            1_000,
        )
        .await
        .expect("cli upsert succeeds");

        // A v1-shaped unmanaged entry (a pre-amendment writer).
        ravel_catalog::upsert_token(
            &store,
            &deployment_key,
            b"legacy-token",
            "tenant-legacy",
            1_000,
        )
        .await
        .expect("legacy upsert succeeds");

        // The next cycle's Secret names none of the three tenants above.
        let mut second = BTreeMap::new();
        second.insert("tenant-other".to_string(), b"other-token".to_vec());
        reconcile_sys_auth(&deployment_key, &second, &store, 2_000)
            .await
            .expect("second reconcile succeeds");

        let (map, _version) = ravel_catalog::read_auth_map(&store, &deployment_key)
            .await
            .expect("read succeeds")
            .expect("map exists");
        let tenants: BTreeSet<&str> = map.entries.iter().map(|e| e.tenant_id.as_str()).collect();
        assert!(
            !tenants.contains("tenant-op"),
            "an operator-managed tenant absent from the Secret must still be revoked"
        );
        assert!(
            tenants.contains("tenant-cli"),
            "a CLI-provisioned tenant must survive an operator reconcile that never managed it"
        );
        assert!(
            tenants.contains("tenant-legacy"),
            "an unmanaged (pre-amendment) entry must survive an operator reconcile"
        );
        assert!(
            tenants.contains("tenant-other"),
            "a tenant present in the current Secret must exist"
        );
    }

    /// A deployment key configured with no token
    /// Secret (or one that resolves to zero tenants) must leave `sys/auth`
    /// untouched, not wipe every operator-managed tenant.
    #[tokio::test]
    async fn reconcile_sys_auth_skips_entirely_on_an_empty_secret() {
        let store = memory_store();
        let deployment_key = [11u8; 32];

        let mut first = BTreeMap::new();
        first.insert("tenant-op".to_string(), b"op-token".to_vec());
        reconcile_sys_auth(&deployment_key, &first, &store, 1_000)
            .await
            .expect("first reconcile succeeds");

        let empty = BTreeMap::new();
        reconcile_sys_auth(&deployment_key, &empty, &store, 2_000)
            .await
            .expect("reconcile against an empty secret is a clean no-op");

        let (map, _version) = ravel_catalog::read_auth_map(&store, &deployment_key)
            .await
            .expect("read succeeds")
            .expect("map exists");
        assert!(
            map.entries.iter().any(|e| e.tenant_id == "tenant-op"),
            "an empty secret read must never wipe sys/auth: {map:?}"
        );
    }

    /// Two consecutive reconciles against an
    /// unchanged Secret must perform zero additional `sys/auth` PUTs on the
    /// second run. A `Sequence` of passthrough steps on `Op::Put` against the
    /// `sys/auth` key counts every PUT that actually reaches the backend,
    /// standing in for the request counter `MemoryStore` does not expose
    /// publicly.
    #[tokio::test]
    async fn reconcile_sys_auth_is_a_no_op_write_on_an_unchanged_secret() {
        use ravel_object_store::fault::{FaultPlan, FaultStore, Op, Sequence, SequenceStep};

        let plan = FaultPlan::empty().with_sequence(
            Sequence::new(Op::Put)
                .with_key_contains(ravel_catalog::AUTH_KEY)
                .with_steps(vec![SequenceStep::Passthrough; 10]),
        );
        let store = FaultStore::new(memory_store(), plan);
        let deployment_key = [12u8; 32];

        let mut tokens = BTreeMap::new();
        tokens.insert("tenant-a".to_string(), b"token-a".to_vec());

        reconcile_sys_auth(&deployment_key, &tokens, &store, 1_000)
            .await
            .expect("first reconcile succeeds");
        let puts_after_first = store.sequence_progress(0);
        assert!(
            puts_after_first > 0,
            "the first reconcile of a fresh tenant must write at least once"
        );

        reconcile_sys_auth(&deployment_key, &tokens, &store, 2_000)
            .await
            .expect("second reconcile, unchanged secret, succeeds");
        let puts_after_second = store.sequence_progress(0);
        assert_eq!(
            puts_after_second, puts_after_first,
            "an unchanged secret must perform exactly zero additional sys/auth PUTs"
        );
    }

    /// The flap acceptance test (ADR-0072 decision 4 second amendment):
    /// two tenants, "acme" and "globex", both present in the Secret with the
    /// SAME token value. Under a last-writer-wins takeover,
    /// each identical reconcile cycle would take the hash back for whichever
    /// tenant runs last (alphabetical `BTreeMap` order: "acme" then
    /// "globex"), so cycle two would look identical to cycle one on the
    /// surface (one entry, `Ok(())`) while actually performing a full
    /// `sys/auth` PUT every single cycle forever -- the flap. This test
    /// proves convergence directly on that PUT count: a SECOND identical
    /// reconcile must perform ZERO additional `sys/auth` PUTs, using the same
    /// `Sequence`-of-passthroughs counter as the review-blocker-3 no-op test
    /// above, because it stands in for a PUT counter `MemoryStore` does not
    /// expose publicly.
    ///
    /// Flipped line: with the prior round's `replace_tenant_tokens`, the
    /// `collides_with_desired` retain predicate matched on hash alone, so
    /// "globex" would evict "acme"'s entry and take the hash over on cycle
    /// one, and "acme" would take it back on cycle two -- `puts_after_second`
    /// would be strictly greater than `puts_after_first`, not equal.
    #[tokio::test]
    async fn reconcile_sys_auth_cross_tenant_collision_converges_with_zero_puts_on_repeat() {
        use ravel_object_store::fault::{FaultPlan, FaultStore, Op, Sequence, SequenceStep};

        let plan = FaultPlan::empty().with_sequence(
            Sequence::new(Op::Put)
                .with_key_contains(ravel_catalog::AUTH_KEY)
                .with_steps(vec![SequenceStep::Passthrough; 10]),
        );
        let store = FaultStore::new(memory_store(), plan);
        let deployment_key = [21u8; 32];

        let mut tokens = BTreeMap::new();
        tokens.insert("acme".to_string(), b"shared-tok".to_vec());
        tokens.insert("globex".to_string(), b"shared-tok".to_vec());

        reconcile_sys_auth(&deployment_key, &tokens, &store, 1_000)
            .await
            .expect("a cross-tenant collision is a per-tenant skip, not a whole-pass error");
        let puts_after_first = store.sequence_progress(0);
        assert!(
            puts_after_first > 0,
            "the winning tenant's first write must still happen"
        );

        let (map, _version) = ravel_catalog::read_auth_map(&store, &deployment_key)
            .await
            .expect("read succeeds")
            .expect("map exists");
        assert_eq!(
            map.entries.len(),
            1,
            "exactly one tenant holds the shared token; the other was refused, not taken over"
        );
        assert_eq!(
            ravel_catalog::tenant_for_token(&map, &deployment_key, b"shared-tok"),
            Some("acme"),
            "BTreeMap iterates \"acme\" before \"globex\": acme, the first writer this cycle, \
             keeps the token"
        );

        reconcile_sys_auth(&deployment_key, &tokens, &store, 2_000)
            .await
            .expect("second, identical reconcile still succeeds");
        let puts_after_second = store.sequence_progress(0);
        assert_eq!(
            puts_after_second, puts_after_first,
            "an identical second cycle must perform zero additional sys/auth PUTs: acme is \
             already converged (Unchanged, no write) and globex is refused again, identically, \
             never taking the hash over -- the exact property last-writer-wins takeover violated"
        );
    }

    /// A cross-tenant collision must not brick the rest of the reconcile
    /// pass (ADR-0072 decision 4, second amendment): a third,
    /// unrelated tenant in the same Secret still gets its token upserted
    /// even though "acme" and "globex" collide with each other.
    /// `reconcile_sys_auth_best_effort_swallows_a_persistent_cas_conflict`
    /// above already pins that a `sys/auth` failure never blocks
    /// `reconcile_inner`'s Deployment/Service reconciliation downstream of
    /// this function; this test pins the sibling property one layer in --
    /// one tenant's refusal does not block ITS OWN sibling tenants within
    /// the same `sys/auth` reconcile call.
    #[tokio::test]
    async fn reconcile_sys_auth_cross_tenant_collision_does_not_block_other_tenants() {
        let store = memory_store();
        let deployment_key = [22u8; 32];

        let mut tokens = BTreeMap::new();
        tokens.insert("acme".to_string(), b"shared-tok".to_vec());
        tokens.insert("globex".to_string(), b"shared-tok".to_vec());
        tokens.insert("tenant-healthy".to_string(), b"healthy-tok".to_vec());

        reconcile_sys_auth(&deployment_key, &tokens, &store, 1_000)
            .await
            .expect("the colliding pair must not abort the rest of the reconcile");

        let (map, _version) = ravel_catalog::read_auth_map(&store, &deployment_key)
            .await
            .expect("read succeeds")
            .expect("map exists");
        assert!(
            map.entries.iter().any(|e| e.tenant_id == "tenant-healthy"),
            "an unrelated tenant in the same Secret must still be upserted: {map:?}"
        );
        assert_eq!(
            map.entries.len(),
            2,
            "the winner of the colliding pair, plus the healthy tenant; the loser was refused"
        );
    }

    /// A transient CAS conflict on the first write
    /// must be absorbed by `retry_cas` and still converge within the retry
    /// budget.
    #[tokio::test]
    async fn reconcile_sys_auth_retries_a_transient_cas_conflict() {
        use ravel_object_store::fault::{
            FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
        };

        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::FailedConditionalWrite)
                .with_key_contains(ravel_catalog::AUTH_KEY)
                .with_occurrence(Occurrence::Nth(1)),
        );
        let store = FaultStore::new(memory_store(), plan);
        let deployment_key = [13u8; 32];

        let mut tokens = BTreeMap::new();
        tokens.insert("tenant-a".to_string(), b"token-a".to_vec());

        reconcile_sys_auth(&deployment_key, &tokens, &store, 1_000)
            .await
            .expect("reconcile converges despite one transient CAS conflict");

        assert_eq!(
            store.fault_count(Op::Put, FaultKind::FailedConditionalWrite),
            1,
            "the injected conflict must actually have fired"
        );
        let (map, _version) = ravel_catalog::read_auth_map(&store, &deployment_key)
            .await
            .expect("read succeeds")
            .expect("map exists");
        assert!(map.entries.iter().any(|e| e.tenant_id == "tenant-a"));
    }

    /// A persistent CAS conflict (every write fails)
    /// exhausts the retry budget but `reconcile_sys_auth_best_effort` still
    /// returns cleanly rather than propagating -- the property that lets
    /// `reconcile_inner` call it without `?` and keep reconciling
    /// Deployments/Services regardless of `sys/auth`'s outcome.
    #[tokio::test]
    async fn reconcile_sys_auth_best_effort_swallows_a_persistent_cas_conflict() {
        use ravel_object_store::fault::{
            FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
        };

        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::FailedConditionalWrite)
                .with_key_contains(ravel_catalog::AUTH_KEY)
                .with_occurrence(Occurrence::Always),
        );
        let store = FaultStore::new(memory_store(), plan);
        let deployment_key = [14u8; 32];

        let mut tokens = BTreeMap::new();
        tokens.insert("tenant-a".to_string(), b"token-a".to_vec());

        // Must return () and must not panic: this is the decoupling itself.
        reconcile_sys_auth_best_effort(&deployment_key, &tokens, &store, 1_000).await;

        assert_eq!(
            store.fault_count(Op::Put, FaultKind::FailedConditionalWrite),
            u64::from(SYS_AUTH_CAS_ATTEMPTS),
            "the full retry budget must be spent, not abandoned early"
        );
    }

    #[test]
    fn secret_value_prefers_data_over_string_data() {
        let mut secret = Secret::default();
        let mut data = BTreeMap::new();
        data.insert(
            "key".to_string(),
            k8s_openapi::ByteString(b"from-data".to_vec()),
        );
        secret.data = Some(data);
        let mut string_data = BTreeMap::new();
        string_data.insert("key".to_string(), "from-string-data".to_string());
        secret.string_data = Some(string_data);

        assert_eq!(secret_value(&secret, "key"), Some(b"from-data".to_vec()));
        assert_eq!(secret_value(&secret, "missing"), None);
    }

    /// A `RavelCluster` with a fixed identity (name/namespace/uid) and a chosen
    /// generation, for the primary-watch predicate test. The status carries a
    /// distinctive `lastTransitionTime` so two events at the same generation but
    /// different status can be built.
    fn cluster_event(generation: i64, transition_time: &str) -> RavelCluster {
        let mut rc = RavelCluster::new("primary", spec_with_affinity(None));
        rc.metadata.namespace = Some("ns".to_string());
        rc.metadata.uid = Some("uid-1".to_string());
        rc.metadata.generation = Some(generation);
        rc.status = Some(RavelClusterStatus {
            observed_generation: Some(generation),
            conditions: vec![Condition {
                r#type: "Available".to_string(),
                status: "False".to_string(),
                observed_generation: Some(generation),
                last_transition_time: Some(transition_time.to_string()),
                reason: "Pending".to_string(),
                message: "waiting".to_string(),
            }],
            ..RavelClusterStatus::default()
        });
        rc
    }

    /// The primary-watch predicate ([`predicates::generation`], as wired in
    /// [`run`]) drops a status-only event -- same `metadata.generation`, same
    /// spec, only `.status` changed -- and keeps an event whose generation moved
    /// (which a spec edit bumps). Without this filter each status write the
    /// operator makes re-enqueues the object immediately, before the requeue
    /// delay, so a Failed qualify Job cycles delete/recreate in a tight loop.
    #[tokio::test]
    async fn generation_predicate_drops_status_only_events() {
        use futures::stream;

        let events: Vec<Result<RavelCluster, watcher::Error>> = vec![
            // First apply at generation 1: passes (never seen before).
            Ok(cluster_event(1, "2000-01-01T00:00:00Z")),
            // Status-only rewrite at the same generation: dropped.
            Ok(cluster_event(1, "2001-01-01T00:00:00Z")),
            // Spec edit bumps the generation to 2: passes.
            Ok(cluster_event(2, "2002-01-01T00:00:00Z")),
        ];

        let passed: Vec<i64> = stream::iter(events)
            .predicate_filter(predicates::generation, Default::default())
            .filter_map(|r| async move { r.ok() })
            .map(|rc| rc.metadata.generation.expect("generation set"))
            .collect()
            .await;

        assert_eq!(
            passed,
            vec![1, 2],
            "the status-only event at generation 1 must be dropped and the \
             generation-2 event kept"
        );
    }

    /// The owned-HPA watch's triggers as [`run_on`] builds them: an HPA status
    /// write that only moves `currentMetrics` queues no reconcile, one that
    /// moves `desiredReplicas` does, a recreated HPA (new uid) passes as a new
    /// object, and a deletion passes only when the deleted HPA's last state
    /// moved the key.
    #[tokio::test]
    async fn hpa_watch_drops_metric_only_status_writes() {
        use futures::stream;
        use watcher::Event;

        let hpa = |uid: &str, desired: i32, utilization: i32| -> HorizontalPodAutoscaler {
            serde_json::from_value(serde_json::json!({
                "metadata": { "name": "rc-gateway", "namespace": "default", "uid": uid },
                "status": { "desiredReplicas": desired, "currentMetrics": [{
                    "type": "Resource", "resource": { "name": "cpu",
                        "current": { "averageUtilization": utilization } } }] },
            }))
            .expect("HPA parses")
        };
        let events: Vec<Result<Event<HorizontalPodAutoscaler>, watcher::Error>> = vec![
            Ok(Event::Init),
            Ok(Event::InitApply(hpa("a", 3, 50))),
            Ok(Event::InitDone),
            Ok(Event::Apply(hpa("a", 3, 61))),
            Ok(Event::Apply(hpa("a", 3, 72))),
            Ok(Event::Apply(hpa("a", 4, 72))),
            Ok(Event::Delete(hpa("a", 4, 72))),
            Ok(Event::Apply(hpa("b", 4, 72))),
            Ok(Event::Delete(hpa("b", 5, 72))),
        ];
        let passed: Vec<(String, i32)> = owned_hpa_triggers(stream::iter(events))
            .filter_map(|r| async move { r.ok() })
            .map(|hpa| {
                (
                    hpa.metadata.uid.unwrap_or_default(),
                    hpa.status.map(|s| s.desired_replicas).unwrap_or_default(),
                )
            })
            .collect()
            .await;
        assert_eq!(
            passed,
            vec![
                ("a".to_string(), 3),
                ("a".to_string(), 4),
                ("b".to_string(), 4),
                ("b".to_string(), 5),
            ]
        );
    }

    /// An owned HPA the list returned without a uid is not deleted: no
    /// request is sent (the client points at a port nothing serves, so a sent
    /// request would fail as a `Kube` error instead), and the error surfaces
    /// as `Degraded` reason `AutoscalingHpaUidMissing`.
    #[tokio::test]
    async fn an_owned_hpa_listed_without_a_uid_is_not_deleted() {
        let hpas: Api<HorizontalPodAutoscaler> = Api::namespaced(unreachable_client(), "default");
        let err = delete_listed_hpa(&hpas, "rc-gateway", None)
            .await
            .expect_err("a uid-less delete fails");
        assert!(
            matches!(&err, Error::AutoscalingHpaUidMissing { name } if name == "rc-gateway"),
            "{err:?}"
        );
        let (reason, message) = degraded_reason(&err);
        assert_eq!(reason, "AutoscalingHpaUidMissing");
        assert!(message.contains("rc-gateway"), "{message}");
        assert!(
            matches!(
                delete_listed_hpa(&hpas, "rc-gateway", Some("hpa-uid")).await,
                Err(Error::Kube(_))
            ),
            "with a uid the delete is sent"
        );
    }

    /// A pass whose HPA list did not replace the report writes the stored
    /// `AutoscalingDegraded` back as it was, its observedGeneration included;
    /// once a listing replaces the report the condition carries the pass's
    /// generation.
    #[test]
    fn a_failed_hpa_list_keeps_the_stored_degraded_condition() {
        let stored = Condition {
            r#type: CONDITION_TYPE_AUTOSCALING_DEGRADED.to_string(),
            status: "True".to_string(),
            observed_generation: Some(3),
            last_transition_time: Some("2026-11-16T00:00:00Z".to_string()),
            reason: AUTOSCALING_DEGRADED_REASON.to_string(),
            message: "gateway: ScalingActive=False".to_string(),
        };
        let status = RavelClusterStatus {
            conditions: vec![stored.clone()],
            ..RavelClusterStatus::default()
        };
        let mut state = AutoscalingState::from_status(Some(&status));
        let mut conditions = Vec::new();
        apply_pass_autoscaling_conditions(
            &mut conditions,
            &spec_with_affinity(None),
            &state,
            Some(7),
        );
        assert_eq!(conditions, vec![stored.clone()]);

        state.set_hpa_report(crate::autoscaling::HpaReport {
            replicas: Vec::new(),
            degraded: Some(stored.message.clone()),
        });
        let mut conditions = Vec::new();
        apply_pass_autoscaling_conditions(
            &mut conditions,
            &spec_with_affinity(None),
            &state,
            Some(7),
        );
        let [fresh] = conditions.as_slice() else {
            panic!("one condition expected: {conditions:?}");
        };
        assert_eq!(fresh.observed_generation, Some(7));
        assert_eq!(fresh.message, stored.message);
    }

    /// A repeated pass with identical inputs leaves each condition's
    /// `lastTransitionTime` untouched: [`preserve_transition_times`] carries it
    /// forward from the previous status whenever the `status` value is unchanged,
    /// so a Failed hold rewritten pass after pass does not stamp a new timestamp
    /// (which is what the primary watch would otherwise see as a change).
    #[test]
    fn repeated_failed_pass_keeps_last_transition_time() {
        let message = "store qualification failed after 3 consecutive attempt(s): \
                       backend rejected CAS retrying now"
            .to_string();
        let store_qualified = condition(
            "StoreQualified",
            false,
            Some(7),
            STORE_QUALIFIED_FAILED_REASON,
            &message,
        );
        // The Failed hold's status: Available=False plus StoreQualified=False,
        // exactly as `reconcile_inner` assembles it.
        let built = build_status(
            None,
            None,
            None,
            None,
            Some((STORE_QUALIFIED_FAILED_REASON, message.as_str())),
            PersistedStatus::default(),
            vec![store_qualified.clone()],
        );

        // The previous status: the same conditions with a fixed, distinctive
        // transition time. A fresh build stamps "now"; preservation must replace
        // it with this value because the status did not transition.
        let sentinel = "2000-01-01T00:00:00Z";
        let previous: Vec<Condition> = built
            .conditions
            .iter()
            .map(|c| Condition {
                last_transition_time: Some(sentinel.to_string()),
                ..c.clone()
            })
            .collect();

        let preserved = preserve_transition_times(built.conditions.clone(), &previous);
        assert!(
            !preserved.is_empty(),
            "the Failed hold records at least Available and StoreQualified"
        );
        for c in &preserved {
            assert_eq!(
                c.last_transition_time.as_deref(),
                Some(sentinel),
                "{} did not transition, so its lastTransitionTime must be carried \
                 forward unchanged",
                c.r#type
            );
        }
    }

    /// When a condition actually transitions (its `status` value flips),
    /// [`preserve_transition_times`] keeps the freshly stamped time rather than
    /// the previous one: the timestamp records the last real transition.
    #[test]
    fn transition_restamps_last_transition_time() {
        let fresh = vec![condition(
            "Available",
            true,
            Some(3),
            "MinimumReplicasAvailable",
            "ready",
        )];
        let fresh_time = fresh[0].last_transition_time.clone();
        let previous = vec![Condition {
            r#type: "Available".to_string(),
            status: "False".to_string(),
            observed_generation: Some(2),
            last_transition_time: Some("2000-01-01T00:00:00Z".to_string()),
            reason: "MinimumReplicasUnavailable".to_string(),
            message: "waiting".to_string(),
        }];

        let preserved = preserve_transition_times(fresh, &previous);
        assert_eq!(
            preserved[0].last_transition_time, fresh_time,
            "a False -> True transition must keep the new timestamp, not the \
             previous one"
        );
        assert_ne!(
            preserved[0].last_transition_time.as_deref(),
            Some("2000-01-01T00:00:00Z"),
        );
    }

    /// #147 (ADR-0076 decision 2 / ADR-0052): `reconcile_shard_overrides` is
    /// the exact function `reconcile_inner` calls when `spec.shardOverrides`
    /// names at least one tenant, so testing it directly here exercises the
    /// real controller entry point rather than a test-only stand-in
    /// (mirroring how `reconcile_sys_auth`, not a mocked `reconcile_inner`,
    /// is the unit under test above -- a full `kube::Client` is out of scope
    /// to mock either way).
    mod shard_overrides {
        use ravel_catalog::AbsentPolicy;

        use super::*;

        fn test_spec(shards: u32) -> RavelClusterSpec {
            RavelClusterSpec {
                image: "ravel:dev".to_string(),
                image_pull_policy: None,
                shards,
                storage: crate::crd::StorageSpec {
                    s3: Some(crate::crd::S3Spec {
                        bucket: "b".to_string(),
                        region: "us-east-1".to_string(),
                        endpoint: None,
                        allow_http: false,
                        upload_integrity: Default::default(),
                        request_stored_checksum: true,
                        auth: Default::default(),
                        credentials_secret_ref: Some(LocalSecretRef {
                            name: "creds".to_string(),
                        }),
                    }),
                    azure: None,
                },
                tenant_tokens_secret_ref: None,
                deployment_key_secret_ref: None,
                audit_token_key_secret_ref: None,
                gateway: Default::default(),
                query: Default::default(),
                maintain: Default::default(),
                probes: Default::default(),
                gc: None,
                retention: None,
                shard_overrides: None,
                no_declared_stat_aggregates: false,
                admin_listener: None,
            }
        }

        fn overrides(tenants: &[(&str, u32)], lead_hours: u32) -> ShardOverridesSpec {
            ShardOverridesSpec {
                tenants: tenants
                    .iter()
                    .map(|(name, count)| (name.to_string(), *count))
                    .collect(),
                lead_hours,
            }
        }

        async fn seed_record(store: &dyn ObjectStoreBackend, tenant: &str, shard_count: u32) {
            let hash = tenant_hash_for(tenant, None);
            ravel_catalog::validate_or_adopt(
                store,
                &hash,
                Signal::Metrics,
                shard_count,
                1_000,
                AbsentPolicy::CreateFromConfig,
            )
            .await
            .expect("seed generation-0 record");
        }

        async fn last_shard_count(store: &dyn ObjectStoreBackend, tenant: &str) -> Option<u32> {
            let hash = tenant_hash_for(tenant, None);
            ravel_catalog::read_generations_from_store(store, &hash, Signal::Metrics)
                .await
                .expect("read succeeds")
                .and_then(|gens| gens.last().map(|g| g.shard_count))
        }

        #[tokio::test]
        async fn appends_a_generation_when_the_target_differs_from_the_last_generation() {
            let store = memory_store();
            seed_record(&store, "acme", 4).await;

            let spec = test_spec(4);
            let ovr = overrides(&[("acme", 1)], MIN_RESHARD_LEAD_HOURS);
            reconcile_shard_overrides(&spec, &ovr, None, &store, 10 * RESHARD_NS_PER_HOUR).await;

            assert_eq!(
                last_shard_count(&store, "acme").await,
                Some(1),
                "the reconcile step must drive a real append_generation call"
            );
        }

        #[tokio::test]
        async fn is_a_no_op_when_the_target_already_matches_the_last_generation() {
            let store = memory_store();
            seed_record(&store, "acme", 4).await;

            let spec = test_spec(4);
            let ovr = overrides(&[("acme", 4)], MIN_RESHARD_LEAD_HOURS);
            reconcile_shard_overrides(&spec, &ovr, None, &store, 10 * RESHARD_NS_PER_HOUR).await;

            let hash = tenant_hash_for("acme", None);
            let generations =
                ravel_catalog::read_generations_from_store(&store, &hash, Signal::Metrics)
                    .await
                    .expect("read succeeds")
                    .expect("record exists");
            assert_eq!(
                generations.len(),
                1,
                "an already-converged tenant must not append a redundant generation"
            );
        }

        /// One tenant with no provisioning record must not block a sibling
        /// tenant's reshard: best-effort per (tenant, signal), matching
        /// `reconcile_sys_auth`'s per-tenant-collision property.
        #[tokio::test]
        async fn one_unprovisioned_tenant_does_not_block_another_tenants_reshard() {
            let store = memory_store();
            seed_record(&store, "acme", 4).await;
            // "globex" never had a provisioning record written.

            let spec = test_spec(4);
            let ovr = overrides(&[("acme", 1), ("globex", 2)], MIN_RESHARD_LEAD_HOURS);
            reconcile_shard_overrides(&spec, &ovr, None, &store, 10 * RESHARD_NS_PER_HOUR).await;

            assert_eq!(last_shard_count(&store, "acme").await, Some(1));
            assert_eq!(
                last_shard_count(&store, "globex").await,
                None,
                "globex has no record to reshard and must stay untouched"
            );
        }

        #[tokio::test]
        async fn reshard_tenant_signal_rejects_lead_hours_below_the_minimum_before_any_store_access()
         {
            let store = memory_store();
            // No record seeded at all: the lead-hours check must fire before
            // reshard_tenant_signal ever reaches the store.
            let hash = tenant_hash_for("acme", None);

            let err = reshard_tenant_signal(
                &store,
                &hash,
                Signal::Metrics,
                8,
                MIN_RESHARD_LEAD_HOURS - 1,
                10 * RESHARD_NS_PER_HOUR,
            )
            .await
            .expect_err("a lead below the minimum must be rejected, not clamped up");
            assert!(
                matches!(err, ShardOverrideError::LeadHoursTooShort { lead_hours: 1 }),
                "err: {err}"
            );
            assert_eq!(
                last_shard_count(&store, "acme").await,
                None,
                "the rejection must happen before any store access"
            );
        }

        #[tokio::test]
        async fn reshard_tenant_signal_rejects_when_no_provisioning_record_exists() {
            let store = memory_store();
            let hash = tenant_hash_for("acme", None);

            let err = reshard_tenant_signal(
                &store,
                &hash,
                Signal::Metrics,
                8,
                MIN_RESHARD_LEAD_HOURS,
                10 * RESHARD_NS_PER_HOUR,
            )
            .await
            .expect_err("resharding a tenant with no provisioning record must be refused");
            assert!(
                matches!(
                    err,
                    ShardOverrideError::Provisioning(
                        ravel_catalog::ProvisioningError::NoRecordToReshard { .. }
                    )
                ),
                "err: {err}"
            );
        }

        #[tokio::test]
        async fn reshard_tenant_signal_rejects_a_same_count_target_without_clamping() {
            let store = memory_store();
            seed_record(&store, "acme", 4).await;
            let hash = tenant_hash_for("acme", None);

            let err = reshard_tenant_signal(
                &store,
                &hash,
                Signal::Metrics,
                4,
                MIN_RESHARD_LEAD_HOURS,
                10 * RESHARD_NS_PER_HOUR,
            )
            .await
            .expect_err("a same-count target is a no-op and must be refused, not silently ok");
            assert!(
                matches!(
                    err,
                    ShardOverrideError::Provisioning(
                        ravel_catalog::ProvisioningError::ReshardSameCount { shard_count: 4 }
                    )
                ),
                "err: {err}"
            );
            assert_eq!(
                last_shard_count(&store, "acme").await,
                Some(4),
                "no new generation must have been appended"
            );
        }

        #[tokio::test]
        async fn reshard_tenant_signal_rejects_an_out_of_range_count() {
            let store = memory_store();
            seed_record(&store, "acme", 4).await;
            let hash = tenant_hash_for("acme", None);

            let err = reshard_tenant_signal(
                &store,
                &hash,
                Signal::Metrics,
                0,
                MIN_RESHARD_LEAD_HOURS,
                10 * RESHARD_NS_PER_HOUR,
            )
            .await
            .expect_err("shard count 0 is out of range and must be refused");
            assert!(
                matches!(
                    err,
                    ShardOverrideError::Provisioning(
                        ravel_catalog::ProvisioningError::ReshardCountOutOfRange { shard_count: 0 }
                    )
                ),
                "err: {err}"
            );
        }

        /// A transient CAS conflict on the first `append_generation` write
        /// must be absorbed by `reshard_tenant_signal`'s own retry loop (the
        /// operator's, not `ravel-cli provision reshard`'s -- that CLI
        /// command has no retry loop of its own).
        #[tokio::test]
        async fn reshard_tenant_signal_retries_a_transient_cas_conflict() {
            use ravel_object_store::fault::{
                FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
            };

            let base = memory_store();
            seed_record(&base, "acme", 4).await;
            let hash = tenant_hash_for("acme", None);

            let plan = FaultPlan::empty().with_rule(
                Rule::new(Op::Put, ScriptedFault::FailedConditionalWrite)
                    .with_key_contains("prov")
                    .with_occurrence(Occurrence::Nth(1)),
            );
            let store = FaultStore::new(base, plan);

            let outcome = reshard_tenant_signal(
                &store,
                &hash,
                Signal::Metrics,
                8,
                MIN_RESHARD_LEAD_HOURS,
                10 * RESHARD_NS_PER_HOUR,
            )
            .await
            .expect("the retry must absorb one transient CAS conflict");
            assert_eq!(outcome.generation, 1);

            assert_eq!(
                store.fault_count(Op::Put, FaultKind::FailedConditionalWrite),
                1,
                "the injected conflict must actually have fired"
            );
            assert_eq!(
                last_shard_count(&store, "acme").await,
                Some(8),
                "the retried attempt must have succeeded"
            );
        }

        fn fixed_now_ns() -> i64 {
            10 * RESHARD_NS_PER_HOUR
        }

        /// Run [`converge_store_state`] with a build closure that counts its
        /// calls and hands out `store`; returns the count.
        async fn converge_counting_builds(
            spec: &RavelClusterSpec,
            deployment_key: Option<&[u8; 32]>,
            token_values: &BTreeMap<String, Vec<u8>>,
            store: Arc<dyn ObjectStoreBackend>,
        ) -> usize {
            let builds = std::sync::atomic::AtomicUsize::new(0);
            converge_store_state(spec, deployment_key, token_values, fixed_now_ns, || {
                builds.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async move { Ok(store) }
            })
            .await
            .expect("converges");
            builds.load(std::sync::atomic::Ordering::SeqCst)
        }

        /// With both a deployment key and shard overrides, one pass builds
        /// the operator's store once and both steps write through it.
        #[tokio::test]
        async fn one_pass_builds_the_store_once_for_sys_auth_and_the_reshard() {
            let deployment_key = [1u8; 32];
            let store: Arc<dyn ObjectStoreBackend> = Arc::new(memory_store());
            let hash = tenant_hash_for("acme", Some(&deployment_key));
            ravel_catalog::validate_or_adopt(
                store.as_ref(),
                &hash,
                Signal::Metrics,
                4,
                1_000,
                AbsentPolicy::CreateFromConfig,
            )
            .await
            .expect("seed generation-0 record");
            let mut spec = test_spec(4);
            spec.shard_overrides = Some(overrides(&[("acme", 1)], MIN_RESHARD_LEAD_HOURS));
            let token_values = BTreeMap::from([("acme".to_string(), b"token-a".to_vec())]);

            let builds = converge_counting_builds(
                &spec,
                Some(&deployment_key),
                &token_values,
                Arc::clone(&store),
            )
            .await;
            assert_eq!(builds, 1);

            let (map, _) = ravel_catalog::read_auth_map(store.as_ref(), &deployment_key)
                .await
                .expect("read succeeds")
                .expect("sys/auth converged");
            assert_eq!(map.entries.len(), 1);
            let generations =
                ravel_catalog::read_generations_from_store(store.as_ref(), &hash, Signal::Metrics)
                    .await
                    .expect("read succeeds")
                    .expect("record exists");
            assert_eq!(generations.last().map(|g| g.shard_count), Some(1));
        }

        /// Each step alone builds once; neither builds nothing.
        #[tokio::test]
        async fn the_store_is_built_only_when_a_step_needs_it() {
            let deployment_key = [1u8; 32];
            let token_values = BTreeMap::new();
            let store = || -> Arc<dyn ObjectStoreBackend> { Arc::new(memory_store()) };
            let mut with_overrides = test_spec(4);
            with_overrides.shard_overrides =
                Some(overrides(&[("acme", 1)], MIN_RESHARD_LEAD_HOURS));
            let mut empty_overrides = test_spec(4);
            empty_overrides.shard_overrides = Some(overrides(&[], MIN_RESHARD_LEAD_HOURS));

            for (case, spec, key, expected) in [
                ("neither", test_spec(4), None, 0),
                ("empty shardOverrides", empty_overrides, None, 0),
                (
                    "deployment key only",
                    test_spec(4),
                    Some(&deployment_key),
                    1,
                ),
                ("shardOverrides only", with_overrides, None, 1),
            ] {
                assert_eq!(
                    converge_counting_builds(&spec, key, &token_values, store()).await,
                    expected,
                    "{case}"
                );
            }
        }
    }

    /// A store construction that never answers is cut off after
    /// [`AZURE_AUTH_STORE_BUILD_TIMEOUT`] on tokio's paused clock, and reaches
    /// the same `Degraded` reason a construction error does.
    #[tokio::test(start_paused = true)]
    async fn a_hung_store_construction_times_out_into_the_construction_error_path() {
        let started = tokio::time::Instant::now();
        let hung = bounded_store_construction(std::future::pending::<Result<(), StoreError>>())
            .await
            .expect_err("a hung construction times out");
        // hygiene-allow: wall-clock -- tokio's paused clock, advanced only by the timeout
        assert_eq!(started.elapsed(), AZURE_AUTH_STORE_BUILD_TIMEOUT);
        assert_eq!(AZURE_AUTH_STORE_BUILD_TIMEOUT, Duration::from_secs(30));
        assert!(matches!(hung, Error::Store(StoreError::Timeout)), "{hung}");

        let failed = bounded_store_construction(async {
            Err::<(), _>(StoreError::Permanent("hierarchical namespace".to_string()))
        })
        .await
        .expect_err("a failed construction is an error");
        assert!(matches!(failed, Error::Store(StoreError::Permanent(_))));
        assert_eq!(
            degraded_reason(&hung).0,
            degraded_reason(&failed).0,
            "a timeout and a construction error share one Degraded reason"
        );

        let built = bounded_store_construction(async { Ok::<_, StoreError>(7) })
            .await
            .expect("a prompt construction passes through");
        assert_eq!(built, 7);
    }

    // ---- storage.s3.auth: podIdentity ----

    fn pod_identity_cluster_spec() -> RavelClusterSpec {
        let mut spec = spec_with_affinity(None);
        spec.storage.test_s3_mut().auth = crate::crd::S3AuthSpec::PodIdentity;
        spec.storage.test_s3_mut().credentials_secret_ref = None;
        spec
    }

    /// A `Client` pointed at a port nothing serves: building it makes no
    /// call, and a test that awaits an RPC on it fails loudly.
    fn unreachable_client() -> Client {
        let _ = rustls::crypto::ring::default_provider().install_default();
        Client::try_from(Config::new(
            "http://127.0.0.1:1".parse().expect("valid loopback URI"),
        ))
        .expect("Client builds from a bare Config without contacting anything")
    }

    #[test]
    fn degraded_reason_names_the_pod_identity_failures() {
        let (reason, message) =
            degraded_reason(&Error::Render(RenderError::CredentialsSidecarImageUnset));
        assert_eq!(reason, "CredentialsSidecarImageUnset");
        assert!(message.contains("--credentials-sidecar-image"), "{message}");
        assert!(
            message.contains("RAVEL_CREDENTIALS_SIDECAR_IMAGE"),
            "{message}"
        );

        let missing = crate::pod_identity::AgentEndpoint::resolve(None, None)
            .expect_err("no webhook variables");
        let (reason, message) = degraded_reason(&Error::from(missing));
        assert_eq!(reason, "PodIdentityCredentialsUnavailable");
        assert!(
            message.contains("AWS_CONTAINER_CREDENTIALS_FULL_URI")
                && message.contains("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"),
            "{message}"
        );

        let (reason, _) = degraded_reason(&Error::Render(
            RenderError::StaticCredentialsSecretRefMissing,
        ));
        assert_eq!(reason, "StaticCredentialsSecretRefMissing");
        let (reason, message) =
            degraded_reason(&Error::Render(RenderError::PodIdentityTierOverride {
                tier: "maintain",
            }));
        assert_eq!(reason, "PodIdentityTierOverride");
        assert!(
            message.contains("spec.maintain.credentialsSecretRef"),
            "{message}"
        );
        let (reason, _) = degraded_reason(&Error::Render(RenderError::StorageBackendNotExactlyOne));
        assert_eq!(reason, "StorageBackendNotExactlyOne");
        let (reason, message) = degraded_reason(&Error::Render(RenderError::AzureTierOverride {
            tier: "query",
        }));
        assert_eq!(reason, "AzureTierOverride");
        assert!(
            message.contains("spec.query.credentialsSecretRef"),
            "{message}"
        );
    }

    /// The operator's own store under podIdentity reads no Secret and, with
    /// the webhook variables absent from its environment, fails naming them.
    /// The client is unreachable, so any Secret read would fail differently.
    #[tokio::test]
    async fn the_operator_store_without_pod_identity_env_is_unavailable() {
        if std::env::var_os(crate::pod_identity::ENV_CREDENTIALS_URI).is_some()
            || std::env::var_os(crate::pod_identity::ENV_AUTHORIZATION_TOKEN_FILE).is_some()
        {
            // Running inside a Pod Identity pod: the precondition does not hold.
            return;
        }
        let Err(err) = build_auth_store(
            &unreachable_client(),
            "ns",
            &pod_identity_cluster_spec(),
            &OperatorCredentialCache::default(),
        )
        .await
        else {
            panic!("no Pod Identity environment, yet the store built");
        };
        assert!(
            matches!(
                err,
                Error::PodIdentityCredentialsUnavailable(
                    crate::pod_identity::PodIdentityError::MissingEnvironment { .. }
                )
            ),
            "{err:?}"
        );
    }

    /// Under podIdentity no credential Secret is read, a leftover shared ref
    /// included: the unreachable client would fail any read.
    #[tokio::test]
    async fn pod_identity_reads_no_credential_secret() {
        let mut spec = pod_identity_cluster_spec();
        spec.storage.test_s3_mut().credentials_secret_ref = Some(LocalSecretRef {
            name: "deleted-long-ago".to_string(),
        });
        let versions = resolve_credential_resource_versions(&unreachable_client(), "ns", &spec)
            .await
            .expect("no read is attempted");
        assert!(versions.is_empty());
        assert_eq!(shared_credentials_rv(&spec, &versions), None);
    }

    /// The operator's store config under podIdentity: inline keys plus the
    /// session token, no file, static auth.
    #[test]
    fn the_operator_store_config_carries_the_session_token_in_memory() {
        let mut config = auth_store_config(
            &pod_identity_cluster_spec(),
            "ASIA".to_string(),
            "secret".to_string(),
        )
        .expect("config");
        config.session_token = Some("session".to_string());
        assert_eq!(config.auth, ravel_object_store::s3::S3AuthMode::Static);
        assert_eq!(config.credentials_file, None);
        assert_eq!(config.session_token.as_deref(), Some("session"));
    }
}
