//! Builds the configured `ObjectStoreBackend` (memory, S3, GCS or Azure) and
//! enforces the mandatory-capability contract before the backend is used.

use std::sync::Arc;

use crate::config::{Cli, Mode, StoreKind};
use bytes::Bytes;
use ravel_cache::{Cache, CacheLimits, DiskCache, TieredCache};
use ravel_object_store::azure::{AzureConfig, AzureStore};
use ravel_object_store::gcs::{GcsConfig, GcsStore};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::s3::{S3AuthMode, S3Config, S3Store};
use ravel_object_store::{
    Capabilities, ClassedStore, DelimitedList, ForTask, GetOutcome, GetRange, InstrumentedStore,
    KmsRoutingStore, ListPage, MultipartUpload, ObjectMeta, ObjectStoreBackend, PageToken, Pin,
    PinnedRead, PutOptions, PutOutcome, SchedulerConfig, StoreError, StoreMetrics, StoreTask,
};

/// RAM cache single-entry cap (ADR-0046): comfortably larger than any one
/// planned byte range this process fetches (`ravel_query::fetcher`'s
/// suffix/coalesce/whole-object thresholds all stay well under this), so a
/// legitimate cache admission is never rejected for size.
const CACHE_MAX_ENTRY_BYTES: u64 = 64 * 1024 * 1024;

/// RAM cache entry-count cap (ADR-0046): high enough that `--cache-max-bytes`,
/// not this count, is what drives eviction in practice.
const CACHE_MAX_ENTRIES: usize = 1_000_000;

/// Build the ADR-0046 read cache from CLI config as a [`ravel_query::ReadCache`]
/// (RAM-only or RAM-over-disk), or `None` when `--disable-cache` is set or
/// `cache_max_bytes` is `0`. `None` must leave query behavior byte-for-byte identical to a build with no cache
/// wiring at all: callers pass it to
/// `SegmentFetcher`/`LogSegmentFetcher`/`QueryEngine`'s `with_cache` only when
/// `Some`.
///
/// `cache_max_bytes` is the RESOLVED `--cache-max-bytes`
/// (`ResolvedPerformanceDefaults::cache_max_bytes`, issue #1141), passed in
/// rather than read off `cli`: an unset flag is a share of the host's memory,
/// and reading the raw `Option` here would silently cache 256 MiB on a host
/// whose startup log announced 24 GiB.
///
/// `0` is the disabled sentinel, as `byte_cache_max_bytes` is for the catalog
/// byte cache (`query::build_catalog`): a gateway resolves both ceilings to `0`
/// when neither flag is set, and a zero-capacity cache would still count
/// misses on `/metrics` and, under `--cache-dir`, run the disk tier's age
/// sweep over a directory it can never fill.
///
/// With no `--cache-dir`, this returns [`ravel_query::ReadCache::Ram`], byte-for-byte
/// the pre-#97 RAM-only cache (same `--cache-max-bytes` budget and the same
/// [`CACHE_MAX_ENTRY_BYTES`]/[`CACHE_MAX_ENTRIES`] constants).
///
/// With `--cache-dir` set, this returns [`ravel_query::ReadCache::Tiered`]: the RAM
/// tier at the exact same limits as the RAM-only path, over a [`DiskCache`] at
/// `dir`. There is no dedicated CLI flag for disk-tier capacity, and this task
/// adds none, so the disk tier's [`CacheLimits`] reuse the SAME
/// `--cache-max-bytes` number and the SAME two constants as the RAM tier. A
/// reader must not assume `--cache-max-bytes` bounds only RAM once a disk tier
/// exists: it bounds each tier to that number independently.
///
/// [`DiskCache::new`] spawns the ADR-0064 background age-sweep and so must run
/// inside a Tokio runtime; `build_store`'s caller (`main`) is `#[tokio::main]`,
/// so this holds on every `--cache-dir` startup.
pub fn build_cache(cli: &Cli, cache_max_bytes: u64) -> Option<ravel_query::ReadCache> {
    if cli.cache.disable_cache || cache_max_bytes == 0 {
        return None;
    }
    let ram_limits = CacheLimits::new(cache_max_bytes, CACHE_MAX_ENTRIES, CACHE_MAX_ENTRY_BYTES)
        .with_bulk_share(cli.cache.cache_bulk_share);
    match &cli.cache.cache_dir {
        None => Some(ravel_query::ReadCache::Ram(Arc::new(Cache::new(
            ram_limits,
        )))),
        Some(dir) => {
            // The disk tier mirrors the RAM tier's capacity from the same
            // `--cache-max-bytes` number and the same two constants. The
            // `"store"` namespace (issue #671) keeps this fetcher cache's files
            // in `dir/store/`, disjoint from the catalog byte cache that shares
            // the same `--cache-dir`, so the two never collide, double-count, or
            // evict each other's entries.
            let disk = DiskCache::new_in_namespace(dir.clone(), "store", ram_limits);
            let tiered = TieredCache::new(Cache::new(ram_limits), disk);
            Some(ravel_query::ReadCache::Tiered(Arc::new(tiered)))
        }
    }
}

/// A constructed backend under-reports a capability Ravel's commit protocol
/// and catalog require in production. Startup aborts here rather than trusting
/// a durability guarantee the backend does not provide: the check is not
/// decorative. See docs/object-store-contract.md "Mandatory capabilities".
#[derive(Debug)]
pub struct UnsatisfiedCapabilities {
    /// Comma-separated mandatory flags the backend reports as unsupported.
    pub missing: String,
}

impl std::fmt::Display for UnsatisfiedCapabilities {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "object store backend does not satisfy mandatory capabilities \
             (unsupported: {}); refusing to start. Every flag in the \
             mandatory-capabilities table must be supported by the durable \
             backend (docs/object-store-contract.md \"Mandatory capabilities\").",
            self.missing
        )
    }
}

impl std::error::Error for UnsatisfiedCapabilities {}

/// The capability set required for `mode`. Every mode requires
/// [`Capabilities::mandatory`]; [`Mode::Maintain`] additionally requires
/// `multipart`, because compaction is the only path that writes multipart
/// objects (large L1/L2 parts) and ingest/query never need it. Multipart is
/// NOT made globally mandatory: a gateway/query deployment keeps the base
/// `mandatory()` set exactly (see `Capabilities::mandatory`). This is the
/// per-mode view; startup checks [`required_capabilities_for`], under which a
/// `--mode all` process that runs the maintenance loop needs multipart too.
///
/// `upload_checksum` is not required by any mode, including maintain, and no
/// mode may add it. Unlike `multipart`, which one mode genuinely needs, it is
/// not something every durable backend supplies: `GcsStore` and `AzureStore`
/// declare it false, and the `object_store` S3 client cannot put a
/// caller-supplied CRC32C on the wire at all (see the
/// `Capabilities::mandatory` doc). Gating startup on it rejected every
/// S3-compatible endpoint in every mode. Read-time integrity still comes
/// from the segment crc32c hierarchy and `put()`'s local pre-flight check.
pub fn required_capabilities(mode: Mode) -> Capabilities {
    required_capabilities_for(matches!(mode, Mode::Maintain))
}

/// The capability set a process requires: [`Capabilities::mandatory`], plus
/// `multipart` when it runs the maintenance loop. That is [`Mode::Maintain`]
/// and [`Mode::All`] without `--disable-maintenance`
/// ([`Cli::runs_maintenance`]), so this is what startup checks; the per-mode
/// [`required_capabilities`] is the `--mode maintain` view of it.
pub fn required_capabilities_for(runs_maintenance: bool) -> Capabilities {
    let mut required = Capabilities::mandatory();
    if runs_maintenance {
        required.multipart = true;
    }
    required
}

/// The required flags a backend reports as unsupported, for the error text.
/// Mirrors [`Capabilities::satisfies`]; kept in sync field-for-field so the
/// diagnostic never disagrees with the gate that produced it.
fn missing_capabilities(caps: &Capabilities, required: &Capabilities) -> Vec<&'static str> {
    let mut missing = Vec::new();
    if required.consistent_read && !caps.consistent_read {
        missing.push("consistent_read");
    }
    if required.consistent_list && !caps.consistent_list {
        missing.push("consistent_list");
    }
    if required.create_if_absent && !caps.create_if_absent {
        missing.push("create_if_absent");
    }
    if required.cas_version && !caps.cas_version {
        missing.push("cas_version");
    }
    if required.suffix_range && !caps.suffix_range {
        missing.push("suffix_range");
    }
    if required.upload_checksum && !caps.upload_checksum {
        missing.push("upload_checksum");
    }
    if required.prefix_list && !caps.prefix_list {
        missing.push("prefix_list");
    }
    if required.multipart && !caps.multipart {
        missing.push("multipart");
    }
    missing
}

/// Enforce the capability contract for `mode` against a constructed backend.
///
/// A backend that under-reports any required capability (see
/// [`required_capabilities`]) must not carry production durability, so this
/// returns [`UnsatisfiedCapabilities`] listing the offending flags instead of
/// letting the server start. Every mode enforces [`Capabilities::mandatory`];
/// [`Mode::Maintain`] additionally enforces `multipart`. This is the
/// enforcement the struct doc on [`Capabilities`] refers to.
pub fn check_capabilities(
    backend: &dyn ObjectStoreBackend,
    mode: Mode,
) -> Result<(), UnsatisfiedCapabilities> {
    check_required_capabilities(backend, &required_capabilities(mode))
}

/// [`check_capabilities`] against an explicit `required` set, such as
/// [`required_capabilities_for`]'s.
pub fn check_required_capabilities(
    backend: &dyn ObjectStoreBackend,
    required: &Capabilities,
) -> Result<(), UnsatisfiedCapabilities> {
    let required = *required;
    let caps = backend.capabilities();
    if caps.satisfies(&required) {
        Ok(())
    } else {
        Err(UnsatisfiedCapabilities {
            missing: missing_capabilities(&caps, &required).join(", "),
        })
    }
}

/// Backward-compatible mandatory-only check (every process that runs no
/// maintenance loop). Kept as a thin wrapper over [`check_capabilities`] for
/// callers and tests that only care about the always-mandatory set.
pub fn check_mandatory_capabilities(
    backend: &dyn ObjectStoreBackend,
) -> Result<(), UnsatisfiedCapabilities> {
    check_capabilities(backend, Mode::All)
}

/// Build the configured backend, wrap it in the instrumentation decorator,
/// enforce the capability contract for `cli.mode`, and build the ADR-0046
/// read cache from the same CLI config.
///
/// Returns the store the whole process shares, the metrics handle the
/// decorator counts into, and the cache (`None` when `--disable-cache`).
/// Every backend is wrapped, unconditionally and in every mode: the decorator
/// is observability only, never correctness-bearing, and wrapping is a zero
/// behavior change (results forward verbatim and `capabilities()` passes
/// through), so there is no configuration to get wrong and no "instrumented
/// vs not" pair of behaviors to reason about. Because capabilities pass
/// through, the gate below still checks the real backend's declaration.
///
/// The store metrics handle is not yet exposed on any scrape endpoint; it is
/// returned so the caller can hold it for that later work. The cache is
/// exposed: the caller attaches it to the query fetchers via their existing
/// `with_cache` builders.
///
/// The two store handles ([`Self::foreground`], [`Self::background`]) come from
/// a [`ClassedStore`] (ADR-0070 decision 1) wrapping the instrumented backend
/// chain. In the default passthrough construction (decision 2, when
/// `--store-scheduling` is off) both are the same `Arc` as the instrumented
/// store verbatim: `Arc::ptr_eq(&foreground, &background)` holds and there is
/// no scheduling, no added latency, and no per-class metrics. When
/// `--store-scheduling` is on they are two distinct scheduled handles sharing
/// one `RequestScheduler`, and [`Self::classed`] exposes the per-class metrics.
pub struct BuiltStore {
    /// The foreground, ack-bearing store handle: ingest, query, and catalog
    /// paths use this. In passthrough it is the instrumented backend verbatim.
    pub foreground: Arc<dyn ObjectStoreBackend>,
    /// The background maintenance store handle: the maintain, fold, and scrub
    /// loops use this. In passthrough it is the same `Arc` as `foreground`.
    pub background: Arc<dyn ObjectStoreBackend>,
    /// The metrics handle the instrumentation decorator counts every op into,
    /// served at `GET /metrics`. Shared by both class handles (the decorator
    /// sits under the [`ClassedStore`], so it counts foreground and background
    /// traffic alike). Distinct from the per-class metrics on [`Self::classed`].
    pub metrics: Arc<StoreMetrics>,
    /// The ADR-0046 read cache (RAM-only, or RAM-over-disk when `--cache-dir` is
    /// set), `None` when `--disable-cache` is set or the ceiling resolves to
    /// `0`. The caller attaches it to the
    /// query fetchers via their existing `with_cache` builders.
    pub cache: Option<ravel_query::ReadCache>,
    /// A handle onto the live [`KmsRoutingStore`] embedded in the backend chain,
    /// `Some` only when `--tenant-kms-config` is set on `--store s3`.
    ///
    /// It exists because `build_store` runs before the tenant-hash scheme is
    /// installed (see `main.rs`'s ordering note on its `build_store` call):
    /// hashing a tenant name to register its key with
    /// `KmsRoutingStore::set_tenant_key` needs `TenantId::hash()`, which is not
    /// valid to call yet at this point in startup. `main.rs` holds this handle
    /// and calls [`crate::tenant_kms::configure_tenant_kms`] on it once the
    /// scheme is installed. `None` when no `KmsRoutingStore` was inserted at all
    /// (either `--store memory`, or `--store s3` with no `--tenant-kms-config`).
    pub kms: Option<Arc<KmsRoutingStore>>,
    /// The concrete base [`S3Store`] every other handle wraps, `Some` only on
    /// `--store s3`. The bucket-protection startup gate reads the bucket's
    /// control plane through it: every wrapper above it is an
    /// `ObjectStoreBackend`, and a store reached only through that contract
    /// reports every bucket-protection condition unknown. Under
    /// `--tenant-kms-config` this is the store the [`KmsRoutingStore`] wraps as
    /// its default; each per-tenant store it builds clones the same config with
    /// only the SSE-KMS key changed, so this one bucket is every tenant's.
    pub s3: Option<Arc<S3Store>>,
    /// The [`ClassedStore`] both handles were drawn from. Held so the per-class
    /// [`ClassedStore::metrics`] blocks (the `{class}` metric dimension) stay
    /// reachable; wiring them onto the `/metrics` scrape is later work.
    /// `None`-valued per-class metrics in passthrough mode.
    pub classed: Arc<ClassedStore>,
}

/// The handles [`crate::start`] gives its subsystems, each tagged with the task
/// its calls count under (ADR-5559 decision 1). The tag is on the outside of
/// the class handles, so every one of them still shares the one scheduler.
///
/// Built by consuming the two class handles: `start` has no untagged handle
/// left to pass on.
pub(crate) struct TaskStores {
    /// The ingest pipelines: routers, metadata sink, provisioning records,
    /// idempotency markers.
    pub(crate) ingest: Arc<dyn ObjectStoreBackend>,
    /// The read path. Each call takes the task of the read phase it is in.
    pub(crate) query: Arc<dyn ObjectStoreBackend>,
    /// Startup checks, the store probe, the lifecycle refresh, `sys/` records,
    /// and what has no task of its own: the alert evaluator, the query audit
    /// pipeline and the Ravel Agents store.
    pub(crate) control: Arc<dyn ObjectStoreBackend>,
    /// `control` in the background class, for the `sys/compat` view.
    pub(crate) control_background: Arc<dyn ObjectStoreBackend>,
    /// The calls of the server catalog's own folds.
    pub(crate) catalog_fold: Arc<dyn ObjectStoreBackend>,
    /// The scheduled and the on-demand fold's calls around the catalog's.
    pub(crate) fold: Arc<dyn ObjectStoreBackend>,
    /// The maintenance loop and the scrubber. The loop derives the handles of
    /// its compactions and of its `sys/maintain/` heartbeats and memo snapshots
    /// from this one.
    pub(crate) maintenance: Arc<dyn ObjectStoreBackend>,
}

impl TaskStores {
    pub(crate) fn new(
        foreground: Arc<dyn ObjectStoreBackend>,
        background: Arc<dyn ObjectStoreBackend>,
    ) -> Self {
        TaskStores {
            ingest: foreground.for_task(StoreTask::Ingest),
            query: foreground.for_query(),
            control: foreground.for_task(StoreTask::Control),
            control_background: background.for_task(StoreTask::Control),
            catalog_fold: foreground.for_task(StoreTask::Fold),
            fold: background.for_task(StoreTask::Fold),
            maintenance: background.for_task(StoreTask::Maintenance),
        }
    }
}

/// Delegates every [`ObjectStoreBackend`] method to a shared handle. Exists
/// only so the same [`KmsRoutingStore`] instance can be both the backend
/// [`InstrumentedStore`] wraps for live traffic, and a handle `build_store`
/// returns separately for `main.rs` to call `set_tenant_key` on later:
/// `InstrumentedStore<S>` owns its `S` by value, so wrapping `KmsRoutingStore`
/// directly would leave no other way to reach the same instance afterward.
struct SharedKmsStore(Arc<KmsRoutingStore>);

#[async_trait::async_trait]
impl ObjectStoreBackend for SharedKmsStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.0.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.0.get(key, range).await
    }

    async fn get_pinned(
        &self,
        key: &str,
        range: GetRange,
        pin: &Pin,
    ) -> Result<PinnedRead, StoreError> {
        self.0.get_pinned(key, range, pin).await
    }

    async fn get_with_pin(&self, key: &str, range: GetRange) -> Result<PinnedRead, StoreError> {
        self.0.get_with_pin(key, range).await
    }

    async fn pin_of(&self, key: &str) -> Result<(ObjectMeta, Pin), StoreError> {
        self.0.pin_of(key).await
    }

    async fn put_multipart<'a>(
        &'a self,
        key: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        self.0.put_multipart(key).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.0.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.0.list(prefix, page).await
    }

    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        self.0.list_after(prefix, start_after, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.0.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.0.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        self.0.capabilities()
    }

    fn observed_store_time_ns(&self) -> Option<i64> {
        self.0.observed_store_time_ns()
    }

    fn issuing_task(&self) -> Option<StoreTask> {
        self.0.issuing_task()
    }
}

/// The endpoint rules (the plaintext one from issue #1707, the missing-scheme
/// one from issue #1911), owned by `ravel-object-store` beside the
/// `S3Config::allow_http` field they decide, because `ravel-cli` obeys the same
/// rules against the same bucket and two copies of them would drift.
/// Re-exported here for `Cli::validate` and [`build_store`], which apply the
/// endpoint rules, and for `Cli::store_is_loopback`, which reads
/// `is_loopback_endpoint` to size the loopback fetch-cache share (ADR-2023).
pub use ravel_object_store::s3::{
    PlaintextS3Endpoint, S3EndpointRefusal, SchemelessS3Endpoint, is_loopback_endpoint,
    resolve_s3_allow_http,
};

/// Whether `--store gcs` may speak plaintext HTTP to `--gcs-endpoint`, by
/// [`resolve_hidden_endpoint_allow_http`]'s rule.
pub fn resolve_gcs_allow_http(endpoint: Option<&str>) -> anyhow::Result<bool> {
    resolve_hidden_endpoint_allow_http("--gcs-endpoint", endpoint)
}

/// Whether `--store azure` may speak plaintext HTTP to `--azure-endpoint`, by
/// [`resolve_hidden_endpoint_allow_http`]'s rule (ADR-4158 decision D3).
pub fn resolve_azure_allow_http(endpoint: Option<&str>) -> anyhow::Result<bool> {
    resolve_hidden_endpoint_allow_http("--azure-endpoint", endpoint)
}

/// The rule for a hidden test endpoint flag (`--gcs-endpoint`,
/// `--azure-endpoint`). No endpoint (the cloud service itself) and an
/// `https://` endpoint are `false`; a loopback `http://` endpoint, a fake on
/// this host, is `true`. Every other endpoint is refused: there is no flag
/// accepting plaintext object storage across the network for these stores,
/// and an endpoint with no scheme is not a usable URL. An endpoint with
/// userinfo in its authority is refused first, whatever its scheme, and no
/// refusal prints the userinfo (the rule `ravel-cli` applies to the same
/// flags).
fn resolve_hidden_endpoint_allow_http(flag: &str, endpoint: Option<&str>) -> anyhow::Result<bool> {
    let Some(endpoint) = endpoint else {
        return Ok(false);
    };
    let (start, end) = endpoint_authority(endpoint);
    if endpoint[start..end].contains('@') {
        anyhow::bail!(
            "{flag} carries userinfo (user:password@) in its host part; remove it, the \
             endpoint takes no credential"
        );
    }
    // Past the check above the endpoint has no userinfo, so the refusal below
    // may print it whole.
    if endpoint.to_ascii_lowercase().starts_with("https://") {
        return Ok(false);
    }
    if endpoint.to_ascii_lowercase().starts_with("http://") && is_loopback_endpoint(endpoint) {
        return Ok(true);
    }
    anyhow::bail!(
        "{flag} {endpoint:?} is refused: it must be an https:// URL, or an http:// URL whose \
         host is loopback (a fake endpoint on this host)"
    )
}

/// The endpoint's authority as `(start, end)` byte offsets: after `://` when
/// there is one, else from the start, up to the first `/`, `?` or `#`.
fn endpoint_authority(endpoint: &str) -> (usize, usize) {
    let start = endpoint.find("://").map_or(0, |i| i + 3);
    let end = endpoint[start..]
        .find(['/', '?', '#'])
        .map_or(endpoint.len(), |i| start + i);
    (start, end)
}

/// The argument error for `--s3-auth instance-role` combined with an inline
/// credential (ADR-0106), or `None` when no inline credential is set.
///
/// `S3Store::new` rejects the same mix, but its message is written for the
/// `S3Config` field names. Operators set flags, so the CLI names the flags
/// (and the env var clap also reads each one from, since a stray exported
/// `RAVEL_S3_*` is the likelier source of the conflict).
fn instance_role_credential_conflict(cli: &Cli) -> Option<anyhow::Error> {
    let conflicting: Vec<&str> = [
        (
            cli.object_store.s3_access_key.is_some(),
            "--s3-access-key (RAVEL_S3_ACCESS_KEY)",
        ),
        (
            cli.object_store.s3_secret_key.is_some(),
            "--s3-secret-key (RAVEL_S3_SECRET_KEY)",
        ),
        (
            cli.object_store.s3_session_token.is_some(),
            "--s3-session-token (RAVEL_S3_SESSION_TOKEN)",
        ),
        (
            cli.object_store.s3_credentials_file.is_some(),
            "--s3-credentials-file (RAVEL_S3_CREDENTIALS_FILE)",
        ),
    ]
    .into_iter()
    .filter_map(|(present, name)| present.then_some(name))
    .collect();
    if conflicting.is_empty() {
        return None;
    }
    Some(anyhow::anyhow!(
        "--s3-auth instance-role conflicts with {}: under instance-role every \
         credential comes from the EC2 instance metadata service, so those \
         must be unset (or select --s3-auth static)",
        conflicting.join(", ")
    ))
}

/// The instrumented backend and the handles [`BuiltStore`] carries beside it:
/// the metrics block, the KMS router, and the base [`S3Store`].
type BackendChain = (
    Arc<dyn ObjectStoreBackend>,
    Arc<StoreMetrics>,
    Option<Arc<KmsRoutingStore>>,
    Option<Arc<S3Store>>,
);

/// `backend` instrumented as `--store memory`'s is, with a metrics block of its
/// own.
fn instrumented(backend: Arc<dyn ObjectStoreBackend>) -> BackendChain {
    let instrumented = InstrumentedStore::new(backend);
    let metrics = instrumented.metrics();
    (Arc::new(instrumented), metrics, None, None)
}

/// [`build_store`] for `--store memory` with `backend` in place of the empty
/// in-process store: the same decorators in the same order, for a test that has
/// to control or observe the store beneath them.
pub fn build_store_over(
    cli: &Cli,
    cache_max_bytes: u64,
    backend: Arc<dyn ObjectStoreBackend>,
) -> anyhow::Result<BuiltStore> {
    layer_store(cli, cache_max_bytes, instrumented(backend))
}

/// `cache_max_bytes` is the RESOLVED `--cache-max-bytes` (issue #1141), handed
/// straight to [`build_cache`]; see that function for why it is a parameter
/// rather than a field read.
pub async fn build_store(cli: &Cli, cache_max_bytes: u64) -> anyhow::Result<BuiltStore> {
    let chain: BackendChain = match cli.store {
        StoreKind::Memory => instrumented(Arc::new(MemoryStore::new())),
        StoreKind::S3 => {
            let bucket = cli
                .object_store
                .s3_bucket
                .clone()
                .ok_or_else(|| anyhow::anyhow!("--store s3 requires RAVEL_S3_BUCKET"))?;
            let region = cli.s3_region_or_default();
            let auth = cli.object_store.s3_auth.mode();
            let (access_key_id, secret_access_key, session_token, credentials_file) = match auth {
                S3AuthMode::Static => (
                    cli.object_store.s3_access_key.clone().ok_or_else(|| {
                        anyhow::anyhow!("--store s3 requires RAVEL_S3_ACCESS_KEY")
                    })?,
                    cli.object_store.s3_secret_key.clone().ok_or_else(|| {
                        anyhow::anyhow!("--store s3 requires RAVEL_S3_SECRET_KEY")
                    })?,
                    cli.object_store.s3_session_token.clone(),
                    cli.object_store.s3_credentials_file.clone(),
                ),
                S3AuthMode::InstanceRole => {
                    if let Some(conflict) = instance_role_credential_conflict(cli) {
                        return Err(conflict);
                    }
                    (String::new(), String::new(), None, None)
                }
            };
            let endpoint = cli.object_store.s3_endpoint.clone();
            let allow_http =
                resolve_s3_allow_http(endpoint.as_deref(), cli.object_store.s3_allow_http)?;

            let config = S3Config {
                bucket,
                region,
                endpoint,
                access_key_id,
                secret_access_key,
                allow_http,
                force_path_style: true,
                kms_key_id: cli.object_store.s3_kms_key.clone(),
                session_token,
                credentials_file,
                auth,
                instance_metadata_endpoint: cli.object_store.s3_instance_metadata_endpoint.clone(),
            };
            // One shared metrics block for the whole S3 chain: the counting HTTP
            // connector inside `S3Store` records billed HTTP requests (attempts,
            // retries included) into it below `object_store`'s retry loop, and
            // the `InstrumentedStore` decorator records completed calls into the
            // same block, so `ravel_store_attempts_total` and
            // `ravel_store_calls_total` come from one snapshot (issue #928). Built
            // before the store so the connector and the decorator share it.
            let metrics = Arc::new(StoreMetrics::default());
            // Refused here as well as in `Cli::validate`, so no path builds a
            // store from a cap outside its bounds.
            cli.resolve_s3_max_whole_read_bytes()?;
            let http = cli.s3_http_config();
            // Shared rather than owned by the chain so the bucket-protection gate
            // can reach the concrete store; `Arc<S3Store>` forwards every backend
            // method to it.
            let store = Arc::new(
                S3Store::with_http_config_and_metrics(
                    config.clone(),
                    http.clone(),
                    Arc::clone(&metrics),
                )
                .map_err(|err| anyhow::anyhow!("failed to build S3 store: {err}"))?,
            );
            let s3 = Some(Arc::clone(&store));

            // Per-tenant SSE-KMS routing (ADR-0062 decision 1, ADR-0072
            // decision 2): off by default. Without --tenant-kms-config this builds exactly
            // today's store, byte-for-byte, no KmsRoutingStore in the chain.
            if cli.tenant_config.tenant_kms_config.is_some() {
                // Thread the SAME metrics handle into the per-tenant store
                // factory: each KMS-routed S3Store records its billed HTTP
                // requests (attempts) into the one block the base store and the
                // InstrumentedStore below already share, so a routed write's
                // attempts are counted, not dropped (issue #928). The same HTTP
                // config goes with it, so a routed write carries the upload
                // checksum and stored-checksum request the flags select.
                let kms = Arc::new(KmsRoutingStore::new(
                    store as Arc<dyn ObjectStoreBackend>,
                    config,
                    http,
                    Arc::clone(&metrics),
                ));
                let instrumented = InstrumentedStore::with_metrics(
                    SharedKmsStore(kms.clone()),
                    Arc::clone(&metrics),
                );
                (Arc::new(instrumented), metrics, Some(kms), s3)
            } else {
                let instrumented = InstrumentedStore::with_metrics(store, Arc::clone(&metrics));
                (Arc::new(instrumented), metrics, None, s3)
            }
        }
        StoreKind::Gcs => {
            let bucket = cli.object_store.gcs_bucket.clone().ok_or_else(|| {
                anyhow::anyhow!("--store gcs requires --gcs-bucket (RAVEL_GCS_BUCKET)")
            })?;
            let allow_http = resolve_gcs_allow_http(cli.object_store.gcs_endpoint.as_deref())?;
            // The S3 path's timeouts, so a slow request is cut at the same
            // point whichever store the bucket is on.
            let http = cli.s3_http_config();
            let mut config = GcsConfig::new(bucket);
            config.base_url = cli.object_store.gcs_endpoint.clone();
            config.allow_http = allow_http;
            config.request_timeout = http.request_timeout;
            config.connect_timeout = http.connect_timeout;
            // A fake endpoint takes no credentials. Only a test build of this
            // crate can ask for that (ADR-3456 decision D2); everywhere else
            // `--gcs-endpoint` is a base URL and ADC still signs.
            #[cfg(feature = "gcs-test-endpoint")]
            {
                config.skip_signature = config.base_url.is_some();
            }
            // One metrics block for the connector inside `GcsStore` (HTTP
            // attempts, `observed_store_time_ns`) and the decorator (completed
            // calls), as on the S3 path.
            let metrics = Arc::new(StoreMetrics::default());
            let store = GcsStore::with_metrics(config, Arc::clone(&metrics))
                .map_err(|err| anyhow::anyhow!("failed to build GCS store: {err}"))?;
            let instrumented = InstrumentedStore::with_metrics(store, Arc::clone(&metrics));
            (Arc::new(instrumented), metrics, None, None)
        }
        StoreKind::Azure => {
            let account = cli.object_store.azure_account.clone().ok_or_else(|| {
                anyhow::anyhow!("--store azure requires --azure-account (RAVEL_AZURE_ACCOUNT)")
            })?;
            let container = cli.object_store.azure_container.clone().ok_or_else(|| {
                anyhow::anyhow!("--store azure requires --azure-container (RAVEL_AZURE_CONTAINER)")
            })?;
            let allow_http = resolve_azure_allow_http(cli.object_store.azure_endpoint.as_deref())?;
            // The S3 path's timeouts, as on the GCS path.
            let http = cli.s3_http_config();
            let mut config = AzureConfig::new(account, container);
            config.endpoint = cli.object_store.azure_endpoint.clone();
            config.allow_http = allow_http;
            config.request_timeout = http.request_timeout;
            config.connect_timeout = http.connect_timeout;
            // A fake endpoint takes no credentials. Only a test build of this
            // crate can ask for that (ADR-4158 decision D3); everywhere else
            // `--azure-endpoint` is an account URL and requests are signed.
            #[cfg(feature = "azure-test-endpoint")]
            {
                config.skip_signature = config.endpoint.is_some();
            }
            let metrics = Arc::new(StoreMetrics::default());
            // Construction sends Get Account Information and refuses a
            // hierarchical-namespace account (ADR-4158 decision D6).
            let store = AzureStore::with_metrics(config, Arc::clone(&metrics))
                .await
                .map_err(|err| anyhow::anyhow!("failed to build Azure store: {err}"))?;
            let instrumented = InstrumentedStore::with_metrics(store, Arc::clone(&metrics));
            (Arc::new(instrumented), metrics, None, None)
        }
    };
    layer_store(cli, cache_max_bytes, chain)
}

/// The capability gate, the request classes and the read cache over an
/// instrumented backend: what [`build_store`] adds whatever the store kind.
fn layer_store(
    cli: &Cli,
    cache_max_bytes: u64,
    (store, metrics, kms, s3): BackendChain,
) -> anyhow::Result<BuiltStore> {
    // Runs against the decorator, which passes `capabilities()` straight
    // through, so this still gates on the wrapped backend's own declaration.
    // Checked here, before `store` is moved into the `ClassedStore`; the
    // `ClassedStore` handles also pass `capabilities()` straight through
    // (passthrough returns the inner store verbatim, and each scheduled handle
    // delegates), so the class wrapping does not hide the backend's real caps.
    check_required_capabilities(
        store.as_ref(),
        &required_capabilities_for(cli.runs_maintenance()),
    )?;

    // Two-class request scheduling (ADR-0070). The `ClassedStore` wraps the
    // fully-instrumented backend chain, preserving the KMS-routing and
    // instrumentation wrapping order above: the decorator still counts every
    // op, and (when scheduling is on) each class adds its own per-class metrics
    // on top. Off by default (decision 2): `passthrough` hands both callers the
    // instrumented store verbatim, byte-for-byte today's behavior. When
    // `--store-scheduling` is set, `scheduled` installs a shared
    // `RequestScheduler` with a background floor of 1 -- the value that makes
    // ADR-0070's "a foreground acquire is never delayed by more than one
    // in-flight background request" guarantee hold; it is deliberately not a
    // CLI knob.
    let classed = Arc::new(if cli.store_scheduler.store_scheduling {
        ClassedStore::scheduled(
            store,
            SchedulerConfig::new(
                cli.store_scheduler.store_fg_permits,
                cli.store_scheduler.store_bg_permits,
                1,
            ),
        )
    } else {
        ClassedStore::passthrough(store)
    });
    let foreground = classed.foreground();
    let background = classed.background();

    let cache = build_cache(cli, cache_max_bytes);
    Ok(BuiltStore {
        foreground,
        background,
        metrics,
        cache,
        kms,
        s3,
        classed,
    })
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    use async_trait::async_trait;
    use bytes::Bytes;
    use ravel_object_store::{
        DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, PageToken, PutOptions,
        PutOutcome, StoreError,
    };

    /// A backend that returns whatever capabilities the test asks for. Only
    /// `capabilities()` is exercised by these tests; the data-plane methods
    /// exist to satisfy the trait and must never be reached.
    struct StubBackend {
        caps: Capabilities,
    }

    #[async_trait]
    impl ObjectStoreBackend for StubBackend {
        async fn put(
            &self,
            _key: &str,
            _data: Bytes,
            _opts: PutOptions,
        ) -> Result<PutOutcome, StoreError> {
            Err(StoreError::Permanent("stub".to_string()))
        }

        async fn get(&self, _key: &str, _range: GetRange) -> Result<GetOutcome, StoreError> {
            Err(StoreError::Permanent("stub".to_string()))
        }

        async fn head(&self, _key: &str) -> Result<ObjectMeta, StoreError> {
            Err(StoreError::Permanent("stub".to_string()))
        }

        async fn list(
            &self,
            _prefix: &str,
            _page: Option<PageToken>,
        ) -> Result<ListPage, StoreError> {
            Err(StoreError::Permanent("stub".to_string()))
        }

        async fn list_delimited(&self, _prefix: &str) -> Result<DelimitedList, StoreError> {
            Err(StoreError::Permanent("stub".to_string()))
        }

        async fn delete(&self, _key: &str) -> Result<(), StoreError> {
            Err(StoreError::Permanent("stub".to_string()))
        }

        fn capabilities(&self) -> Capabilities {
            self.caps
        }
    }

    #[test]
    fn backend_meeting_all_mandatory_flags_passes() {
        let backend = StubBackend {
            caps: Capabilities::mandatory(),
        };
        check_mandatory_capabilities(&backend).expect("mandatory-satisfying backend must start");
    }

    #[test]
    fn memory_store_satisfies_mandatory() {
        // The reference backend the default `--store memory` path builds must
        // pass the gate build_store applies.
        check_mandatory_capabilities(&MemoryStore::new())
            .expect("MemoryStore must satisfy mandatory capabilities");
    }

    #[test]
    fn backend_lying_about_mandatory_flag_fails_startup() {
        // A backend that reports a mandatory flag as unsupported (here
        // suffix_range, which footer-first segment reads cannot work without)
        // must abort startup with a clear, actionable error rather than
        // starting silently.
        let mut caps = Capabilities::mandatory();
        caps.suffix_range = false;
        let backend = StubBackend { caps };

        let err = check_mandatory_capabilities(&backend)
            .expect_err("backend missing a mandatory flag must fail the check");
        assert!(
            err.missing.contains("suffix_range"),
            "error must name the offending flag, got: {}",
            err.missing
        );
        let rendered = err.to_string();
        assert!(
            rendered.contains("mandatory capabilities") && rendered.contains("suffix_range"),
            "error message must be actionable, got: {rendered}"
        );
    }

    /// `ravel-server --store s3` must start in every mode against any
    /// S3-compatible endpoint. `Capabilities::mandatory()` must not require
    /// `upload_checksum`, which
    /// `S3Store` permanently reports as unsupported (`object_store` 0.14 has
    /// no way to put a caller-supplied CRC32C on the wire). This stub
    /// reports exactly the S3Store/MemoryStore-shaped set: every mandatory
    /// flag, no `upload_checksum`, no `multipart`. It must pass the gate of a
    /// process that runs no maintenance loop, and `upload_checksum` must not
    /// be requestable by any mode.
    #[test]
    fn s3_shaped_backend_missing_only_upload_checksum_and_multipart_now_starts() {
        let caps = Capabilities {
            consistent_read: true,
            consistent_list: true,
            create_if_absent: true,
            cas_version: true,
            suffix_range: true,
            upload_checksum: false,
            prefix_list: true,
            multipart: false,
        };
        let backend = StubBackend { caps };

        check_mandatory_capabilities(&backend)
            .expect("an S3-shaped backend without upload_checksum must start");
        for mode in [Mode::All, Mode::Gateway, Mode::Query] {
            check_capabilities(&backend, mode)
                .unwrap_or_else(|e| panic!("{mode:?} must not require upload_checksum, got: {e}"));
        }
        for mode in [Mode::All, Mode::Gateway, Mode::Query, Mode::Maintain] {
            assert!(
                !required_capabilities(mode).upload_checksum,
                "no mode may require upload_checksum, {mode:?} does"
            );
        }
    }

    /// The real `S3Store`, not a stub: the backend `--store s3` builds must
    /// satisfy the startup gate of every process that runs no maintenance
    /// loop. `S3Store::new` only validates configuration, so this needs no
    /// endpoint.
    #[test]
    fn s3_store_satisfies_mandatory_capabilities() {
        let store = S3Store::new(S3Config {
            bucket: "ravel-test".to_string(),
            region: "us-east-1".to_string(),
            endpoint: Some("http://127.0.0.1:9000".to_string()),
            access_key_id: "test".to_string(),
            secret_access_key: "test".to_string(),
            allow_http: true,
            force_path_style: true,
            kms_key_id: None,
            session_token: None,
            credentials_file: None,
            auth: Default::default(),
            instance_metadata_endpoint: None,
        })
        .expect("dummy S3 config must build without network access");
        assert!(
            !store.capabilities().upload_checksum,
            "precondition: S3Store reports upload_checksum unsupported"
        );
        check_mandatory_capabilities(&store).expect("S3Store must satisfy mandatory capabilities");
    }

    #[test]
    fn multiple_missing_flags_are_all_reported() {
        let mut caps = Capabilities::mandatory();
        caps.cas_version = false;
        caps.prefix_list = false;
        let backend = StubBackend { caps };

        let err = check_mandatory_capabilities(&backend)
            .expect_err("backend missing mandatory flags must fail the check");
        assert!(err.missing.contains("cas_version"), "got: {}", err.missing);
        assert!(err.missing.contains("prefix_list"), "got: {}", err.missing);
    }

    #[test]
    fn maintain_mode_requires_multipart_and_fails_without_it() {
        // A backend meeting every always-mandatory flag but not multipart
        // must fail startup in maintain mode, naming multipart as the
        // offending flag.
        let backend = StubBackend {
            caps: Capabilities::mandatory(),
        };
        assert!(
            !backend.caps.multipart,
            "precondition: multipart unsupported"
        );
        let err = check_capabilities(&backend, Mode::Maintain)
            .expect_err("maintain mode must reject a non-multipart backend");
        assert!(
            err.missing.contains("multipart"),
            "error must name multipart, got: {}",
            err.missing
        );
    }

    #[test]
    fn maintain_mode_passes_with_multipart() {
        let mut caps = Capabilities::mandatory();
        caps.multipart = true;
        let backend = StubBackend { caps };
        check_capabilities(&backend, Mode::Maintain)
            .expect("maintain mode must start on a multipart-capable backend");
    }

    /// `--mode maintain --store gcs` passes the capability gate: `GcsStore`
    /// declares multipart (#3802), so startup no longer refuses with
    /// "unsupported: multipart".
    #[tokio::test]
    async fn maintain_mode_accepts_the_gcs_backend() {
        use clap::Parser;
        use ravel_object_store::gcs::fake::FakeGcs;

        let fake = FakeGcs::start("ravel-maintain").await.expect("fake GCS");
        let gcs = GcsStore::new(fake.config()).expect("GcsStore");
        check_capabilities(&gcs, Mode::Maintain)
            .expect("GcsStore's declared capabilities satisfy maintain mode");

        let cli = Cli::try_parse_from([
            "ravel-server",
            "--mode",
            "maintain",
            "--store",
            "gcs",
            "--gcs-bucket",
            fake.bucket(),
            "--gcs-endpoint",
            fake.endpoint(),
        ])
        .expect("a maintain-mode GCS command line parses");
        assert_eq!(cli.mode, Mode::Maintain);
        assert_eq!(cli.store, StoreKind::Gcs);
        if let Err(err) = build_store(&cli, crate::config::DEFAULT_CACHE_MAX_BYTES).await {
            panic!("maintain mode must start on GCS, got: {err:#}");
        }
    }

    /// `--mode maintain --store azure` passes the capability gate: `AzureStore`
    /// declares multipart, and `build_store` builds it against the fake.
    #[tokio::test]
    async fn maintain_mode_accepts_the_azure_backend() {
        use clap::Parser;
        use ravel_object_store::azure::fake::FakeAzure;

        let fake = FakeAzure::start("ravelmaintain", "data")
            .await
            .expect("fake Azure");
        let azure = AzureStore::new(fake.config()).await.expect("AzureStore");
        check_capabilities(&azure, Mode::Maintain)
            .expect("AzureStore's declared capabilities satisfy maintain mode");

        let cli = Cli::try_parse_from([
            "ravel-server",
            "--mode",
            "maintain",
            "--store",
            "azure",
            "--azure-account",
            fake.account(),
            "--azure-container",
            fake.container(),
            "--azure-endpoint",
            fake.endpoint(),
        ])
        .expect("a maintain-mode Azure command line parses");
        assert_eq!(cli.mode, Mode::Maintain);
        assert_eq!(cli.store, StoreKind::Azure);
        if let Err(err) = build_store(&cli, crate::config::DEFAULT_CACHE_MAX_BYTES).await {
            panic!("maintain mode must start on Azure, got: {err:#}");
        }
    }

    /// `--azure-endpoint`'s rule is `--gcs-endpoint`'s, one helper naming
    /// each flag: https and loopback http are accepted, plaintext to another
    /// host and a schemeless endpoint are refused.
    #[test]
    fn azure_and_gcs_endpoints_share_one_rule() {
        for (resolve, flag) in [
            (
                resolve_azure_allow_http as fn(Option<&str>) -> anyhow::Result<bool>,
                "--azure-endpoint",
            ),
            (resolve_gcs_allow_http, "--gcs-endpoint"),
        ] {
            assert!(!resolve(None).expect("no endpoint"));
            assert!(!resolve(Some("https://blob.example.com")).expect("https"));
            assert!(resolve(Some("http://127.0.0.1:10000/acct")).expect("loopback http"));
            for refused in ["http://blob.example.com", "blob.example.com"] {
                let err = resolve(Some(refused)).expect_err(refused);
                assert!(err.to_string().contains(flag), "{err}");
                assert!(err.to_string().contains(refused), "{err}");
            }
        }
    }

    /// An endpoint carrying userinfo is refused whatever its scheme, and no
    /// refusal prints the userinfo, so a credential written into the URL
    /// never reaches stderr or a pod log.
    #[test]
    fn hidden_endpoint_userinfo_is_refused_without_echoing_it() {
        for (resolve, flag) in [
            (
                resolve_azure_allow_http as fn(Option<&str>) -> anyhow::Result<bool>,
                "--azure-endpoint",
            ),
            (resolve_gcs_allow_http, "--gcs-endpoint"),
        ] {
            for endpoint in [
                "http://user:SECRET@blob.example.com",
                "http://user:SECRET@127.0.0.1:10000/acct",
                "https://user:SECRET@blob.example.com",
                "user:SECRET@blob.example.com",
            ] {
                let err = resolve(Some(endpoint)).expect_err(endpoint);
                let message = format!("{err:#}");
                assert!(message.contains(flag), "{message}");
                assert!(message.contains("userinfo"), "{message}");
                assert!(!message.contains("SECRET"), "{message}");
            }
        }
    }

    #[test]
    fn non_maintain_modes_do_not_require_multipart() {
        // multipart is NOT globally mandatory: the always-mandatory set (no
        // multipart) must satisfy the per-mode view of every mode but
        // maintain. A maintaining `all` process needs multipart; the next
        // test checks that through `required_capabilities_for`.
        let backend = StubBackend {
            caps: Capabilities::mandatory(),
        };
        for mode in [Mode::All, Mode::Gateway, Mode::Query] {
            check_capabilities(&backend, mode)
                .unwrap_or_else(|e| panic!("{mode:?} must not require multipart, got: {e}"));
        }
        assert!(
            !required_capabilities(Mode::All).multipart,
            "multipart must not be globally required"
        );
        assert!(
            required_capabilities(Mode::Maintain).multipart,
            "maintain mode must require multipart"
        );
    }

    /// `build_store` checks `required_capabilities_for(cli.runs_maintenance())`,
    /// so a maintaining `--mode all` process needs multipart like `maintain`,
    /// and one started with `--disable-maintenance` does not.
    #[test]
    fn a_process_that_maintains_requires_multipart_whatever_its_mode() {
        use clap::Parser;
        let backend = StubBackend {
            caps: Capabilities::mandatory(),
        };
        let parse = |args: &[&str]| {
            let mut argv = vec!["ravel-server"];
            argv.extend_from_slice(args);
            Cli::try_parse_from(argv).expect("flags parse")
        };
        let all = parse(&["--mode", "all"]);
        let err = check_required_capabilities(
            &backend,
            &required_capabilities_for(all.runs_maintenance()),
        )
        .expect_err("a maintaining all process needs multipart");
        assert!(err.to_string().contains("multipart"), "{err}");
        let off = parse(&["--mode", "all", "--disable-maintenance"]);
        check_required_capabilities(&backend, &required_capabilities_for(off.runs_maintenance()))
            .expect("an all process without the loop does not need multipart");
        let all_src = include_str!("store.rs");
        let src = &all_src[..all_src.find("\n#[cfg(test)]").expect("test module present")];
        let call = concat!("required_capabilities_for(cli.", "runs_maintenance())");
        assert_eq!(src.matches(call).count(), 1, "build_store's check");
    }

    #[tokio::test]
    async fn build_store_memory_starts() {
        // End-to-end through the production construction path: the default
        // memory backend is built and passes the capability gate.
        use clap::Parser;
        let cli = Cli::try_parse_from(["ravel-server"]).expect("defaults parse");
        assert!(matches!(cli.store, StoreKind::Memory));
        build_store(&cli, crate::config::DEFAULT_CACHE_MAX_BYTES)
            .await
            .expect("memory backend must build and satisfy the capability gate");
    }

    /// The built store is instrumented, and the instrumentation is invisible
    /// to the capability gate: `MemoryStore` supports `upload_checksum` on the
    /// wire, so the decorator must report that flag too rather than flattening
    /// the set to `mandatory()`. The counters are proven to be
    /// the returned handle's by driving one operation through the store.
    #[tokio::test]
    async fn build_store_wraps_the_backend_and_passes_capabilities_through() {
        use clap::Parser;
        use ravel_object_store::PutOptions;

        let cli = Cli::try_parse_from(["ravel-server"]).expect("defaults parse");
        let BuiltStore {
            foreground: store,
            metrics,
            kms,
            ..
        } = build_store(&cli, crate::config::DEFAULT_CACHE_MAX_BYTES)
            .await
            .expect("memory backend must build");
        assert!(
            kms.is_none(),
            "no --tenant-kms-config means no KmsRoutingStore handle"
        );
        assert_eq!(
            store.capabilities(),
            MemoryStore::new().capabilities(),
            "the decorator must report the wrapped backend's capabilities verbatim"
        );
        assert_eq!(
            metrics.snapshot(),
            ravel_object_store::instrument::StoreMetricsSnapshot::default(),
            "a freshly built store has recorded nothing"
        );

        store
            .put("t/k", Bytes::from_static(b"abc"), PutOptions::default())
            .await
            .expect("put through the instrumented store");
        let snap = metrics.snapshot();
        assert_eq!(
            snap.put.calls, 1,
            "the returned handle must be the live one"
        );
        assert_eq!(snap.put.ok, 1);
        assert_eq!(snap.put.bytes, 3);
    }

    /// A `--store s3` command line with the given endpoint and, optionally,
    /// `--s3-allow-http`. Bucket and credentials are the dummies the other
    /// `build_store` S3 tests use; nothing here reaches the network.
    fn s3_cli(endpoint: &str, allow_http: bool) -> Cli {
        use clap::Parser;

        let mut args = vec![
            "ravel-server",
            "--store",
            "s3",
            "--s3-bucket",
            "ravel-test",
            "--s3-endpoint",
            endpoint,
            "--s3-access-key",
            "test",
            "--s3-secret-key",
            "test",
        ];
        if allow_http {
            args.push("--s3-allow-http");
        }
        Cli::try_parse_from(args).expect("flags parse")
    }

    /// Issue #1707, plus the schemeless case from issue #1911. `allow_http` is
    /// decided by the endpoint's URL scheme, not by whether an endpoint was set
    /// at all; a plaintext endpoint on the network refuses startup unless the
    /// operator passes the flag; and an endpoint carrying no scheme at all
    /// refuses startup outright.
    ///
    /// Both layers are asserted: [`resolve_s3_allow_http`] for the value the
    /// S3 client is configured with (`build_store` exposes no way to read it
    /// back off the built `S3Store`), and `build_store` itself, the only S3
    /// client constructor in the shipping binary, for the refusal.
    #[tokio::test]
    async fn s3_endpoint_scheme_decides_allow_http_and_plaintext_non_loopback_needs_the_flag() {
        // https, and real AWS with no endpoint at all: never plaintext, so a
        // redirect or a misconfigured proxy cannot downgrade the connection.
        assert_eq!(
            resolve_s3_allow_http(Some("https://s3.us-east-1.amazonaws.com"), false),
            Ok(false),
            "an https endpoint must not enable allow_http"
        );
        assert_eq!(
            resolve_s3_allow_http(None, false),
            Ok(false),
            "no endpoint (real AWS) must not enable allow_http"
        );
        build_store(
            &s3_cli("https://s3.us-east-1.amazonaws.com", false),
            crate::config::DEFAULT_CACHE_MAX_BYTES,
        )
        .await
        .expect("an https endpoint must build");

        // Loopback plaintext: allowed, and unflagged. Every local-development
        // launcher in this repo depends on this staying true.
        for endpoint in [
            "http://127.0.0.1:9000",
            "http://localhost:9000",
            "http://[::1]:9000",
        ] {
            assert_eq!(
                resolve_s3_allow_http(Some(endpoint), false),
                Ok(true),
                "{endpoint} is loopback plaintext and must enable allow_http unflagged"
            );
            build_store(
                &s3_cli(endpoint, false),
                crate::config::DEFAULT_CACHE_MAX_BYTES,
            )
            .await
            .unwrap_or_else(|e| panic!("{endpoint} must build without the flag, got: {e}"));
        }

        // Plaintext to a host on the network: refused, and the error names the
        // flag that accepts it.
        let refusal = resolve_s3_allow_http(Some("http://rustfs:9000"), false)
            .expect_err("plaintext to a non-loopback host must be refused");
        assert_eq!(refusal.endpoint(), "http://rustfs:9000");
        let rendered = refusal.to_string();
        assert!(
            rendered.contains("--s3-allow-http"),
            "the refusal must name the flag that accepts it, got: {rendered}"
        );
        let err = match build_store(
            &s3_cli("http://rustfs:9000", false),
            crate::config::DEFAULT_CACHE_MAX_BYTES,
        )
        .await
        {
            // `BuiltStore` is not `Debug`, so `expect_err` is unavailable.
            Ok(_) => panic!("build_store must refuse plaintext to a non-loopback host"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("--s3-allow-http"),
            "build_store's refusal must name the flag, got: {err}"
        );

        // The same endpoint with the flag: accepted, and plaintext is on.
        assert_eq!(
            resolve_s3_allow_http(Some("http://rustfs:9000"), true),
            Ok(true),
            "--s3-allow-http must enable plaintext to a non-loopback host"
        );
        build_store(
            &s3_cli("http://rustfs:9000", true),
            crate::config::DEFAULT_CACHE_MAX_BYTES,
        )
        .await
        .expect("--s3-allow-http must let a plaintext non-loopback endpoint build");

        // Scheme and host name are case-insensitive, so an upper-case
        // spelling decides the same way as the lower-case one.
        for endpoint in ["http://LOCALHOST:9000", "HTTP://localhost:9000"] {
            assert_eq!(
                resolve_s3_allow_http(Some(endpoint), false),
                Ok(true),
                "{endpoint} is loopback plaintext however it is spelled"
            );
        }
        assert!(
            resolve_s3_allow_http(Some("HTTP://rustfs:9000"), false).is_err(),
            "an upper-case scheme must not skip the plaintext refusal"
        );

        // The authority ends at the first `/`, `?` or `#`: a query or fragment
        // carrying `@localhost` must not satisfy the loopback check.
        for endpoint in [
            "http://s3.example.com?x=@localhost",
            "http://s3.example.com#@localhost",
        ] {
            assert!(
                resolve_s3_allow_http(Some(endpoint), false).is_err(),
                "{endpoint} points at a host on the network and must be refused"
            );
        }

        // An endpoint with no scheme is refused (issue #1911): it is not a
        // usable URL, and accepting it only moved the failure into
        // `object_store`'s request signing, where the message names neither the
        // endpoint nor the flag. A host name containing "http" is still
        // schemeless, and `build_store` refuses both.
        for endpoint in ["rustfs:9000", "my-http-proxy:9000"] {
            let refusal = resolve_s3_allow_http(Some(endpoint), false)
                .expect_err("a schemeless endpoint must be refused");
            assert_eq!(
                refusal,
                S3EndpointRefusal::Schemeless(SchemelessS3Endpoint {
                    endpoint: endpoint.to_string(),
                }),
                "{endpoint} must be refused as schemeless"
            );
            let err = match build_store(
                &s3_cli(endpoint, false),
                crate::config::DEFAULT_CACHE_MAX_BYTES,
            )
            .await
            {
                // `BuiltStore` is not `Debug`, so `expect_err` is unavailable.
                Ok(_) => panic!("build_store must refuse the schemeless endpoint {endpoint}"),
                Err(err) => err,
            };
            let rendered = err.to_string();
            assert!(
                rendered.contains(endpoint) && rendered.contains("https://"),
                "build_store's refusal must name the endpoint and the fix, got: {rendered}"
            );
            // The plaintext flag accepts deliberate plaintext, not a missing
            // scheme: there is no usable URL for it to accept.
            assert!(
                resolve_s3_allow_http(Some(endpoint), true).is_err(),
                "{endpoint} must stay refused even with --s3-allow-http"
            );
        }
        // An upper-case scheme is a scheme, and must not be swept up with them.
        assert_eq!(
            resolve_s3_allow_http(Some("HTTPS://rustfs:9000"), false),
            Ok(false),
            "an upper-case https scheme is valid and must be accepted"
        );
    }

    /// The SSE-KMS off-by-default guarantee: `--store s3` with no
    /// `--tenant-kms-config` builds exactly the base chain, no
    /// `KmsRoutingStore` anywhere in it.
    #[tokio::test]
    async fn build_store_s3_without_tenant_kms_config_inserts_no_kms_routing() {
        use clap::Parser;

        let cli = Cli::try_parse_from([
            "ravel-server",
            "--store",
            "s3",
            "--s3-bucket",
            "ravel-test",
            "--s3-endpoint",
            "http://127.0.0.1:9000",
            "--s3-access-key",
            "test",
            "--s3-secret-key",
            "test",
        ])
        .expect("flags parse");
        let kms = build_store(&cli, crate::config::DEFAULT_CACHE_MAX_BYTES)
            .await
            .expect("dummy S3 config must build without network access")
            .kms;
        assert!(
            kms.is_none(),
            "no --tenant-kms-config must yield no KmsRoutingStore handle"
        );
    }

    /// SSE-KMS reachability: `--tenant-kms-config` on `--store s3` inserts a
    /// live `KmsRoutingStore` between the raw `S3Store` and the outermost
    /// `InstrumentedStore`, and the returned handle is that same instance
    /// (proven by `set_tenant_key` on the handle changing routing decisions
    /// the returned `store` handle's `put` calls make).
    #[tokio::test]
    async fn build_store_s3_with_tenant_kms_config_inserts_kms_routing() {
        use clap::Parser;
        use std::io::Write;

        let mut file = tempfile::NamedTempFile::new().expect("create temp tenant-kms-config file");
        file.write_all(
            br#"
                [tenants]
                acme = "arn:aws:kms:us-east-1:111122223333:key/acme"
            "#,
        )
        .expect("write temp file");

        let cli = Cli::try_parse_from([
            "ravel-server",
            "--store",
            "s3",
            "--s3-bucket",
            "ravel-test",
            "--s3-endpoint",
            "http://127.0.0.1:9000",
            "--s3-access-key",
            "test",
            "--s3-secret-key",
            "test",
            "--tenant-kms-config",
            file.path().to_str().expect("temp path is valid utf-8"),
        ])
        .expect("flags parse");
        let BuiltStore {
            foreground: store,
            kms,
            ..
        } = build_store(&cli, crate::config::DEFAULT_CACHE_MAX_BYTES)
            .await
            .expect("dummy S3 config must build without network access");
        let kms = kms.expect("--tenant-kms-config must yield a KmsRoutingStore handle");

        assert_eq!(
            store.capabilities(),
            kms.capabilities(),
            "the returned store handle must be (or wrap) the same KmsRoutingStore instance"
        );
    }

    /// A path-style mock S3, a `--tenant-kms-config` build, and one registered
    /// tenant key, so a `t/<hash>/...` write routes to a per-tenant KMS store.
    /// Returns the parsed CLI, the built store bundle, and the mock so a test
    /// can drive a routed (or unrouted) write and read both the metrics handle
    /// and the requests the endpoint served.
    async fn kms_routed_build(
        tenant_hash: &str,
    ) -> (Arc<dyn ObjectStoreBackend>, Arc<StoreMetrics>, Arc<MockS3>) {
        kms_routed_build_with(tenant_hash, &[]).await
    }

    /// [`kms_routed_build`] with `extra` flags appended to the command line.
    async fn kms_routed_build_with(
        tenant_hash: &str,
        extra: &[&str],
    ) -> (Arc<dyn ObjectStoreBackend>, Arc<StoreMetrics>, Arc<MockS3>) {
        use clap::Parser;
        use std::io::Write;

        let (s3_endpoint, mock) = spawn_mock_s3().await;

        let mut file = tempfile::NamedTempFile::new().expect("create temp tenant-kms-config file");
        file.write_all(
            br#"
                [tenants]
                acme = "arn:aws:kms:us-east-1:111122223333:key/acme"
            "#,
        )
        .expect("write temp file");

        let mut argv = vec![
            "ravel-server",
            "--store",
            "s3",
            "--s3-bucket",
            "ravel-test",
            "--s3-endpoint",
            &s3_endpoint,
            "--s3-access-key",
            "test",
            "--s3-secret-key",
            "test",
            "--tenant-kms-config",
            file.path().to_str().expect("temp path is valid utf-8"),
        ];
        argv.extend_from_slice(extra);
        let cli = Cli::try_parse_from(argv).expect("flags parse");

        let BuiltStore {
            foreground: store,
            metrics,
            kms,
            ..
        } = build_store(&cli, crate::config::DEFAULT_CACHE_MAX_BYTES)
            .await
            .expect("dummy S3 config must build without network access");
        let kms = kms.expect("--tenant-kms-config must yield a KmsRoutingStore handle");

        // `build_store` leaves the tenant-key map empty (main.rs installs it
        // later, once the tenant-hash scheme is up), so register one here. The
        // hash text is arbitrary: routing keys on the exact `t/<hash>/` segment.
        kms.set_tenant_key(
            tenant_hash.to_string(),
            "arn:aws:kms:us-east-1:111122223333:key/acme".to_string(),
        );

        (store, metrics, mock)
    }

    /// `SharedKmsStore` owes the full trait surface of the `KmsRoutingStore`
    /// it wraps, pinned reads included, before any caller reads it by pin.
    /// Without the overrides `get_pinned` refuses with
    /// `Unsupported`, and `get_with_pin`/`pin_of` return an ETag-only pin
    /// that drops the version selector the default store (here `MemoryStore`)
    /// reports.
    #[tokio::test]
    async fn shared_kms_store_forwards_pinned_reads() {
        let default: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        default
            .put(
                "k",
                Bytes::from_static(b"hello"),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("seed key");
        let config = S3Config {
            bucket: "ravel-test".to_string(),
            region: "us-east-1".to_string(),
            endpoint: Some("http://localhost:0".to_string()),
            access_key_id: "test".to_string(),
            secret_access_key: "test".to_string(),
            allow_http: true,
            force_path_style: true,
            kms_key_id: None,
            session_token: None,
            credentials_file: None,
            auth: Default::default(),
            instance_metadata_endpoint: None,
        };
        let kms = KmsRoutingStore::new(
            default,
            config,
            ravel_object_store::s3::S3HttpConfig::default(),
            Arc::new(StoreMetrics::default()),
        );
        let store = SharedKmsStore(Arc::new(kms));

        let (_, pin) = store.pin_of("k").await.expect("pin_of");
        assert!(pin.version.is_some(), "pin_of dropped the version: {pin:?}");

        let with_pin = store
            .get_with_pin("k", GetRange::Full)
            .await
            .expect("get_with_pin");
        assert_eq!(with_pin.outcome.data.as_ref(), b"hello");
        assert_eq!(with_pin.pin, pin);

        let pinned = store
            .get_pinned("k", GetRange::Full, &pin)
            .await
            .expect("get_pinned with the right pin");
        assert_eq!(pinned.outcome.data.as_ref(), b"hello");

        let err = store
            .get_pinned("k", GetRange::Full, &Pin::etag("not-the-real-etag"))
            .await
            .expect_err("a wrong ETag must be refused, not served");
        assert!(
            matches!(err, StoreError::PreconditionFailed),
            "got {err:?}, want PreconditionFailed (never Unsupported)"
        );
    }

    /// Under `--tenant-kms-config` the writer's store is
    /// `InstrumentedStore<SharedKmsStore>`, so the store-clock observation
    /// (ADR-1685 decision 1) must pass through `SharedKmsStore` too; the
    /// trait default there would report `None` and switch the clock-lag
    /// check off for exactly the per-tenant KMS deployments. The mock's HTTP
    /// server stamps a `Date` on every response, so one write through the
    /// built store must leave an observation within a day of this host's
    /// clock (a loose band: it only has to tell a real Date from `None`).
    /// Removing `SharedKmsStore::observed_store_time_ns` turns this red.
    #[tokio::test]
    async fn kms_routed_build_reports_the_store_clock_observation() {
        let (store, _metrics, _mock) = kms_routed_build("00112233445566778899aabbccddeeff").await;
        assert_eq!(
            store.observed_store_time_ns(),
            None,
            "precondition: no response observed before any request"
        );

        store
            .put(
                "unrouted/seg/0001",
                Bytes::from_static(b"payload"),
                PutOptions::default(),
            )
            .await
            .expect("unrouted put through the default store");

        let observed = store
            .observed_store_time_ns()
            .expect("a response Date must be observed through SharedKmsStore");
        let now_ns = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock after epoch")
                .as_nanos(),
        )
        .expect("now fits i64 nanoseconds");
        const DAY_NS: i64 = 86_400 * 1_000_000_000;
        assert!(
            (observed - now_ns).abs() < DAY_NS,
            "observed {observed} ns is not within a day of now {now_ns} ns"
        );
    }

    /// `BuiltStore::s3` is the base store the data path writes through, not a
    /// second store built from the same config. The observed store clock is
    /// kept per `S3Store` instance, so a write through `foreground` leaves an
    /// observation on `s3` only when the two share that instance. Covers the
    /// plain chain and the `--tenant-kms-config` chain, whose unrouted writes
    /// go to its default store. Flipped line: `let s3 = Some(Arc::clone(&store))`
    /// in `build_store`, replaced by a fresh `S3Store` from the same config.
    #[tokio::test]
    async fn built_s3_handle_is_the_store_the_data_path_writes_through() {
        use clap::Parser;
        use std::io::Write;

        let (endpoint, _mock) = spawn_mock_s3().await;
        let mut kms_file = tempfile::NamedTempFile::new().expect("create temp tenant-kms-config");
        kms_file
            .write_all(
                br#"
                    [tenants]
                    acme = "arn:aws:kms:us-east-1:111122223333:key/acme"
                "#,
            )
            .expect("write temp file");
        let kms_path = kms_file.path().to_str().expect("temp path is valid utf-8");

        for kms_args in [vec![], vec!["--tenant-kms-config", kms_path]] {
            let mut args = vec![
                "ravel-server",
                "--store",
                "s3",
                "--s3-bucket",
                "ravel-test",
                "--s3-endpoint",
                &endpoint,
                "--s3-access-key",
                "test",
                "--s3-secret-key",
                "test",
            ];
            args.extend(kms_args.iter().copied());
            let cli = Cli::try_parse_from(args).expect("flags parse");
            let built = build_store(&cli, crate::config::DEFAULT_CACHE_MAX_BYTES)
                .await
                .expect("dummy S3 config must build without network access");
            let s3 = built.s3.expect("--store s3 must return the base S3Store");
            assert_eq!(
                ObjectStoreBackend::observed_store_time_ns(s3.as_ref()),
                None,
                "precondition: no response observed before any request ({kms_args:?})"
            );

            built
                .foreground
                .put(
                    "unrouted/seg/0001",
                    Bytes::from_static(b"payload"),
                    PutOptions::default(),
                )
                .await
                .expect("put through the data path");

            assert!(
                ObjectStoreBackend::observed_store_time_ns(s3.as_ref()).is_some(),
                "a write through the data path must land on BuiltStore::s3 ({kms_args:?})"
            );
        }
    }

    /// A KMS-routed write's billed HTTP requests are counted into the SAME
    /// metrics handle the base store and the outer `InstrumentedStore` share
    /// (issue #928). Before the fix, `KmsRoutingStore` built its per-tenant
    /// stores with `S3Store::new` (no metrics handle), so a routed write's
    /// `attempts` were dropped on the floor while its `calls` were still
    /// counted, making `ravel_store_attempts_total` under-report to zero for
    /// exactly the per-tenant traffic.
    ///
    /// The count is pinned EXACTLY to what the mock endpoint served, not `> 0`:
    /// a fraction of the truth passes a `> 0` assertion, which is the very
    /// failure being fixed. Reverting the per-tenant factory in
    /// `KmsRoutingStore::new` from `S3Store::with_http_config_and_metrics`
    /// back to `S3Store::new` turns this red: the routed put's store then records no
    /// attempt, so `put.attempts` reads 0 while the mock still served a PUT.
    #[tokio::test]
    async fn kms_routed_write_counts_attempts_into_shared_metrics() {
        use std::sync::atomic::Ordering;

        let tenant_hash = "00112233445566778899aabbccddeeff";
        let (store, metrics, mock) = kms_routed_build(tenant_hash).await;

        assert_eq!(
            metrics.snapshot().put.attempts,
            0,
            "precondition: no attempt recorded before any write"
        );

        let key = format!("t/{tenant_hash}/seg/0001");
        store
            .put(&key, Bytes::from_static(b"payload"), PutOptions::default())
            .await
            .expect("routed put through the per-tenant KMS store");

        // Ground truth: the number of PUTs that reached the wire.
        let served = mock.put_count.load(Ordering::SeqCst) as u64;
        assert!(
            served >= 1,
            "the mock must have served the routed PUT (proves the per-tenant path ran)"
        );
        assert!(
            mock.objects
                .lock()
                .expect("objects lock")
                .contains_key(&key),
            "the routed object must have landed under its tenant key"
        );

        let snap = metrics.snapshot();
        assert_eq!(
            snap.put.attempts, served,
            "every billed HTTP request the per-tenant store issued is counted into the shared \
             handle, exactly as many as the mock saw"
        );
        assert_eq!(
            snap.put.calls, 1,
            "the outer decorator counts exactly one logical put call"
        );
    }

    /// The relation the `ravel_store_attempts_total` help text claims ---
    /// `attempts >= calls` when every store in the chain shares the metrics
    /// handle --- pinned across BOTH branches of `KmsRoutingStore`: an unrouted
    /// write handled by the base store, and a routed write handled by a
    /// per-tenant store. One snapshot covers the whole chain, so `put.attempts`
    /// sees both stores' billed requests. Reverting the per-tenant factory to
    /// `S3Store::new` turns this red: the routed write then records no attempt,
    /// so `attempts` (1) falls below `calls` (2), the exact regression the help
    /// text would otherwise only describe.
    #[tokio::test]
    async fn attempts_stay_at_or_above_calls_across_the_kms_chain() {
        use std::sync::atomic::Ordering;

        let tenant_hash = "ffeeddccbbaa99887766554433221100";
        let (store, metrics, mock) = kms_routed_build(tenant_hash).await;

        // Unrouted: `sys/` is never tenant-scoped, so this goes to the base
        // store. Routed: `t/<hash>/` routes to the per-tenant store.
        store
            .put("sys/base", Bytes::from_static(b"a"), PutOptions::default())
            .await
            .expect("unrouted put through the base store");
        store
            .put(
                &format!("t/{tenant_hash}/seg/0001"),
                Bytes::from_static(b"b"),
                PutOptions::default(),
            )
            .await
            .expect("routed put through the per-tenant store");

        let served = mock.put_count.load(Ordering::SeqCst) as u64;
        assert_eq!(
            served, 2,
            "both writes must reach the wire (base and per-tenant)"
        );

        let snap = metrics.snapshot();
        assert_eq!(
            snap.put.calls, 2,
            "two logical put calls were counted by the outer decorator"
        );
        assert_eq!(
            snap.put.attempts, served,
            "both stores record their billed requests into the one shared handle"
        );
        assert!(
            snap.put.attempts >= snap.put.calls,
            "attempts ({}) must stay >= calls ({}) once every store shares the handle",
            snap.put.attempts,
            snap.put.calls,
        );
    }

    /// `build_store`'s error text, panicking with `context` if it succeeded.
    /// `BuiltStore` is not `Debug`, so `expect_err` is unavailable.
    async fn build_store_error(cli: &Cli, context: &str) -> String {
        match build_store(cli, crate::config::DEFAULT_CACHE_MAX_BYTES).await {
            Ok(_) => panic!("{context}"),
            Err(err) => err.to_string(),
        }
    }

    /// Stand up a minimal always-succeeding mock IMDSv2 on an ephemeral
    /// loopback port and return its `http://addr` base. Mirrors
    /// ravel-object-store's own `spawn_ok_imds`; the credential it hands out
    /// is what the mock S3 below expects to see on the wire.
    async fn spawn_mock_imds() -> String {
        use axum::Router;
        use axum::routing::{get, put};

        let app = Router::new()
            .route("/latest/api/token", put(|| async { "mock-token" }))
            .route(
                "/latest/meta-data/iam/security-credentials/",
                get(|| async { "ravel-role" }),
            )
            .route(
                "/latest/meta-data/iam/security-credentials/{role}",
                get(|| async {
                    r#"{"Code":"Success","AccessKeyId":"AKIA_IMDS",
                        "SecretAccessKey":"imds-secret","Token":"imds-token",
                        "Expiration":"2033-11-14T22:13:20Z"}"#
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let endpoint = format!("http://{}", listener.local_addr().expect("addr"));
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        endpoint
    }

    /// A path-style S3 endpoint over an in-memory map: one PUT and one GET,
    /// plus the SigV4 credential the client signed the PUT with, so a test can
    /// prove which credential source the constructed store actually used.
    #[derive(Default)]
    struct MockS3 {
        objects: std::sync::Mutex<std::collections::HashMap<String, Bytes>>,
        signed_with: std::sync::Mutex<Option<(String, String)>>,
        /// Count of PUT requests the endpoint actually served, so a test can
        /// pin `attempts` to the exact number of billed requests on the wire
        /// rather than to `> 0` (issue #928).
        put_count: std::sync::atomic::AtomicUsize,
        /// Count of GET requests the endpoint received.
        get_count: std::sync::atomic::AtomicUsize,
        /// Every `x-amz-checksum-*` header of the most recent PUT, sorted by
        /// name, so a test can see which checksum the built store attached.
        put_checksum_headers: std::sync::Mutex<Vec<(String, String)>>,
        /// The `x-amz-server-side-encryption-aws-kms-key-id` of the most
        /// recent PUT, empty when it carried none, so a test can tell a
        /// write through a per-tenant KMS store from one through the default.
        put_kms_key_id: std::sync::Mutex<String>,
    }

    async fn spawn_mock_s3() -> (String, Arc<MockS3>) {
        use axum::Router;
        use axum::extract::{Path as AxumPath, State};
        use axum::http::{HeaderMap, StatusCode, header};
        use axum::response::{IntoResponse, Response};
        use axum::routing::put;

        async fn put_object(
            State(state): State<Arc<MockS3>>,
            AxumPath((_bucket, key)): AxumPath<(String, String)>,
            headers: HeaderMap,
            body: Bytes,
        ) -> Response {
            let header_text = |name: &str| {
                headers
                    .get(name)
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or_default()
                    .to_string()
            };
            *state.signed_with.lock().expect("signed_with lock") = Some((
                header_text("authorization"),
                header_text("x-amz-security-token"),
            ));
            let mut checksum_headers: Vec<(String, String)> = headers
                .iter()
                .filter(|(name, _)| name.as_str().starts_with("x-amz-checksum-"))
                .map(|(name, value)| {
                    (
                        name.as_str().to_string(),
                        value.to_str().unwrap_or_default().to_string(),
                    )
                })
                .collect();
            checksum_headers.sort();
            *state
                .put_checksum_headers
                .lock()
                .expect("put_checksum_headers lock") = checksum_headers;
            *state.put_kms_key_id.lock().expect("put_kms_key_id lock") =
                header_text("x-amz-server-side-encryption-aws-kms-key-id");
            state
                .put_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            state
                .objects
                .lock()
                .expect("objects lock")
                .insert(key, body);
            (StatusCode::OK, [(header::ETAG, "\"mock-etag\"")], "").into_response()
        }

        /// Serves `Range` the way a real S3-compatible endpoint does: 206 with
        /// a `Content-Range`, or 416 when no part of the range exists. The
        /// adapter reads a whole object as bounded ranged requests, so a mock
        /// that answered 200 here would be rejected as a non-partial response
        /// before its body was ever read.
        async fn get_object(
            State(state): State<Arc<MockS3>>,
            AxumPath((_bucket, key)): AxumPath<(String, String)>,
            headers: HeaderMap,
        ) -> Response {
            state
                .get_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let found = state
                .objects
                .lock()
                .expect("objects lock")
                .get(&key)
                .cloned();
            let Some(data) = found else {
                return StatusCode::NOT_FOUND.into_response();
            };
            // All three RFC 7233 byte-range forms, not just the closed one:
            // `S3Store::get` emits `bytes=-N` for `GetRange::Suffix`, which is
            // how every footer in this codebase is read, so a mock that parses
            // only `bytes=A-B` fails such a request with 416 for a reason that
            // has nothing to do with the code under test.
            let requested = headers
                .get(header::RANGE)
                .and_then(|value| value.to_str().ok())
                .and_then(|spec| spec.strip_prefix("bytes=")?.split_once('-'))
                .map(|(start, end)| {
                    let len = data.len();
                    match (start.trim(), end.trim()) {
                        // bytes=-N: the last N bytes.
                        ("", n) => n.parse::<usize>().ok().and_then(|n| {
                            (n > 0 && len > 0).then(|| (len.saturating_sub(n), len - 1))
                        }),
                        // bytes=A-: from A through the end.
                        (s, "") => s
                            .parse::<usize>()
                            .ok()
                            .and_then(|s| (s < len).then(|| (s, len - 1))),
                        // bytes=A-B, inclusive, clamped to the object.
                        (s, e) => match (s.parse::<usize>(), e.parse::<usize>()) {
                            (Ok(s), Ok(e)) if s < len && s <= e => Some((s, e.min(len - 1))),
                            _ => None,
                        },
                    }
                });
            let (status, body, content_range) = match requested {
                None => (StatusCode::OK, data.clone(), None),
                Some(Some((start, end))) => (
                    StatusCode::PARTIAL_CONTENT,
                    data.slice(start..end + 1),
                    Some(format!("bytes {start}-{end}/{}", data.len())),
                ),
                Some(None) => return StatusCode::RANGE_NOT_SATISFIABLE.into_response(),
            };
            let mut response = (
                status,
                [
                    (header::ETAG, "\"mock-etag\"".to_string()),
                    (
                        header::LAST_MODIFIED,
                        "Wed, 21 Oct 2020 07:28:00 GMT".to_string(),
                    ),
                ],
                body,
            )
                .into_response();
            if let Some(value) = content_range
                && let Ok(value) = value.parse()
            {
                response.headers_mut().insert(header::CONTENT_RANGE, value);
            }
            response
        }

        let state = Arc::new(MockS3::default());
        let app = Router::new()
            .route("/{bucket}/{*key}", put(put_object).get(get_object))
            .with_state(Arc::clone(&state));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let endpoint = format!("http://{}", listener.local_addr().expect("addr"));
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (endpoint, state)
    }

    /// The ADR-0106 reachability acceptance test: parsed CLI args go through
    /// the real `build_store` entry point with `--s3-auth instance-role` and no
    /// keys anywhere, the credential comes from a mock IMDS reached via
    /// `--s3-instance-metadata-endpoint`, and the constructed backend serves a
    /// put/get round trip. Without this the provider is unreachable from any
    /// shipped binary.
    ///
    /// Non-vacuous on the credential source, not just on "it built": the mock
    /// S3 records the `Authorization` and `x-amz-security-token` headers, and
    /// they must carry the key id and token the mock IMDS minted. A store that
    /// signed with anything else (or with no token at all) fails here.
    ///
    /// `spawn_blocking`: `S3Store::new` blocks on the eager IMDS fetch, which
    /// has to reach the mock task on this same runtime; the blocking thread
    /// drives the now-async `build_store` through the runtime's handle.
    #[tokio::test(flavor = "multi_thread")]
    async fn instance_role_auth_builds_serving_store() {
        use clap::Parser;

        let imds = spawn_mock_imds().await;
        let (s3_endpoint, mock) = spawn_mock_s3().await;

        let cli = Cli::try_parse_from([
            "ravel-server",
            "--store",
            "s3",
            "--s3-bucket",
            "ravel-test",
            "--s3-endpoint",
            &s3_endpoint,
            "--s3-auth",
            "instance-role",
            "--s3-instance-metadata-endpoint",
            &imds,
        ])
        .expect("instance-role flags parse");
        assert!(
            cli.object_store.s3_access_key.is_none() && cli.object_store.s3_secret_key.is_none(),
            "precondition: instance-role starts with no inline keys set"
        );

        let runtime = tokio::runtime::Handle::current();
        let built = tokio::task::spawn_blocking(move || {
            runtime.block_on(build_store(&cli, crate::config::DEFAULT_CACHE_MAX_BYTES))
        })
        .await
        .expect("join")
        .expect("instance-role build_store must construct against the mock IMDS");

        built
            .foreground
            .put("t/k", Bytes::from_static(b"hello"), PutOptions::default())
            .await
            .expect("put through the instance-role store");
        let got = built
            .foreground
            .get("t/k", GetRange::Full)
            .await
            .expect("get through the instance-role store");
        assert_eq!(
            got.data.as_ref(),
            b"hello",
            "the constructed backend must serve back what it stored"
        );

        let (authorization, token) = mock
            .signed_with
            .lock()
            .expect("signed_with lock")
            .clone()
            .expect("the mock S3 must have seen the signed PUT");
        assert!(
            authorization.contains("AKIA_IMDS"),
            "the request must be signed with the IMDS key id, got: {authorization}"
        );
        assert_eq!(
            token, "imds-token",
            "the request must carry the IMDS session token"
        );
    }

    /// The checksum headers a PUT through `build_store`'s store carries for
    /// the given extra flags, from the mock S3's record of that PUT.
    async fn put_checksum_headers_for(extra: &[&str]) -> Vec<(String, String)> {
        use clap::Parser;

        let (s3_endpoint, mock) = spawn_mock_s3().await;
        let mut argv = vec![
            "ravel-server",
            "--store",
            "s3",
            "--s3-bucket",
            "ravel-test",
            "--s3-endpoint",
            &s3_endpoint,
            "--s3-access-key",
            "test",
            "--s3-secret-key",
            "test",
        ];
        argv.extend_from_slice(extra);
        let cli = Cli::try_parse_from(argv).expect("flags parse");
        let built = build_store(&cli, crate::config::DEFAULT_CACHE_MAX_BYTES)
            .await
            .expect("static-key S3 config must build without network access");
        built
            .foreground
            .put("t/k", Bytes::from_static(b"hello"), PutOptions::default())
            .await
            .expect("put through the built store");
        assert_eq!(
            mock.put_count.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "precondition: the mock served exactly one PUT"
        );
        mock.put_checksum_headers
            .lock()
            .expect("put_checksum_headers lock")
            .clone()
    }

    fn header_names(headers: &[(String, String)]) -> Vec<&str> {
        headers.iter().map(|(name, _)| name.as_str()).collect()
    }

    /// `--s3-upload-integrity` and `--s3-request-stored-checksum` reach the
    /// wire through `build_store`, not only the parsed `Cli`: with no flag the
    /// PUT carries `x-amz-checksum-crc64nvme` and `x-amz-checksum-mode`,
    /// `sha256` swaps the algorithm, `off` sends no upload checksum, and
    /// `--s3-request-stored-checksum=false` drops the mode header. A
    /// `build_store` that ignored `Cli::s3_http_config` would send no upload
    /// checksum at all and fail the default case.
    #[tokio::test]
    async fn s3_checksum_flags_reach_the_put_on_the_wire() {
        let default = put_checksum_headers_for(&[]).await;
        assert_eq!(
            header_names(&default),
            vec!["x-amz-checksum-crc64nvme", "x-amz-checksum-mode"],
            "the default PUT carries CRC64-NVME and asks for stored checksums"
        );
        assert!(
            default
                .iter()
                .any(|(name, value)| name == "x-amz-checksum-crc64nvme" && !value.is_empty()),
            "the CRC64-NVME header carries a digest: {default:?}"
        );
        assert!(
            default
                .iter()
                .any(|(name, value)| name == "x-amz-checksum-mode" && value == "ENABLED"),
            "the checksum-mode header is ENABLED: {default:?}"
        );

        let sha256 = put_checksum_headers_for(&["--s3-upload-integrity", "sha256"]).await;
        assert_eq!(
            header_names(&sha256),
            vec!["x-amz-checksum-mode", "x-amz-checksum-sha256"],
            "--s3-upload-integrity sha256 attaches SHA-256 instead"
        );

        let off = put_checksum_headers_for(&["--s3-upload-integrity", "off"]).await;
        assert_eq!(
            header_names(&off),
            vec!["x-amz-checksum-mode"],
            "--s3-upload-integrity off attaches no upload checksum"
        );

        let no_mode = put_checksum_headers_for(&["--s3-request-stored-checksum=false"]).await;
        assert_eq!(
            header_names(&no_mode),
            vec!["x-amz-checksum-crc64nvme"],
            "--s3-request-stored-checksum=false sends no checksum-mode header"
        );
    }

    /// `ravel-server --store s3` against `endpoint` with `extra` appended.
    fn static_key_s3_cli(endpoint: &str, extra: &[&str]) -> Cli {
        use clap::Parser;

        let mut argv = vec![
            "ravel-server",
            "--store",
            "s3",
            "--s3-bucket",
            "ravel-test",
            "--s3-endpoint",
            endpoint,
            "--s3-access-key",
            "test",
            "--s3-secret-key",
            "test",
        ];
        argv.extend_from_slice(extra);
        Cli::try_parse_from(argv).expect("flags parse")
    }

    /// How many GETs the mock S3 receives for one whole-object read of a
    /// `size`-byte object through the store `build_store` builds with `extra`.
    async fn whole_read_gets_for(extra: &[&str], size: usize) -> usize {
        let (s3_endpoint, mock) = spawn_mock_s3().await;
        let cli = static_key_s3_cli(&s3_endpoint, extra);
        let built = build_store(&cli, crate::config::DEFAULT_CACHE_MAX_BYTES)
            .await
            .expect("static-key S3 config must build without network access");
        let object = Bytes::from(vec![7u8; size]);
        // Seeded into the mock itself: its PUT route takes bodies up to
        // 2 MiB, under the object this test needs.
        mock.objects
            .lock()
            .expect("objects lock")
            .insert("t/whole".to_string(), object.clone());
        let tally = ravel_object_store::RequestTally::new();
        let got = tally
            .scope(built.foreground.get("t/whole", GetRange::Full))
            .await
            .expect("get through the built store");
        assert_eq!(got.data, object);
        let gets = mock.get_count.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            tally.requests(),
            gets as u64,
            "the read's request tally is the GETs the endpoint received"
        );
        gets
    }

    /// `--s3-max-whole-read-bytes` reaches the store `build_store` builds, not
    /// only the parsed `Cli`: a 2.5 MiB object is one GET at the default 64 MiB
    /// cap and three at a 1 MiB cap. A `build_store` that ignored
    /// `Cli::s3_http_config`'s cap would read it in one GET both times.
    #[tokio::test]
    async fn s3_max_whole_read_bytes_reaches_the_store_through_build_store() {
        let size = 2 * 1024 * 1024 + 512 * 1024;
        assert_eq!(whole_read_gets_for(&[], size).await, 1);
        assert_eq!(
            whole_read_gets_for(&["--s3-max-whole-read-bytes", "1048576"], size).await,
            3
        );
    }

    /// `build_store` refuses a cap outside its bounds itself, with the error
    /// `Cli::validate` gives, so a caller that skipped `validate` builds no
    /// store from one.
    #[tokio::test]
    async fn build_store_refuses_a_whole_read_cap_out_of_bounds() {
        for value in ["0", "1048575", "67200001"] {
            let cli =
                static_key_s3_cli("http://127.0.0.1:9", &["--s3-max-whole-read-bytes", value]);
            let err = build_store(&cli, crate::config::DEFAULT_CACHE_MAX_BYTES)
                .await
                .err()
                .unwrap_or_else(|| panic!("a cap of {value} must not build a store"));
            let message = format!("{err:#}");
            assert!(
                message.contains("--s3-max-whole-read-bytes") && message.contains(value),
                "the refusal names the flag and the value, got: {message}"
            );
        }
    }

    /// The checksum headers of one routed tenant write under
    /// `--tenant-kms-config` plus `extra`, after checking the PUT went through
    /// the per-tenant store (it carries the tenant's SSE-KMS key id).
    async fn routed_put_checksum_headers_for(extra: &[&str]) -> Vec<(String, String)> {
        let tenant_hash = "00112233445566778899aabbccddeeff";
        let (store, _metrics, mock) = kms_routed_build_with(tenant_hash, extra).await;
        store
            .put(
                &format!("t/{tenant_hash}/seg/0001"),
                Bytes::from_static(b"payload"),
                PutOptions::default(),
            )
            .await
            .expect("routed put through the per-tenant KMS store");
        assert_eq!(
            mock.put_count.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "precondition: the mock served exactly one PUT"
        );
        assert_eq!(
            *mock.put_kms_key_id.lock().expect("put_kms_key_id lock"),
            "arn:aws:kms:us-east-1:111122223333:key/acme",
            "precondition: the PUT went through the per-tenant KMS store"
        );
        mock.put_checksum_headers
            .lock()
            .expect("put_checksum_headers lock")
            .clone()
    }

    /// `--s3-upload-integrity` and `--s3-request-stored-checksum` reach a
    /// tenant write `--tenant-kms-config` routes to a per-tenant store, not
    /// only the default store (issue #2224): with no flag the routed PUT
    /// carries `x-amz-checksum-crc64nvme` and `x-amz-checksum-mode`, `off`
    /// drops the upload checksum, and `--s3-request-stored-checksum=false`
    /// drops the mode header. A per-tenant store built from
    /// `S3HttpConfig::default()` sends no upload checksum and fails the
    /// default case.
    #[tokio::test]
    async fn s3_checksum_flags_reach_the_kms_routed_put_on_the_wire() {
        let default = routed_put_checksum_headers_for(&[]).await;
        assert_eq!(
            header_names(&default),
            vec!["x-amz-checksum-crc64nvme", "x-amz-checksum-mode"],
            "the default routed PUT carries CRC64-NVME and asks for stored checksums"
        );

        let off = routed_put_checksum_headers_for(&["--s3-upload-integrity", "off"]).await;
        assert_eq!(
            header_names(&off),
            vec!["x-amz-checksum-mode"],
            "--s3-upload-integrity off attaches no upload checksum to a routed PUT"
        );

        let no_mode =
            routed_put_checksum_headers_for(&["--s3-request-stored-checksum=false"]).await;
        assert_eq!(
            header_names(&no_mode),
            vec!["x-amz-checksum-crc64nvme"],
            "--s3-request-stored-checksum=false sends no checksum-mode header on a routed PUT"
        );
    }

    /// A `0` fetcher-cache ceiling builds no cache, with or without
    /// `--cache-dir`, so a gateway (which resolves the ceiling to `0` when no
    /// flag is set) holds neither a zero-capacity RAM tier nor a disk tier
    /// running its age sweep (issue #2241). The nonzero builds are the
    /// control: the same command lines build a cache, and `--cache-dir`
    /// builds the tiered one.
    #[tokio::test]
    async fn zero_cache_ceiling_builds_no_fetcher_cache_and_no_disk_tier() {
        use clap::Parser;

        let dir = tempfile::tempdir().expect("create temp cache dir");
        let ram_only = Cli::try_parse_from(["ravel-server"]).expect("flags parse");
        let with_dir = Cli::try_parse_from([
            "ravel-server",
            "--cache-dir",
            dir.path().to_str().expect("temp path is valid utf-8"),
        ])
        .expect("flags parse");

        assert!(
            matches!(
                build_cache(&ram_only, crate::config::DEFAULT_CACHE_MAX_BYTES),
                Some(ravel_query::ReadCache::Ram(_))
            ),
            "control: a nonzero ceiling builds the RAM cache"
        );
        assert!(
            matches!(
                build_cache(&with_dir, crate::config::DEFAULT_CACHE_MAX_BYTES),
                Some(ravel_query::ReadCache::Tiered(_))
            ),
            "control: a nonzero ceiling under --cache-dir builds the disk tier"
        );

        assert!(
            build_cache(&ram_only, 0).is_none(),
            "a 0 ceiling builds no fetcher cache"
        );
        assert!(
            build_cache(&with_dir, 0).is_none(),
            "a 0 ceiling under --cache-dir builds no fetcher cache and no disk tier"
        );
    }

    /// `--s3-auth instance-role` plus any inline credential flag is an
    /// argument error naming both flags, refused before any IMDS contact (no
    /// mock is running here, and the test does not hang or wait on a network
    /// timeout). Each flag is exercised on its own so one dropped from the
    /// check is caught.
    ///
    /// The message assertions are what make this non-vacuous: `S3Store::new`
    /// would reject the same mix, but with the `S3Config` field names, so an
    /// error naming `--s3-access-key` can only have come from the CLI-level
    /// check.
    #[tokio::test]
    async fn instance_role_auth_rejects_inline_keys() {
        use clap::Parser;

        for (flag, value) in [
            ("--s3-access-key", "AKIA_INLINE"),
            ("--s3-secret-key", "inline-secret"),
            ("--s3-session-token", "inline-token"),
            ("--s3-credentials-file", "/nonexistent/creds.json"),
        ] {
            let cli = Cli::try_parse_from([
                "ravel-server",
                "--store",
                "s3",
                "--s3-bucket",
                "ravel-test",
                "--s3-endpoint",
                "http://127.0.0.1:9000",
                "--s3-auth",
                "instance-role",
                flag,
                value,
            ])
            .expect("flags parse");

            let rendered =
                build_store_error(&cli, &format!("instance-role plus {flag} must be an error"))
                    .await;
            assert!(
                rendered.contains("--s3-auth instance-role") && rendered.contains(flag),
                "the error must name both conflicting flags, got: {rendered}"
            );
        }
    }

    /// `--s3-auth` defaults to `static`, and static mode still requires both
    /// keys with their exact pre-ADR-0106 messages. This is the
    /// no-behavior-change half of the change: the new flag must not have made
    /// any existing deployment's startup differ.
    #[tokio::test]
    async fn static_auth_is_the_default_and_still_requires_both_keys() {
        use clap::Parser;

        let base = [
            "ravel-server",
            "--store",
            "s3",
            "--s3-bucket",
            "ravel-test",
            "--s3-endpoint",
            "http://127.0.0.1:9000",
        ];
        let cli = Cli::try_parse_from(base).expect("flags parse");
        assert_eq!(
            cli.object_store.s3_auth,
            crate::config::S3Auth::Static,
            "--s3-auth must default to static"
        );
        assert!(
            cli.object_store.s3_session_token.is_none()
                && cli.object_store.s3_credentials_file.is_none()
        );
        assert!(cli.object_store.s3_instance_metadata_endpoint.is_none());

        assert_eq!(
            build_store_error(&cli, "static mode without keys must fail").await,
            "--store s3 requires RAVEL_S3_ACCESS_KEY",
            "the access-key error text must be unchanged"
        );

        let mut with_key = base.to_vec();
        with_key.extend(["--s3-access-key", "test"]);
        let cli = Cli::try_parse_from(with_key).expect("flags parse");
        assert_eq!(
            build_store_error(&cli, "static mode without a secret key must fail").await,
            "--store s3 requires RAVEL_S3_SECRET_KEY",
            "the secret-key error text must be unchanged"
        );
    }

    /// The ADR-0072 decision 1 flags reach `S3Config` rather than being parsed
    /// and dropped: `--s3-credentials-file` is read at construction, so a
    /// missing file fails the build, and a valid one builds. That failure is
    /// only reachable if the flag's value was actually placed in
    /// `S3Config::credentials_file`.
    #[tokio::test]
    async fn session_token_and_credentials_file_flags_reach_the_store() {
        use clap::Parser;
        use std::io::Write;

        let base = [
            "ravel-server",
            "--store",
            "s3",
            "--s3-bucket",
            "ravel-test",
            "--s3-endpoint",
            "http://127.0.0.1:9000",
            "--s3-access-key",
            "test",
            "--s3-secret-key",
            "test",
        ];

        let mut with_token = base.to_vec();
        with_token.extend(["--s3-session-token", "sts-token"]);
        let cli = Cli::try_parse_from(with_token).expect("flags parse");
        assert_eq!(
            cli.object_store.s3_session_token.as_deref(),
            Some("sts-token")
        );
        build_store(&cli, crate::config::DEFAULT_CACHE_MAX_BYTES)
            .await
            .expect("a session token must not break construction");

        let mut missing_file = base.to_vec();
        missing_file.extend(["--s3-credentials-file", "/nonexistent/ravel-creds.json"]);
        let cli = Cli::try_parse_from(missing_file).expect("flags parse");
        let err = build_store_error(
            &cli,
            "an unreadable --s3-credentials-file must fail construction",
        )
        .await;
        assert!(
            err.contains("/nonexistent/ravel-creds.json"),
            "the error must name the path the flag carried, got: {err}"
        );

        let mut file = tempfile::NamedTempFile::new().expect("create temp credentials file");
        file.write_all(br#"{"access_key_id":"AKIA_FILE","secret_access_key":"file-secret"}"#)
            .expect("write temp file");
        let mut with_file = base.to_vec();
        let file_path = file.path().to_str().expect("temp path is valid utf-8");
        with_file.extend(["--s3-credentials-file", file_path]);
        let cli = Cli::try_parse_from(with_file).expect("flags parse");
        build_store(&cli, crate::config::DEFAULT_CACHE_MAX_BYTES)
            .await
            .expect("a readable --s3-credentials-file must build");
    }

    /// The reachability acceptance test (ADR-0070) for the
    /// two-class scheduler wiring, driven end-to-end through `build_store` from
    /// a `Cli`.
    ///
    /// (a) `--store-scheduling` OFF (the default) is passthrough: the
    ///     foreground and background handles are the SAME store (`Arc::ptr_eq`),
    ///     byte-for-byte today's single-handle behavior, and there are no
    ///     per-class metrics. This assertion is non-vacuous: it fails if the
    ///     scheduled variant is ever wired by default, because scheduled hands
    ///     out two distinct wrapper handles. The line that keeps it passing is
    ///     the `else { ClassedStore::passthrough(store) }` arm in `build_store`
    ///     (paired with `store_scheduling` defaulting to `false`); flip either
    ///     and this case fails.
    /// (b) `--store-scheduling` ON: the two handles are DISTINCT scheduled
    ///     handles (`Arc::ptr_eq` is false).
    /// (c) a foreground op and a background op each record under their own
    ///     class: the `{class}` dimension is realized as one `StoreMetrics`
    ///     block per class, so the foreground block sees exactly the foreground
    ///     op and the background block exactly the background op.
    #[tokio::test]
    async fn scheduler_wiring_passthrough_and_scheduled() {
        use clap::Parser;
        use ravel_object_store::RequestClass;

        // (a) Off by default: passthrough hands out one shared store.
        let cli = Cli::try_parse_from(["ravel-server"]).expect("defaults parse");
        assert!(
            !cli.store_scheduler.store_scheduling,
            "the store scheduler must default off (ADR-0070 decision 2)"
        );
        let built = build_store(&cli, crate::config::DEFAULT_CACHE_MAX_BYTES)
            .await
            .expect("memory backend must build");
        assert!(
            Arc::ptr_eq(&built.foreground, &built.background),
            "passthrough: the foreground and background handles must be the same store"
        );
        assert!(
            built.classed.metrics(RequestClass::Foreground).is_none(),
            "passthrough adds no per-class metrics"
        );

        // (b) Scheduling on: two distinct scheduled handles over one scheduler.
        let cli = Cli::try_parse_from(["ravel-server", "--store-scheduling"])
            .expect("scheduling flag parses");
        assert!(cli.store_scheduler.store_scheduling);
        let built = build_store(&cli, crate::config::DEFAULT_CACHE_MAX_BYTES)
            .await
            .expect("scheduled memory backend must build");
        assert!(
            !Arc::ptr_eq(&built.foreground, &built.background),
            "scheduled: the foreground and background handles must be distinct"
        );

        // (c) Each class records its own op under its own `{class}` label.
        built
            .foreground
            .put("t/fg", Bytes::from_static(b"abc"), PutOptions::default())
            .await
            .expect("foreground put");
        built
            .background
            .put("t/bg", Bytes::from_static(b"de"), PutOptions::default())
            .await
            .expect("background put");
        let fg = built
            .classed
            .metrics(RequestClass::Foreground)
            .expect("scheduled mode has foreground metrics");
        let bg = built
            .classed
            .metrics(RequestClass::Background)
            .expect("scheduled mode has background metrics");
        let (fg, bg) = (fg.snapshot(), bg.snapshot());
        assert_eq!(
            fg.put.calls, 1,
            "class=\"foreground\" must record exactly the foreground op"
        );
        assert_eq!(
            bg.put.calls, 1,
            "class=\"background\" must record exactly the background op"
        );
        // Non-vacuous label separation: neither class absorbed the other's op.
        assert_eq!(
            fg.put.bytes, 3,
            "foreground op's payload size, not the bg op's"
        );
        assert_eq!(
            bg.put.bytes, 2,
            "background op's payload size, not the fg op's"
        );
    }
}
