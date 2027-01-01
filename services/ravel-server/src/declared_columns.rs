//! The real, `TenantConfig`-backed [`DeclaredColumnSource`] for the `logs` SQL
//! table (ADR-0090 decision 2, ADR-5699 decision 6), a cache-aside overlay over
//! the CLI-derived declaration.
//!
//! A tenant's list holds two kinds of column: its typed attribute columns, then
//! the columns of its declared log body paths. [`tenant_columns`] is the one
//! mapping from a config record to that list, for the server, `ravel-cli sql
//! explain` and the SQL latency bench.
//!
//! `ravel-sql` owns the query-side contract ([`DeclaredColumnSource`],
//! [`DeclaredColumn`]) and ships only a constant `StaticDeclaredColumns` test
//! implementation, so nothing in this deployment resolved a durable
//! `TenantConfig.typed_attr_columns` override before this module: every query
//! ran with zero declared columns whatever the durable record said.
//! [`TenantConfigDeclaredColumns`] is that reader.
//!
//! It wraps the CLI-derived [`TypedAttrColumnConfig`] base unchanged plus a
//! per-tenant cache, mirroring `ravel_ingest::IndexedFieldsOverlay`
//! (ADR-0079, `crates/ravel-ingest/src/indexed_fields.rs`) shape for shape: a
//! synchronous fast path ([`TenantConfigDeclaredColumns::columns_cached`])
//! serving a cached entry inside a staleness horizon, an async
//! caller-driven refresh on a stale or missing entry
//! ([`TenantConfigDeclaredColumns::refresh`]), a failed-read backoff so a
//! degraded store costs at most one GET per tenant per window, and idle
//! eviction of a cache entry no query has touched. Unlike the ingest overlay,
//! the two steps are joined inside one async trait method here, because the
//! trait `ravel-sql` defines is async and the caller (`SqlExecutor`'s
//! once-per-plan resolution) has nowhere to put a two-step dance.
//!
//! # Present-but-empty durable override
//!
//! A durable `typed_attr_columns = Some(list)` replaces the CLI base for that
//! tenant outright, INCLUDING `Some(vec![])`: a present-but-empty list is a
//! deliberate "this tenant has zero declared columns", distinct from "no
//! override yet". Only `None` (no record at all, or a record without the
//! field) falls through to the CLI base. This mirrors `IndexedFieldsOverlay`'s
//! existing semantics for the same durable-record shape exactly -- see
//! `indexed_fields.rs:249` (`Some(list) => self.install_fresh(tenant, list,
//! now_ns)`, taken for a possibly-empty list, with `None` the only arm that
//! reads the base at `indexed_fields.rs:252-255`), its doc comment at
//! `indexed_fields.rs:211-215` ("a durable `indexed_fields = Some(list)` (a
//! possibly-empty list, a valid explicit opt-out) replaces the base's resolved
//! list outright"), and its deliverable test
//! `empty_override_indexes_nothing_absent_leaves_base` at
//! `indexed_fields.rs:428`. ADR-0090 decision 2 states the same rule for this
//! feature ("a durable `Some([])` is deliberately zero declared columns for
//! that tenant, distinct from 'no override yet'"), and
//! `ravel-catalog`'s own `TenantConfig::typed_attr_columns` doc records the
//! three-way distinction on the durable side.
//!
//! # Body paths
//!
//! The record's body paths apply in all three cases: they follow the record's
//! own attribute list, an empty one, or the CLI base. Only a record holds body
//! paths, so a tenant without one has none. They come from the same GET as the
//! attribute list, and one cache entry holds both.
//!
//! The record refuses a body path with the SQL name of one of its own attribute
//! columns, but it cannot see the CLI base. When a base attribute has the name
//! of a body path, the body path wins and the attribute is left out of that
//! tenant's list: `ravel-sql` refuses two columns of one name on every `logs`
//! statement. Each such name is logged once per tenant and process.
//!
//! # Failure discipline, and why it is NOT ADR-0079's argument
//!
//! A failed `TenantConfig` read, a missing record, an absent field, or a
//! durable list that fails validation, of attributes or of body paths, never
//! blocks and never fails a query:
//! the overlay serves the last successfully-resolved declaration for that
//! tenant, or the CLI base if the tenant has never resolved. ADR-0079 could
//! justify serving stale trivially ("the query path never consults it"); that
//! argument does not transfer, because this overlay's output *is* part of what
//! a query result is computed from. A stale entry can mean a query fails with
//! an unknown-column error, or that two replicas answer the same query with
//! different schemas, for up to the staleness horizon (unboundedly longer
//! under a sustained read outage). The trade is deliberate and is ADR-0090
//! decision 2's: failing a query closed on an unreadable config object would
//! turn a config-store blip into a total query outage, while a stale schema
//! degrades one tenant's newest declaration. What makes it safe to ship is
//! that it is never silent: every query served from a stale entry, a
//! backoff-suppressed read, a failed read, or a malformed durable list
//! increments [`crate::typed_attr_metrics`]'s
//! `ravel_typed_attr_columns_stale_fallback_total`, mirroring both ADR-0079's
//! own observability requirement and `active_set`'s grace-extended-stale
//! counter, so a permanently unreadable override is visible on `/metrics`.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use ravel_catalog::{
    BodyPathError, DeclaredBodyPath, DeclaredColumnType, DeclaredTypedColumn, TenantConfig,
    TypedAttrColumnError, read_config_values, validate_stored_typed_attr_columns,
};
use ravel_ingest::DEFAULT_LIFECYCLE_REFRESH_INTERVAL_NS;
use ravel_logseg::BodyPathType;
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::get_latency::{GetPhase, InGetPhase};
use ravel_sql::{DeclaredColumn, DeclaredColumnSource, DeclaredType, KeyIndexDeclaration};
use ravel_types::TenantHash;

use crate::typed_attr_config::TypedAttrColumnConfig;

/// The staleness horizon for a resolved declaration: a cached entry younger
/// than this is served by the synchronous fast path with no durable read.
///
/// 60s, ADR-0090 decision 2's explicit choice, equal to
/// `IndexedFieldsOverlay`'s own horizon
/// ([`DEFAULT_LIFECYCLE_REFRESH_INTERVAL_NS`]) but stated here rather than
/// inherited implicitly: this horizon is also the window in which two query
/// replicas can disagree about a tenant's `logs` schema after an operator
/// writes a new declaration, which is a stronger consequence than the ingest
/// overlay's (a wrong pruning hint), so the number is named at the query
/// path's own site.
pub const DEFAULT_DECLARED_COLUMNS_HORIZON_NS: i64 = DEFAULT_LIFECYCLE_REFRESH_INTERVAL_NS;

/// Backoff after a failed durable read before this tenant's `TenantConfig` GET
/// is attempted again. One second, the same magnitude and reasoning as
/// `ravel_ingest::DEFAULT_INDEXED_FIELDS_REREAD_BACKOFF_NS` and
/// `lifecycle_refresh.rs`'s `DEFAULT_ON_MISS_INTERVAL_NS`: an order of
/// magnitude below the staleness horizon, so a degraded object store adds at
/// most one failed GET per tenant per second rather than one per query.
pub const DEFAULT_DECLARED_COLUMNS_BACKOFF_NS: i64 = 1_000_000_000;

/// The backoff must stay well inside the horizon, or a single failed read would
/// park a tenant on the base declaration for a whole horizon at a time.
const _: () = assert!(DEFAULT_DECLARED_COLUMNS_BACKOFF_NS < DEFAULT_DECLARED_COLUMNS_HORIZON_NS);

/// Sentinel `refreshed_at_ns`/`attempted_at_ns` meaning "no such event yet".
/// `now_ns.saturating_sub(i64::MIN)` saturates to `i64::MAX`, so a sentinel
/// entry is neither fresh nor in backoff without a separate branch (the same
/// trick `indexed_fields.rs`'s `NEVER` uses).
const NEVER: i64 = i64::MIN;

/// One tenant's cached resolved declaration plus the three timestamps the fast
/// path, the backoff, and idle eviction key off, each with the same job as its
/// `indexed_fields.rs` counterpart:
/// - `refreshed_at_ns` advances only on a successful durable resolution; the
///   fast path compares it against the horizon. [`NEVER`] for an entry that
///   only ever recorded a failed read, so the fast path never trusts it.
/// - `attempted_at_ns` stamps the last *failed* read, and is what the backoff
///   compares. Reset to [`NEVER`] on success so a recovered tenant is not held
///   in backoff.
/// - `last_touched_ns` advances on *any* access and is the only stamp idle
///   eviction reads (a base-only failure entry has `refreshed_at_ns == NEVER`,
///   so eviction cannot key off that without reaping live entries).
#[derive(Debug, Clone)]
struct CacheEntry {
    resolved: Resolved,
    refreshed_at_ns: i64,
    attempted_at_ns: i64,
    last_touched_ns: i64,
}

impl CacheEntry {
    /// This entry served in place of a refresh.
    fn fallback(&self) -> RefreshOutcome {
        let resolved = self.resolved.clone();
        if self.refreshed_at_ns == NEVER {
            RefreshOutcome::Unread(resolved)
        } else {
            RefreshOutcome::Stale(resolved)
        }
    }
}

/// Per-tenant cache behind a `Mutex` (a lock, not `ArcSwap`: the read side
/// already tolerates one, and a lock lets the miss path install a freshly-read
/// value without a lost-update race).
#[derive(Default)]
struct Inner {
    cache: HashMap<TenantHash, CacheEntry>,
}

/// One tenant's resolved declaration: the declared columns, attributes and body
/// paths, and the fields its writers index in KEY_IDX. Both come from the same `TenantConfig` read, so
/// they are cached, refreshed and served on failure together.
#[derive(Debug, Clone, Default)]
struct Resolved {
    columns: Vec<DeclaredColumn>,
    key_index: KeyIndexDeclaration,
}

/// The KEY_IDX fields `config` declares, resolved the way the logs flush
/// resolves them (`ravel_ingest`'s `key_index_fields`): the key-index columns
/// when they validate against the config's own typed columns, none otherwise,
/// plus `trace_id` when `index_trace_id` is set. A body path is never one of
/// them, so no body column is offered to the KEY_IDX probe.
fn key_index_of(config: &TenantConfig) -> KeyIndexDeclaration {
    KeyIndexDeclaration {
        columns: config
            .key_index_columns()
            .map(|columns| columns.into_iter().map(|c| c.key).collect())
            .unwrap_or_default(),
        trace_id: config.index_trace_id(),
    }
}

/// How a resolution was reached: from a fresh durable read (or a genuine
/// absence, itself a valid state), or from a stale/backoff/failed-read/
/// validation-failure fallback. The stale-fallback metric counts exactly the
/// two fallback arms, mirroring how `run_flush` counts
/// `IndexedFieldsOverlay`'s.
enum RefreshOutcome {
    Fresh(Resolved),
    /// An earlier successful resolution, served past its horizon.
    Stale(Resolved),
    /// The CLI base, served because the cache holds no successful resolution.
    Unread(Resolved),
}

impl RefreshOutcome {
    fn into_resolved(self) -> Resolved {
        match self {
            RefreshOutcome::Fresh(resolved)
            | RefreshOutcome::Stale(resolved)
            | RefreshOutcome::Unread(resolved) => resolved,
        }
    }

    fn is_fallback(&self) -> bool {
        !matches!(self, RefreshOutcome::Fresh(_))
    }

    #[cfg(feature = "mcp")]
    fn backing(&self) -> KeyIndexBacking {
        match self {
            RefreshOutcome::Fresh(_) => KeyIndexBacking::Current,
            RefreshOutcome::Stale(_) => KeyIndexBacking::Stale,
            RefreshOutcome::Unread(_) => KeyIndexBacking::Unread,
        }
    }
}

/// What a KEY_IDX declaration returned by [`key_index_with_backing`] rests on.
#[cfg(feature = "mcp")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyIndexBacking {
    /// A copy inside the horizon, or a source that reads no configuration.
    Current,
    /// An earlier successful read whose refresh failed.
    Stale,
    /// No successful read: the declaration is a default, not an answer.
    Unread,
}

#[cfg(feature = "mcp")]
tokio::task_local! {
    /// Where [`TenantConfigDeclaredColumns`] reports a fallback to
    /// [`key_index_with_backing`]. Unset for every other caller. It is a task
    /// local because callers hold the source as `dyn DeclaredColumnSource`,
    /// whose `key_index` returns the declaration alone.
    static KEY_INDEX_BACKING: std::cell::Cell<KeyIndexBacking>;
}

/// `source`'s [`DeclaredColumnSource::key_index`], and whether it rests on a
/// successful read of the tenant's configuration.
#[cfg(feature = "mcp")]
pub(crate) async fn key_index_with_backing(
    source: &dyn DeclaredColumnSource,
    tenant: TenantHash,
    now_ns: i64,
) -> (KeyIndexDeclaration, KeyIndexBacking) {
    let backing = std::cell::Cell::new(KeyIndexBacking::Current);
    KEY_INDEX_BACKING
        .scope(backing, async {
            let declaration = source.key_index(tenant, now_ns).await;
            (declaration, KEY_INDEX_BACKING.with(std::cell::Cell::get))
        })
        .await
}

/// A config record whose stored declaration is not usable.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum DeclarationError {
    #[error("the stored typed attribute columns are refused: {0}")]
    Attributes(#[from] TypedAttrColumnError),
    #[error("the stored log body paths are refused: {0}")]
    BodyPaths(#[from] BodyPathError),
}

/// The declared `logs` columns of one tenant.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TenantColumns {
    /// The attribute columns in declaration order, then the body columns in
    /// declaration order. No two have one name.
    pub columns: Vec<DeclaredColumn>,
    /// The body paths whose SQL name a base attribute also has. That attribute
    /// is not in `columns`.
    pub shadowing: Vec<DeclaredBodyPath>,
}

/// The declared columns of the tenant whose record is `config`, over `base`, the
/// attribute columns it has when its record has no attribute list. A tool that
/// cannot see a server's flags passes an empty `base`.
///
/// The body paths of the record are added whichever attribute list applies. A
/// `base` attribute with the SQL name of one is left out (ADR-5699, the server
/// amendment). A stored list that breaks a declaration rule is an error and no
/// part of the record is used.
///
/// This crate owns the mapping because `ravel-catalog`, which has the record,
/// and `ravel-sql`, which has the column type, do not know each other's.
pub fn tenant_columns(
    config: Option<&TenantConfig>,
    base: &[DeclaredTypedColumn],
) -> Result<TenantColumns, DeclarationError> {
    let own = config.and_then(|config| config.typed_attr_columns.as_deref());
    if let Some(own) = own {
        validate_stored_typed_attr_columns(own)?;
    }
    let paths = match config {
        Some(config) => config.body_paths()?,
        None => Vec::new(),
    };
    let attributes = own.unwrap_or(base);
    let mut columns: Vec<DeclaredColumn> = attributes
        .iter()
        .filter(|attribute| !paths.iter().any(|path| path.name == attribute.key))
        .map(attribute_column)
        .collect();
    for path in &paths {
        columns.push(body_column(path)?);
    }
    let shadowing = paths
        .into_iter()
        .filter(|path| attributes.iter().any(|a| a.key == path.name))
        .collect();
    Ok(TenantColumns { columns, shadowing })
}

fn attribute_column(column: &DeclaredTypedColumn) -> DeclaredColumn {
    DeclaredColumn::new(
        column.key.clone(),
        match column.ty {
            DeclaredColumnType::Str => DeclaredType::Str,
            DeclaredColumnType::I64 => DeclaredType::I64,
            DeclaredColumnType::Bool => DeclaredType::Bool,
            DeclaredColumnType::Bytes => DeclaredType::Bytes,
        },
    )
}

fn body_column(declared: &DeclaredBodyPath) -> Result<DeclaredColumn, BodyPathError> {
    let ty = match declared.ty {
        DeclaredColumnType::Str => BodyPathType::Str,
        DeclaredColumnType::I64 => BodyPathType::I64,
        DeclaredColumnType::Bool => BodyPathType::Bool,
        DeclaredColumnType::Bytes => {
            return Err(BodyPathError::UnsupportedType {
                path: declared.path.clone(),
                ty: declared.ty,
            });
        }
    };
    Ok(DeclaredColumn::from_body_path(
        declared.name.clone(),
        declared.path.clone(),
        ty,
    ))
}

/// The cache-aside [`DeclaredColumnSource`] a query-serving process installs on
/// its `SqlExecutor` (ADR-0090 decision 2). One instance per process, shared by
/// `Arc` across the HTTP and Flight SQL surfaces, because both resolve through
/// the same executor.
pub struct TenantConfigDeclaredColumns {
    /// The CLI-derived declaration, resolved unchanged for a tenant with no
    /// durable override (or whose durable read has never yet succeeded).
    base: TypedAttrColumnConfig,
    /// The store the tenant config records live in. The same store the
    /// executor reads segments from.
    store: Arc<dyn ObjectStoreBackend>,
    inner: Mutex<Inner>,
    /// The tenants and SQL names whose lost base attribute was logged. Kept
    /// apart from the cache so that an idle eviction does not log one again.
    logged_shadowing: Mutex<HashSet<(TenantHash, String)>>,
    horizon_ns: i64,
    backoff_ns: i64,
    /// This instance's own stale-fallback count, incremented alongside the
    /// process-global [`crate::typed_attr_metrics`] counter `/metrics` renders.
    /// Both exist on purpose: the process-global is the operator-facing metric
    /// (one source, no per-instance labels, the
    /// [`crate::query_postings_metrics`] convention), and this one is what a
    /// test can assert an exact delta on, since several tests in one binary
    /// share the process-global and would race on it.
    stale_fallbacks: std::sync::atomic::AtomicU64,
}

impl TenantConfigDeclaredColumns {
    /// Wrap the CLI-derived `base` with the production horizon and backoff
    /// ([`DEFAULT_DECLARED_COLUMNS_HORIZON_NS`],
    /// [`DEFAULT_DECLARED_COLUMNS_BACKOFF_NS`]).
    pub fn new(base: TypedAttrColumnConfig, store: Arc<dyn ObjectStoreBackend>) -> Self {
        Self::with_intervals(
            base,
            store,
            DEFAULT_DECLARED_COLUMNS_HORIZON_NS,
            DEFAULT_DECLARED_COLUMNS_BACKOFF_NS,
        )
    }

    /// Wrap `base` with an explicit horizon and backoff. Both are clamped to at
    /// least 1 ns, so a zero (mis)configuration can neither make every entry
    /// instantly stale nor disable the backoff. For tests that need a small,
    /// deterministic horizon (the shape
    /// `IndexedFieldsOverlay::with_intervals` exists for); production uses
    /// [`TenantConfigDeclaredColumns::new`].
    pub fn with_intervals(
        base: TypedAttrColumnConfig,
        store: Arc<dyn ObjectStoreBackend>,
        horizon_ns: i64,
        backoff_ns: i64,
    ) -> Self {
        TenantConfigDeclaredColumns {
            base,
            store,
            inner: Mutex::new(Inner::default()),
            logged_shadowing: Mutex::new(HashSet::new()),
            horizon_ns: horizon_ns.max(1),
            backoff_ns: backoff_ns.max(1),
            stale_fallbacks: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Lock the inner state, recovering a poisoned guard rather than
    /// propagating a panic: the cache is plain per-tenant state with no
    /// cross-entry invariant a panic mid-update could half-break, and declared
    /// column resolution must never take a query down.
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The CLI-only resolution for a tenant, in query-side form.
    fn base_columns(&self, tenant: &TenantHash) -> Vec<DeclaredColumn> {
        self.base
            .columns_for(tenant)
            .iter()
            .map(attribute_column)
            .collect()
    }

    /// Log each base attribute column of `tenant` that a body path of its record
    /// replaces, once per name for the life of this source.
    fn log_shadowing(&self, tenant: &TenantHash, shadowing: &[DeclaredBodyPath]) {
        for path in shadowing {
            let first = self
                .logged_shadowing
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert((*tenant, path.name.clone()));
            if first {
                tracing::warn!(
                    tenant = %tenant.to_hex(),
                    attribute = ?path.name,
                    body_path = ?path.path,
                    "a log body path of the tenant's config record has the SQL name of an \
                     attribute column declared with a server flag; the logs table serves the \
                     body path under that name and not the attribute"
                );
            }
        }
    }

    /// Synchronous fast path: the cached declaration for `tenant` if a
    /// successful refresh is still inside the staleness horizon
    /// (`now_ns - refreshed_at_ns <= horizon`, the same inclusive-fresh
    /// boundary `IndexedFieldsOverlay::fields_for_cached` uses), else `None` so
    /// the caller drives [`TenantConfigDeclaredColumns::refresh`]. A hit stamps
    /// `last_touched_ns` so idle eviction never reaps an entry still serving
    /// queries. `now_ns` is the query's injected timestamp; this type reads no
    /// clock.
    fn resolved_cached(&self, tenant: &TenantHash, now_ns: i64) -> Option<Resolved> {
        let mut inner = self.lock();
        let entry = inner.cache.get_mut(tenant)?;
        if now_ns.saturating_sub(entry.refreshed_at_ns) <= self.horizon_ns {
            entry.last_touched_ns = now_ns;
            Some(entry.resolved.clone())
        } else {
            None
        }
    }

    /// Async refresh on a miss or a stale entry: read this one tenant's
    /// `TenantConfig`, map it over the base with [`tenant_columns`], install the
    /// result, and return it. Reads the store at most
    /// once per call, and not at all while a prior failed read for this tenant
    /// is still inside the backoff window (it serves the cached value instead).
    /// A single plain GET, never retried here, so a degraded store costs a
    /// query one round trip at most.
    ///
    /// Overlay semantics: a durable `typed_attr_columns = Some(list)` (a
    /// possibly-empty list, a valid explicit "no declared columns") replaces
    /// the base outright once validated; `None` (no record, or a record without
    /// the field) leaves the base's own `columns_for(tenant)` resolution
    /// unchanged, less an attribute that loses its name to a body path. The
    /// record's body paths follow either one. A list of either kind that fails
    /// validation is treated exactly like a failed read -- never applied,
    /// because a malformed declaration is how a query resolves a column to a
    /// type nobody declared.
    async fn refresh(&self, tenant: &TenantHash, now_ns: i64) -> RefreshOutcome {
        // Backoff short-circuit: a recent failed read means the config store is
        // degraded; serve the cached value without hitting it again this window.
        {
            let mut inner = self.lock();
            if let Some(entry) = inner.cache.get_mut(tenant)
                && now_ns.saturating_sub(entry.attempted_at_ns) < self.backoff_ns
            {
                entry.last_touched_ns = now_ns;
                return entry.fallback();
            }
        }

        match read_config_values(self.store.as_ref(), tenant)
            .in_get_phase(GetPhase::Plan)
            .await
        {
            // The stored lists are held to the rules the CLI flags and any
            // durable write are held to, less the reserved-prefix rule and the
            // body path size limits, which bind new declarations only.
            Ok(config) => match tenant_columns(config.as_ref(), self.base.columns_for(tenant)) {
                Ok(TenantColumns { columns, shadowing }) => {
                    self.log_shadowing(tenant, &shadowing);
                    let key_index = config.as_ref().map(key_index_of).unwrap_or_default();
                    self.install_fresh(tenant, Resolved { columns, key_index }, now_ns)
                }
                Err(_) => self.serve_on_failure(tenant, now_ns),
            },
            Err(_) => self.serve_on_failure(tenant, now_ns),
        }
    }

    /// Install a freshly-resolved declaration, stamping the refresh time and
    /// clearing any pending failed-read backoff.
    fn install_fresh(
        &self,
        tenant: &TenantHash,
        resolved: Resolved,
        now_ns: i64,
    ) -> RefreshOutcome {
        let mut inner = self.lock();
        inner.cache.insert(
            *tenant,
            CacheEntry {
                resolved: resolved.clone(),
                refreshed_at_ns: now_ns,
                attempted_at_ns: NEVER,
                last_touched_ns: now_ns,
            },
        );
        RefreshOutcome::Fresh(resolved)
    }

    /// The failed-read/validation-failure path: serve the last successfully
    /// resolved declaration for this tenant if one exists, else the CLI base,
    /// and stamp `attempted_at_ns` so the backoff bites. Never fails closed and
    /// never has a horizon cutoff. A base-captured entry keeps
    /// `refreshed_at_ns == NEVER`, so the fast path never trusts it and every
    /// query re-enters `refresh` (where the backoff makes the re-GET cheap)
    /// until a read finally succeeds.
    fn serve_on_failure(&self, tenant: &TenantHash, now_ns: i64) -> RefreshOutcome {
        let mut inner = self.lock();
        if let Some(entry) = inner.cache.get_mut(tenant)
            && entry.refreshed_at_ns != NEVER
        {
            entry.attempted_at_ns = now_ns;
            entry.last_touched_ns = now_ns;
            return entry.fallback();
        }
        let base = Resolved {
            columns: self.base_columns(tenant),
            key_index: KeyIndexDeclaration::default(),
        };
        inner.cache.insert(
            *tenant,
            CacheEntry {
                resolved: base.clone(),
                refreshed_at_ns: NEVER,
                attempted_at_ns: now_ns,
                last_touched_ns: now_ns,
            },
        );
        RefreshOutcome::Unread(base)
    }

    /// Evict every cached entry last touched before `now_ns - ttl_ns`
    /// (ADR-0069 decision 2's idle-tenant sweep, the same sweep
    /// `IndexedFieldsOverlay::evict_idle` feeds). Returns the number dropped.
    /// An evicted entry is re-derivable: the tenant's next query is a miss that
    /// re-reads its config. `now_ns`/`ttl_ns` are injected, so eviction is
    /// deterministic under test.
    pub fn evict_idle(&self, now_ns: i64, ttl_ns: i64) -> usize {
        let mut inner = self.lock();
        let before = inner.cache.len();
        inner
            .cache
            .retain(|_, entry| now_ns.saturating_sub(entry.last_touched_ns) <= ttl_ns);
        before - inner.cache.len()
    }

    /// The number of tenants currently cached, for tests and introspection.
    pub fn cached_tenants(&self) -> usize {
        self.lock().cache.len()
    }

    /// This instance's stale-fallback count: resolutions served from a stale
    /// cache entry, a backoff-suppressed read, a failed read, or a malformed
    /// durable declaration. The same events the process-global
    /// `ravel_typed_attr_columns_stale_fallback_total` counts.
    pub fn stale_fallbacks(&self) -> u64 {
        self.stale_fallbacks
            .load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[async_trait]
impl DeclaredColumnSource for TenantConfigDeclaredColumns {
    /// Resolve `tenant`'s declaration as of `now_ns`: the synchronous fast path
    /// when a fresh entry exists, else one durable read. Every resolution that
    /// falls back (a backoff-suppressed read, a failed read, or a malformed
    /// durable list) counts
    /// `ravel_typed_attr_columns_stale_fallback_total` before returning, so a
    /// permanently unreadable override shows up on `/metrics` instead of
    /// silently pinning a tenant to the CLI base.
    async fn declared_columns(&self, tenant: TenantHash, now_ns: i64) -> Vec<DeclaredColumn> {
        if let Some(resolved) = self.resolved_cached(&tenant, now_ns) {
            return resolved.columns;
        }
        let outcome = self.refresh(&tenant, now_ns).await;
        if outcome.is_fallback() {
            self.stale_fallbacks
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            crate::typed_attr_metrics::record_stale_fallback();
        }
        outcome.into_resolved().columns
    }

    /// The KEY_IDX declaration from the same cached entry, refreshed on the
    /// same terms. A fallback is not counted here: the plan's
    /// `declared_columns` call already counted it, and the two read one entry.
    /// No record, or a read that has never succeeded, indexes nothing.
    async fn key_index(&self, tenant: TenantHash, now_ns: i64) -> KeyIndexDeclaration {
        if let Some(resolved) = self.resolved_cached(&tenant, now_ns) {
            return resolved.key_index;
        }
        let outcome = self.refresh(&tenant, now_ns).await;
        #[cfg(feature = "mcp")]
        let _ = KEY_INDEX_BACKING.try_with(|backing| backing.set(outcome.backing()));
        outcome.into_resolved().key_index
    }
}

impl crate::idle_tenant_state::IdleTenantEvictor for TenantConfigDeclaredColumns {
    fn evict_idle(&self, now_ns: i64, ttl_ns: i64) -> usize {
        TenantConfigDeclaredColumns::evict_idle(self, now_ns, ttl_ns)
    }
    fn label(&self) -> &'static str {
        "declared-typed-attr-columns"
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::typed_attr_config::{TypedAttrColumnConfig, TypedAttrColumnPolicy};
    use prost::Message;
    use ravel_catalog::{TenantConfig, TenantLifecycleState, config_key, set_tenant_config};
    use ravel_object_store::PutOptions;
    use ravel_object_store::fault::{
        FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault, Sequence,
    };
    use ravel_object_store::memory::MemoryStore;
    use ravel_types::TenantId;

    fn col(key: &str, ty: DeclaredColumnType) -> DeclaredTypedColumn {
        DeclaredTypedColumn {
            key: key.to_string(),
            ty,
        }
    }

    /// A CLI base declaring one column for every tenant, so a test can tell
    /// "durable override to empty" (declare nothing) apart from "no durable
    /// override" (fall through to this declaration).
    fn base_declaring(key: &str) -> TypedAttrColumnConfig {
        TypedAttrColumnConfig::from_policy(TypedAttrColumnPolicy {
            default: vec![col(key, DeclaredColumnType::I64)],
            tenants: Vec::new(),
        })
        .expect("valid base declaration")
    }

    /// A tiny horizon and backoff so the staleness/backoff boundaries are easy
    /// to straddle with an injected `now_ns`.
    fn overlay_over(
        base: TypedAttrColumnConfig,
        store: Arc<dyn ObjectStoreBackend>,
    ) -> TenantConfigDeclaredColumns {
        TenantConfigDeclaredColumns::with_intervals(base, store, 1_000, 1_000)
    }

    async fn write_override(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
        typed_attr_columns: Option<Vec<DeclaredTypedColumn>>,
        now_ns: i64,
    ) {
        set_tenant_config(
            store,
            tenant,
            &TenantConfig {
                typed_attr_columns,
                ..TenantConfig::new(TenantLifecycleState::Active)
            },
            now_ns,
        )
        .await
        .expect("write tenant config");
    }

    fn keys(columns: &[DeclaredColumn]) -> Vec<&str> {
        columns.iter().map(|c| c.key.as_str()).collect()
    }

    /// The KEY_IDX declaration comes from the same record as the declared
    /// columns: its validated key-index columns plus `trace_id` when
    /// `index_trace_id` is on. No record indexes nothing, and a failed first
    /// read indexes nothing either.
    #[tokio::test]
    async fn key_index_follows_the_durable_record() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let overlay = overlay_over(base_declaring("base.col"), store.clone());

        let tenant = TenantId::new("keyed").hash();
        let mut config = TenantConfig {
            typed_attr_columns: Some(vec![
                col("status_code", DeclaredColumnType::I64),
                col("region", DeclaredColumnType::Str),
            ]),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        config
            .set_key_index_columns(
                vec!["region".to_owned()],
                ravel_catalog::StorageLayoutWrite::ReadersRolledOut,
            )
            .expect("region is a declared str column");
        config
            .set_index_trace_id(true, ravel_catalog::StorageLayoutWrite::ReadersRolledOut)
            .expect("trace_id opt-in");
        set_tenant_config(store.as_ref(), &tenant, &config, 1)
            .await
            .expect("write tenant config");
        assert_eq!(
            overlay.key_index(tenant, 10_000).await,
            KeyIndexDeclaration {
                columns: vec!["region".to_owned()],
                trace_id: true,
            }
        );
        assert_eq!(
            keys(&overlay.declared_columns(tenant, 10_000).await),
            ["status_code", "region"]
        );

        let absent = TenantId::new("absent").hash();
        assert_eq!(
            overlay.key_index(absent, 10_000).await,
            KeyIndexDeclaration::default()
        );

        let plan = FaultPlan::empty().with_rule(
            Rule::new(
                Op::Get,
                ScriptedFault::Transient("simulated config-store outage".into()),
            )
            .with_occurrence(Occurrence::Always),
        );
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let failing: Arc<dyn ObjectStoreBackend> = fault.clone();
        let degraded = overlay_over(base_declaring("base.col"), failing);
        assert_eq!(
            degraded.key_index(tenant, 10_000).await,
            KeyIndexDeclaration::default()
        );
        assert_eq!(fault.fault_count(Op::Get, FaultKind::Transient), 1);
        assert_eq!(
            degraded.stale_fallbacks(),
            0,
            "key_index leaves the fallback count to declared_columns"
        );
    }

    /// `key_index_with_backing` tells a first read that failed from an earlier
    /// answer whose refresh failed, on the failing read and on the ones the
    /// backoff suppresses, and returns the declaration `key_index` does.
    ///
    /// FLIP: `CacheEntry::fallback` answering `Stale` for every entry fails
    /// the backoff step of the first half; `Unread` fails the second.
    #[cfg(feature = "mcp")]
    #[tokio::test]
    async fn key_index_backing_tells_an_unread_configuration_from_a_stale_one() {
        let outage = || ScriptedFault::Transient("simulated config-store outage".into());
        let tenant = TenantId::new("acme").hash();
        let mut config = TenantConfig::new(TenantLifecycleState::Active);
        config
            .set_index_trace_id(true, ravel_catalog::StorageLayoutWrite::ReadersRolledOut)
            .expect("trace_id opt-in");
        let on = KeyIndexDeclaration {
            columns: Vec::new(),
            trace_id: true,
        };
        let plan = FaultPlan::empty().with_sequence(
            Sequence::new(Op::Get)
                .with_key_contains("/config")
                .then_fault(outage())
                .then_passthrough()
                .then_fault(outage()),
        );
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        set_tenant_config(fault.inner(), &tenant, &config, 1)
            .await
            .expect("write tenant config");
        let overlay = overlay_over(TypedAttrColumnConfig::default(), fault.clone());

        let none = KeyIndexDeclaration::default();
        for (now_ns, declaration, backing, faults) in [
            (10_000, &none, KeyIndexBacking::Unread, 1),
            (10_500, &none, KeyIndexBacking::Unread, 1),
            (11_000, &on, KeyIndexBacking::Current, 1),
            (11_500, &on, KeyIndexBacking::Current, 1),
            (20_000, &on, KeyIndexBacking::Stale, 2),
            (20_500, &on, KeyIndexBacking::Stale, 2),
        ] {
            let answer = key_index_with_backing(&overlay, tenant, now_ns).await;
            assert_eq!(answer, (declaration.clone(), backing), "at {now_ns}");
            assert_eq!(
                fault.fault_count(Op::Get, FaultKind::Transient),
                faults,
                "at {now_ns}"
            );
        }
        assert_eq!(fault.sequence_progress(0), 3);
        assert_eq!(overlay.key_index(tenant, 20_600).await, on);
    }

    /// A present durable override replaces the CLI base, and the fast path then
    /// serves it from cache inside the horizon with NO second store read.
    ///
    /// Proven by scripting the config-key GETs: step 0 is
    /// `set_tenant_config`'s own read, step 1 the overlay's one miss-driven
    /// read, and step 2 fails. A fast path that re-read inside the horizon
    /// would consume step 2, so the sequence progress pins the read count, and
    /// the returned value would drop to the CLI base as well. The last
    /// assertion then straddles the horizon to prove step 2 really does fire,
    /// so "progress == 2" is a fact about the fast path and not about an
    /// unreachable step.
    #[tokio::test]
    async fn fresh_entry_is_served_from_cache_without_a_second_read() {
        let plan = FaultPlan::empty().with_sequence(
            Sequence::new(Op::Get)
                .with_key_contains("/config")
                .then_passthrough()
                .then_passthrough()
                .then_fault(ScriptedFault::Transient("a third config GET".into())),
        );
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let tenant = TenantId::new("acme").hash();
        write_override(
            store.as_ref(),
            &tenant,
            Some(vec![col("dur", DeclaredColumnType::I64)]),
            1,
        )
        .await;
        assert_eq!(
            fault.sequence_progress(0),
            1,
            "the durable write consumed exactly the first scripted config GET"
        );

        let overlay = overlay_over(base_declaring("base.col"), store);
        let first = overlay.declared_columns(tenant, 10_000).await;
        assert_eq!(
            keys(&first),
            ["dur"],
            "the durable override replaces the CLI base"
        );
        assert_eq!(
            fault.sequence_progress(0),
            2,
            "a cache miss issues exactly one config GET"
        );

        // Inside the horizon (10_000 + 500 <= 10_000 + 1_000): the fast path
        // serves it with no further read.
        let second = overlay.declared_columns(tenant, 10_500).await;
        assert_eq!(keys(&second), ["dur"]);
        assert_eq!(
            fault.sequence_progress(0),
            2,
            "a fresh cache entry must be served without a re-read"
        );

        // Past the horizon the read does happen, consuming the failing step:
        // the scripted fault is reachable, so the assertions above are about
        // the fast path rather than about a step nothing could ever hit.
        let stale = overlay.declared_columns(tenant, 20_000).await;
        assert_eq!(fault.sequence_progress(0), 3);
        assert_eq!(
            fault.fault_count(Op::Get, FaultKind::Transient),
            1,
            "the stale resolution really did attempt the scripted third GET"
        );
        assert_eq!(
            keys(&stale),
            ["dur"],
            "and its failure serves the last known good declaration"
        );
    }

    /// Past the horizon the entry is stale, so the next resolution re-reads and
    /// picks up a changed durable declaration.
    #[tokio::test]
    async fn a_stale_entry_triggers_a_refresh_that_sees_the_new_declaration() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("acme").hash();
        write_override(
            store.as_ref(),
            &tenant,
            Some(vec![col("a", DeclaredColumnType::I64)]),
            1,
        )
        .await;
        let overlay = overlay_over(base_declaring("base.col"), store.clone());
        assert_eq!(keys(&overlay.declared_columns(tenant, 10_000).await), ["a"]);

        write_override(
            store.as_ref(),
            &tenant,
            Some(vec![col("b", DeclaredColumnType::Str)]),
            2,
        )
        .await;
        // Still inside the horizon: the cached (now outdated) value is served.
        assert_eq!(keys(&overlay.declared_columns(tenant, 10_500).await), ["a"]);
        // Past the horizon: the refresh reads through and sees the change.
        assert_eq!(
            keys(&overlay.declared_columns(tenant, 20_000).await),
            ["b"],
            "a stale entry must trigger a refresh, not keep serving forever"
        );
    }

    /// ADR-0090 decision 2 / `indexed_fields.rs:428`'s distinction: a
    /// present-but-empty durable override declares nothing (it does NOT fall
    /// back to the CLI base), while an absent override leaves the base
    /// resolution untouched.
    #[tokio::test]
    async fn empty_durable_override_declares_nothing_absent_leaves_the_base() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let overlay = overlay_over(base_declaring("base.col"), store.clone());

        let empty_tenant = TenantId::new("empty").hash();
        write_override(store.as_ref(), &empty_tenant, Some(vec![]), 1).await;
        assert!(
            overlay
                .declared_columns(empty_tenant, 10_000)
                .await
                .is_empty(),
            "a present-but-empty durable override is an explicit zero declared columns, \
             not a fall-through to the CLI base"
        );

        // No record at all: the CLI base stands.
        let absent_tenant = TenantId::new("absent").hash();
        assert_eq!(
            keys(&overlay.declared_columns(absent_tenant, 10_000).await),
            ["base.col"],
            "an absent override must leave the CLI base resolution untouched"
        );

        // A record that exists but carries no typed_attr_columns field is the
        // same "absent" case, not an empty override.
        let no_field_tenant = TenantId::new("nofield").hash();
        write_override(store.as_ref(), &no_field_tenant, None, 1).await;
        assert_eq!(
            keys(&overlay.declared_columns(no_field_tenant, 10_000).await),
            ["base.col"],
            "a record without the field is absent, not an empty override"
        );
    }

    /// A failed durable read serves the CLI base (nothing better is known yet)
    /// and counts the stale-fallback metric; a second resolution inside the
    /// backoff window issues NO second GET, proven by the FaultStore's fired
    /// count.
    #[tokio::test]
    async fn failed_read_serves_the_base_counts_the_metric_and_backs_off() {
        let plan = FaultPlan::empty().with_rule(
            Rule::new(
                Op::Get,
                ScriptedFault::Transient("simulated config-store outage".into()),
            )
            .with_occurrence(Occurrence::Always),
        );
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let overlay = overlay_over(base_declaring("base.col"), store);
        let tenant = TenantId::new("acme").hash();
        let global_before = crate::typed_attr_metrics::stale_fallbacks();

        let first = overlay.declared_columns(tenant, 10_000).await;
        assert_eq!(
            keys(&first),
            ["base.col"],
            "a failed read serves the CLI base when nothing has ever resolved"
        );
        assert_eq!(
            fault.fault_count(Op::Get, FaultKind::Transient),
            1,
            "the first failed resolution issues exactly one GET"
        );
        assert_eq!(
            overlay.stale_fallbacks(),
            1,
            "a failed-read fallback increments the stale-fallback metric"
        );
        assert!(
            crate::typed_attr_metrics::stale_fallbacks() > global_before,
            "and the process-global counter /metrics renders moves too (a delta \
             rather than an exact count: other tests in this binary share it)"
        );

        // Inside the backoff window (10_000 + 500 < 10_000 + 1_000): served
        // from the captured base with no second GET.
        let second = overlay.declared_columns(tenant, 10_500).await;
        assert_eq!(keys(&second), ["base.col"]);
        assert_eq!(
            fault.fault_count(Op::Get, FaultKind::Transient),
            1,
            "a resolution inside the backoff window must not issue a second GET"
        );
        assert_eq!(
            overlay.stale_fallbacks(),
            2,
            "a backoff-suppressed resolution is still a fallback and is still counted"
        );

        // Past the backoff window a re-GET is attempted again (still failing).
        let third = overlay.declared_columns(tenant, 11_001).await;
        assert_eq!(keys(&third), ["base.col"]);
        assert_eq!(
            fault.fault_count(Op::Get, FaultKind::Transient),
            2,
            "past the backoff window a second GET is attempted"
        );
    }

    /// A malformed durable declaration is treated exactly like a failed read:
    /// the overlay never applies it, serves the fallback, and counts it.
    ///
    /// The record is forged with prost rather than written through
    /// `set_tenant_config`, because that function correctly refuses an invalid
    /// declaration (asserted here too). The case under test is a record that is
    /// already durable, whatever wrote it: an older writer, a hand-edited
    /// object, or a future writer with a rule this build does not share.
    #[tokio::test]
    async fn a_malformed_durable_declaration_falls_back() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("acme").hash();

        // The durable write path refuses an invalid declaration outright, so a
        // malformed record cannot come from it.
        let refused = set_tenant_config(
            store.as_ref(),
            &tenant,
            &TenantConfig {
                typed_attr_columns: Some(vec![col("body", DeclaredColumnType::Str)]),
                ..TenantConfig::new(TenantLifecycleState::Active)
            },
            1,
        )
        .await;
        assert!(
            refused.is_err(),
            "set_tenant_config must refuse a fixed-column collision"
        );

        // Forge the record instead: a duplicate declared key, which
        // `validate_typed_attr_columns` rejects.
        let record = ravel_proto::sys::v1::TenantConfigRecord {
            format_version: 1,
            tenant_hash: tenant.0.to_vec(),
            lifecycle_state: ravel_proto::sys::v1::TenantLifecycleState::Active as i32,
            typed_attr_columns: Some(ravel_proto::sys::v1::TypedAttrColumnConfig {
                columns: vec![
                    ravel_proto::sys::v1::TypedAttrColumn {
                        key: "dup".to_string(),
                        r#type: ravel_proto::sys::v1::TypedAttrColumnType::I64 as i32,
                        key_index: false,
                    },
                    ravel_proto::sys::v1::TypedAttrColumn {
                        key: "dup".to_string(),
                        r#type: ravel_proto::sys::v1::TypedAttrColumnType::I64 as i32,
                        key_index: false,
                    },
                ],
            }),
            created_unix_ns: 1,
            updated_unix_ns: 1,
            ..Default::default()
        };
        store
            .put(
                &config_key(&tenant),
                record.encode_to_vec().into(),
                PutOptions::default(),
            )
            .await
            .expect("forge a malformed config record");

        let overlay = overlay_over(base_declaring("base.col"), store);
        let resolved = overlay.declared_columns(tenant, 10_000).await;
        assert_eq!(
            keys(&resolved),
            ["base.col"],
            "a malformed durable declaration must fall back to the CLI base, \
             never be applied"
        );
        assert_eq!(
            overlay.stale_fallbacks(),
            1,
            "a malformed durable declaration is counted like a failed read"
        );
    }

    /// A durable declaration stored before the reserved-prefix rule, with a key
    /// starting `__ravel_`, is still applied: the rule binds new declarations
    /// only, and a stored one is not re-validated against it.
    #[tokio::test]
    async fn a_stored_reserved_prefix_key_is_still_applied() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("acme").hash();
        let record = ravel_proto::sys::v1::TenantConfigRecord {
            format_version: 1,
            tenant_hash: tenant.0.to_vec(),
            lifecycle_state: ravel_proto::sys::v1::TenantLifecycleState::Active as i32,
            typed_attr_columns: Some(ravel_proto::sys::v1::TypedAttrColumnConfig {
                columns: vec![ravel_proto::sys::v1::TypedAttrColumn {
                    key: "__ravel_x".to_string(),
                    r#type: ravel_proto::sys::v1::TypedAttrColumnType::Str as i32,
                    key_index: false,
                }],
            }),
            created_unix_ns: 1,
            updated_unix_ns: 1,
            ..Default::default()
        };
        store
            .put(
                &config_key(&tenant),
                record.encode_to_vec().into(),
                PutOptions::default(),
            )
            .await
            .expect("store a record written before the rule");

        let overlay = overlay_over(base_declaring("base.col"), store);
        let resolved = overlay.declared_columns(tenant, 10_000).await;
        assert_eq!(keys(&resolved), ["__ravel_x"]);
        assert_eq!(overlay.stale_fallbacks(), 0);
    }

    /// Once a read has succeeded, a later failed re-read serves that last known
    /// good declaration rather than dropping back to the CLI base, and counts
    /// the fallback.
    #[tokio::test]
    async fn a_later_failed_reread_serves_the_last_known_good_declaration() {
        let plan = FaultPlan::empty().with_sequence(
            Sequence::new(Op::Get)
                .with_key_contains("/config")
                // The durable write's own read, then the overlay's first
                // (successful) resolution, then a failing re-read.
                .then_passthrough()
                .then_passthrough()
                .then_fault(ScriptedFault::Transient("simulated later outage".into())),
        );
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let tenant = TenantId::new("acme").hash();
        write_override(
            store.as_ref(),
            &tenant,
            Some(vec![col("dur", DeclaredColumnType::I64)]),
            1,
        )
        .await;
        let overlay = overlay_over(base_declaring("base.col"), store);

        assert_eq!(
            keys(&overlay.declared_columns(tenant, 10_000).await),
            ["dur"],
            "the first resolution succeeds and caches the durable declaration"
        );
        assert_eq!(overlay.stale_fallbacks(), 0);

        // Past the horizon, so this re-reads -- and the read now fails.
        assert_eq!(
            keys(&overlay.declared_columns(tenant, 20_000).await),
            ["dur"],
            "a failed re-read serves the last successfully resolved declaration, \
             not the CLI base"
        );
        assert_eq!(
            fault.fault_count(Op::Get, FaultKind::Transient),
            1,
            "the re-read really was attempted and really did fail"
        );
        assert_eq!(
            overlay.stale_fallbacks(),
            1,
            "serving a stale value on a failed re-read is counted"
        );
    }

    /// Idle eviction: an entry untouched past the TTL is dropped, one still
    /// serving queries survives, and an evicted entry re-derives on the next
    /// resolution.
    #[tokio::test]
    async fn an_idle_entry_is_evicted_and_an_active_one_survives() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let idle = TenantId::new("idle").hash();
        let active = TenantId::new("active").hash();
        write_override(
            store.as_ref(),
            &idle,
            Some(vec![col("x", DeclaredColumnType::Str)]),
            1,
        )
        .await;
        write_override(
            store.as_ref(),
            &active,
            Some(vec![col("y", DeclaredColumnType::Str)]),
            1,
        )
        .await;
        let overlay = overlay_over(base_declaring("base.col"), store);

        let t0 = 1_000;
        overlay.declared_columns(idle, t0).await;
        overlay.declared_columns(active, t0).await;
        assert_eq!(overlay.cached_tenants(), 2);

        let ttl_ns = 10_000;
        let sweep_ns = t0 + ttl_ns + 1;
        // The active tenant resolves again right before the sweep, advancing
        // its last-touch stamp.
        overlay.declared_columns(active, sweep_ns).await;
        assert_eq!(
            overlay.evict_idle(sweep_ns, ttl_ns),
            1,
            "only the idle tenant's entry is evicted"
        );
        assert_eq!(overlay.cached_tenants(), 1);
        // Re-derivable: the evicted tenant's next resolution reads through.
        assert_eq!(keys(&overlay.declared_columns(idle, sweep_ns).await), ["x"]);
    }

    /// The declaration order the operator wrote is the order the query side
    /// sees, both from the CLI base and from a durable override (ADR-0090
    /// decision 3: this is the schema-append order).
    #[tokio::test]
    async fn declaration_order_survives_resolution() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("acme").hash();
        write_override(
            store.as_ref(),
            &tenant,
            Some(vec![
                col("z", DeclaredColumnType::Bytes),
                col("a", DeclaredColumnType::Bool),
                col("m", DeclaredColumnType::I64),
            ]),
            1,
        )
        .await;
        let overlay = overlay_over(TypedAttrColumnConfig::default(), store);
        let resolved = overlay.declared_columns(tenant, 10_000).await;
        assert_eq!(keys(&resolved), ["z", "a", "m"]);
        assert_eq!(
            resolved.iter().map(|c| c.ty).collect::<Vec<_>>(),
            [DeclaredType::Bytes, DeclaredType::Bool, DeclaredType::I64],
            "each declared type maps onto its query-side counterpart"
        );
    }

    fn path(name: &str, keys: &[&str], ty: DeclaredColumnType) -> DeclaredBodyPath {
        DeclaredBodyPath {
            path: keys.iter().map(|key| (*key).to_string()).collect(),
            ty,
            name: name.to_string(),
        }
    }

    fn body(name: &str, keys: &[&str], ty: BodyPathType) -> DeclaredColumn {
        let keys = keys.iter().map(|key| (*key).to_string()).collect();
        DeclaredColumn::from_body_path(name, keys, ty)
    }

    /// Write a record with this attribute list and these body paths.
    async fn write_record(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
        attributes: Option<Vec<DeclaredTypedColumn>>,
        paths: Vec<DeclaredBodyPath>,
        now_ns: i64,
    ) {
        let mut config = TenantConfig {
            typed_attr_columns: attributes,
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        config
            .set_body_paths(paths, ravel_catalog::StorageLayoutWrite::ReadersRolledOut)
            .expect("valid body paths");
        set_tenant_config(store, tenant, &config, now_ns)
            .await
            .expect("write tenant config");
    }

    /// Overwrite the tenant's record with one whose body path list no writer of
    /// this build produces: two paths under one SQL name.
    async fn forge_refused_body_paths(store: &dyn ObjectStoreBackend, tenant: &TenantHash) {
        let column = |key: &str| ravel_proto::sys::v1::BodyPathColumn {
            name: "twice".to_string(),
            r#type: ravel_proto::sys::v1::TypedAttrColumnType::Str as i32,
            path: vec![key.to_string()],
        };
        let record = ravel_proto::sys::v1::TenantConfigRecord {
            format_version: ravel_catalog::TENANT_CONFIG_BODY_PATH_WRITER_VERSION,
            tenant_hash: tenant.0.to_vec(),
            lifecycle_state: ravel_proto::sys::v1::TenantLifecycleState::Active as i32,
            body_path_columns: vec![column("a"), column("b")],
            created_unix_ns: 1,
            updated_unix_ns: 1,
            ..Default::default()
        };
        store
            .put(
                &config_key(tenant),
                record.encode_to_vec().into(),
                PutOptions::default(),
            )
            .await
            .expect("forge a config record");
        let read = read_config_values(store, tenant)
            .await
            .expect("the record decodes")
            .expect("the record exists");
        assert!(read.body_paths().is_err(), "the body path list is refused");
    }

    /// Body paths follow the attribute columns of each of the three cases, in
    /// declaration order, as body columns and not as attributes of that name.
    ///
    /// FLIP: `DeclaredColumn::new` in `body_column` makes attribute columns.
    /// FLIP: no paths when `typed_attr_columns` is `None` fails the first case.
    #[tokio::test]
    async fn body_paths_follow_the_attribute_columns_in_every_case() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let overlay = overlay_over(base_declaring("base.col"), store.clone());
        let paths = vec![
            path("user_id", &["user", "id"], DeclaredColumnType::I64),
            path("http.route", &["http.route"], DeclaredColumnType::Str),
            path("ok", &["ok"], DeclaredColumnType::Bool),
        ];
        let body_columns = [
            body("user_id", &["user", "id"], BodyPathType::I64),
            body("http.route", &["http.route"], BodyPathType::Str),
            body("ok", &["ok"], BodyPathType::Bool),
        ];
        for (name, attributes, expected) in [
            (
                "absent",
                None,
                vec![DeclaredColumn::new("base.col", DeclaredType::I64)],
            ),
            ("empty", Some(vec![]), vec![]),
            (
                "present",
                Some(vec![
                    col("z", DeclaredColumnType::Bytes),
                    col("a", DeclaredColumnType::Str),
                ]),
                vec![
                    DeclaredColumn::new("z", DeclaredType::Bytes),
                    DeclaredColumn::new("a", DeclaredType::Str),
                ],
            ),
        ] {
            let tenant = TenantId::new(name).hash();
            write_record(store.as_ref(), &tenant, attributes, paths.clone(), 1).await;
            assert_eq!(
                overlay.declared_columns(tenant, 10_000).await,
                [expected.as_slice(), &body_columns].concat(),
                "attribute list {name}"
            );
            assert_eq!(
                overlay.key_index(tenant, 10_000).await,
                KeyIndexDeclaration::default(),
                "attribute list {name}"
            );
        }
        assert_eq!(overlay.stale_fallbacks(), 0);
    }

    /// A base attribute with the SQL name of a body path is left out of that
    /// tenant's list only, and each name is logged once per tenant: not on a
    /// refresh, and not after an idle eviction.
    ///
    /// FLIP: dropping the path instead of the attribute in `tenant_columns`
    /// keeps the attribute `user_id`. FLIP: no `logged_shadowing` check logs on
    /// each of the three reads.
    #[tokio::test]
    async fn a_body_path_wins_over_a_flag_attribute_of_its_name() {
        let base = TypedAttrColumnConfig::from_policy(TypedAttrColumnPolicy {
            default: vec![
                col("user_id", DeclaredColumnType::Str),
                col("region", DeclaredColumnType::Str),
                col("ok", DeclaredColumnType::Bool),
            ],
            tenants: Vec::new(),
        })
        .expect("valid base declaration");
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let overlay = overlay_over(base, store.clone());
        let (one, two, plain) = (
            TenantId::new("one").hash(),
            TenantId::new("two").hash(),
            TenantId::new("plain").hash(),
        );
        let user_id = path("user_id", &["user", "id"], DeclaredColumnType::I64);
        let ok = path("ok", &["ok"], DeclaredColumnType::Bool);
        write_record(
            store.as_ref(),
            &one,
            None,
            vec![user_id.clone(), ok.clone()],
            1,
        )
        .await;
        write_record(store.as_ref(), &two, None, vec![user_id], 1).await;

        let logged = Arc::new(Mutex::new(Vec::new()));
        let _guard = log_to(&logged);
        for now_ns in [10_000, 20_000] {
            assert_eq!(
                overlay.declared_columns(one, now_ns).await,
                [
                    DeclaredColumn::new("region", DeclaredType::Str),
                    body("user_id", &["user", "id"], BodyPathType::I64),
                    body("ok", &["ok"], BodyPathType::Bool),
                ]
            );
        }
        assert_eq!(overlay.evict_idle(40_000, 1_000), 1);
        overlay.declared_columns(one, 40_000).await;
        assert_eq!(
            overlay.declared_columns(two, 40_000).await,
            [
                DeclaredColumn::new("region", DeclaredType::Str),
                DeclaredColumn::new("ok", DeclaredType::Bool),
                body("user_id", &["user", "id"], BodyPathType::I64),
            ]
        );
        assert_eq!(
            keys(&overlay.declared_columns(plain, 40_000).await),
            ["user_id", "region", "ok"]
        );

        let text = String::from_utf8(logged.lock().expect("log buffer").clone()).expect("utf-8");
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 3, "{text}");
        for (line, (tenant, attribute, body_path)) in lines.iter().zip([
            (one, r#"attribute="user_id""#, r#"body_path=["user", "id"]"#),
            (one, r#"attribute="ok""#, r#"body_path=["ok"]"#),
            (two, r#"attribute="user_id""#, r#"body_path=["user", "id"]"#),
        ]) {
            assert!(line.contains(&tenant.to_hex()), "{line}");
            assert!(line.contains(attribute), "{line}");
            assert!(line.contains(body_path), "{line}");
        }
        assert_eq!(overlay.stale_fallbacks(), 0);
    }

    /// Send this thread's warn logs to `buffer` until the guard drops.
    fn log_to(buffer: &Arc<Mutex<Vec<u8>>>) -> tracing::subscriber::DefaultGuard {
        // With one dispatcher registered, `tracing` caches a callsite's interest
        // from the first thread that reaches it, which another test of this
        // binary can be. A second one makes it ask each dispatcher.
        static SECOND: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
        SECOND.get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));

        #[derive(Clone)]
        struct Buffer(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Buffer {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().expect("log buffer").extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let writer = Buffer(Arc::clone(buffer));
        tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(move || writer.clone())
                .with_max_level(tracing::Level::WARN)
                .with_ansi(false)
                .finish(),
        )
    }

    /// A stored body path list the record's own rules refuse is served like a
    /// failed read: the base while the tenant never resolved, and the last good
    /// list, body columns included, once it did. Each is counted.
    ///
    /// FLIP: `.unwrap_or_default()` on `body_paths()` in `tenant_columns`
    /// resolves both tenants to the base and counts nothing.
    #[tokio::test]
    async fn a_refused_body_path_list_serves_the_last_good_declaration_or_the_base() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let overlay = overlay_over(base_declaring("base.col"), store.clone());

        let never = TenantId::new("never").hash();
        forge_refused_body_paths(store.as_ref(), &never).await;
        assert_eq!(
            overlay.declared_columns(never, 10_000).await,
            [DeclaredColumn::new("base.col", DeclaredType::I64)]
        );
        assert_eq!(overlay.stale_fallbacks(), 1);

        let known = TenantId::new("known").hash();
        write_record(
            store.as_ref(),
            &known,
            Some(vec![col("own", DeclaredColumnType::Str)]),
            vec![path("user_id", &["user", "id"], DeclaredColumnType::I64)],
            1,
        )
        .await;
        let good = [
            DeclaredColumn::new("own", DeclaredType::Str),
            body("user_id", &["user", "id"], BodyPathType::I64),
        ];
        assert_eq!(overlay.declared_columns(known, 10_000).await, good);
        assert_eq!(overlay.stale_fallbacks(), 1);
        forge_refused_body_paths(store.as_ref(), &known).await;
        assert_eq!(overlay.declared_columns(known, 20_000).await, good);
        assert_eq!(overlay.stale_fallbacks(), 2);
    }

    /// Attributes, body paths and the KEY_IDX declaration come from one GET per
    /// refresh, and from none inside the horizon.
    #[tokio::test]
    async fn one_get_per_refresh_serves_attributes_and_body_paths() {
        let metrics = Arc::new(ravel_object_store::StoreMetrics::default());
        let store: Arc<dyn ObjectStoreBackend> =
            Arc::new(ravel_object_store::InstrumentedStore::with_metrics(
                MemoryStore::new(),
                Arc::clone(&metrics),
            ));
        let tenant = TenantId::new("acme").hash();
        write_record(
            store.as_ref(),
            &tenant,
            Some(vec![col("own", DeclaredColumnType::Str)]),
            vec![path("user_id", &["user", "id"], DeclaredColumnType::I64)],
            1,
        )
        .await;
        let overlay = overlay_over(base_declaring("base.col"), store);
        let written = metrics.snapshot().get.calls;
        for (now_ns, gets) in [(10_000, 1), (10_500, 1), (20_000, 2), (20_500, 2)] {
            assert_eq!(
                keys(&overlay.declared_columns(tenant, now_ns).await),
                ["own", "user_id"]
            );
            overlay.key_index(tenant, now_ns).await;
            assert_eq!(metrics.snapshot().get.calls - written, gets, "at {now_ns}");
        }
    }
}
