//! `cluster status`: which processes form a deployment, read straight from the
//! bucket with no server running (ADR-5647 decision 7).
//!
//! The answer has the shape of `GET /api/v1/admin/cluster`
//! ([`ravel_fleet::cluster_status`]). It is built from the registry reads that
//! take no worker id, so the command is not in its own member list, and it
//! issues LIST and GET requests only.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::path::Path;
use std::time::{Duration, UNIX_EPOCH};

use anyhow::Context;
use ravel_catalog::ProvisioningError;
use ravel_fleet::claim::{
    ClaimEntry, ClaimListCaps, ClaimListing, ClaimPayload, WorkId, WorkIdentity, list_claims,
};
use ravel_fleet::cluster_status::{
    ClaimRow, ClaimRowState, ClaimRows, ClaimUnit, Claims, ClusterStatus, DISCOVERY_LOOP_SCOPE,
    Gateways, KeySource, MaintainWorkers, Ownership, OwnershipMembers, OwnershipShare,
    QueryWorkersStatus, Reason, Schema, Section, TenantUnits, UnitRow, UnreadSignal, gateway_rows,
    maintain_rows, ownership_share, query_rows,
};
use ravel_fleet::gateway_workers::{GatewayRecordKey, GatewayRegistryRead, read_gateway_registry};
use ravel_fleet::query_workers::{
    QueryRegistryRead, RecordKeys, default_liveness_window_ns, read_query_registry,
};
use ravel_fleet::record_auth::{RecordReject, RejectedRecord, parse_record_key_file};
use ravel_fleet::worker_set::{
    DEFAULT_HEARTBEAT_INTERVAL, DEFAULT_LIVENESS_FACTOR, MaintainRecordKeys, MaintainRegistryRead,
    owner, read_maintain_registry, unit_key,
};
use ravel_maintain::Clock;
use ravel_object_store::{ObjectStoreBackend, StoreError};
use ravel_proto::sys::v1::ClaimState;
use ravel_types::{ConfiguredScheme, Signal, TenantHash, TenantId};
use serde::Serialize;
use uuid::Uuid;

use crate::store::StoreSelection;
use crate::tenancy::SchemeError;

/// The exit code of a run that printed its report and in which the store failed
/// at least one read: see [`exit_code`].
pub const SECTION_UNREAD_EXIT: i32 = 3;

/// Default of `--claim-hours`.
pub const DEFAULT_CLAIM_HOURS: u32 = 72;
/// Default of `--max-claim-pages`.
pub const DEFAULT_MAX_CLAIM_PAGES: usize = 100;
/// Default of `--max-claim-gets`.
pub const DEFAULT_MAX_CLAIM_GETS: usize = 1000;

/// The `maintain_workers` hint for a `bad_mac` reject.
pub const KEY_FILE_HINT: &str = "a record is signed under a key this file does not hold. A server \
     started without --maintain-key-file always produces this, because it signs with a key made \
     at start";

const NS_PER_HOUR: i64 = 3_600_000_000_000;

/// The signals the maintenance loop walks for every tenant, in its order.
const MAINTAINED_SIGNALS: [Signal; 3] = [Signal::Metrics, Signal::Logs, Signal::Spans];

/// `cluster status` without `--store`.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error(
    "cluster status needs --store: without it the store is an empty in-memory one, and the report \
     would say that no worker and no claim exists. Pass --store s3, gcs or azure with that \
     store's flags"
)]
pub struct StoreNotChosen;

/// Refuse the default in-memory store. An explicit `--store memory` passes.
pub fn require_chosen_store(selection: StoreSelection) -> Result<(), StoreNotChosen> {
    if selection.is_defaulted_memory() {
        return Err(StoreNotChosen);
    }
    Ok(())
}

/// One `cluster status` run.
#[derive(Debug, Clone)]
pub struct StatusOptions {
    /// `--tenant`, hashed under the bucket's scheme, or the store's error when
    /// the scheme could not be read ([`hash_tenant`]).
    pub tenant: Option<Result<TenantHash, String>>,
    /// `--claim-hours`: the ingest hours, ending with the current one, that
    /// claims are named for.
    pub claim_hours: u32,
    pub claim_caps: ClaimListCaps,
    /// `--maintain-key-file`.
    pub maintain_keys: Option<MaintainRecordKeys>,
    /// `--fragment-key-file`.
    pub query_keys: Option<RecordKeys>,
    /// Derived from `--tenant-hash-key-file` ([`gateway_key`]).
    pub gateway_key: Option<GatewayRecordKey>,
    pub maintain_window_ns: i64,
    pub query_window_ns: i64,
    pub gateway_window_ns: i64,
}

impl Default for StatusOptions {
    /// No tenant, no keys, the default caps, and the liveness windows
    /// `ravel-server` runs with.
    fn default() -> Self {
        let window = DEFAULT_HEARTBEAT_INTERVAL.saturating_mul(DEFAULT_LIVENESS_FACTOR);
        StatusOptions {
            tenant: None,
            claim_hours: DEFAULT_CLAIM_HOURS,
            claim_caps: ClaimListCaps {
                max_list_pages: DEFAULT_MAX_CLAIM_PAGES,
                max_gets: DEFAULT_MAX_CLAIM_GETS,
            },
            maintain_keys: None,
            query_keys: None,
            gateway_key: None,
            maintain_window_ns: i64::try_from(window.as_nanos()).unwrap_or(i64::MAX),
            query_window_ns: default_liveness_window_ns(),
            gateway_window_ns: default_liveness_window_ns(),
        }
    }
}

/// The answer, and what the text form says besides it.
#[derive(Debug, Clone, PartialEq)]
pub struct Report {
    pub status: ClusterStatus,
    /// The one time every record was judged against.
    pub now_ns: i64,
    pub maintain_window_ns: i64,
    pub query_window_ns: i64,
    pub gateway_window_ns: i64,
    /// [`StatusOptions::tenant`].
    pub tenant: Option<Result<TenantHash, String>>,
    /// The tenant's signals whose shard count the store failed to give. Kept
    /// here too because `ownership` has no content when it is `unavailable`.
    pub unread_signals: Vec<UnreadSignal>,
    pub claim_hours: u32,
    /// Whether query worker records were checked against a key.
    pub query_keys_given: bool,
    /// Whether gateway records were checked against a key.
    pub gateway_key_given: bool,
}

/// Read the keys of `--maintain-key-file`.
pub fn load_maintain_keys(path: Option<&Path>) -> anyhow::Result<Option<MaintainRecordKeys>> {
    load_keys("--maintain-key-file", path, |keys| {
        MaintainRecordKeys::from_file_keys(keys)
    })
}

/// Read the keys of `--fragment-key-file`.
pub fn load_query_keys(path: Option<&Path>) -> anyhow::Result<Option<RecordKeys>> {
    load_keys("--fragment-key-file", path, |keys| {
        RecordKeys::from_file_keys(keys)
    })
}

/// The key gateway records are verified with, derived from the deployment key
/// that `--tenant-hash-key-file` gave, or `None` without that flag.
pub fn gateway_key(configured: &ConfiguredScheme) -> Option<GatewayRecordKey> {
    match configured {
        ConfiguredScheme::Keyed(key) => Some(GatewayRecordKey::from_deployment_key(key)),
        ConfiguredScheme::Unkeyed | ConfiguredScheme::Unspecified => None,
    }
}

fn load_keys<K, E>(
    flag: &str,
    path: Option<&Path>,
    derive: impl FnOnce(&[[u8; 32]]) -> Result<K, E>,
) -> anyhow::Result<Option<K>>
where
    E: std::error::Error + Send + Sync + 'static,
{
    let Some(path) = path else {
        return Ok(None);
    };
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read {flag} {}", path.display()))?;
    let invalid = || format!("invalid {flag} {}", path.display());
    let file_keys = parse_record_key_file(&raw).with_context(invalid)?;
    derive(&file_keys).map(Some).with_context(invalid)
}

/// Hash `--tenant` under the bucket's scheme, for one GET of `sys/tenancy`.
///
/// The inner `Err` is a store failure of that GET, which leaves the registries
/// and the claims readable. The outer one is a refusal of
/// [`resolve_scheme`](crate::tenancy::resolve_scheme), such as a key the bucket
/// is not pinned to.
pub async fn hash_tenant(
    store: &dyn ObjectStoreBackend,
    configured: ConfiguredScheme,
    tenant: &str,
) -> anyhow::Result<Result<TenantHash, String>> {
    match crate::tenancy::resolve_scheme(store, configured).await {
        Ok(scheme) => Ok(Ok(scheme.hash(&TenantId::new(tenant)))),
        Err(err @ SchemeError::Unread(_)) => Ok(Err(err.to_string())),
        Err(err) => Err(err.into()),
    }
}

/// Read the registries, the claims and, for a tenant, its shard counts, all
/// judged at one `clock` reading. A read that fails marks its own section and
/// the others are still attempted. `ownership` needs the tenant's hash, the
/// maintain registry and at least one shard count when a read of one failed;
/// `TenantShards::store_failure` has the rule for the shard counts.
pub async fn cluster_status(
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    options: &StatusOptions,
) -> Report {
    let now_ns = clock.now_ns();
    let maintain = read_maintain_registry(
        store,
        options.maintain_keys.as_ref(),
        now_ns,
        options.maintain_window_ns,
    )
    .await;
    let query = read_query_registry(
        store,
        options.query_keys.as_ref(),
        now_ns,
        options.query_window_ns,
    )
    .await;
    let gateways = read_gateway_registry(
        store,
        options.gateway_key.as_ref(),
        now_ns,
        options.gateway_window_ns,
    )
    .await;
    let units = match &options.tenant {
        Some(Ok(tenant)) => Some(Ok(TenantShards::read(store, *tenant).await)),
        Some(Err(error)) => Some(Err(error.as_str())),
        None => None,
    };
    let claims = list_claims(store, now_ns, options.claim_caps).await;

    let members = if options.maintain_keys.is_some() {
        OwnershipMembers::Verified
    } else {
        OwnershipMembers::Unverified
    };
    let status = ClusterStatus {
        schema: Schema,
        responder: Section::Unavailable {
            reason: Reason::NoServer,
            error: None,
        },
        ownership: ownership(now_ns, &maintain, members, units.as_ref()),
        maintain_workers: section(now_ns, maintain, |read| {
            maintain_workers(
                read,
                options.maintain_keys.is_some(),
                options.maintain_window_ns,
                now_ns,
            )
        }),
        query_workers: section(now_ns, query, |read| {
            query_workers(read, options.query_window_ns, now_ns)
        }),
        gateways: section(now_ns, gateways, |read| {
            gateway_section(read, options.gateway_window_ns, now_ns)
        }),
        claims: section(now_ns, claims, |listing| {
            let named = match &units {
                Some(Ok(units)) => {
                    let ids = listing.entries.iter().map(|entry| entry.work_id).collect();
                    name_claims(ids, units, now_ns, options.claim_hours)
                }
                Some(Err(_)) | None => HashMap::new(),
            };
            claim_section(listing, &named)
        }),
    };
    Report {
        status,
        now_ns,
        maintain_window_ns: options.maintain_window_ns,
        query_window_ns: options.query_window_ns,
        gateway_window_ns: options.gateway_window_ns,
        tenant: options.tenant.clone(),
        unread_signals: match &units {
            Some(Ok(units)) => units.unread_signals(),
            Some(Err(_)) | None => Vec::new(),
        },
        claim_hours: options.claim_hours,
        query_keys_given: options.query_keys.is_some(),
        gateway_key_given: options.gateway_key.is_some(),
    }
}

/// [`SECTION_UNREAD_EXIT`] when a section is `unavailable` with `store_error`
/// or `ownership` names an unread signal, otherwise 0.
pub fn exit_code(status: &ClusterStatus) -> i32 {
    fn unread<T>(section: &Section<T>) -> bool {
        matches!(
            section,
            Section::Unavailable {
                reason: Reason::StoreError,
                ..
            }
        )
    }
    fn unread_signal(ownership: &Section<Ownership>) -> bool {
        matches!(
            ownership,
            Section::Ok { content, .. } | Section::Degraded { content, .. }
                if !content.share.unread_signals.is_empty()
        )
    }
    let ClusterStatus {
        schema: _,
        responder,
        maintain_workers,
        query_workers,
        gateways,
        ownership,
        claims,
    } = status;
    if unread(responder)
        || unread(maintain_workers)
        || unread(query_workers)
        || unread(gateways)
        || unread(ownership)
        || unread_signal(ownership)
        || unread(claims)
    {
        SECTION_UNREAD_EXIT
    } else {
        0
    }
}

fn section<R, C>(
    now_ns: i64,
    read: Result<R, StoreError>,
    view: impl FnOnce(R) -> C,
) -> Section<C> {
    match read {
        Ok(read) => read_now(now_ns, view(read)),
        Err(err) => store_error(err.to_string()),
    }
}

fn read_now<C>(now_ns: i64, content: C) -> Section<C> {
    Section::Ok {
        read_unix_ns: now_ns,
        age_ns: 0,
        content,
    }
}

fn store_error<C>(error: String) -> Section<C> {
    Section::Unavailable {
        reason: Reason::StoreError,
        error: Some(error),
    }
}

fn maintain_workers(
    read: MaintainRegistryRead,
    keys_given: bool,
    liveness_window_ns: i64,
    now_ns: i64,
) -> MaintainWorkers {
    let bad_mac = read
        .rejects
        .iter()
        .any(|reject| reject.reason == RecordReject::BadMac);
    MaintainWorkers {
        key_source: if keys_given {
            KeySource::File
        } else {
            KeySource::None
        },
        hint: bad_mac.then(|| KEY_FILE_HINT.to_string()),
        liveness_window_ns,
        workers: maintain_rows(&read, now_ns),
        rejects: read.rejects,
    }
}

fn query_workers(
    read: QueryRegistryRead,
    liveness_window_ns: i64,
    now_ns: i64,
) -> QueryWorkersStatus {
    QueryWorkersStatus {
        liveness_window_ns,
        workers: query_rows(&read, now_ns),
        rejects: read.rejects,
    }
}

fn gateway_section(read: GatewayRegistryRead, liveness_window_ns: i64, now_ns: i64) -> Gateways {
    Gateways {
        liveness_window_ns,
        workers: gateway_rows(&read, now_ns),
        rejects: read.rejects,
    }
}

/// How many shards the maintenance loop walks for one signal.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ShardCount {
    Known(u32),
    /// No provisioning record. A server then uses its own `--shards`, which
    /// the bucket does not hold.
    NotRecorded,
    /// The record is there and this build cannot use it.
    Unusable,
    /// The store failed or refused the read.
    Unread(String),
}

/// One tenant's shard count per maintained signal.
struct TenantShards {
    tenant: TenantHash,
    signals: Vec<(Signal, ShardCount)>,
    /// Whether the bucket holds nothing under the tenant's prefix; the error
    /// when that LIST failed. The LIST is sent only when every signal is
    /// [`ShardCount::NotRecorded`]. In any other case this is `Ok(false)`, and
    /// [`store_failure`](Self::store_failure) keeps it from being reported when
    /// nothing but a failed read stands behind it.
    unknown_tenant: Result<bool, String>,
}

impl TenantShards {
    /// One GET per maintained signal, and one LIST page of the tenant's prefix
    /// when every GET succeeded in finding no record.
    async fn read(store: &dyn ObjectStoreBackend, tenant: TenantHash) -> Self {
        let mut signals = Vec::with_capacity(MAINTAINED_SIGNALS.len());
        for signal in MAINTAINED_SIGNALS {
            let count =
                match ravel_catalog::read_generations_from_store(store, &tenant, signal).await {
                    // The widest generation, as the maintenance loop scans.
                    Ok(Some(generations)) => generations
                        .iter()
                        .map(|generation| generation.shard_count)
                        .max()
                        .map_or(ShardCount::NotRecorded, ShardCount::Known),
                    Ok(None) => ShardCount::NotRecorded,
                    Err(err) => {
                        tracing::warn!(
                            signal = signal_name(signal),
                            error = %err,
                            "cluster status: the shard count could not be read"
                        );
                        match err {
                            ProvisioningError::Store { .. } => ShardCount::Unread(err.to_string()),
                            _ => ShardCount::Unusable,
                        }
                    }
                };
            signals.push((signal, count));
        }
        let unknown_tenant = if signals
            .iter()
            .all(|(_, count)| *count == ShardCount::NotRecorded)
        {
            store
                .list(&format!("t/{}/", tenant.to_hex()), None)
                .await
                .map(|page| {
                    page.objects.is_empty() && page.unaddressable.is_empty() && page.next.is_none()
                })
                .map_err(|err| err.to_string())
        } else {
            Ok(false)
        };
        TenantShards {
            tenant,
            signals,
            unknown_tenant,
        }
    }

    /// The signals whose shard count the store failed to give.
    fn unread_signals(&self) -> Vec<UnreadSignal> {
        self.signals
            .iter()
            .filter_map(|(signal, count)| match count {
                ShardCount::Unread(error) => Some(UnreadSignal {
                    signal: *signal,
                    error: error.clone(),
                }),
                _ => None,
            })
            .collect()
    }

    /// Every read of the tenant that failed: the LIST that tells an unknown
    /// tenant from one with data, or the shard count GETs. Never both, because
    /// the LIST is sent only when no GET failed.
    fn failed_reads(&self) -> Option<String> {
        if let Err(err) = &self.unknown_tenant {
            return Some(format!("listing the tenant's prefix: {err}"));
        }
        let unread = self.unread_signals();
        if unread.is_empty() {
            return None;
        }
        let errors: Vec<String> = unread.into_iter().map(|signal| signal.error).collect();
        Some(format!(
            "reading the tenant's shard counts: {}",
            errors.join("; ")
        ))
    }

    /// The error that makes `ownership` unavailable when the maintain registry
    /// was read: [`failed_reads`](Self::failed_reads), unless a signal's count
    /// is [`ShardCount::Known`]. A failed read says nothing about the tenant,
    /// so the section claims neither that it has data nor that it is unknown.
    ///
    /// With a failed read beside a known count the section has the rows of the
    /// known signals, and names the failed ones in
    /// [`unread_signals`](Self::unread_signals). A signal with no record is not
    /// a failure.
    fn store_failure(&self) -> Option<String> {
        let known = self
            .signals
            .iter()
            .any(|(_, count)| matches!(count, ShardCount::Known(_)));
        if known { None } else { self.failed_reads() }
    }

    /// `(signal, shard)` of every enumerated unit.
    fn units(&self) -> impl Iterator<Item = (Signal, u32)> + '_ {
        self.signals.iter().flat_map(|(signal, count)| {
            let shards = match count {
                ShardCount::Known(shards) => *shards,
                _ => 0,
            };
            (0..shards).map(|shard| (*signal, shard))
        })
    }
}

fn ownership(
    now_ns: i64,
    maintain: &Result<MaintainRegistryRead, StoreError>,
    members: OwnershipMembers,
    units: Option<&Result<TenantShards, &str>>,
) -> Section<Ownership> {
    let units = match units {
        Some(Ok(units)) => units,
        Some(Err(error)) => {
            return store_error(format!("hashing the tenant: {error}"));
        }
        None => {
            return Section::Unavailable {
                reason: Reason::NeedsTenant,
                error: None,
            };
        }
    };
    let read = match maintain {
        Ok(read) => read,
        Err(err) => {
            let registry = format!(
                "owners are computed over the maintain workers, which could not be read: {err}"
            );
            // No row is reported, so a failed shard count is named here even
            // beside a known one.
            return store_error(match units.failed_reads() {
                Some(tenant) => format!("{registry}; {tenant}"),
                None => registry,
            });
        }
    };
    if let Some(error) = units.store_failure() {
        return store_error(error);
    }
    // Stale and rejected records own nothing: a server drops them from the live
    // set it assigns units over.
    let live: Vec<Uuid> = read.live.iter().map(|record| record.process_id).collect();
    let tenant = units.tenant;
    let unknown_tenant = units.unknown_tenant == Ok(true);
    let mut rows = Vec::new();
    let mut pairs_left_out = 0;
    if !unknown_tenant {
        for (signal, count) in &units.signals {
            if let ShardCount::Known(shards) = count {
                rows.extend((0..*shards).map(|shard| UnitRow {
                    signal: *signal,
                    shard: Some(shard),
                    owner: owner(&unit_key(&tenant, *signal, shard), &live),
                    not_enumerated: false,
                }));
            } else {
                pairs_left_out += 1;
                rows.push(UnitRow {
                    signal: *signal,
                    shard: None,
                    owner: None,
                    not_enumerated: true,
                });
            }
        }
    }
    read_now(
        now_ns,
        Ownership {
            scope: DISCOVERY_LOOP_SCOPE.to_string(),
            members,
            cycle: None,
            complete: pairs_left_out == 0,
            tenants_left_out: u64::from(pairs_left_out > 0),
            pairs_left_out,
            share: OwnershipShare {
                unread_signals: units.unread_signals(),
                ..ownership_share(
                    units
                        .units()
                        .map(|(signal, shard)| unit_key(&tenant, signal, shard)),
                    &live,
                )
            },
            tenant: Some(TenantUnits {
                tenant_hash: tenant,
                unknown_tenant,
                units: rows,
            }),
        },
    )
}

/// The unit and hour of each of `ids` that is a claim on one of `units` in the
/// `claim_hours` ingest hours ending with the one `now_ns` is in.
fn name_claims(
    mut ids: HashSet<WorkId>,
    units: &TenantShards,
    now_ns: i64,
    claim_hours: u32,
) -> HashMap<WorkId, ClaimUnit> {
    let mut named = HashMap::new();
    let now_hour = u32::try_from(now_ns.div_euclid(NS_PER_HOUR)).unwrap_or(0);
    let hours = || (0..=now_hour).rev().take(claim_hours as usize);
    for (signal, shard) in units.units() {
        for hour in hours() {
            if ids.is_empty() {
                return named;
            }
            let work_id = WorkIdentity::new(units.tenant, signal, shard, hour).work_id();
            if ids.remove(&work_id) {
                named.insert(
                    work_id,
                    ClaimUnit {
                        tenant_hash: units.tenant,
                        signal,
                        shard,
                        hour,
                    },
                );
            }
        }
    }
    named
}

fn claim_section(listing: ClaimListing, named: &HashMap<WorkId, ClaimUnit>) -> Claims {
    Claims {
        claims: ClaimRows {
            rows: listing
                .entries
                .iter()
                .map(|entry| claim_row(entry, named.get(&entry.work_id).copied()))
                .collect(),
            past_lease_cap: listing.past_lease_cap,
            foreign_keys: listing.foreign_keys,
            vanished: listing.vanished,
        },
        truncated: listing.truncated,
        not_fetched: listing.not_fetched,
        list_incomplete: listing.list_incomplete,
    }
}

fn claim_row(entry: &ClaimEntry, unit: Option<ClaimUnit>) -> ClaimRow {
    let (state, holder) = match &entry.payload {
        ClaimPayload::Readable(holder) => (
            match holder.state {
                ClaimState::Running => ClaimRowState::Running,
                ClaimState::Completed => ClaimRowState::Completed,
                ClaimState::Unspecified => ClaimRowState::Malformed,
            },
            Some(holder),
        ),
        ClaimPayload::Malformed => (ClaimRowState::Malformed, None),
        ClaimPayload::VersionProtected => (ClaimRowState::VersionProtected, None),
    };
    let ns = |ms: i64| ms.saturating_mul(1_000_000);
    ClaimRow {
        work_id: entry.work_id,
        unit,
        unidentified: unit.is_none(),
        state,
        owner_process_id: holder.and_then(|holder| holder.process_id),
        attempt_id: holder.and_then(|holder| holder.attempt_id),
        renewed_count: holder.map(|holder| holder.renewed_count),
        age_ns: entry.age_ms.map(ns),
        lease_ns: entry.lease_ms.map(ns),
        lease_expired: entry.lease_expired,
    }
}

/// The text form of `report`.
pub fn render(report: &Report) -> String {
    let mut out = String::new();
    let status = &report.status;
    line(
        &mut out,
        format_args!(
            "now={} now_unix_ns={} (this host's clock; liveness is judged against it)",
            time(report.now_ns),
            report.now_ns
        ),
    );
    line(
        &mut out,
        format_args!(
            "liveness_window maintain={} query={} gateway={}",
            span(report.maintain_window_ns),
            span(report.query_window_ns),
            span(report.gateway_window_ns)
        ),
    );
    if let Some(Ok(tenant)) = &report.tenant {
        line(&mut out, format_args!("tenant_hash={}", tenant.to_hex()));
    }
    render_section(
        &mut out,
        "responder",
        &status.responder,
        |out, responder| {
            line(out, format_args!("  id={}", responder.id));
        },
    );
    render_section(
        &mut out,
        "maintain_workers",
        &status.maintain_workers,
        render_maintain,
    );
    render_section(
        &mut out,
        "query_workers",
        &status.query_workers,
        |out, workers| render_query(out, workers, report.query_keys_given),
    );
    render_section(&mut out, "gateways", &status.gateways, |out, gateways| {
        render_gateways(out, gateways, report.gateway_key_given)
    });
    render_section(&mut out, "ownership", &status.ownership, render_ownership);
    render_section(&mut out, "claims", &status.claims, |out, claims| {
        render_claims(out, claims, report);
    });
    out
}

/// Writing to a `String` cannot fail.
fn line(out: &mut String, text: std::fmt::Arguments<'_>) {
    let _ = writeln!(out, "{text}");
}

fn render_section<T>(
    out: &mut String,
    name: &str,
    section: &Section<T>,
    content: impl FnOnce(&mut String, &T),
) {
    out.push('\n');
    match section {
        Section::Ok { content: c, .. } => {
            line(out, format_args!("{name}: ok"));
            content(out, c);
        }
        Section::Degraded {
            reason,
            error,
            content: c,
            ..
        } => {
            line(
                out,
                format_args!("{name}: degraded reason={}", word(reason)),
            );
            line(out, format_args!("  error: {error}"));
            content(out, c);
        }
        Section::Unavailable { reason, error } => {
            line(
                out,
                format_args!("{name}: unavailable reason={}", word(reason)),
            );
            let why = match reason {
                Reason::NoServer => Some("the answer was read from the bucket; no server answered"),
                Reason::NeedsTenant => Some("ownership is computed for one tenant: pass --tenant"),
                _ => None,
            };
            if let Some(why) = why {
                line(out, format_args!("  {why}"));
            }
            if let Some(error) = error {
                line(out, format_args!("  error: {error}"));
            }
        }
    }
}

fn render_maintain(out: &mut String, workers: &MaintainWorkers) {
    line(
        out,
        format_args!("  key_source={}", word(&workers.key_source)),
    );
    if workers.key_source == KeySource::None {
        unverified_note(out, "--maintain-key-file");
    }
    if workers.workers.is_empty() {
        line(out, format_args!("  no worker records"));
    }
    for worker in &workers.workers {
        line(
            out,
            format_args!(
                "  worker {} state={} verified={} age={} heartbeat={} started={} \
                 last_modified={} version={} mode={} advertised_address={} info_rejected={}",
                worker.id,
                word(&worker.state),
                worker.verified,
                or_dash(worker.age_ns.map(span)),
                or_dash(worker.heartbeat_unix_ns.map(time)),
                or_dash(worker.started_unix_ns.map(time)),
                or_dash(worker.last_modified_unix_ns.map(time)),
                reported(&worker.version),
                reported(&worker.mode),
                reported(&worker.advertised_address),
                or_dash(worker.info_rejected.then_some(true)),
            ),
        );
    }
    render_rejects(out, &workers.rejects);
    if let Some(hint) = &workers.hint {
        line(out, format_args!("  hint: {hint}"));
    }
}

fn render_query(out: &mut String, workers: &QueryWorkersStatus, keys_given: bool) {
    if !keys_given {
        unverified_note(out, "--fragment-key-file");
    }
    if workers.workers.is_empty() {
        line(out, format_args!("  no worker records"));
    }
    for worker in &workers.workers {
        line(
            out,
            format_args!(
                "  worker {} state={} verified={} age={} heartbeat={} started={} \
                 last_modified={} fragment_endpoint={} protocol_version={} version={} mode={} \
                 info_rejected={}",
                worker.id,
                word(&worker.state),
                worker.verified,
                or_dash(worker.age_ns.map(span)),
                or_dash(worker.heartbeat_unix_ns.map(time)),
                or_dash(worker.started_unix_ns.map(time)),
                or_dash(worker.last_modified_unix_ns.map(time)),
                reported(&worker.fragment_endpoint),
                or_dash(worker.protocol_version),
                reported(&worker.version),
                reported(&worker.mode),
                or_dash(worker.info_rejected.then_some(true)),
            ),
        );
    }
    render_rejects(out, &workers.rejects);
}

fn render_gateways(out: &mut String, gateways: &Gateways, key_given: bool) {
    if !key_given && !gateways.workers.is_empty() {
        unverified_note(out, "--tenant-hash-key-file");
        line(
            out,
            format_args!(
                "  on a bucket with a deployment key, pass it before the subcommand: ravel-cli \
                 --tenant-hash-key-file <PATH> cluster status"
            ),
        );
    }
    if gateways.workers.is_empty() && gateways.rejects.is_empty() {
        line(
            out,
            format_args!(
                "  no gateway records: a process that runs the maintenance loop, as --mode all \
                 does by default, writes none"
            ),
        );
        line(
            out,
            format_args!(
                "  a running gateway with no record is of an earlier release or cannot write it: \
                 see its log"
            ),
        );
    }
    for gateway in &gateways.workers {
        line(
            out,
            format_args!(
                "  gateway {} state={} verified={} age={} heartbeat={} started={} \
                 last_modified={} version={} mode={} advertised_address={} info_rejected={}",
                gateway.id,
                word(&gateway.state),
                gateway.verified,
                or_dash(gateway.age_ns.map(span)),
                or_dash(gateway.heartbeat_unix_ns.map(time)),
                or_dash(gateway.started_unix_ns.map(time)),
                or_dash(gateway.last_modified_unix_ns.map(time)),
                reported(&gateway.version),
                reported(&gateway.mode),
                reported(&gateway.advertised_address),
                or_dash(gateway.info_rejected.then_some(true)),
            ),
        );
    }
    render_rejects(out, &gateways.rejects);
}

fn unverified_note(out: &mut String, flag: &str) {
    line(
        out,
        format_args!("  no {flag} was given: every record below is unverified"),
    );
}

fn render_rejects(out: &mut String, rejects: &[RejectedRecord]) {
    for reject in rejects {
        line(
            out,
            format_args!("  reject {} reason={}", reject.key, reject.reason.reason()),
        );
    }
}

fn render_ownership(out: &mut String, ownership: &Ownership) {
    line(out, format_args!("  scope={}", ownership.scope));
    line(
        out,
        format_args!(
            "  members={} complete={}",
            word(&ownership.members),
            ownership.complete
        ),
    );
    if ownership.members == OwnershipMembers::Unverified {
        line(
            out,
            format_args!("  the owners below are computed from unverified members"),
        );
    }
    if ownership.pairs_left_out > 0 {
        line(
            out,
            format_args!(
                "  pairs_left_out={}: the counts below leave out that many signals of the tenant",
                ownership.pairs_left_out
            ),
        );
    }
    if ownership.share.workers.is_empty() {
        line(out, format_args!("  no live worker: no unit has an owner"));
    }
    for worker in &ownership.share.workers {
        line(
            out,
            format_args!("  worker {} units={}", worker.id, worker.units),
        );
    }
    if let Some(ratio) = ownership.share.largest_over_mean {
        line(out, format_args!("  largest_over_mean={ratio:.2}"));
    }
    let Some(tenant) = &ownership.tenant else {
        return;
    };
    if tenant.unknown_tenant {
        line(
            out,
            format_args!("  unknown_tenant: the bucket holds nothing under this tenant's prefix"),
        );
    }
    for unit in &tenant.units {
        let _ = write!(out, "  unit signal={}", signal_name(unit.signal));
        if let Some(shard) = unit.shard {
            let _ = write!(out, " shard={shard}");
        }
        if unit.not_enumerated {
            let unread = ownership
                .share
                .unread_signals
                .iter()
                .find(|unread| unread.signal == unit.signal);
            match unread {
                Some(unread) => line(
                    out,
                    format_args!(
                        " not_enumerated: the shard count could not be read: {}",
                        unread.error
                    ),
                ),
                None => line(
                    out,
                    format_args!(
                        " not_enumerated: the bucket has no readable shard count for this signal"
                    ),
                ),
            }
            continue;
        }
        match unit.owner {
            Some(owner) => line(out, format_args!(" owner={owner}")),
            None => line(out, format_args!(" owner=none")),
        }
    }
}

fn render_claims(out: &mut String, claims: &Claims, report: &Report) {
    if claims.claims.is_empty() {
        line(out, format_args!("  no claims read"));
    }
    for claim in claims.claims.iter() {
        let _ = write!(out, "  claim {}", claim.work_id.hex());
        match &claim.unit {
            Some(unit) => {
                let _ = write!(
                    out,
                    " signal={} shard={} hour={} ({})",
                    signal_name(unit.signal),
                    unit.shard,
                    unit.hour,
                    time(i64::from(unit.hour).saturating_mul(NS_PER_HOUR))
                );
            }
            None => out.push_str(" unidentified"),
        }
        let _ = write!(out, " state={}", word(&claim.state));
        if let Some(owner) = claim.owner_process_id {
            let _ = write!(out, " owner={owner}");
        }
        if let Some(attempt) = claim.attempt_id {
            let _ = write!(out, " attempt={attempt}");
        }
        if let Some(renewed) = claim.renewed_count {
            let _ = write!(out, " renewals={renewed}");
        }
        if let Some(age) = claim.age_ns {
            let _ = write!(out, " age={}", span(age));
        }
        if let Some(lease) = claim.lease_ns {
            let _ = write!(out, " lease={}", span(lease));
        }
        line(out, format_args!(" lease_expired={}", claim.lease_expired));
    }
    if claims.claims.iter().any(|claim| claim.unidentified) {
        match &report.tenant {
            Some(Ok(_)) => line(
                out,
                format_args!(
                    "  unidentified: not a claim of this tenant in the last {} hours \
                     (--claim-hours) on a shard listed under ownership",
                    report.claim_hours
                ),
            ),
            Some(Err(_)) => line(
                out,
                format_args!(
                    "  unidentified: the tenant could not be hashed, so none of its claims is named"
                ),
            ),
            None => line(
                out,
                format_args!("  unidentified: pass --tenant to name that tenant's claims"),
            ),
        }
    }
    for unread in &report.unread_signals {
        line(
            out,
            format_args!(
                "  naming incomplete for signal={}: its shard count could not be read, so a claim \
                 of this tenant on it is listed as unidentified",
                signal_name(unread.signal)
            ),
        );
    }
    let at_least = if claims.list_incomplete {
        " (a lower bound: the listing stopped at the page cap)"
    } else {
        ""
    };
    if claims.truncated {
        line(
            out,
            format_args!(
                "  truncated: not_fetched={}{at_least} recent claims were listed and not read",
                claims.not_fetched
            ),
        );
    }
    if claims.not_fetched > 0 {
        line(
            out,
            format_args!("  the GET cap was reached: raise --max-claim-gets to read them"),
        );
    }
    if claims.list_incomplete {
        line(
            out,
            format_args!(
                "  list_incomplete: the page cap was reached and more claims may exist: raise \
                 --max-claim-pages to list them"
            ),
        );
    }
    for (name, count, what) in [
        (
            "past_lease_cap",
            claims.claims.past_lease_cap,
            "claims last written more than 24 h ago were not read",
        ),
        (
            "foreign_keys",
            claims.claims.foreign_keys,
            "keys under the claims prefix name no work id",
        ),
        (
            "vanished",
            claims.claims.vanished,
            "claims were deleted between the LIST and the GET",
        ),
    ] {
        if count > 0 {
            line(out, format_args!("  {name}={count}{at_least} {what}"));
        }
    }
}

/// `value`, or `-` for a field the JSON leaves out.
fn or_dash<T: std::fmt::Display>(value: Option<T>) -> String {
    value.map_or_else(|| "-".to_string(), |value| value.to_string())
}

/// Text from a record. Any holder of the role can write one, so it is not sent
/// to the terminal raw.
fn reported(text: &Option<String>) -> String {
    or_dash(text.as_ref().map(|text| text.escape_debug()))
}

/// The word a unit variant of the answer has in the JSON.
fn word<T: Serialize>(value: &T) -> String {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::String(word)) => word,
        _ => "unknown".to_string(),
    }
}

fn signal_name(signal: Signal) -> &'static str {
    match signal {
        Signal::Metrics => "metrics",
        Signal::Logs => "logs",
        Signal::Spans => "spans",
        Signal::Profiles => "profiles",
        Signal::Alerts => "alerts",
        Signal::Audit => "audit",
    }
}

/// An instant as RFC 3339 UTC. One before 1970, which only a record written
/// with a wrong clock carries, stays a nanosecond count.
fn time(unix_ns: i64) -> String {
    match u64::try_from(unix_ns) {
        Ok(ns) => {
            humantime::format_rfc3339_millis(UNIX_EPOCH + Duration::from_nanos(ns)).to_string()
        }
        Err(_) => format!("{unix_ns}ns"),
    }
}

/// A duration to the millisecond. A negative age is a time ahead of this
/// host's clock.
fn span(ns: i64) -> String {
    let millis = Duration::from_millis(ns.unsigned_abs() / 1_000_000);
    let sign = if ns < 0 { "-" } else { "" };
    format!(
        "{sign}{}",
        humantime::format_duration(millis)
            .to_string()
            .replace(' ', "")
    )
}
