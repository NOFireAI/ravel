//! `GET /api/v1/admin/cluster` on `--admin-listener` (ADR-5647): which
//! processes maintain and serve this deployment, who owns which unit, and the
//! compaction claims this process holds.
//!
//! The answer is assembled from what the process's own loops published here:
//! the maintain heartbeat task and the query worker heartbeat loop each publish
//! the registry read they make every interval, the discovery loop publishes the
//! units each cycle enumerated, and claim guards keep [`HeldClaims`] current.
//! [`ClusterState`] holds no store handle, so the route cannot issue a store
//! request.
//!
//! The route takes no credential. It is mounted on the admin listener and on no
//! other.

use std::sync::Arc;

use axum::Router;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use parking_lot::Mutex;
use ravel_fleet::cluster_status::{
    ClaimRow, ClaimRowState, ClaimUnit, Claims, ClusterStatus, DISCOVERY_LOOP_SCOPE, KeySource,
    MaintainWorker, MaintainWorkerState, MaintainWorkers, Ownership, OwnershipMembers, QueryWorker,
    QueryWorkerState, QueryWorkersStatus, Reason, Responder, Schema, Section, TenantUnits, UnitRow,
    ownership_share,
};
use ravel_fleet::query_workers::{QueryRegistryRead, QueryWorkerEntry};
use ravel_fleet::record_auth::{RecordReject, UnfetchedRecord};
use ravel_fleet::worker_set::{MaintainRegistryRead, MaintainWorkerRecord};
use ravel_maintain::worker_set::{WorkerSet, owner, unit_key};
use ravel_maintain::{Clock, HeldClaim, HeldClaims};
use ravel_types::{Signal, TenantHash};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::watch;
use uuid::Uuid;

use crate::config::Mode;

/// The one route the admin listener serves.
pub const CLUSTER_ROUTE: &str = "/api/v1/admin/cluster";

/// The `maintain_workers` hint for a `bad_mac` reject seen by a process that
/// signs with a key it generated at start.
pub const EPHEMERAL_KEY_HINT: &str = "this process was started without --maintain-key-file: it \
     signs with a key made at start, admits no other process, and compacts every unit itself";

/// The `maintain_workers` hint for a `bad_mac` reject seen by a process with a
/// `--maintain-key-file`.
pub const FILE_KEY_HINT: &str = "a record is signed under a key this process does not hold: the \
     process that wrote it has a different --maintain-key-file or none. Each side leaves the \
     other out of its live set, so both sides maintain the same units";

/// The outcome of a repeated read: the content of the last one that succeeded,
/// and the error of the latest one when it failed.
#[derive(Debug, Clone)]
pub struct LastRead<T> {
    good: Option<GoodRead<T>>,
    error: Option<String>,
}

#[derive(Debug, Clone)]
struct GoodRead<T> {
    read_unix_ns: i64,
    content: Arc<T>,
}

impl<T> Default for LastRead<T> {
    fn default() -> Self {
        LastRead {
            good: None,
            error: None,
        }
    }
}

impl<T> LastRead<T> {
    /// Record a read that succeeded at `read_unix_ns`.
    pub fn succeeded(&mut self, read_unix_ns: i64, content: T) {
        self.good = Some(GoodRead {
            read_unix_ns,
            content: Arc::new(content),
        });
        self.error = None;
    }

    /// Record a read that failed, keeping the content of the last good one.
    pub fn failed(&mut self, error: String) {
        self.error = Some(error);
    }

    /// The content of the last read that succeeded.
    pub fn content(&self) -> Option<&T> {
        self.good.as_ref().map(|good| good.content.as_ref())
    }

    /// The section this read answers. `never_good` is the reason given when
    /// reads have failed and none has succeeded.
    fn section<C>(
        &self,
        now_ns: i64,
        never_good: Reason,
        view: impl FnOnce(&T) -> C,
    ) -> Section<C> {
        match (&self.good, &self.error) {
            (Some(good), None) => Section::Ok {
                read_unix_ns: good.read_unix_ns,
                age_ns: now_ns.saturating_sub(good.read_unix_ns),
                content: view(&good.content),
            },
            (Some(good), Some(error)) => Section::Degraded {
                read_unix_ns: good.read_unix_ns,
                age_ns: now_ns.saturating_sub(good.read_unix_ns),
                reason: Reason::StoreError,
                error: error.clone(),
                content: view(&good.content),
            },
            (None, Some(error)) => Section::Unavailable {
                reason: never_good,
                error: Some(error.clone()),
            },
            (None, None) => unavailable(Reason::NotReadYet),
        }
    }
}

fn unavailable<T>(reason: Reason) -> Section<T> {
    Section::Unavailable {
        reason,
        error: None,
    }
}

/// The maintain membership as the heartbeat task last published it.
#[derive(Debug, Clone)]
pub struct Membership {
    /// The process ids ownership is decided over: this process alone until a
    /// registry read succeeds, then the live ids of the last one that did.
    pub live: Vec<Uuid>,
    /// The registry read those ids come from.
    pub registry: LastRead<MaintainRegistryRead>,
}

/// One `(tenant, signal)` pair a discovery cycle met.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnumeratedSignal {
    pub tenant_hash: TenantHash,
    pub signal: Signal,
    /// `None` when the cycle could not determine the pair's shard count and
    /// skipped it.
    pub shard_count: Option<u32>,
}

/// What one discovery cycle enumerated.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UnitEnumeration {
    /// The number of the cycle, counted from 1 over the process's life.
    pub cycle: u64,
    pub signals: Vec<EnumeratedSignal>,
}

/// The discovery loop's published state.
#[derive(Debug, Clone, Default)]
struct Discovery {
    /// Cycles finished since the process started, those whose tenant listing
    /// failed included.
    cycles: u64,
    units: LastRead<UnitEnumeration>,
}

/// What the maintenance loop publishes: its membership view, the units of its
/// last discovery cycle and the claims it holds. One per process. The scheduled
/// fold and compat maintenance subscribe to the membership; the cluster route
/// reads all three.
#[derive(Debug)]
pub struct MaintainStatus {
    membership: watch::Sender<Membership>,
    discovery: watch::Sender<Discovery>,
    /// The pairs of the discovery cycle in progress.
    cycle: Mutex<Vec<EnumeratedSignal>>,
    held_claims: HeldClaims,
}

impl MaintainStatus {
    /// Nothing read yet, with `live` as the membership until a registry read
    /// succeeds.
    pub fn new(live: Vec<Uuid>) -> Self {
        MaintainStatus {
            membership: watch::Sender::new(Membership {
                live,
                registry: LastRead::default(),
            }),
            discovery: watch::Sender::new(Discovery::default()),
            cycle: Mutex::default(),
            held_claims: HeldClaims::new(),
        }
    }

    /// Follow the membership.
    pub fn subscribe(&self) -> watch::Receiver<Membership> {
        self.membership.subscribe()
    }

    /// The table every claim guard of this process lists its claim in.
    pub fn held_claims(&self) -> &HeldClaims {
        &self.held_claims
    }

    /// Publish a registry read made at `read_unix_ns`, and its live ids as the
    /// membership.
    pub(crate) fn publish_registry(&self, read_unix_ns: i64, read: MaintainRegistryRead) {
        self.membership.send_modify(|membership| {
            membership.live = read.live.iter().map(|record| record.process_id).collect();
            membership.registry.succeeded(read_unix_ns, read);
        });
    }

    /// Publish that a registry read failed. The membership stays as it was.
    pub(crate) fn publish_registry_failure(&self, error: String) {
        self.membership
            .send_modify(|membership| membership.registry.failed(error));
    }

    /// Start collecting a discovery cycle's pairs, dropping any an earlier
    /// cycle collected without finishing.
    pub(crate) fn begin_cycle(&self) {
        self.cycle.lock().clear();
    }

    /// Add one pair to the cycle in progress; see
    /// [`EnumeratedSignal::shard_count`].
    pub(crate) fn note_signal(
        &self,
        tenant_hash: TenantHash,
        signal: Signal,
        shard_count: Option<u32>,
    ) {
        self.cycle.lock().push(EnumeratedSignal {
            tenant_hash,
            signal,
            shard_count,
        });
    }

    /// Publish the pairs collected since [`begin_cycle`](Self::begin_cycle) as
    /// a cycle finished at `finished_unix_ns`.
    pub(crate) fn publish_cycle(&self, finished_unix_ns: i64) {
        let signals = std::mem::take(&mut *self.cycle.lock());
        self.discovery.send_modify(|discovery| {
            discovery.cycles += 1;
            let cycle = discovery.cycles;
            discovery
                .units
                .succeeded(finished_unix_ns, UnitEnumeration { cycle, signals });
        });
    }

    /// Publish a cycle whose tenant listing failed. The last enumeration stays.
    pub(crate) fn publish_cycle_failure(&self, error: String) {
        self.discovery.send_modify(|discovery| {
            discovery.cycles += 1;
            discovery.units.failed(error);
        });
    }
}

/// What a process that runs the maintenance loop answers from.
#[derive(Debug, Clone)]
pub struct MaintainSource {
    pub status: Arc<MaintainStatus>,
    /// Where the process's maintain record keys come from.
    pub key_source: KeySource,
}

/// What a `--distributed-query` process answers from.
#[derive(Debug, Clone)]
pub struct QuerySource {
    pub worker_id: Uuid,
    pub liveness_window_ns: i64,
    pub registry: watch::Receiver<LastRead<QueryRegistryRead>>,
}

/// Everything the route reads.
#[derive(Clone)]
pub struct ClusterState {
    pub mode: Mode,
    pub worker: Arc<WorkerSet>,
    pub clock: Arc<dyn Clock>,
    /// `None` when the process runs no maintenance loop.
    pub maintain: Option<MaintainSource>,
    /// `None` when the process runs no query worker heartbeat loop.
    pub query: Option<QuerySource>,
}

impl ClusterState {
    /// The answer now, with `tenant`'s unit rows when one is given.
    fn answer(&self, tenant: Option<TenantHash>) -> ClusterStatus {
        let now_ns = self.clock.now_ns();
        let started_unix_ns = self.worker.started_unix_ns();
        let responder = Section::Ok {
            read_unix_ns: now_ns,
            age_ns: 0,
            content: Responder {
                id: self.worker.process_id(),
                query_worker_id: self.query.as_ref().map(|query| query.worker_id),
                mode: crate::metrics::mode_name(self.mode).to_string(),
                version: env!("CARGO_PKG_VERSION").to_string(),
                started_unix_ns,
                uptime_ns: now_ns.saturating_sub(started_unix_ns),
            },
        };
        let query_workers = match &self.query {
            None => unavailable(Reason::NotDistributedQuery),
            Some(query) => {
                let registry = query.registry.borrow().clone();
                registry.section(now_ns, Reason::NotReadYet, |read| {
                    query_workers(read, query.liveness_window_ns, now_ns)
                })
            }
        };
        let (maintain_workers, ownership, claims) = match &self.maintain {
            None => (
                unavailable(Reason::NotMaintaining),
                unavailable(Reason::NotMaintaining),
                unavailable(Reason::NotMaintaining),
            ),
            Some(MaintainSource { status, key_source }) => {
                // One clone serves both sections, so the owners below are over
                // the members listed beside them.
                let membership = status.membership.borrow().clone();
                let units = status.discovery.borrow().units.clone();
                (
                    membership
                        .registry
                        .section(now_ns, Reason::NotReadYet, |read| {
                            maintain_workers(
                                read,
                                *key_source,
                                self.worker.liveness_window_ns(),
                                now_ns,
                            )
                        }),
                    units.section(now_ns, Reason::StoreError, |units| {
                        ownership(units, &membership, tenant)
                    }),
                    Section::Ok {
                        read_unix_ns: now_ns,
                        age_ns: 0,
                        content: claims(&status.held_claims.snapshot(), now_ns),
                    },
                )
            }
        };
        ClusterStatus {
            schema: Schema,
            responder,
            maintain_workers,
            query_workers,
            ownership,
            claims,
        }
    }
}

fn maintain_workers(
    read: &MaintainRegistryRead,
    key_source: KeySource,
    liveness_window_ns: i64,
    now_ns: i64,
) -> MaintainWorkers {
    let fetched = |record: &MaintainWorkerRecord, state| MaintainWorker {
        id: record.process_id,
        state,
        verified: record.verified,
        started_unix_ns: Some(record.started_unix_ns),
        heartbeat_unix_ns: Some(record.heartbeat_unix_ns),
        last_modified_unix_ns: None,
        age_ns: now_ns.saturating_sub(record.heartbeat_unix_ns),
    };
    let live = read
        .live
        .iter()
        .map(|record| fetched(record, MaintainWorkerState::Live));
    let stale = read
        .stale
        .iter()
        .map(|record| fetched(record, MaintainWorkerState::Stale));
    let unfetched = read.unfetched.iter().map(|record| {
        let modified = last_modified_unix_ns(record);
        MaintainWorker {
            id: record.process_id,
            state: MaintainWorkerState::Stale,
            verified: false,
            started_unix_ns: None,
            heartbeat_unix_ns: None,
            last_modified_unix_ns: Some(modified),
            age_ns: now_ns.saturating_sub(modified),
        }
    });
    let bad_mac = read
        .rejects
        .iter()
        .any(|reject| reject.reason == RecordReject::BadMac);
    let hint = match key_source {
        KeySource::Ephemeral => Some(EPHEMERAL_KEY_HINT),
        KeySource::File => Some(FILE_KEY_HINT),
        KeySource::None => None,
    };
    MaintainWorkers {
        key_source,
        hint: hint.filter(|_| bad_mac).map(str::to_string),
        liveness_window_ns,
        workers: live.chain(stale).chain(unfetched).collect(),
        rejects: read.rejects.clone(),
    }
}

fn query_workers(
    read: &QueryRegistryRead,
    liveness_window_ns: i64,
    now_ns: i64,
) -> QueryWorkersStatus {
    // A registry read returns only entries whose id is the UUID their key
    // names, so the parse drops none.
    let fetched = |entry: &QueryWorkerEntry, state: QueryWorkerState| {
        let heartbeat =
            (state != QueryWorkerState::Drained).then_some(entry.record.started_unix_ns);
        Some(QueryWorker {
            id: Uuid::parse_str(&entry.record.process_id).ok()?,
            state,
            verified: entry.verified,
            fragment_endpoint: Some(entry.record.fragment_endpoint.clone()),
            protocol_version: Some(entry.record.protocol_version),
            heartbeat_unix_ns: heartbeat,
            last_modified_unix_ns: None,
            age_ns: heartbeat.map(|at| now_ns.saturating_sub(at)),
        })
    };
    let unfetched = read.unfetched.iter().map(|record| {
        let modified = last_modified_unix_ns(record);
        QueryWorker {
            id: record.process_id,
            state: QueryWorkerState::Stale,
            verified: false,
            fragment_endpoint: None,
            protocol_version: None,
            heartbeat_unix_ns: None,
            last_modified_unix_ns: Some(modified),
            age_ns: Some(now_ns.saturating_sub(modified)),
        }
    });
    QueryWorkersStatus {
        liveness_window_ns,
        workers: [
            (&read.live, QueryWorkerState::Live),
            (&read.drained, QueryWorkerState::Drained),
            (&read.stale, QueryWorkerState::Stale),
        ]
        .into_iter()
        .flat_map(|(entries, state)| {
            entries
                .iter()
                .filter_map(move |entry| fetched(entry, state))
        })
        .chain(unfetched)
        .collect(),
        rejects: read.rejects.clone(),
    }
}

fn last_modified_unix_ns(record: &UnfetchedRecord) -> i64 {
    record.last_modified_unix_ms.saturating_mul(1_000_000)
}

fn ownership(
    enumeration: &UnitEnumeration,
    membership: &Membership,
    tenant: Option<TenantHash>,
) -> Ownership {
    let signals = &enumeration.signals;
    let units = signals.iter().flat_map(|pair| {
        (0..pair.shard_count.unwrap_or(0))
            .map(|shard| unit_key(&pair.tenant_hash, pair.signal, shard))
    });
    let left_out = || signals.iter().filter(|pair| pair.shard_count.is_none());
    let pairs_left_out = left_out().count() as u64;
    let tenants_left_out = left_out()
        .map(|pair| pair.tenant_hash.0)
        .collect::<std::collections::BTreeSet<_>>()
        .len() as u64;
    Ownership {
        scope: DISCOVERY_LOOP_SCOPE.to_string(),
        members: match membership.registry.content() {
            Some(_) => OwnershipMembers::Verified,
            None => OwnershipMembers::SelfOnly,
        },
        cycle: Some(enumeration.cycle),
        complete: pairs_left_out == 0,
        tenants_left_out,
        pairs_left_out,
        share: ownership_share(units, &membership.live),
        tenant: tenant.map(|tenant| tenant_units(signals, tenant, &membership.live)),
    }
}

fn tenant_units(signals: &[EnumeratedSignal], tenant: TenantHash, live: &[Uuid]) -> TenantUnits {
    let mut unknown_tenant = true;
    let mut units = Vec::new();
    for pair in signals.iter().filter(|pair| pair.tenant_hash == tenant) {
        unknown_tenant = false;
        match pair.shard_count {
            Some(shard_count) => units.extend((0..shard_count).map(|shard| UnitRow {
                signal: pair.signal,
                shard: Some(shard),
                owner: owner(&unit_key(&tenant, pair.signal, shard), live),
                not_enumerated: false,
            })),
            None => units.push(UnitRow {
                signal: pair.signal,
                shard: None,
                owner: None,
                not_enumerated: true,
            }),
        }
    }
    TenantUnits {
        tenant_hash: tenant,
        unknown_tenant,
        units,
    }
}

fn claims(held: &[HeldClaim], now_ns: i64) -> Claims {
    Claims {
        claims: held.iter().map(|claim| claim_row(claim, now_ns)).collect(),
        truncated: false,
        not_fetched: 0,
        list_incomplete: false,
    }
}

fn claim_row(claim: &HeldClaim, now_ns: i64) -> ClaimRow {
    let written_ns = claim.last_renewed_at_ns.unwrap_or(claim.acquired_at_ns);
    let age_ns = now_ns.saturating_sub(written_ns);
    let lease_ns = i64::try_from(claim.lease_duration.as_nanos()).unwrap_or(i64::MAX);
    ClaimRow {
        work_id: claim.work_id,
        unit: Some(ClaimUnit {
            tenant_hash: claim.tenant_hash,
            signal: claim.signal,
            shard: claim.shard,
            hour: claim.ingest_hour_bucket,
        }),
        unidentified: false,
        state: ClaimRowState::Running,
        // The table does not say whether the maintenance tick or background
        // migrate holds the claim, and the two claim under different ids.
        owner_process_id: None,
        attempt_id: Some(claim.attempt_id),
        renewed_count: Some(claim.renewals),
        age_ns: Some(age_ns),
        lease_ns: Some(lease_ns),
        lease_expired: age_ns >= lease_ns,
    }
}

/// The admin listener's router: [`CLUSTER_ROUTE`] and nothing else.
pub fn router(state: ClusterState) -> Router {
    Router::new()
        .route(CLUSTER_ROUTE, get(handle))
        .with_state(state)
}

#[derive(Debug, Deserialize)]
struct Params {
    tenant_hash: Option<String>,
}

async fn handle(
    State(state): State<ClusterState>,
    params: Result<Query<Params>, QueryRejection>,
) -> Response {
    let tenant = match params {
        Ok(Query(Params { tenant_hash: None })) => None,
        Ok(Query(Params {
            tenant_hash: Some(text),
        })) => match TenantHash::from_hex(&text) {
            Ok(hash) => Some(hash),
            Err(_) => return bad_request("tenant_hash must be 32 hex characters".to_string()),
        },
        Err(rejection) => return bad_request(rejection.body_text()),
    };
    // The unit counts hash every enumerated unit against every live member, so
    // they run off the async workers.
    match tokio::task::spawn_blocking(move || state.answer(tenant)).await {
        Ok(status) => axum::Json(status).into_response(),
        Err(err) => {
            tracing::error!(error = %err, "cluster status: the answer task failed");
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "the cluster status could not be assembled".to_string(),
            )
        }
    }
}

fn bad_request(message: String) -> Response {
    error(StatusCode::BAD_REQUEST, "bad_data", message)
}

fn error(status: StatusCode, error_type: &'static str, message: String) -> Response {
    let body = json!({ "status": "error", "errorType": error_type, "error": message });
    (status, axum::Json(body)).into_response()
}
